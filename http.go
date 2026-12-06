package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

const maxBody = 64 << 10

var eventID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,100}$`)

func parseEvent(body io.Reader) (event, error) {
	var e event
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&e); err != nil {
		return e, err
	}
	switch err := decoder.Decode(new(json.RawMessage)); err {
	case io.EOF:
	case nil:
		return e, errors.New("expected exactly one JSON object")
	default:
		return e, err
	}
	if !eventID.MatchString(e.ID) || strings.TrimSpace(e.Type) == "" ||
		len(e.Type) > 100 || strings.ContainsRune(e.Type, 0) || len(e.Data) == 0 {
		return e, errors.New("id, type and data are required")
	}
	return e, nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("write HTTP response: %v", err)
	}
}

func internalError(w http.ResponseWriter, err error) {
	log.Printf("request failed: %v", err)
	http.Error(w, "internal server error", http.StatusInternalServerError)
}

func api(s store, token string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", func(w http.ResponseWriter, r *http.Request) {
		e, err := parseEvent(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "invalid event JSON", http.StatusBadRequest)
			return
		}
		if err := s.enqueue(r.Context(), e); err != nil {
			var pgErr *pgconn.PgError
			switch {
			case errors.Is(err, errEventConflict):
				http.Error(w, err.Error(), http.StatusConflict)
			case errors.As(err, &pgErr) && (strings.HasPrefix(pgErr.Code, "22") || pgErr.ConstraintName == "events_data_size"):
				http.Error(w, "data cannot be stored as PostgreSQL JSON", http.StatusBadRequest)
			default:
				internalError(w, err)
			}
			return
		}
		location := "/events/" + e.ID
		w.Header().Set("Location", location)
		writeJSON(w, http.StatusAccepted, map[string]string{"id": e.ID, "status_url": location})
	})
	mux.HandleFunc("GET /events/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		deliveries, err := s.deliveries(r.Context(), id)
		if err != nil {
			internalError(w, err)
			return
		}
		if len(deliveries) == 0 {
			http.NotFound(w, r)
			return
		}
		state := struct {
			ID         string     `json:"id"`
			Status     string     `json:"status"`
			Attempts   int        `json:"attempts"`
			LastError  *string    `json:"last_error,omitempty"`
			Deliveries []delivery `json:"deliveries"`
		}{ID: id, Status: "delivered", Deliveries: deliveries}
		for _, d := range deliveries {
			state.Attempts += d.Attempts
			switch {
			case d.Status == "sending":
				state.Status = "sending"
			case d.Status == "pending" && state.Status != "sending":
				state.Status = "pending"
			case d.Status == "failed" && state.Status == "delivered":
				state.Status = "failed"
			}
		}
		if len(deliveries) == 1 {
			state.LastError = deliveries[0].LastError
		}
		writeJSON(w, http.StatusOK, state)
	})
	mux.HandleFunc("GET /events/{id}/deliveries/{subscriber}/attempts", func(w http.ResponseWriter, r *http.Request) {
		history, err := s.history(r.Context(), r.PathValue("id"), r.PathValue("subscriber"))
		switch {
		case noRows(err):
			http.NotFound(w, r)
		case err != nil:
			internalError(w, err)
		default:
			writeJSON(w, http.StatusOK, history)
		}
	})
	mux.HandleFunc("POST /events/{id}/deliveries/{subscriber}/replay", func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Round int32 `json:"round"`
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&input); err != nil || input.Round < 1 || decoder.Decode(new(json.RawMessage)) != io.EOF {
			http.Error(w, "provide the current failed round", http.StatusBadRequest)
			return
		}
		d, err := s.replay(r.Context(), r.PathValue("id"), r.PathValue("subscriber"), int(input.Round))
		switch {
		case noRows(err):
			http.NotFound(w, r)
		case errors.Is(err, errReplayConflict):
			http.Error(w, err.Error(), http.StatusConflict)
		case err != nil:
			internalError(w, err)
		default:
			writeJSON(w, http.StatusAccepted, d)
		}
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !hmac.Equal([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func signature(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func demo(s store, subscriber, secret string, firstResponseDelay time.Duration, rejectFirst bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhook", func(w http.ResponseWriter, r *http.Request) {
		// JSON escaping can expand the stored data to as much as six bytes per byte.
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 7*maxBody))
		if err != nil {
			http.Error(w, "invalid body", http.StatusBadRequest)
			return
		}
		if !hmac.Equal([]byte(r.Header.Get("X-Webhook-Signature")), []byte(signature(secret, body))) {
			http.Error(w, "invalid signature", http.StatusUnauthorized)
			return
		}
		var e event
		if err := json.Unmarshal(body, &e); err != nil || !eventID.MatchString(e.ID) {
			http.Error(w, "invalid event", http.StatusBadRequest)
			return
		}

		// Creating one receipt is the demo's business effect. Retries only increment requests.
		var requests int
		err = s.db.QueryRow(r.Context(), `
			INSERT INTO demo_receipts (event_id, subscriber, requests) VALUES ($1, $2, 1)
			ON CONFLICT (event_id, subscriber) DO UPDATE SET requests = demo_receipts.requests + 1
			RETURNING requests`, e.ID, subscriber).Scan(&requests)
		if err != nil {
			internalError(w, err)
			return
		}
		if requests == 1 {
			if rejectFirst {
				w.WriteHeader(http.StatusUnprocessableEntity)
				return
			}
			select {
			case <-time.After(firstResponseDelay):
			case <-r.Context().Done():
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /receipts/{id}", func(w http.ResponseWriter, r *http.Request) {
		var requests int
		err := s.db.QueryRow(r.Context(), `
			SELECT requests FROM demo_receipts WHERE event_id = $1 AND subscriber = $2`, r.PathValue("id"), subscriber,
		).Scan(&requests)
		switch {
		case noRows(err):
			http.NotFound(w, r)
		case err != nil:
			internalError(w, err)
		default:
			writeJSON(w, http.StatusOK, map[string]int{"requests": requests, "effects": 1})
		}
	})
	return mux
}
