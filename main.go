package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	if len(os.Args) != 2 || (os.Args[1] != "serve" && os.Args[1] != "demo") {
		return errors.New("usage: webhook-relay serve|demo")
	}
	dbURL := os.Getenv("DATABASE_URL")
	secret := os.Getenv("WEBHOOK_SECRET")
	if dbURL == "" {
		return errors.New("DATABASE_URL is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return errors.New("invalid DATABASE_URL")
	}
	defer db.Close()
	checkCtx, cancelCheck := context.WithTimeout(ctx, 30*time.Second)
	err = migrate(checkCtx, db)
	cancelCheck()
	if err != nil {
		return fmt.Errorf("initialize PostgreSQL schema: %w", err)
	}
	s := store{db: db}

	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	server := &http.Server{
		Addr: addr, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second,
	}
	var workerDone <-chan struct{}
	if os.Args[1] == "serve" {
		token := os.Getenv("API_TOKEN")
		if token == "" {
			return errors.New("API_TOKEN is required")
		}
		subscribers, err := readSubscribers(os.Getenv("WEBHOOK_SUBSCRIBERS"), os.Getenv("WEBHOOK_URL"), secret)
		if err != nil {
			return err
		}
		count, err := workerCount()
		if err != nil {
			return err
		}
		client := &http.Client{
			Timeout: 2 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
		s.subscribers = subscriberIDs(subscribers)
		server.Handler = api(s, token)
		w := worker{store: s, client: client, subscribers: subscribers}
		workerDone = w.start(ctx, count)
	} else {
		id := os.Getenv("DEMO_SUBSCRIBER")
		if id == "" {
			id = defaultSubscriber
		}
		if secret == "" || !eventID.MatchString(id) {
			return errors.New("demo requires WEBHOOK_SECRET and a valid DEMO_SUBSCRIBER")
		}
		server.Handler = demo(s, id, secret, 3*time.Second, os.Getenv("DEMO_REJECT_FIRST") == "1")
	}

	serverErr := make(chan error, 1)
	go func() {
		log.Printf("%s listening on %s", os.Args[1], addr)
		serverErr <- server.ListenAndServe()
	}()
	select {
	case <-ctx.Done():
	case err = <-serverErr:
		stop()
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if shutdownErr := server.Shutdown(shutdownCtx); shutdownErr != nil {
		server.Close()
		err = errors.Join(err, shutdownErr)
	}
	if workerDone != nil {
		<-workerDone
	}
	return err
}
