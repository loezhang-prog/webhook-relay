package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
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
	if dbURL == "" || secret == "" {
		return errors.New("DATABASE_URL and WEBHOOK_SECRET are required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return errors.New("invalid DATABASE_URL")
	}
	defer db.Close()
	checkCtx, cancelCheck := context.WithTimeout(ctx, 5*time.Second)
	err = db.Ping(checkCtx)
	cancelCheck()
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL: %w", err)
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
	var workerDone chan struct{}
	if os.Args[1] == "serve" {
		token := os.Getenv("API_TOKEN")
		if token == "" {
			return errors.New("API_TOKEN is required")
		}
		target, err := url.Parse(os.Getenv("WEBHOOK_URL"))
		if err != nil || target.Hostname() == "" || target.User != nil ||
			(target.Scheme != "http" && target.Scheme != "https") {
			return errors.New("WEBHOOK_URL must be an HTTP(S) URL without user credentials")
		}
		client := &http.Client{
			Timeout: 2 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
		server.Handler = api(s, token)
		w := worker{store: s, client: client, target: target.String(), secret: secret}
		workerDone = make(chan struct{})
		go func() {
			defer close(workerDone)
			w.run(ctx)
		}()
	} else {
		server.Handler = demo(s, secret, 3*time.Second)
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
