package main

import (
	"io"
	"log"
	"log/slog"
	"net/http"
	"time"
)

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/", handleRequest)

	srv := &http.Server{
		Addr:         ":5050",
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	slog.Info("Server listening", "addr", ":5050")
	log.Fatal(srv.ListenAndServe())
}

func handleRequest(w http.ResponseWriter, r *http.Request) {
	slog.Info("Request first line", "method", r.Method, "path", r.URL.Path, "proto", r.Proto)
	slog.Info("Request headers", "headers", r.Header)

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read body", http.StatusBadRequest)
		return
	}
	slog.Info("Request body", "body", string(body))

	w.Header().Set("Content-Type", "text/plain")
	w.Write([]byte("Response for the request"))
}
