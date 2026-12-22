package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

const maxKeyBytes = 256

type server struct {
	store    *store
	logger   *slog.Logger
	maxBody  int64
	handler  http.Handler
	requests atomic.Int64
	errors   atomic.Int64
}

func newServer(st *store, logger *slog.Logger, maxBody int64) *server {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	s := &server{
		store:   st,
		logger:  logger,
		maxBody: maxBody,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("GET /v1/keys", s.handleList)
	mux.HandleFunc("GET /v1/keys/{key}", s.handleGet)
	mux.HandleFunc("PUT /v1/keys/{key}", s.handlePut)
	mux.HandleFunc("DELETE /v1/keys/{key}", s.handleDelete)

	s.handler = s.middleware(mux)
	return s
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

func (s *server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w,
		"# HELP kv_requests_total Total number of HTTP requests.\n"+
			"# TYPE kv_requests_total counter\n"+
			"kv_requests_total %d\n"+
			"# HELP kv_errors_total Total number of HTTP 5xx responses.\n"+
			"# TYPE kv_errors_total counter\n"+
			"kv_errors_total %d\n"+
			"# HELP kv_keys Current number of non-expired keys.\n"+
			"# TYPE kv_keys gauge\n"+
			"kv_keys %d\n",
		s.requests.Load(),
		s.errors.Load(),
		s.store.Len(),
	)
}

func (s *server) handleList(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	writeJSON(w, http.StatusOK, map[string][]string{"keys": s.store.Keys(prefix)})
}

func (s *server) handleGet(w http.ResponseWriter, r *http.Request) {
	key, ok := parseKey(w, r)
	if !ok {
		return
	}

	it, err := s.store.Get(key)
	if errors.Is(err, errNotFound) {
		writeError(w, http.StatusNotFound, "key not found")
		return
	}

	writeJSON(w, http.StatusOK, it)
}

type putRequest struct {
	Value string `json:"value"`
	TTL   string `json:"ttl,omitempty"`
}

func (s *server) handlePut(w http.ResponseWriter, r *http.Request) {
	key, ok := parseKey(w, r)
	if !ok {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, s.maxBody)
	var req putRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeDecodeError(w, err)
		return
	}
	switch err := dec.Decode(&struct{}{}); {
	case err == io.EOF:
	case err == nil:
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	default:
		writeDecodeError(w, err)
		return
	}

	var ttl time.Duration
	if req.TTL != "" {
		d, err := time.ParseDuration(req.TTL)
		if err != nil || d <= 0 {
			writeError(w, http.StatusBadRequest, "ttl must be a positive duration")
			return
		}
		ttl = d
	}

	it, created, err := s.store.Set(key, req.Value, ttl)
	if errors.Is(err, errStoreFull) {
		writeError(w, http.StatusInsufficientStorage, "store capacity reached")
		return
	}

	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, it)
}

func (s *server) handleDelete(w http.ResponseWriter, r *http.Request) {
	key, ok := parseKey(w, r)
	if !ok {
		return
	}

	if err := s.store.Delete(key); errors.Is(err, errNotFound) {
		writeError(w, http.StatusNotFound, "key not found")
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func parseKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	key := r.PathValue("key")
	if strings.TrimSpace(key) == "" {
		writeError(w, http.StatusBadRequest, "key must not be empty or whitespace")
		return "", false
	}
	if len(key) > maxKeyBytes {
		writeError(w, http.StatusBadRequest, "key too long")
		return "", false
	}
	return key, true
}

func writeDecodeError(w http.ResponseWriter, err error) {
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	writeError(w, http.StatusBadRequest, "invalid JSON body")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (sw *statusWriter) WriteHeader(code int) {
	sw.status = code
	sw.ResponseWriter.WriteHeader(code)
}

func (sw *statusWriter) Write(b []byte) (int, error) {
	if sw.status == 0 {
		sw.status = http.StatusOK
	}
	n, err := sw.ResponseWriter.Write(b)
	sw.bytes += n
	return n, err
}

func (s *server) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w}
		defer func() {
			if rec := recover(); rec != nil {
				s.logger.Error("panic recovered", "error", rec, "path", r.URL.Path)
				if sw.status == 0 {
					writeError(sw, http.StatusInternalServerError, "internal server error")
				}
			}
			if sw.status == 0 {
				sw.status = http.StatusOK
			}
			s.requests.Add(1)
			if sw.status >= http.StatusInternalServerError {
				s.errors.Add(1)
			}
			s.logger.Info("request",
				"method", r.Method,
				"path", r.URL.Path,
				"status", sw.status,
				"bytes", sw.bytes,
				"duration_ms", time.Since(start).Milliseconds(),
			)
		}()
		next.ServeHTTP(sw, r)
	})
}
