package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return serve(ctx, args, stdout, stderr, nil)
}

func serve(ctx context.Context, args []string, stdout, stderr io.Writer, ready chan<- string) int {
	fs := flag.NewFlagSet("kv", flag.ContinueOnError)
	fs.SetOutput(stderr)

	addr := fs.String("addr", ":8080", "listen address")
	dataFile := fs.String("data-file", "", "path to JSON snapshot file for persistence (optional)")
	maxKeys := fs.Int("max-keys", 10000, "maximum number of keys (0 for unlimited)")
	maxBody := fs.Int64("max-body", 64<<10, "maximum request body size in bytes")
	gcInterval := fs.Duration("gc-interval", time.Minute, "expired key cleanup interval (0 to disable)")
	shutdownTimeout := fs.Duration("shutdown-timeout", 5*time.Second, "graceful shutdown timeout")
	showVersion := fs.Bool("version", false, "print version and exit")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *showVersion {
		fmt.Fprintln(stdout, version)
		return 0
	}
	if *maxKeys < 0 {
		fmt.Fprintln(stderr, "kv: -max-keys must be >= 0")
		return 2
	}
	if *maxBody <= 0 {
		fmt.Fprintln(stderr, "kv: -max-body must be > 0")
		return 2
	}
	if *gcInterval < 0 {
		fmt.Fprintln(stderr, "kv: -gc-interval must be >= 0")
		return 2
	}
	if *shutdownTimeout <= 0 {
		fmt.Fprintln(stderr, "kv: -shutdown-timeout must be > 0")
		return 2
	}

	logger := slog.New(slog.NewJSONHandler(stderr, nil))
	st := newStore(*maxKeys, time.Now)
	if *dataFile != "" {
		if err := st.Load(*dataFile); err != nil {
			logger.Error("load failed", "path", *dataFile, "error", err)
			return 1
		}
	}
	handler := newServer(st, logger, *maxBody)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		logger.Error("listen failed", "addr", *addr, "error", err)
		return 1
	}

	if ready != nil {
		ready <- ln.Addr().String()
	}

	if *gcInterval > 0 {
		gcCtx, cancelGC := context.WithCancel(context.Background())
		gcDone := make(chan struct{})
		go func() {
			defer close(gcDone)
			ticker := time.NewTicker(*gcInterval)
			defer ticker.Stop()
			for {
				select {
				case <-gcCtx.Done():
					return
				case <-ticker.C:
					if n := st.PurgeExpired(); n > 0 {
						logger.Info("purged expired keys", "count", n)
					}
				}
			}
		}()
		defer func() {
			cancelGC()
			<-gcDone
		}()
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("server started", "addr", ln.Addr().String(), "max_keys", *maxKeys)
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("server error", "error", err)
			return 1
		}
		return 0
	case <-ctx.Done():
		logger.Info("shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), *shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Error("shutdown error", "error", err)
			return 1
		}
		if err := <-errCh; err != nil {
			logger.Error("server error", "error", err)
			return 1
		}
		if *dataFile != "" {
			if err := st.Save(*dataFile); err != nil {
				logger.Error("save failed", "path", *dataFile, "error", err)
				return 1
			}
			logger.Info("saved snapshot", "path", *dataFile)
		}
		return 0
	}
}
