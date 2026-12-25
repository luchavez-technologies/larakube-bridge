// larakube-bridge carries terminal sessions between a browser and an app on a customer's server.
//
// It runs inside LaraKube Cloud's own cluster. It holds no way into any server: for each session
// LaraKube Cloud hands over short-lived credentials for one app, which are dropped when the session
// ends. Nothing typed or printed is logged or kept.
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
)

func main() {
	config, err := configFromEnv()
	if err != nil {
		log.Fatalf("larakube-bridge: %v", err)
	}

	stop, stopSessions := context.WithCancel(context.Background())
	bridge := newBridge(config, stop)
	server := &http.Server{Addr: config.Listen, Handler: bridge.routes(), ReadHeaderTimeout: 10 * time.Second}

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-signals
		// Stop taking sessions, give open ones time to end by themselves, then end the rest.
		bridge.draining.Store(true)
		finished := make(chan struct{})
		go func() { bridge.sessions.Wait(); close(finished) }()
		select {
		case <-finished:
		case <-time.After(config.Drain):
			stopSessions()
			<-finished
		}
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()

	log.Printf("larakube-bridge: listening on %s", config.Listen)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("larakube-bridge: %v", err)
	}
	stopSessions()
}

func (b *Bridge) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /terminal", b.handleTerminal)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if b.draining.Load() {
			http.Error(w, "draining", http.StatusServiceUnavailable)

			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "# TYPE larakube_bridge_sessions_open gauge\nlarakube_bridge_sessions_open %d\n", b.open.Load())
		fmt.Fprintf(w, "# TYPE larakube_bridge_sessions_total counter\nlarakube_bridge_sessions_total %d\n", b.total.Load())
		fmt.Fprintf(w, "# TYPE larakube_bridge_sessions_limit gauge\nlarakube_bridge_sessions_limit %d\n", b.config.MaxSessions)
	})

	return mux
}
