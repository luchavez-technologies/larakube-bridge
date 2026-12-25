package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// What the browser and the bridge say to each other.
//
//	browser -> bridge   text    {"type":"open","ticket":"…","cols":110,"rows":32}   first, once
//	browser -> bridge   binary  keys typed
//	browser -> bridge   text    {"type":"size","cols":110,"rows":32}
//	bridge  -> browser  text    {"type":"ready"}
//	bridge  -> browser  binary  what the shell printed
//	bridge  -> browser  text    {"type":"end","reason":"exit","message":""}         last, once
//
// Nothing typed or printed is logged or kept.
type message struct {
	Type    string `json:"type"`
	Ticket  string `json:"ticket,omitempty"`
	Cols    int    `json:"cols,omitempty"`
	Rows    int    `json:"rows,omitempty"`
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}

// The shortest idle or longest time a grant may ask for. Tests lower it.
var shortestSeconds = 60

// Bridge holds the open sessions of one copy. Copies share nothing.
type Bridge struct {
	config   Config
	cloud    *Cloud
	open     atomic.Int64
	total    atomic.Int64
	draining atomic.Bool
	stop     context.Context
	sessions sync.WaitGroup
}

func newBridge(config Config, stop context.Context) *Bridge {
	return &Bridge{config: config, cloud: newCloud(config.CloudURL, config.ServiceToken), stop: stop}
}

func (b *Bridge) handleTerminal(w http.ResponseWriter, r *http.Request) {
	if b.draining.Load() {
		http.Error(w, "restarting", http.StatusServiceUnavailable)

		return
	}
	if b.open.Add(1) > int64(b.config.MaxSessions) {
		b.open.Add(-1)
		http.Error(w, "busy", http.StatusServiceUnavailable)

		return
	}
	b.sessions.Add(1)
	defer b.sessions.Done()
	defer b.open.Add(-1)

	browser, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: b.config.AllowedOrigins})
	if err != nil {
		return
	}
	browser.SetReadLimit(64 << 10)
	b.total.Add(1)

	// The session's context outlives run: ending it earlier would close the browser's connection
	// before the last message is sent.
	session, endSession := context.WithCancel(r.Context())
	defer endSession()

	reason, text := b.run(session, browser)
	end, _ := json.Marshal(message{Type: "end", Reason: reason, Message: text})
	farewell, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = browser.Write(farewell, websocket.MessageText, end)
	_ = browser.Close(websocket.StatusNormalClosure, reason)
}

// run carries one session from its ticket to its end, and returns how it ended.
func (b *Bridge) run(ctx context.Context, browser *websocket.Conn) (reason, text string) {
	opening, cancelOpening := context.WithTimeout(ctx, 15*time.Second)
	kind, raw, err := browser.Read(opening)
	cancelOpening()
	var first message
	if err != nil || kind != websocket.MessageText || json.Unmarshal(raw, &first) != nil || first.Type != "open" || first.Ticket == "" {
		return "error", "The terminal did not start. Close it and open it again."
	}

	grant, err := b.cloud.Redeem(ctx, first.Ticket)
	if err != nil {
		var refusal *Refusal
		if errors.As(err, &refusal) {
			return "refused", refusal.Message
		}

		return "error", "LaraKube Cloud could not be reached. Try again in a moment."
	}

	started := time.Now()
	defer func() {
		report, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		_ = b.cloud.Ended(report, grant.Session, reason, text, int(time.Since(started).Seconds()))
	}()

	server, err := newServer(grant)
	if err != nil {
		return "error", "This server's connection details could not be read."
	}
	pod, container, err := server.PickPod(ctx, grant.Namespace, grant.Selector, grant.Container)
	if errors.Is(err, ErrNotRunning) {
		return "not_running", "The app is paused or not running. Resume the app, then try again."
	}
	if err != nil {
		return "error", "The server could not be reached. Try again in a moment."
	}
	shell, err := server.Exec(ctx, grant.Namespace, pod, container)
	if err != nil {
		return "error", "The terminal could not open in this app."
	}
	defer shell.Close()

	if first.Cols > 0 && first.Rows > 0 {
		_ = shell.Resize(ctx, first.Cols, first.Rows)
	}
	ready, _ := json.Marshal(message{Type: "ready"})
	if browser.Write(ctx, websocket.MessageText, ready) != nil {
		return "closed", ""
	}

	idle := time.Duration(clamp(grant.IdleSeconds, shortestSeconds, 3600)) * time.Second
	longest := time.NewTimer(time.Duration(clamp(grant.MaxSeconds, shortestSeconds, 4*3600)) * time.Second)
	defer longest.Stop()
	quiet := time.NewTimer(idle)
	defer quiet.Stop()
	typed := make(chan struct{}, 1)

	type ending struct{ reason, text string }
	ended := make(chan ending, 2)

	// The shell's output, to the browser.
	go func() {
		for {
			channel, data, err := shell.Read(ctx)
			if err != nil {
				ended <- ending{"exit", ""}

				return
			}
			switch channel {
			case chanStdout, chanStderr:
				if browser.Write(ctx, websocket.MessageBinary, data) != nil {
					ended <- ending{"closed", ""}

					return
				}
			case chanStatus:
				reason, text := shellEnding(data)
				ended <- ending{reason, text}

				return
			}
		}
	}()

	// The browser's keys and window size, to the shell.
	go func() {
		for {
			kind, data, err := browser.Read(ctx)
			if err != nil {
				ended <- ending{"closed", ""}

				return
			}
			if kind == websocket.MessageBinary {
				if shell.Type(ctx, data) != nil {
					ended <- ending{"exit", ""}

					return
				}
				select {
				case typed <- struct{}{}:
				default:
				}

				continue
			}
			var incoming message
			if json.Unmarshal(data, &incoming) == nil && incoming.Type == "size" {
				_ = shell.Resize(ctx, incoming.Cols, incoming.Rows)
			}
		}
	}()

	for {
		select {
		case <-typed:
			if !quiet.Stop() {
				select {
				case <-quiet.C:
				default:
				}
			}
			quiet.Reset(idle)
		case <-quiet.C:
			return "idle", "The terminal closed because nothing was typed for a while."
		case <-longest.C:
			return "max", "The terminal closed because it reached its longest time. Open it again to continue."
		case <-b.stop.Done():
			return "restart", "LaraKube Cloud is updating. Open the terminal again in a moment."
		case end := <-ended:
			return end.reason, end.text
		}
	}
}
