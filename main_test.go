package main

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// fakeCluster is a customer's Kubernetes API: one pod list and a shell that echoes.
type fakeCluster struct {
	*httptest.Server
	mu      sync.Mutex
	pods    string
	sizes   []string
	execs   []string
	noShell bool
}

func newFakeCluster(t *testing.T) *fakeCluster {
	t.Helper()
	cluster := &fakeCluster{pods: readyPods}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/namespaces/{namespace}/pods", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer short-lived" || r.URL.Query().Get("labelSelector") != "larakube.dev/tool=planka" {
			http.Error(w, "no", http.StatusForbidden)

			return
		}
		cluster.mu.Lock()
		defer cluster.mu.Unlock()
		_, _ = w.Write([]byte(cluster.pods))
	})
	mux.HandleFunc("GET /api/v1/namespaces/{namespace}/pods/{pod}/exec", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"v4.channel.k8s.io"}})
		if err != nil {
			return
		}
		defer conn.CloseNow()
		cluster.mu.Lock()
		cluster.execs = append(cluster.execs, r.PathValue("namespace")+"/"+r.PathValue("pod")+"/"+r.URL.Query().Get("container"))
		noShell := cluster.noShell
		cluster.mu.Unlock()

		ctx := r.Context()
		if noShell {
			_ = conn.Write(ctx, websocket.MessageBinary, append([]byte{chanStatus}, []byte(`{"status":"Failure","message":"exec: \"sh\": executable file not found in $PATH"}`)...))

			return
		}
		for {
			_, frame, err := conn.Read(ctx)
			if err != nil || len(frame) == 0 {
				return
			}
			switch frame[0] {
			case chanResize:
				cluster.mu.Lock()
				cluster.sizes = append(cluster.sizes, string(frame[1:]))
				cluster.mu.Unlock()
			case chanStdin:
				if strings.Contains(string(frame[1:]), "exit") {
					_ = conn.Write(ctx, websocket.MessageBinary, append([]byte{chanStatus}, []byte(`{"status":"Success"}`)...))

					return
				}
				_ = conn.Write(ctx, websocket.MessageBinary, append([]byte{chanStdout}, append([]byte("echo:"), frame[1:]...)...))
			}
		}
	})
	cluster.Server = httptest.NewTLSServer(mux)
	t.Cleanup(cluster.Close)

	return cluster
}

func (c *fakeCluster) ca() string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Certificate().Raw}))
}

const readyPods = `{"items":[
 {"metadata":{"name":"planka-starting"},"spec":{"containers":[{"name":"planka"}]},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"False"}]}},
 {"metadata":{"name":"planka-ready"},"spec":{"containers":[{"name":"sidecar"},{"name":"planka"}]},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}
]}`

// fakeCloud is LaraKube Cloud's in-cluster address: it redeems each ticket once and records endings.
type fakeCloud struct {
	*httptest.Server
	mu     sync.Mutex
	grant  Grant
	used   map[string]bool
	ended  chan map[string]any
	tokens []string
}

func newFakeCloud(t *testing.T, cluster *fakeCluster) *fakeCloud {
	t.Helper()
	cloud := &fakeCloud{used: map[string]bool{}, ended: make(chan map[string]any, 8)}
	cloud.grant = Grant{Session: "s-1", Namespace: "larakube-guest-abcd", Selector: "larakube.dev/tool=planka", Container: "planka", IdleSeconds: 600, MaxSeconds: 1800}
	cloud.grant.Server.URL = cluster.URL
	cloud.grant.Server.CA = cluster.ca()
	cloud.grant.Server.Token = "short-lived"

	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/bridge/sessions/redeem", func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Ticket string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		cloud.mu.Lock()
		defer cloud.mu.Unlock()
		cloud.tokens = append(cloud.tokens, r.Header.Get("Authorization"))
		if body.Ticket != "good" || cloud.used[body.Ticket] {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"message":"This terminal link has expired. Open the terminal again."}`))

			return
		}
		cloud.used[body.Ticket] = true
		_ = json.NewEncoder(w).Encode(cloud.grant)
	})
	mux.HandleFunc("POST /internal/bridge/sessions/{session}/end", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		body["session"] = r.PathValue("session")
		cloud.ended <- body
	})
	cloud.Server = httptest.NewServer(mux)
	t.Cleanup(cloud.Close)

	return cloud
}

// startBridge runs a bridge against the fakes and returns its WebSocket address.
func startBridge(t *testing.T, cloud *fakeCloud, limit int) (*Bridge, string, context.CancelFunc) {
	t.Helper()
	stop, cancel := context.WithCancel(context.Background())
	bridge := newBridge(Config{CloudURL: cloud.URL, ServiceToken: strings.Repeat("s", 32), AllowedOrigins: []string{"cloud.example.com"}, MaxSessions: limit}, stop)
	server := httptest.NewServer(bridge.routes())
	t.Cleanup(server.Close)
	t.Cleanup(cancel)

	return bridge, "ws" + strings.TrimPrefix(server.URL, "http") + "/terminal", cancel
}

func dial(t *testing.T, address, origin string) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	return websocket.Dial(ctx, address, &websocket.DialOptions{HTTPHeader: http.Header{"Origin": []string{origin}}})
}

func open(t *testing.T, address, ticket string) *websocket.Conn {
	t.Helper()
	conn, _, err := dial(t, address, "https://cloud.example.com")
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	send(t, conn, message{Type: "open", Ticket: ticket, Cols: 110, Rows: 32})

	return conn
}

func send(t *testing.T, conn *websocket.Conn, m message) {
	t.Helper()
	raw, _ := json.Marshal(m)
	if err := conn.Write(context.Background(), websocket.MessageText, raw); err != nil {
		t.Fatalf("write: %v", err)
	}
}

// next reads one frame: a control message, or printed output.
func next(t *testing.T, conn *websocket.Conn) (message, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kind, raw, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if kind == websocket.MessageBinary {
		return message{}, string(raw)
	}
	var m message
	_ = json.Unmarshal(raw, &m)

	return m, ""
}

func TestASessionCarriesKeysOutputAndSizeAndReportsItsEnd(t *testing.T) {
	cluster := newFakeCluster(t)
	cloud := newFakeCloud(t, cluster)
	bridge, address, _ := startBridge(t, cloud, 10)
	conn := open(t, address, "good")

	if m, _ := next(t, conn); m.Type != "ready" {
		t.Fatalf("want ready, got %+v", m)
	}
	if bridge.open.Load() != 1 {
		t.Fatalf("want 1 open session, got %d", bridge.open.Load())
	}

	_ = conn.Write(context.Background(), websocket.MessageBinary, []byte("whoami\n"))
	if _, out := next(t, conn); out != "echo:whoami\n" {
		t.Fatalf("want the echo, got %q", out)
	}
	send(t, conn, message{Type: "size", Cols: 5000, Rows: 1})
	_ = conn.Write(context.Background(), websocket.MessageBinary, []byte("exit\n"))
	if m, _ := next(t, conn); m.Type != "end" || m.Reason != "exit" {
		t.Fatalf("want end/exit, got %+v", m)
	}

	ended := <-cloud.ended
	if ended["session"] != "s-1" || ended["reason"] != "exit" {
		t.Fatalf("want the end reported for s-1, got %v", ended)
	}
	for _, value := range ended {
		if text, ok := value.(string); ok && strings.Contains(text, "whoami") {
			t.Fatalf("what was typed reached LaraKube Cloud: %v", ended)
		}
	}

	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	if len(cluster.execs) != 1 || cluster.execs[0] != "larakube-guest-abcd/planka-ready/planka" {
		t.Fatalf("want the ready pod's app container, got %v", cluster.execs)
	}
	if len(cluster.sizes) != 2 || cluster.sizes[0] != `{"Height":32,"Width":110}` || cluster.sizes[1] != `{"Height":5,"Width":500}` {
		t.Fatalf("want the opening size then a clamped one, got %v", cluster.sizes)
	}
	if cloud.tokens[0] != "Bearer "+strings.Repeat("s", 32) {
		t.Fatalf("the bridge did not sign in to LaraKube Cloud with its service token")
	}
}

func TestATicketWorksOnceAndARefusalReachesThePersonInCloudsWords(t *testing.T) {
	cluster := newFakeCluster(t)
	cloud := newFakeCloud(t, cluster)
	_, address, _ := startBridge(t, cloud, 10)

	first := open(t, address, "good")
	if m, _ := next(t, first); m.Type != "ready" {
		t.Fatalf("want ready, got %+v", m)
	}

	second := open(t, address, "good")
	if m, _ := next(t, second); m.Type != "end" || m.Reason != "refused" || m.Message != "This terminal link has expired. Open the terminal again." {
		t.Fatalf("want a refusal in Cloud's words, got %+v", m)
	}
	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	if len(cluster.execs) != 1 {
		t.Fatalf("a refused ticket reached the server: %v", cluster.execs)
	}
}

func TestAPausedAppAndAnImageWithNoShellAreSaidPlainly(t *testing.T) {
	cluster := newFakeCluster(t)
	cloud := newFakeCloud(t, cluster)
	_, address, _ := startBridge(t, cloud, 10)

	cluster.mu.Lock()
	cluster.pods = `{"items":[]}`
	cluster.mu.Unlock()
	paused := open(t, address, "good")
	if m, _ := next(t, paused); m.Reason != "not_running" || !strings.Contains(m.Message, "paused or not running") {
		t.Fatalf("want not_running, got %+v", m)
	}
	<-cloud.ended

	cluster.mu.Lock()
	cluster.pods, cluster.noShell = readyPods, true
	cluster.mu.Unlock()
	cloud.mu.Lock()
	cloud.used = map[string]bool{}
	cloud.mu.Unlock()
	bare := open(t, address, "good")
	if m, _ := next(t, bare); m.Type != "ready" {
		t.Fatalf("want ready, got %+v", m)
	}
	if m, _ := next(t, bare); m.Reason != "no_shell" || !strings.Contains(m.Message, "no shell") {
		t.Fatalf("want no_shell, got %+v", m)
	}
}

func TestOnlyCloudsPagesMayOpenATerminalAndTheLimitHolds(t *testing.T) {
	cluster := newFakeCluster(t)
	cloud := newFakeCloud(t, cluster)
	_, address, _ := startBridge(t, cloud, 1)

	if _, response, err := dial(t, address, "https://elsewhere.example.net"); err == nil || response == nil || response.StatusCode != http.StatusForbidden {
		t.Fatalf("another site's page was let in")
	}

	held := open(t, address, "good")
	if m, _ := next(t, held); m.Type != "ready" {
		t.Fatalf("want ready, got %+v", m)
	}
	if _, response, err := dial(t, address, "https://cloud.example.com"); err == nil || response == nil || response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("a session past the limit was let in")
	}
}

func TestAQuietSessionEndsAndAStoppingBridgeEndsItsSessions(t *testing.T) {
	shortestSeconds = 1
	t.Cleanup(func() { shortestSeconds = 60 })
	cluster := newFakeCluster(t)
	cloud := newFakeCloud(t, cluster)
	cloud.grant.IdleSeconds = 1
	bridge, address, stop := startBridge(t, cloud, 10)

	quiet := open(t, address, "good")
	if m, _ := next(t, quiet); m.Type != "ready" {
		t.Fatalf("want ready, got %+v", m)
	}
	if m, _ := next(t, quiet); m.Reason != "idle" {
		t.Fatalf("want idle, got %+v", m)
	}

	cloud.mu.Lock()
	cloud.used, cloud.grant.IdleSeconds = map[string]bool{}, 600
	cloud.mu.Unlock()
	live := open(t, address, "good")
	if m, _ := next(t, live); m.Type != "ready" {
		t.Fatalf("want ready, got %+v", m)
	}
	bridge.draining.Store(true)
	if _, response, err := dial(t, address, "https://cloud.example.com"); err == nil || response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("a draining bridge took a session")
	}
	stop()
	if m, _ := next(t, live); m.Reason != "restart" {
		t.Fatalf("want restart, got %+v", m)
	}
}
