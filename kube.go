package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/coder/websocket"
)

// shellScript opens bash when the image has it, else sh, with a terminal type most programs know.
const shellScript = `export TERM=xterm-256color; if command -v bash >/dev/null 2>&1; then exec bash; else exec sh; fi`

// Kubernetes' exec stream puts a channel number in each frame's first byte.
const (
	chanStdin  = 0
	chanStdout = 1
	chanStderr = 2
	chanStatus = 3
	chanResize = 4
)

// Server is one customer's Kubernetes API, reached with the grant's short-lived credentials.
type Server struct {
	base string
	auth string
	http *http.Client
}

func newServer(grant *Grant) (*Server, error) {
	if !strings.HasPrefix(grant.Server.URL, "https://") {
		return nil, errors.New("the server's address must be https")
	}

	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if grant.Server.CA != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(grant.Server.CA)) {
			return nil, errors.New("the server's certificate could not be read")
		}
		config.RootCAs = pool
	}
	if grant.Server.ClientCert != "" && grant.Server.ClientKey != "" {
		pair, err := tls.X509KeyPair([]byte(grant.Server.ClientCert), []byte(grant.Server.ClientKey))
		if err != nil {
			return nil, errors.New("the server's sign-in certificate could not be read")
		}
		config.Certificates = []tls.Certificate{pair}
	}

	server := &Server{
		base: strings.TrimRight(grant.Server.URL, "/"),
		http: &http.Client{Transport: &http.Transport{TLSClientConfig: config, ForceAttemptHTTP2: false}},
	}
	if grant.Server.Token != "" {
		server.auth = "Bearer " + grant.Server.Token
	}

	return server, nil
}

// ErrNotRunning means the app has no pod a terminal could open in: it is paused, or restarting.
var ErrNotRunning = errors.New("not running")

// PickPod finds a running, ready pod for the selector and the container to open the shell in.
func (s *Server) PickPod(ctx context.Context, namespace, selector, container string) (pod, name string, err error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	target := fmt.Sprintf("%s/api/v1/namespaces/%s/pods?labelSelector=%s", s.base, url.PathEscape(namespace), url.QueryEscape(selector))
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return "", "", err
	}
	if s.auth != "" {
		request.Header.Set("Authorization", s.auth)
	}

	response, err := s.http.Do(request)
	if err != nil {
		return "", "", fmt.Errorf("the server could not be reached: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("the server answered %d when asked for the app's pods", response.StatusCode)
	}

	var list struct {
		Items []struct {
			Metadata struct {
				Name              string  `json:"name"`
				DeletionTimestamp *string `json:"deletionTimestamp"`
			} `json:"metadata"`
			Spec struct {
				Containers []struct {
					Name string `json:"name"`
				} `json:"containers"`
			} `json:"spec"`
			Status struct {
				Phase      string `json:"phase"`
				Conditions []struct {
					Type   string `json:"type"`
					Status string `json:"status"`
				} `json:"conditions"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 8<<20)).Decode(&list); err != nil {
		return "", "", errors.New("the server's answer about the app's pods could not be read")
	}

	for _, item := range list.Items {
		if item.Status.Phase != "Running" || item.Metadata.DeletionTimestamp != nil || len(item.Spec.Containers) == 0 {
			continue
		}
		ready := false
		for _, condition := range item.Status.Conditions {
			ready = ready || (condition.Type == "Ready" && condition.Status == "True")
		}
		if !ready {
			continue
		}

		name = item.Spec.Containers[0].Name
		for _, candidate := range item.Spec.Containers {
			if candidate.Name == container {
				name = container
			}
		}

		return item.Metadata.Name, name, nil
	}

	return "", "", ErrNotRunning
}

// Shell is a shell with a terminal, open inside one container.
type Shell struct {
	conn *websocket.Conn
}

// Exec opens the shell over Kubernetes' exec stream.
func (s *Server) Exec(ctx context.Context, namespace, pod, container string) (*Shell, error) {
	query := url.Values{}
	query.Set("container", container)
	for _, flag := range []string{"stdin", "stdout", "stderr", "tty"} {
		query.Set(flag, "true")
	}
	for _, part := range []string{"sh", "-c", shellScript} {
		query.Add("command", part)
	}

	target := fmt.Sprintf("wss://%s/api/v1/namespaces/%s/pods/%s/exec?%s", strings.TrimPrefix(s.base, "https://"), url.PathEscape(namespace), url.PathEscape(pod), query.Encode())
	header := http.Header{}
	if s.auth != "" {
		header.Set("Authorization", s.auth)
	}

	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	conn, _, err := websocket.Dial(ctx, target, &websocket.DialOptions{HTTPClient: s.http, HTTPHeader: header, Subprotocols: []string{"v4.channel.k8s.io"}})
	if err != nil {
		return nil, fmt.Errorf("the shell could not be opened: %w", err)
	}
	conn.SetReadLimit(1 << 20)

	return &Shell{conn: conn}, nil
}

// Type sends keys to the shell.
func (s *Shell) Type(ctx context.Context, keys []byte) error {
	return s.conn.Write(ctx, websocket.MessageBinary, append([]byte{chanStdin}, keys...))
}

// Resize tells the shell how large the window is.
func (s *Shell) Resize(ctx context.Context, cols, rows int) error {
	size, _ := json.Marshal(map[string]int{"Width": clamp(cols, 20, 500), "Height": clamp(rows, 5, 300)})

	return s.conn.Write(ctx, websocket.MessageBinary, append([]byte{chanResize}, size...))
}

// Read returns the next thing the shell sent: output, or the status it ended with.
func (s *Shell) Read(ctx context.Context) (channel byte, data []byte, err error) {
	for {
		_, frame, err := s.conn.Read(ctx)
		if err != nil {
			return 0, nil, err
		}
		if len(frame) > 0 {
			return frame[0], frame[1:], nil
		}
	}
}

func (s *Shell) Close() {
	_ = s.conn.Close(websocket.StatusNormalClosure, "")
}

// How a shell ended, read from the status Kubernetes sends last.
func shellEnding(status []byte) (reason, message string) {
	var parsed struct {
		Status  string `json:"status"`
		Message string `json:"message"`
	}
	if json.Unmarshal(status, &parsed) != nil || parsed.Status == "Success" {
		return "exit", ""
	}

	lowered := strings.ToLower(parsed.Message)
	if strings.Contains(lowered, "executable file not found") || strings.Contains(lowered, "no such file or directory") {
		return "no_shell", "This app's image has no shell, so a terminal can't open in it."
	}
	// A command that ends with an error still ended: the person typed exit after one failed.
	if strings.Contains(lowered, "exit code") {
		return "exit", ""
	}

	return "error", "The shell stopped unexpectedly."
}

func clamp(value, low, high int) int {
	return max(low, min(high, value))
}
