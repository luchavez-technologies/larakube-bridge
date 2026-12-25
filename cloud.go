package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Grant is what LaraKube Cloud hands over for one ticket: one app on one server, for one session.
type Grant struct {
	Session string `json:"session"`
	Server  struct {
		URL        string `json:"url"`
		CA         string `json:"ca"`
		Token      string `json:"token"`
		ClientCert string `json:"client_cert"`
		ClientKey  string `json:"client_key"`
	} `json:"server"`
	Namespace   string `json:"namespace"`
	Selector    string `json:"selector"`
	Container   string `json:"container"`
	IdleSeconds int    `json:"idle_seconds"`
	MaxSeconds  int    `json:"max_seconds"`
}

// Cloud is LaraKube Cloud's in-cluster address for the bridge.
type Cloud struct {
	url   string
	token string
	http  *http.Client
}

func newCloud(url, token string) *Cloud {
	return &Cloud{url: url, token: token, http: &http.Client{Timeout: 20 * time.Second}}
}

// Redeem swaps a ticket for its grant. A ticket works once.
func (c *Cloud) Redeem(ctx context.Context, ticket string) (*Grant, error) {
	var grant Grant
	if err := c.post(ctx, "/internal/bridge/sessions/redeem", map[string]string{"ticket": ticket}, &grant); err != nil {
		return nil, err
	}
	if grant.Session == "" || grant.Server.URL == "" || grant.Namespace == "" || grant.Selector == "" {
		return nil, fmt.Errorf("LaraKube Cloud's answer is missing what a session needs")
	}

	return &grant, nil
}

// Ended tells LaraKube Cloud how a session finished. Nothing typed or printed goes with it.
func (c *Cloud) Ended(ctx context.Context, session, reason, message string, seconds int) error {
	return c.post(ctx, "/internal/bridge/sessions/"+session+"/end", map[string]any{"reason": reason, "message": message, "seconds": seconds}, nil)
}

func (c *Cloud) post(ctx context.Context, path string, body any, into any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url+path, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")

	response, err := c.http.Do(request)
	if err != nil {
		return fmt.Errorf("LaraKube Cloud could not be reached: %w", err)
	}
	defer response.Body.Close()

	raw, _ := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if response.StatusCode < 200 || response.StatusCode > 299 {
		var refusal struct {
			Message string `json:"message"`
		}
		if json.Unmarshal(raw, &refusal) == nil && refusal.Message != "" {
			return &Refusal{Message: refusal.Message}
		}

		return fmt.Errorf("LaraKube Cloud answered %d", response.StatusCode)
	}
	if into == nil {
		return nil
	}

	return json.Unmarshal(raw, into)
}

// Refusal is LaraKube Cloud saying no in words meant for the person.
type Refusal struct{ Message string }

func (r *Refusal) Error() string { return r.Message }
