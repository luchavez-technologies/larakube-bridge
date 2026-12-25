package main

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is everything the bridge is told at start. It holds no way into any server: those arrive
// per session from LaraKube Cloud and are dropped when the session ends.
type Config struct {
	Listen         string
	CloudURL       string
	ServiceToken   string
	AllowedOrigins []string
	MaxSessions    int
	Drain          time.Duration
}

func configFromEnv() (Config, error) {
	config := Config{
		Listen:       envOr("BRIDGE_LISTEN", ":8080"),
		CloudURL:     strings.TrimRight(os.Getenv("BRIDGE_CLOUD_URL"), "/"),
		ServiceToken: os.Getenv("BRIDGE_SERVICE_TOKEN"),
		MaxSessions:  envInt("BRIDGE_MAX_SESSIONS", 500),
		Drain:        time.Duration(envInt("BRIDGE_DRAIN_SECONDS", 60)) * time.Second,
	}
	for _, origin := range strings.Split(os.Getenv("BRIDGE_ALLOWED_ORIGINS"), ",") {
		if origin = strings.TrimSpace(origin); origin != "" {
			config.AllowedOrigins = append(config.AllowedOrigins, origin)
		}
	}

	switch {
	case config.CloudURL == "":
		return config, errors.New("BRIDGE_CLOUD_URL is required: where LaraKube Cloud answers inside the cluster")
	case len(config.ServiceToken) < 32:
		return config, errors.New("BRIDGE_SERVICE_TOKEN is required and must be at least 32 characters")
	case len(config.AllowedOrigins) == 0:
		return config, errors.New("BRIDGE_ALLOWED_ORIGINS is required: the hosts whose pages may open a terminal")
	}

	return config, nil
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}

	return fallback
}

func envInt(name string, fallback int) int {
	if value, err := strconv.Atoi(os.Getenv(name)); err == nil && value > 0 {
		return value
	}

	return fallback
}
