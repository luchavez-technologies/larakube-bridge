# larakube-bridge

Carries terminal sessions between a browser and an app on a customer's server, for LaraKube Cloud.

One small service holds many sessions. It runs inside LaraKube Cloud's own cluster; nothing is installed on a customer's server.

## What it does

1. A page of LaraKube Cloud opens a WebSocket to `/terminal` and sends a ticket.
2. The bridge hands the ticket to LaraKube Cloud, which answers with what one session needs: the server's address, a short-lived token, the app's namespace and how to pick its pod.
3. The bridge picks a running, ready pod, opens a shell in it (`bash`, else `sh`) and carries keys and output both ways.
4. When the session ends, it tells LaraKube Cloud how and how long.

## What it never does

- It holds no standing way into any server. A server's token lives in memory for one session.
- It logs and keeps nothing that is typed or printed.
- It lets in only pages from the hosts it is told to trust.

## Settings

| Variable | Needed | Meaning |
|---|---|---|
| `BRIDGE_CLOUD_URL` | yes | Where LaraKube Cloud answers inside the cluster |
| `BRIDGE_SERVICE_TOKEN` | yes | The bridge's own token for LaraKube Cloud, 32 characters or more |
| `BRIDGE_ALLOWED_ORIGINS` | yes | Hosts whose pages may open a terminal, separated by commas |
| `BRIDGE_LISTEN` | no | Address to listen on. Default `:8080` |
| `BRIDGE_MAX_SESSIONS` | no | Most sessions one copy holds. Default `500` |
| `BRIDGE_DRAIN_SECONDS` | no | How long a stopping copy lets open sessions end by themselves. Default `60` |

## Endpoints

- `GET /terminal`: the WebSocket.
- `GET /healthz`: the process is up.
- `GET /readyz`: the copy takes new sessions. A stopping copy answers 503.
- `GET /metrics`: open sessions, sessions so far, and the limit, in Prometheus text.

## What LaraKube Cloud must answer

- `POST /internal/bridge/sessions/redeem` with `{"ticket": "…"}` and `Authorization: Bearer <service token>`. A ticket works once.
- `POST /internal/bridge/sessions/{session}/end` with `{"reason", "message", "seconds"}`.

The messages between the browser and the bridge are listed at the top of `session.go`.

## Scaling

Copies share nothing, so more copies carry more sessions. Scale on `larakube_bridge_sessions_open`. Set the pod's grace period longer than `BRIDGE_DRAIN_SECONDS`.

## Run it

`deploy/example.yaml` runs two copies beside LaraKube Cloud, behind their own host name. Only `/terminal` is public; `/metrics` and the health checks stay inside the cluster.

## Develop

```sh
go test -race ./...
docker build -t larakube-bridge:dev .
```

## Image

`ghcr.io/luchavez-technologies/larakube-bridge`, public, built for amd64 and arm64 with provenance.
