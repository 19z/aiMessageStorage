# AGENT.md

## Project Overview

This repository is a small Go reverse proxy for LLM-style HTTP APIs.

The current codebase is narrower than the previous documentation suggested:

- It exposes `GET /healthz`.
- It proxies `ANY /v1/*path` to `UPSTREAM_BASE_URL`.
- It only performs structured logging for `POST /v1/responses`.
- Other `/v1/*` endpoints are forwarded transparently and are not persisted to disk.

Main files:

- `main.go` loads config, creates the app server, starts `http.Server`, and handles graceful shutdown.
- `internal/app/server.go` wires Gin, health route, proxy route, and log writer.
- `internal/config/config.go` loads environment variables and validates runtime settings.
- `internal/proxy/handler.go` contains all request forwarding, `/v1/responses` parsing, SSE handling, and log record creation.
- `internal/logging/writer.go` appends daily JSONL files and archives previous day files into a zip file.
- `internal/proxy/handler_test.go` covers forwarding, `/v1/responses` logging, SSE completion logging, and historical log archiving.

## Actual Runtime Behavior

### Routes

- `GET /healthz` returns `{"status":"ok"}` with HTTP 200.
- `ANY /v1/*path` forwards the request upstream.

### Generic `/v1/*` proxy behavior

For requests other than `POST /v1/responses`, the handler:

1. Builds the target URL from `UPSTREAM_BASE_URL + original path + original query`.
2. Copies request headers except hop-by-hop headers.
3. Sends the request upstream with the original method and body stream.
4. Copies upstream response headers except hop-by-hop headers.
5. Returns upstream status code and body to the client.
6. Does not write a log record.

### Special handling for `POST /v1/responses`

`POST /v1/responses` is the only endpoint with additional processing:

1. The full request body is read into memory and limited by `MAX_CAPTURE_BYTES`.
2. The request body must be valid JSON and include an `input` field.
3. The upstream request is sent with the buffered body.
4. If the upstream response is a normal JSON body, the service logs it only when it is a successful `response.completed` payload whose nested `response.status` is `completed` and whose nested `response.error` is `null`.
5. If the upstream response is `text/event-stream`, the service forwards chunks to the client immediately and only logs the SSE event whose `event:` is `response.completed`.
6. The stored record is intentionally minimal:
   - top-level `type`
   - top-level `response`
   - the original request `input` injected into `response.input`

The current implementation does not parse or persist chat completions, completions, Anthropic messages, token usage summaries, timing metadata, raw body snapshots, or tool-call reconstruction beyond the final completed response object.

## Logging Behavior

Current log behavior is simple and specific:

- Log files are written to `LOG_DIR/YYYY-MM-DD.jsonl`.
- Each line is a single JSON object.
- Writes are queued through a buffered channel.
- If the queue is full, the handler falls back to synchronous disk write.
- Before each write, any older `.jsonl` files in `LOG_DIR` are moved into `LOG_DIR/history.zip`.

Important current details:

- The archive filename is literally `history.zip` in the current code. This looks like a typo, but it is part of the observed behavior and is covered by tests.
- Archiving happens on write, not on a separate background schedule.
- Only historical `.jsonl` files are archived; the current day file stays as a plain JSONL file.

## Configuration

Required:

- `UPSTREAM_BASE_URL`

Optional:

- `LISTEN_ADDR` default `127.0.0.1:8080`
- `LOG_DIR` default `logs`
- `LOG_TIMEZONE` default `Local`
- `REQUEST_TIMEOUT` default `120s`
- `LOG_QUEUE_SIZE` default `1024`
- `MAX_CAPTURE_BYTES` default `4194304`

Validation currently enforced by `internal/config/config.go`:

- `UPSTREAM_BASE_URL` must be present and parse as a URL.
- `LOG_QUEUE_SIZE` must be greater than `0`.
- `MAX_CAPTURE_BYTES` must be greater than `0`.
- `REQUEST_TIMEOUT` must parse as a Go duration string.

## Common Commands

Run locally on Windows `cmd`:

```bat
set UPSTREAM_BASE_URL=https://your-upstream.example
go run .
```

Run tests:

```bat
go test ./...
```

Format code:

```bat
gofmt -w main.go internal\app\server.go internal\config\config.go internal\proxy\handler.go internal\logging\writer.go internal\proxy\handler_test.go
```

## Design Constraints

When changing this project, preserve these current contracts:

- Transparent proxying for generic `/v1/*` routes.
- `/v1/responses` request-size enforcement via `MAX_CAPTURE_BYTES`.
- Immediate client streaming for SSE responses.
- Logging only completed successful `response.completed` results.
- Daily JSONL output plus zip archiving of older log files.

## High-Risk Areas

Be careful in:

- `internal/proxy/handler.go`
- `internal/logging/writer.go`

These two files define nearly all externally visible behavior.

Particular risks:

- Reading request bodies can easily break forwarding if body reuse or content length is mishandled.
- SSE parsing is intentionally lightweight and assumes line-oriented `event:` / `data:` framing.
- The logger opens files on each write and mutates on-disk archive state; small changes can affect durability or test expectations.

## Testing Guidance

If you change proxy or logging behavior, update `internal/proxy/handler_test.go`.

At minimum, add or adjust tests when modifying:

- `/v1/responses` request validation
- SSE event parsing
- completion logging criteria
- archive behavior
- header forwarding
- response passthrough semantics

## Notes For Future Agents

- Do not rely on old references to `internal/proxy/parse.go`, `internal/proxy/stream.go`, or `internal/proxy/types.go`; those files are not part of the current code layout.
- Assume the source of truth is the code in `internal/proxy/handler.go` and `internal/logging/writer.go`, not previous project documentation.
- Keep edits small and test-backed. The project is compact enough that end-to-end behavior is easy to reason about from a few files.
