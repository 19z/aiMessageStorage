# AGENT.md

## Project Overview

This repository is a small Go HTTP proxy for LLM APIs. It forwards requests under `/v1/*` to an upstream base URL, returns the upstream response to the client, and writes one JSONL training/logging record per request.

The service is intentionally compact:

- `main.go` loads config, builds the server, starts `http.Server`, and handles graceful shutdown.
- `internal/app/server.go` wires Gin routes, the async log writer, and the proxy handler.
- `internal/config/config.go` reads environment variables and validates runtime settings.
- `internal/proxy/` contains the main request forwarding, buffered/streaming response handling, request/response parsing, and record shaping.
- `internal/logging/writer.go` appends JSONL records into per-day files under `logs/`.

Current tests live in `internal/proxy/handler_test.go` and focus on proxy behavior, streaming aggregation, error logging, and raw capture behavior.

## What The Service Does

The server exposes:

- `GET /healthz` for health checks.
- `ANY /v1/*path` for upstream proxying.

For proxied traffic it:

1. Reads and preserves the full incoming request body.
2. Forwards the request to `UPSTREAM_BASE_URL + original /v1/... path`.
3. Copies most headers through, while stripping hop-by-hop headers.
4. Streams SSE responses directly to the client when `Content-Type` is `text/event-stream`.
5. Captures request/response bodies up to `MAX_CAPTURE_BYTES`.
6. Writes a structured JSONL record with parsed `input`, `reasoning`, `output`, `tools`, `usage`, timing, headers, and raw body snapshots.

Known provider-aware parsing exists for:

- OpenAI `POST /v1/responses`
- OpenAI `POST /v1/chat/completions`
- OpenAI `POST /v1/completions`
- Anthropic-style `POST /v1/messages`

Unknown endpoints are still proxied and logged, but parsing falls back to `raw_only`.

## Runtime Configuration

Required:

- `UPSTREAM_BASE_URL`

Optional:

- `LISTEN_ADDR` default `127.0.0.1:8080`
- `LOG_DIR` default `logs`
- `LOG_TIMEZONE` default `Local`
- `REQUEST_TIMEOUT` default `120s`
- `LOG_QUEUE_SIZE` default `1024`
- `MAX_CAPTURE_BYTES` default `4194304`

## Common Commands

Run locally:

```bash
set UPSTREAM_BASE_URL=https://your-upstream.example
go run .
```

Run tests:

```bash
go test ./...
```

Format code:

```bash
gofmt -w .
```

## Logging Contract

Each proxied request produces one JSON object written as a single line into:

- `logs/YYYY-MM-DD.jsonl`

Important record fields:

- top-level request metadata such as `request_time`, `method`, `endpoint`, `status_code`, `stream`
- parsed semantic fields: `model`, `input`, `reasoning`, `output`, `tools`, `usage`
- timing fields: `first_token_ms`, `total_ms`, `tokens_per_second`
- raw capture fields for request/response body, either plain text or base64
- `meta` with upstream URL, content types, truncation flags, capture sizes, parse mode, and completion time

Keep this log schema stable unless the task explicitly requires changing downstream data consumers too.

## Important Implementation Notes

- `internal/proxy/handler.go` reads the entire inbound request body before forwarding. Be careful with any change that could break body reuse, large payload handling, or content-length behavior.
- Streaming capture is incremental. `internal/proxy/stream.go` both forwards chunks to the client and reconstructs structured output/tool usage from SSE events.
- `tokens_per_second` depends on `usage` plus first-token timing. If you alter timing or usage parsing, update tests accordingly.
- `internal/logging/writer.go` is intentionally simple: buffered channel with sync fallback when the queue is full, plus per-write file open/append.
- The repository currently is not in a Git worktree in this environment, so do not rely on Git metadata for automation.

## Change Guidance For Future Agents

When modifying this project:

- Preserve transparent proxy behavior first. Clients must continue receiving upstream status, headers, and body content as expected.
- Treat streaming behavior as high risk. Small parser changes can silently break partial flushes or tool-call reconstruction.
- Add or update tests in `internal/proxy/handler_test.go` whenever changing:
  - SSE parsing
  - known endpoint parsing
  - body capture/truncation
  - error handling
  - logging schema
- Prefer small, local changes. The codebase is compact and the core flow is easy to reason about end-to-end.
- Avoid introducing heavy dependencies unless there is a clear payoff.

## Safe Extension Areas

Reasonable future changes include:

- adding parser support for more upstream endpoint shapes
- extending record fields in backward-compatible ways
- improving error classification
- making logging/output sinks configurable
- adding targeted tests for new providers or edge cases

## High-Risk Areas

Be extra careful in:

- `internal/proxy/handler.go`
- `internal/proxy/stream.go`
- `internal/proxy/parse.go`
- `internal/logging/writer.go`

These files define the main request/response contract and the persisted dataset shape.
