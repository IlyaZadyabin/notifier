# notifier

`notifier` is a small Go library and CLI for sending HTTP notifications.

- The library (`package notifier`) provides a non-blocking `Notify` API backed by a bounded queue and worker pool.
- The CLI (`notify`) reads messages from stdin (one per line) and sends them to a URL at a configurable interval.

## Library

The library sends HTTP `POST` requests to the configured URL with the message as the raw request body.

- Non-blocking caller API: `Notify` only enqueues (or returns `ErrQueueFull` / `ErrClosed`).
- Bounded concurrency: a fixed worker pool limits in-flight requests.
- Connection reuse: a shared `http.Client` reuses keep-alive connections (response bodies are drained/closed).
- Failure reporting: observe request failures via `Failures()`

## Tests

Run:

```sh
go test ./...
```

## Use


```sh
go run ./cmd/notify --url http://localhost:8080/notify -i 5s < messages.txt
```

Notes:

- If stdin produces lines faster than the interval, the CLI buffers in a bounded channel; beyond that, reading blocks (backpressure).
- If the notifier queue is full, the CLI logs and drops that message (`ErrQueueFull`).
- On `Ctrl-C`, the CLI stops reading new messages and shuts down gracefully, flushing queued/in-flight notifications within a timeout.
