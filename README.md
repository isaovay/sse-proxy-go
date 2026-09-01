# sse-proxy-go

Reverse proxy for server-sent event streams. It relays `text/event-stream`
responses from an upstream origin, flushes each event as it lands, and keeps
event and duration counters you can read back as JSON.

## Quick start

    go install github.com/isaovay/sse-proxy-go@latest
    sseproxy --listen :8080 --upstream http://localhost:9000

Then point the client at the proxy instead of the origin:

    curl -N http://localhost:8080/events

    id: 1
    data: {"run":"eval-42","score":0.87}

    id: 2
    data: {"run":"eval-43","score":0.91}

## Reading the counters

    curl -s http://localhost:8080/stats

    {
      "active": 0,
      "streams": [
        {
          "path": "/events",
          "events": 2,
          "lines": 4,
          "failed": false,
          "duration_ms": 1834
        }
      ]
    }

`events` counts blank-line terminated frames, `lines` counts the field lines
inside them, and `duration_ms` spans connect to last flushed event.

## Flags

| flag | default | meaning |
| --- | --- | --- |
| `--listen` | `:8080` | address the proxy binds to |
| `--upstream` | `http://localhost:9000` | origin serving the event stream |
| `--history` | `200` | finished streams kept in `/stats` |

Only `GET` requests are relayed; anything else gets a `405`. If the origin is
unreachable or answers with a non-200 status, the proxy replies `502` and the
stream is recorded with `"failed": true`.

## Development

    go vet ./...
    go test ./...

The tests start an `httptest` origin that emits a fixed number of frames, then
assert the counters, the method guard, the failure path, and the history cap.

## Limitations

No reconnection or `Last-Event-ID` replay: when the client drops, the upstream
connection drops with it. Requests are relayed one-to-one, so there is no
fan-out and no buffering of events.
