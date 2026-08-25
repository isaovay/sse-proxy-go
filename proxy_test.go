package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func upstreamServer(t *testing.T, frames int) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/events" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		for i := 0; i < frames; i++ {
			fmt.Fprintf(w, "id: %d\ndata: tick %d\n\n", i, i)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func waitForStreams(t *testing.T, rec *Recorder, want int) []StreamStats {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if stats := rec.Snapshot(); len(stats) >= want {
			return stats
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d finished streams", want)
	return nil
}

func TestProxyCountsEvents(t *testing.T) {
	origin := upstreamServer(t, 3)
	rec := NewRecorder(10)
	proxy, err := NewProxy(origin.URL, rec)
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}
	front := httptest.NewServer(proxy)
	defer front.Close()

	resp, err := http.Get(front.URL + "/events")
	if err != nil {
		t.Fatalf("get stream: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read stream: %v", err)
	}
	if got := strings.Count(string(body), "data:"); got != 3 {
		t.Fatalf("forwarded %d events, want 3", got)
	}

	stats := waitForStreams(t, rec, 1)
	if stats[0].Path != "/events" {
		t.Fatalf("path = %q, want /events", stats[0].Path)
	}
	if stats[0].Events != 3 {
		t.Fatalf("recorded %d events, want 3", stats[0].Events)
	}
	if stats[0].Lines != 6 {
		t.Fatalf("recorded %d lines, want 6", stats[0].Lines)
	}
}

func TestProxyRejectsNonGet(t *testing.T) {
	rec := NewRecorder(5)
	proxy, err := NewProxy("http://127.0.0.1:1", rec)
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}
	rr := httptest.NewRecorder()
	proxy.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/events", nil))
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rr.Code)
	}
	if rec.Active() != 0 {
		t.Fatalf("active = %d, want 0", rec.Active())
	}
}

func TestProxyUpstreamDown(t *testing.T) {
	rec := NewRecorder(5)
	proxy, err := NewProxy("http://127.0.0.1:1", rec)
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}
	rr := httptest.NewRecorder()
	proxy.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/events", nil))
	if rr.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rr.Code)
	}
	stats := waitForStreams(t, rec, 1)
	if !stats[0].Failed {
		t.Fatalf("stream not marked failed: %+v", stats[0])
	}
}

func TestRecorderHistoryLimit(t *testing.T) {
	rec := NewRecorder(2)
	for i := 0; i < 3; i++ {
		id := rec.Open("/events")
		rec.Event(id, 2)
		rec.Close(id, time.Duration(i+1)*time.Second)
	}
	stats := rec.Snapshot()
	if len(stats) != 2 {
		t.Fatalf("history length = %d, want 2", len(stats))
	}
	if stats[1].DurationMS != 3000 {
		t.Fatalf("newest duration = %d, want 3000", stats[1].DurationMS)
	}
}
