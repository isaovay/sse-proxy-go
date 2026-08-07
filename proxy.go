package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Proxy forwards upstream server-sent event streams to local clients and
// records counters for every stream it relays.
type Proxy struct {
	upstream *url.URL
	client   *http.Client
	recorder *Recorder
	now      func() time.Time
}

// NewProxy builds a Proxy pointed at the given upstream origin.
func NewProxy(upstream string, rec *Recorder) (*Proxy, error) {
	u, err := url.Parse(upstream)
	if err != nil {
		return nil, fmt.Errorf("parse upstream: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("unsupported upstream scheme %q", u.Scheme)
	}
	transport := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
		ResponseHeaderTimeout: 10 * time.Second,
		DisableCompression:    true,
	}
	return &Proxy{
		upstream: u,
		client:   &http.Client{Transport: transport},
		recorder: rec,
		now:      time.Now,
	}, nil
}

// ServeHTTP relays one event stream and counts what passes through it.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	start := p.now()
	id := p.recorder.Open(r.URL.Path)
	defer func() { p.recorder.Close(id, p.now().Sub(start)) }()

	target := *p.upstream
	target.Path = strings.TrimRight(p.upstream.Path, "/") + r.URL.Path
	target.RawQuery = r.URL.RawQuery

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		http.Error(w, "bad upstream request", http.StatusBadGateway)
		return
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")

	resp, err := p.client.Do(req)
	if err != nil {
		p.recorder.Fail(id)
		http.Error(w, "upstream unavailable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		p.recorder.Fail(id)
		http.Error(w, "upstream returned "+resp.Status, http.StatusBadGateway)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 32*1024), 1024*1024)

	var frame []string
	for scanner.Scan() {
		line := scanner.Text()
		if line != "" {
			frame = append(frame, line)
			continue
		}
		if len(frame) == 0 {
			continue
		}
		p.recorder.Event(id, len(frame))
		if _, err := io.WriteString(w, strings.Join(frame, "\n")+"\n\n"); err != nil {
			return
		}
		flusher.Flush()
		frame = frame[:0]
	}
	if err := scanner.Err(); err != nil && !errors.Is(err, context.Canceled) {
		p.recorder.Fail(id)
	}
}
