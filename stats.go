package main

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// StreamStats is a point-in-time snapshot of one proxied stream.
type StreamStats struct {
	Path       string `json:"path"`
	Events     int    `json:"events"`
	Lines      int    `json:"lines"`
	Failed     bool   `json:"failed"`
	DurationMS int64  `json:"duration_ms"`
}

// Recorder tracks live streams and keeps a bounded history of finished ones.
type Recorder struct {
	mu      sync.Mutex
	nextID  int64
	active  map[int64]*streamState
	history []StreamStats
	limit   int
}

type streamState struct {
	path   string
	events int
	lines  int
	failed bool
}

// NewRecorder returns a Recorder that retains the most recent limit finished
// streams. A limit of zero keeps every finished stream for the process life.
func NewRecorder(limit int) *Recorder {
	if limit < 0 {
		limit = 0
	}
	return &Recorder{
		active: make(map[int64]*streamState),
		limit:  limit,
	}
}

// Open registers a new stream and returns its identifier.
func (r *Recorder) Open(path string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	r.active[r.nextID] = &streamState{path: path}
	return r.nextID
}

// Event records a forwarded event made of the given number of field lines.
func (r *Recorder) Event(id int64, lines int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s, ok := r.active[id]; ok {
		s.events++
		s.lines += lines
	}
}

// Fail marks a stream as ended by an upstream or transport error.
func (r *Recorder) Fail(id int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s, ok := r.active[id]; ok {
		s.failed = true
	}
}

// Close moves a stream out of the active set and into history.
func (r *Recorder) Close(id int64, d time.Duration) StreamStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.active[id]
	if !ok {
		return StreamStats{}
	}
	delete(r.active, id)
	stat := StreamStats{
		Path:       s.path,
		Events:     s.events,
		Lines:      s.lines,
		Failed:     s.failed,
		DurationMS: d.Milliseconds(),
	}
	r.history = append(r.history, stat)
	if r.limit > 0 && len(r.history) > r.limit {
		r.history = r.history[len(r.history)-r.limit:]
	}
	return stat
}

// Active returns the number of streams currently being relayed.
func (r *Recorder) Active() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.active)
}

// Snapshot copies the finished stream history.
func (r *Recorder) Snapshot() []StreamStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]StreamStats, len(r.history))
	copy(out, r.history)
	return out
}

// ServeHTTP exposes the recorder state as JSON for local inspection.
func (r *Recorder) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(struct {
		Active  int           `json:"active"`
		Streams []StreamStats `json:"streams"`
	}{Active: r.Active(), Streams: r.Snapshot()})
}
