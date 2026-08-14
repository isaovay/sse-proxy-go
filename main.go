package main

import (
	"flag"
	"log"
	"net/http"
	"time"
)

func main() {
	listen := flag.String("listen", ":8080", "address to listen on")
	upstream := flag.String("upstream", "http://localhost:9000", "origin serving the event stream")
	history := flag.Int("history", 200, "finished streams kept in /stats")
	flag.Parse()

	rec := NewRecorder(*history)
	proxy, err := NewProxy(*upstream, rec)
	if err != nil {
		log.Fatalf("sseproxy: %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle("/stats", rec)
	mux.Handle("/", proxy)

	srv := &http.Server{
		Addr:              *listen,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Printf("sseproxy listening on %s -> %s", *listen, *upstream)
	if err := srv.ListenAndServe(); err != nil {
		log.Fatalf("sseproxy: %v", err)
	}
}
