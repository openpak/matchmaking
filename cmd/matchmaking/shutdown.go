package main

import (
	"context"
	"log"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc"
)

// Drain all listeners concurrently. Leave time for cleanup before the container
// runtime's ten-second kill deadline, even when a client keeps a stream open.
func drain(timeout time.Duration, gs *grpc.Server, servers ...*http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	done := make(chan struct{})
	go func() { gs.GracefulStop(); close(done) }()
	var wg sync.WaitGroup
	for _, srv := range servers {
		if srv == nil {
			continue
		}
		wg.Go(func() {
			if err := srv.Shutdown(ctx); err != nil {
				log.Printf("HTTP drain on %s: %v, closing connections", srv.Addr, err)
				_ = srv.Close()
			}
		})
	}
	select {
	case <-done:
	case <-ctx.Done():
		log.Print("gRPC drain deadline reached, closing remaining streams")
		// Stop can itself wait for a half-open transport handshake.
		forced := make(chan struct{})
		go func() { gs.Stop(); close(forced) }()
		select {
		case <-forced:
		case <-time.After(500 * time.Millisecond):
			log.Print("gRPC transport still closing, continuing shutdown")
		}
	}
	wg.Wait()
}

// closeStore bounds the wait for checked-out connections after listener drain.
func closeStore(closeDB func()) {
	done := make(chan struct{})
	go func() { closeDB(); close(done) }()
	select {
	case <-done:
	case <-time.After(1500 * time.Millisecond):
		log.Print("database cleanup deadline reached with connections still in use")
	}
}
