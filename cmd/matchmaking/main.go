// Matchmaking: the neutral session core. Rooms, lobbies, members, attributes, search and
// peer-to-peer signaling for every network's adapter (np-matching2 first; Demonware, Blaze and
// NEX later). Ports: 20250 HTTP, 20251 gRPC, 20252 metrics (block 20250).
package main

import (
	"context"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/openpak/matchmaking/internal/api"
	"github.com/openpak/matchmaking/internal/grpcapi"
	"github.com/openpak/matchmaking/internal/grpclog"
	"github.com/openpak/matchmaking/internal/httplog"
	"github.com/openpak/matchmaking/internal/hub"
	"github.com/openpak/matchmaking/internal/service"
	"github.com/openpak/matchmaking/internal/store"
	pb "github.com/openpak/matchmaking/proto/openpak/matchmaking/v1"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	st, err := store.Open(ctx, env("MATCHMAKING_DATABASE_URL", "postgres://postgres:test@127.0.0.1:54330/matchmaking?sslmode=disable"))
	if err != nil {
		log.Fatalf("matchmaking: database: %v", err)
	}
	defer closeStore(st.Close)
	svc := &service.Service{Store: st, Hub: hub.New()}
	key := os.Getenv("MATCHMAKING_INTERNAL_KEY")

	// Members whose adapter stopped heartbeating are removed (owners migrate, empty rooms end).
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			if n, err := svc.Reap(ctx); err != nil {
				slog.Error("reap", "err", err)
			} else if n > 0 {
				slog.Info("reap", "members", n)
			}
		}
	}()

	mux := http.NewServeMux()
	(&api.Server{Svc: svc, Key: key, EraseKey: os.Getenv("ACCOUNT_ERASE_KEY")}).Register(mux)
	httpAddr := env("MATCHMAKING_HTTP_ADDR", "127.0.0.1:20250")
	srv := &http.Server{Addr: httpAddr, Handler: httplog.Middleware(mux), ReadHeaderTimeout: 5 * time.Second}
	grpcAddr := env("MATCHMAKING_GRPC_ADDR", "127.0.0.1:20251")
	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("matchmaking: grpc listen: %v", err)
	}
	gs := grpc.NewServer(grpc.ChainUnaryInterceptor(grpclog.Unary))
	pb.RegisterMatchmakingServer(gs, grpcapi.New(svc, key))
	metricsAddr := env("MATCHMAKING_METRICS_ADDR", "127.0.0.1:20252")
	m := http.NewServeMux()
	m.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	metrics := &http.Server{Addr: metricsAddr, Handler: m, ReadHeaderTimeout: 5 * time.Second}
	log.Printf("listening: http=%s grpc=%s metrics=%s", httpAddr, grpcAddr, metricsAddr)
	errs := make(chan error, 3)
	go func() { errs <- srv.ListenAndServe() }()
	go func() { errs <- gs.Serve(lis) }()
	go func() { errs <- metrics.ListenAndServe() }()
	select {
	case err := <-errs:
		log.Fatalf("listener stopped: %v", err)
	case <-ctx.Done():
	}
	stop()
	drain(6*time.Second, gs, srv, metrics)
}
