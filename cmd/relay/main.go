// Copyright (c) 2026 Ilya Sergeev. Licensed under the MIT License.

package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"

	"cas-relay/internal/config"
	"cas-relay/internal/handler"
	"cas-relay/internal/mailbox"
	"cas-relay/internal/relayv1"
	"cas-relay/internal/stream"
)

// shutdownGrace is how long requests in progress may take to finish on shutdown.
const shutdownGrace = 5 * time.Second

// version is the commit the binary is built from, reported by /healthz:
// go build -ldflags "-X main.version=$(git describe --always --dirty)" -o relay ./cmd/relay
var version = "dev"

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}

	setupLogging(cfg)

	hub := stream.NewHub(cfg.RingBufferSize)
	payloadHub := stream.NewPayloadHub()
	mbox, err := mailbox.New(cfg.ResultDir, cfg.ResultRetention)
	if err != nil {
		fmt.Fprintf(os.Stderr, "mailbox error: %v\n", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	grpcOpts := []grpc.ServerOption{
		// 24 MB — accommodates the 16 MB plaintext inline budget after
		// base64 + JSON framing (see doc/values_api_plan.md, main repo).
		grpc.MaxRecvMsgSize(24 << 20),
		// Allow worker-side HTTP/2 keepalive pings every 10s (workers ping
		// every 20s; default server MinTime is 5min, which would terminate
		// keepalive-enabled clients with ENHANCE_YOUR_CALM).
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
		// Server-initiated keepalive: probe idle clients so the server side
		// also detects half-open connections (e.g. when the worker host went
		// away without sending RST).
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    30 * time.Second,
			Timeout: 10 * time.Second,
		}),
	}
	if cfg.TLSCert != "" && cfg.TLSKey != "" {
		creds, err := credentials.NewServerTLSFromFile(cfg.TLSCert, cfg.TLSKey)
		if err != nil {
			log.Fatal().Err(err).
				Str("cert", cfg.TLSCert).
				Str("key", cfg.TLSKey).
				Msg("relay_tls_load_failed")
		}
		grpcOpts = append(grpcOpts, grpc.Creds(creds))
		log.Info().Str("cert", cfg.TLSCert).Msg("relay_tls_enabled")
	} else {
		log.Warn().Msg("relay_tls_disabled_plaintext")
	}
	grpcSrv := grpc.NewServer(grpcOpts...)
	relayv1.RegisterRelayServer(grpcSrv, handler.NewRelayServer(ctx, hub, payloadHub, mbox, cfg))

	// Standard gRPC health check service (used by Kubernetes gRPC probes).
	healthSrv := health.NewServer()
	grpc_health_v1.RegisterHealthServer(grpcSrv, healthSrv)
	healthSrv.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)

	go runGC(ctx, hub, payloadHub, cfg)
	go mbox.RunJanitor(ctx.Done(), min(cfg.GCInterval, mailbox.SweepInterval))
	go serveHealthHTTP(cfg.HealthPort, hub, payloadHub, mbox, cfg)

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.Port))
	if err != nil {
		log.Fatal().Err(err).Int("port", cfg.Port).Msg("failed_to_listen")
	}

	go func() {
		log.Info().
			Int("grpc_port", cfg.Port).
			Int("health_port", cfg.HealthPort).
			Str("relay_id", cfg.RelayID).
			Int("ring_buffer_size", cfg.RingBufferSize).
			Dur("gc_interval", cfg.GCInterval).
			Dur("stream_ttl", cfg.StreamTTL).
			Msg("relay_starting")

		if err := grpcSrv.Serve(lis); err != nil {
			log.Fatal().Err(err).Msg("grpc_server_error")
		}
	}()

	<-ctx.Done()
	stop()
	log.Info().Msg("shutdown_initiated")
	healthSrv.Shutdown()
	// Worker streams are open for a worker's whole life, so GracefulStop alone
	// would never return; meanwhile new connections are refused.
	force := time.AfterFunc(shutdownGrace, grpcSrv.Stop)
	grpcSrv.GracefulStop()
	force.Stop()
	log.Info().Msg("shutdown_complete")
}

// setupLogging configures the global zerolog logger from cfg.
func setupLogging(cfg *config.Config) {
	level, err := zerolog.ParseLevel(cfg.LogLevel)
	if err != nil {
		level = zerolog.InfoLevel
	}
	zerolog.SetGlobalLevel(level)

	var fileOut *os.File
	if cfg.LogFile != "" {
		f, err := os.OpenFile(cfg.LogFile, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			fmt.Fprintf(os.Stderr, "log file open failed, stdout only: %v\n", err)
		} else {
			fileOut = f
		}
	}

	var logger zerolog.Logger
	if cfg.LogJSON {
		out := io.Writer(os.Stdout)
		if fileOut != nil {
			out = zerolog.MultiLevelWriter(os.Stdout, fileOut)
		}
		logger = zerolog.New(out).With().Timestamp().Logger()
	} else {
		out := io.Writer(zerolog.ConsoleWriter{Out: os.Stdout})
		if fileOut != nil {
			out = zerolog.MultiLevelWriter(
				zerolog.ConsoleWriter{Out: os.Stdout},
				zerolog.ConsoleWriter{Out: fileOut, NoColor: true},
			)
		}
		logger = zerolog.New(out).With().Timestamp().Logger()
	}
	if cfg.RelayID != "" {
		logger = logger.With().Str("relay_id", cfg.RelayID).Logger()
	}
	log.Logger = logger
}

// runGC periodically removes stale TaskStreams and payloads nobody took.
func runGC(ctx context.Context, hub *stream.Hub, payloadHub *stream.PayloadHub, cfg *config.Config) {
	ticker := time.NewTicker(cfg.GCInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if n := hub.GC(cfg.StreamTTL); n > 0 {
				log.Info().Int("removed", n).Msg("gc_completed")
			}
			if n := payloadHub.Sweep(cfg.StreamTTL); n > 0 {
				log.Info().Int("removed", n).Msg("payloads_swept")
			}
		case <-ctx.Done():
			return
		}
	}
}

// serveHealthHTTP runs a lightweight HTTP server for /healthz on the health port.
// This complements the gRPC health service and supports HTTP-based probes.
func serveHealthHTTP(port int, hub *stream.Hub, payloadHub *stream.PayloadHub, mbox *mailbox.Mailbox, cfg *config.Config) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		state := "ok"
		if err := mbox.Probe(); err != nil {
			log.Error().Err(err).Msg("mailbox_not_writable")
			state = "mailbox_not_writable"
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		payloads, workerTasks := payloadHub.Stats()
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		fmt.Fprintf(w, `{"status":%q,"version":%q,"relay_id":%q,"active_streams":%d,"payloads":%d,"worker_tasks":%d,"goroutines":%d,"heap_mb":%d}`,
			state, version, cfg.RelayID, hub.Size(), payloads, workerTasks, runtime.NumGoroutine(), mem.HeapAlloc>>20)
	})
	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", port),
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Warn().Err(err).Int("port", port).Msg("health_http_server_error")
	}
}
