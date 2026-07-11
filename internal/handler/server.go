// Copyright (c) 2026 Ilya Sergeev. Licensed under the MIT License.

// Package handler implements the Relay gRPC service.
package handler

import (
	"context"

	"cas-relay/internal/config"
	"cas-relay/internal/mailbox"
	"cas-relay/internal/relayv1"
	"cas-relay/internal/stream"
)

// RelayServer implements relayv1.RelayServer.
// Methods are split across worker.go (WorkerStream, UploadResult) and
// client.go (TaskStream, UploadPayload, FetchResult).
type RelayServer struct {
	relayv1.UnimplementedRelayServer
	ctx        context.Context
	hub        *stream.Hub
	payloadHub *stream.PayloadHub
	mailbox    *mailbox.Mailbox
	cfg        *config.Config
}

// NewRelayServer constructs a RelayServer.
// ctx is the server-lifetime context; cancelled on shutdown so background
// goroutines (e.g. scheduleClose grace timers) can exit instead of leaking.
func NewRelayServer(ctx context.Context, hub *stream.Hub, payloadHub *stream.PayloadHub, mbox *mailbox.Mailbox, cfg *config.Config) *RelayServer {
	return &RelayServer{ctx: ctx, hub: hub, payloadHub: payloadHub, mailbox: mbox, cfg: cfg}
}
