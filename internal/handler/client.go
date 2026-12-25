// Copyright (c) 2026 Ilya Sergeev. Licensed under the MIT License.

package handler

import (
	"context"
	"encoding/json"
	"errors"
	"os"

	"github.com/rs/zerolog/log"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"cas-relay/internal/auth"
	"cas-relay/internal/relayv1"
	"cas-relay/internal/stream"
)

// maxInlineBytes caps the encrypted payload/result body size. Sized for the
// 16 MB plaintext inline budget (see doc/values_api_plan.md in the main repo):
// 16 MB × 4/3 base64 ≈ 21.4 MB plus JSON framing.
const maxInlineBytes = 22 << 20

// TaskStream implements the server-side streaming RPC for client subscriptions.
//
// The client subscribes to a single task's output stream. It receives all
// messages published since the task started (backfill) plus live messages.
// The stream closes after the worker sends stream_ended + grace period.
func (s *RelayServer) TaskStream(req *relayv1.TaskStreamRequest, grpcStream relayv1.Relay_TaskStreamServer) error {
	claims, err := auth.VerifyClientMetadata(grpcStream.Context(), s.cfg.TokenSecret)
	if err != nil {
		return status.Errorf(codes.Unauthenticated, "client auth failed: %v", err)
	}
	if claims.TaskID != req.TaskId {
		return status.Errorf(codes.PermissionDenied,
			"token task_id %q does not match request task_id %q", claims.TaskID, req.TaskId)
	}

	logger := log.With().
		Str("task_id", req.TaskId).
		Str("user_id", claims.UserID).
		Logger()
	logger.Info().Msg("client_connected")
	defer logger.Info().Msg("client_disconnected")

	taskStream := s.hub.GetOrCreate(req.TaskId)
	ch := taskStream.Subscribe(grpcStream.Context())

	for msg := range ch {
		proto := &relayv1.TaskMessage{
			TaskId: msg.TaskID,
			Type:   string(msg.Type),
			Ts:     msg.TS,
			Seq:    msg.Seq,
			Data:   []byte(msg.Data),
		}
		if err := grpcStream.Send(proto); err != nil {
			return err
		}
	}
	return nil
}

// UploadPayload implements the unary RPC for encrypted payload upload.
//
// The client calls this after receiving the worker's key_exchange event and
// deriving the shared secret. The payload is forwarded to the worker's
// WorkerStream connection as a TypePayload command.
func (s *RelayServer) UploadPayload(ctx context.Context, req *relayv1.UploadPayloadRequest) (*relayv1.UploadPayloadResponse, error) {
	claims, err := auth.VerifyClientMetadata(ctx, s.cfg.TokenSecret)
	if err != nil {
		return nil, status.Errorf(codes.Unauthenticated, "client auth failed: %v", err)
	}
	if claims.TaskID != req.TaskId {
		return nil, status.Errorf(codes.PermissionDenied,
			"token task_id %q does not match request task_id %q", claims.TaskID, req.TaskId)
	}

	if len(req.Data) > maxInlineBytes {
		return nil, status.Errorf(codes.InvalidArgument, "payload too large (max %d MB)", maxInlineBytes>>20)
	}

	// Validate that the data is JSON with a non-empty "enc" field.
	var parsed struct {
		Enc string `json:"enc"`
	}
	if err := json.Unmarshal(req.Data, &parsed); err != nil || parsed.Enc == "" {
		return nil, status.Errorf(codes.InvalidArgument,
			`invalid payload data: expected {"enc":"<base64url>"}`)
	}

	// A client that opens the stream again after its end finds the key_exchange
	// in the backfill and uploads once more; nobody will take that payload.
	if ts, ok := s.hub.Get(req.TaskId); ok && ts.Ended() {
		return &relayv1.UploadPayloadResponse{}, nil
	}
	s.payloadHub.DeliverPayload(req.TaskId, req.Data)

	log.Info().
		Str("task_id", req.TaskId).
		Str("user_id", claims.UserID).
		Int("bytes", len(req.Data)).
		Msg("payload_delivered")

	return &relayv1.UploadPayloadResponse{}, nil
}

// FetchResult implements the unary RPC that hands the stored encrypted task
// result to the client. The mailbox keeps it two more minutes for a repeated fetch.
func (s *RelayServer) FetchResult(ctx context.Context, req *relayv1.FetchResultRequest) (*relayv1.FetchResultResponse, error) {
	claims, err := auth.VerifyClientMetadata(ctx, s.cfg.TokenSecret)
	if err != nil {
		return nil, status.Errorf(codes.Unauthenticated, "client auth failed: %v", err)
	}
	if claims.TaskID != req.TaskId {
		return nil, status.Errorf(codes.PermissionDenied,
			"token task_id %q does not match request task_id %q", claims.TaskID, req.TaskId)
	}

	data, err := s.mailbox.Fetch(req.TaskId)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, status.Errorf(codes.NotFound, "no result stored for task %s", req.TaskId)
		}
		return nil, status.Errorf(codes.Internal, "result fetch failed: %v", err)
	}

	log.Info().
		Str("task_id", req.TaskId).
		Str("user_id", claims.UserID).
		Int("bytes", len(data)).
		Msg("result_fetched")

	return &relayv1.FetchResultResponse{Data: data}, nil
}

// CancelTask implements the unary RPC for client-requested task cancellation.
//
// The relay forwards a TypeCancel command to the worker executing the task.
// Returns NotFound if the worker is not currently registered (task not running).
func (s *RelayServer) CancelTask(ctx context.Context, req *relayv1.CancelTaskRequest) (*relayv1.CancelTaskResponse, error) {
	claims, err := auth.VerifyClientMetadata(ctx, s.cfg.TokenSecret)
	if err != nil {
		return nil, status.Errorf(codes.Unauthenticated, "client auth failed: %v", err)
	}
	if claims.TaskID != req.TaskId {
		return nil, status.Errorf(codes.PermissionDenied,
			"token task_id %q does not match request task_id %q", claims.TaskID, req.TaskId)
	}

	if err := s.payloadHub.DeliverCancel(req.TaskId); err != nil {
		if errors.Is(err, stream.ErrWorkerBusy) {
			return nil, status.Errorf(codes.Unavailable, "cancel not sent: %v", err)
		}
		return nil, status.Errorf(codes.NotFound, "task not running: %v", err)
	}

	log.Info().
		Str("task_id", req.TaskId).
		Str("user_id", claims.UserID).
		Msg("cancel_delivered")

	return &relayv1.CancelTaskResponse{}, nil
}

