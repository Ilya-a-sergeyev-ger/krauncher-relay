// Copyright (c) 2026 Ilya Sergeev. Licensed under the MIT License.

package handler

import (
	"context"
	"encoding/json"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"cas-relay/internal/auth"
	"cas-relay/internal/relayv1"
	"cas-relay/internal/stream"
)

// streamEndedGrace is the delay between receiving a stream_ended event and
// closing the TaskStream in the Hub. The grace period lets late-joining
// clients subscribe and receive the final backfill before the stream disappears.
const streamEndedGrace = 30 * time.Second

// workerOutChanSize is the buffer for relay→worker commands (e.g. TypePayload).
const workerOutChanSize = 4

// WorkerStream implements the bidirectional streaming RPC.
//
// One long-lived stream per worker connection. The worker sends task output
// (stdout/stderr/metric/event/status); the relay sends back TypePayload
// commands when the client uploads an encrypted payload.
func (s *RelayServer) WorkerStream(grpcStream relayv1.Relay_WorkerStreamServer) error {
	claims, err := auth.VerifyWorkerMetadata(grpcStream.Context(), s.cfg.WorkerSecret)
	if err != nil {
		return status.Errorf(codes.Unauthenticated, "worker auth failed: %v", err)
	}

	logger := log.With().Str("worker_id", claims.WorkerID).Logger()
	logger.Info().Msg("worker_connected")
	defer logger.Info().Msg("worker_disconnected")

	// outCh carries relay→worker commands (TypePayload).
	// PayloadHub writes to this channel; the write loop drains it.
	outCh := make(chan stream.Message, workerOutChanSize)

	ctx, cancel := context.WithCancel(grpcStream.Context())
	defer cancel()

	// Read goroutine: receive from worker, publish to hub.
	readErrCh := make(chan error, 1)
	go func() {
		err := workerReadLoop(s.ctx, grpcStream, s.hub, s.payloadHub, outCh, logger)
		// Only this goroutine registers outCh, so nothing registers it again.
		s.payloadHub.UnregisterWorker(outCh)
		readErrCh <- err
	}()

	// Write loop (main goroutine): forward commands to worker.
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-readErrCh:
			return err
		case msg, ok := <-outCh:
			if !ok {
				return nil
			}
			cmd := &relayv1.WorkerCommand{
				TaskId: msg.TaskID,
				Type:   string(msg.Type),
				Ts:     msg.TS,
				Data:   []byte(msg.Data),
			}
			if err := grpcStream.Send(cmd); err != nil {
				logger.Warn().Err(err).Str("task_id", msg.TaskID).Msg("worker_send_error")
				return err
			}
			logger.Info().
				Str("task_id", msg.TaskID).
				Str("type", string(msg.Type)).
				Msg("command_sent_to_worker")
		}
	}
}

// UploadResult implements the unary RPC that stores the worker's encrypted
// task result in the disk mailbox until the client fetches it. Data is not
// realtime (unlike the log stream), so store-and-forward with guaranteed
// delivery is the right transport.
func (s *RelayServer) UploadResult(ctx context.Context, req *relayv1.UploadResultRequest) (*relayv1.UploadResultResponse, error) {
	claims, err := auth.VerifyWorkerMetadata(ctx, s.cfg.WorkerSecret)
	if err != nil {
		return nil, status.Errorf(codes.Unauthenticated, "worker auth failed: %v", err)
	}

	if len(req.Data) > maxInlineBytes {
		return nil, status.Errorf(codes.InvalidArgument, "result too large (max %d MB)", maxInlineBytes>>20)
	}

	// Same envelope contract as UploadPayload: JSON with a non-empty "enc".
	var parsed struct {
		Enc string `json:"enc"`
	}
	if err := json.Unmarshal(req.Data, &parsed); err != nil || parsed.Enc == "" {
		return nil, status.Errorf(codes.InvalidArgument,
			`invalid result data: expected {"enc":"<base64url>"}`)
	}

	if err := s.mailbox.Put(req.TaskId, req.Data); err != nil {
		return nil, status.Errorf(codes.ResourceExhausted, "result store failed: %v", err)
	}

	log.Info().
		Str("task_id", req.TaskId).
		Str("worker_id", claims.WorkerID).
		Int("bytes", len(req.Data)).
		Msg("result_stored")

	return &relayv1.UploadResultResponse{}, nil
}

// workerReadLoop receives WorkerMessage protos from the stream, converts them
// to internal stream.Message and publishes to the Hub.
// srvCtx is the server-lifetime context, propagated to scheduleClose so its
// grace-period goroutines exit on shutdown instead of leaking.
func workerReadLoop(
	srvCtx context.Context,
	grpcStream relayv1.Relay_WorkerStreamServer,
	hub *stream.Hub,
	payloadHub *stream.PayloadHub,
	outCh chan<- stream.Message,
	logger zerolog.Logger,
) error {
	for {
		proto, err := grpcStream.Recv()
		if err != nil {
			return err
		}
		// Ping/pong: worker sends a ping (task_id="") to verify bidi
		// stream is ready.  Handle before the empty-task_id guard.
		if stream.MessageType(proto.Type) == stream.TypePing {
			pong := stream.Message{
				TaskID: proto.TaskId,
				Type:   stream.TypePong,
				TS:     proto.Ts,
			}
			select {
			case outCh <- pong:
			default:
			}
			logger.Debug().Msg("ping_pong")
			continue
		}

		if proto.TaskId == "" {
			logger.Warn().Msg("ignoring worker message with empty task_id")
			continue
		}

		msg := stream.Message{
			TaskID: proto.TaskId,
			Type:   stream.MessageType(proto.Type),
			TS:     proto.Ts,
			Data:   json.RawMessage(proto.Data),
		}

		event := parseEvent(msg)
		ts := hub.GetOrCreate(msg.TaskID)
		if event.Name == stream.EventKeyExchange {
			ts.BeginAttempt(event.Pub)
		}
		ts.Publish(msg)
		hub.Touch(msg.TaskID)

		switch event.Name {
		case stream.EventKeyExchange:
			payloadHub.RegisterWorker(msg.TaskID, event.Pub, outCh)
			logger.Info().Str("task_id", msg.TaskID).Msg("worker_registered_for_payload")
		case stream.EventStreamEnded:
			ts.End()
			payloadHub.Cleanup(msg.TaskID, outCh)
			scheduleClose(srvCtx, hub, ts, logger)
		default:
			payloadHub.WorkerActive(msg.TaskID, outCh)
		}
	}
}

// scheduleClose closes the TaskStream after the grace period.
// A task given to a worker anew within the grace period keeps its stream.
// The grace timer is bound to srvCtx: on server shutdown the goroutine
// closes the stream early instead of outliving the server.
func scheduleClose(srvCtx context.Context, hub *stream.Hub, ts *stream.TaskStream, logger zerolog.Logger) {
	taskID, attempt := ts.TaskID(), ts.Attempt()
	logger.Info().
		Str("task_id", taskID).
		Dur("grace_sec", streamEndedGrace).
		Msg("stream_ended_received")

	go func() {
		timer := time.NewTimer(streamEndedGrace)
		defer timer.Stop()
		select {
		case <-timer.C:
			if hub.CloseAttempt(taskID, ts, attempt) {
				logger.Info().Str("task_id", taskID).Msg("stream_closed_after_grace")
			}
		case <-srvCtx.Done():
			hub.Close(taskID)
			logger.Info().Str("task_id", taskID).Msg("stream_closed_on_shutdown")
		}
	}()
}

// parseEvent returns the plaintext event in msg; its Name is empty for other
// message types and for encrypted events.
func parseEvent(msg stream.Message) stream.EventData {
	var evt stream.EventData
	if msg.Type != stream.TypeEvent || json.Unmarshal(msg.Data, &evt) != nil {
		return stream.EventData{}
	}
	return evt
}
