// Copyright (c) 2026 Ilya Sergeev. Licensed under the MIT License.

package handler_test

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"cas-relay/internal/relayv1"
)

const resultBlob = `{"enc":"dGVzdA"}`

func TestResultRoundtrip(t *testing.T) {
	e := newTestEnv(t)
	taskID := "task-res-1"

	_, err := e.client.UploadResult(e.workerCtx("w1"), &relayv1.UploadResultRequest{
		TaskId: taskID,
		Data:   []byte(resultBlob),
	})
	if err != nil {
		t.Fatalf("UploadResult: %v", err)
	}

	resp, err := e.client.FetchResult(e.clientCtx(taskID), &relayv1.FetchResultRequest{TaskId: taskID})
	if err != nil {
		t.Fatalf("FetchResult: %v", err)
	}
	if string(resp.Data) != resultBlob {
		t.Fatalf("got %q, want %q", resp.Data, resultBlob)
	}

	// Delete-on-fetch: the second fetch must be NotFound.
	_, err = e.client.FetchResult(e.clientCtx(taskID), &relayv1.FetchResultRequest{TaskId: taskID})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("second fetch: want NotFound, got %v", err)
	}
}

func TestUploadResultRequiresWorkerAuth(t *testing.T) {
	e := newTestEnv(t)
	_, err := e.client.UploadResult(context.Background(), &relayv1.UploadResultRequest{
		TaskId: "t", Data: []byte(resultBlob),
	})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("want Unauthenticated, got %v", err)
	}
}

func TestUploadResultRejectsBadEnvelope(t *testing.T) {
	e := newTestEnv(t)
	_, err := e.client.UploadResult(e.workerCtx("w1"), &relayv1.UploadResultRequest{
		TaskId: "t", Data: []byte(`{"nope":1}`),
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("want InvalidArgument, got %v", err)
	}
}

func TestFetchResultRequiresMatchingTaskToken(t *testing.T) {
	e := newTestEnv(t)
	taskID := "task-res-2"
	_, err := e.client.UploadResult(e.workerCtx("w1"), &relayv1.UploadResultRequest{
		TaskId: taskID, Data: []byte(resultBlob),
	})
	if err != nil {
		t.Fatalf("UploadResult: %v", err)
	}

	// Token minted for a different task must not fetch this result.
	_, err = e.client.FetchResult(e.clientCtx("other-task"), &relayv1.FetchResultRequest{TaskId: taskID})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("want PermissionDenied, got %v", err)
	}

	// No token at all.
	_, err = e.client.FetchResult(context.Background(), &relayv1.FetchResultRequest{TaskId: taskID})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("want Unauthenticated, got %v", err)
	}
}

func TestFetchResultMissing(t *testing.T) {
	e := newTestEnv(t)
	_, err := e.client.FetchResult(e.clientCtx("ghost"), &relayv1.FetchResultRequest{TaskId: "ghost"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("want NotFound, got %v", err)
	}
}
