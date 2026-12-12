package common

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	appcommon "ragflow/internal/common"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type diagnosticChat func(context.Context, ChatRequest) (*ChatResponse, error)

func (f diagnosticChat) Chat(ctx context.Context, req ChatRequest) (*ChatResponse, error) {
	return f(ctx, req)
}

func TestCompilerJSONDiagnostics(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	previous := appcommon.Logger
	appcommon.Logger = zap.New(core)
	t.Cleanup(func() { appcommon.Logger = previous })
	ctx := WithRetryDelay(t.Context(), time.Millisecond)
	for _, tc := range []struct {
		name, outcome, category string
		wantAttempts            int
		chat                    diagnosticChat
	}{
		{"malformed", "failure", "malformed_json", 3, func(context.Context, ChatRequest) (*ChatResponse, error) {
			return &ChatResponse{Content: "private-response"}, nil
		}},
		{"cancelled", "cancelled", "cancellation", 1, func(ctx context.Context, _ ChatRequest) (*ChatResponse, error) {
			return nil, fmt.Errorf("private-url: %w", ctx.Err())
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs.TakeAll()
			parent, cancel := context.WithCancel(ctx)
			defer cancel()
			if tc.name == "cancelled" {
				cancel()
			}
			_, err := GenJSON(parent, tc.chat, ChatRequest{UserPrompt: "private-prompt", APIKey: "private-key"}, 2)
			if err == nil || (tc.name == "cancelled" && !errors.Is(err, context.Canceled)) {
				t.Fatalf("unexpected return: %v", err)
			}
			attempts := logs.FilterMessage("knowledge_compiler: JSON attempt finished").All()
			final := logs.FilterMessage("knowledge_compiler: chat finished").All()
			if len(attempts) != tc.wantAttempts || len(final) != 1 || final[0].ContextMap()["outcome"] != tc.outcome {
				t.Fatalf("attempts=%d final=%v", len(attempts), final)
			}
			for i, entry := range attempts {
				fields := entry.ContextMap()
				if fields["attempt"] != int64(i+1) || fields["category"] != tc.category ||
					fields["retry_planned"] != (i < tc.wantAttempts-1) || fields["chat_id"] != final[0].ContextMap()["chat_id"] {
					t.Fatalf("unexpected retry diagnostic: %v", fields)
				}
			}
			for _, entry := range logs.All() {
				if strings.Contains(fmt.Sprint(entry.Message, entry.ContextMap()), "private-") {
					t.Fatalf("private value escaped into %s", entry.Message)
				}
			}
		})
	}
}
