package common

import (
	"context"
	"errors"
	"testing"
)

type truncationChat struct {
	content, reason string
	calls           int
}

func (c *truncationChat) Chat(context.Context, ChatRequest) (*ChatResponse, error) {
	c.calls++
	return &ChatResponse{Content: c.content, FinishReason: c.reason}, nil
}

func TestGenJSONFinishReason(t *testing.T) {
	for _, tc := range []struct {
		name, content, reason string
		truncated             bool
	}{
		{"normal", `{"ok":true}`, "stop", false},
		{"valid truncated", `{"ok":true}`, "length", true},
		{"repairable truncated", `{ok: true,}`, "length", true},
		{"empty truncated", "", "length", true},
		{"malformed truncated", "{", "length", true},
		{"missing", `{"ok":true}`, "", false},
		{"unknown", `{"ok":true}`, "other", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chat := &truncationChat{content: tc.content, reason: tc.reason}
			result, err := GenJSON(t.Context(), chat, ChatRequest{})
			var lengthErr *OutputLengthError
			if tc.truncated {
				if !errors.As(err, &lengthErr) || result != nil || chat.calls != 1 {
					t.Fatalf("result=%v err=%v calls=%d", result, err, chat.calls)
				}
			} else if err != nil || result["ok"] != true || chat.calls != 1 {
				t.Fatalf("result=%v err=%v calls=%d", result, err, chat.calls)
			}
		})
	}
}

func TestGenJSONCanceledDoesNotRetry(t *testing.T) {
	chat := &failChatInvoker{err: context.Canceled}
	_, err := GenJSON(t.Context(), chat, ChatRequest{})
	if !errors.Is(err, context.Canceled) || chat.calls != 1 {
		t.Fatalf("err=%v calls=%d", err, chat.calls)
	}
}
