package task

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/entity"
	kc "ragflow/internal/ingestion/component/knowledge_compiler/common"
	"ragflow/internal/service"

	"github.com/glebarez/sqlite"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"gorm.io/gorm"
)

func TestCompilerProviderLengthAndFailover(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	previous := common.Logger
	common.Logger = zap.New(core)
	t.Cleanup(func() { common.Logger = previous })
	var calls atomic.Int32
	var payload atomic.Value
	payload.Store(`{"choices":[{"message":{"content":"{}"},"finish_reason":"length"}]}`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		body := payload.Load().(string)
		if body == "disconnect" {
			panic(http.ErrAbortHandler)
		}
		_, _ = fmt.Fprint(w, body)
	}))
	defer srv.Close()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&entity.User{}, &entity.UserTenant{}, &entity.TenantModelProvider{}, &entity.TenantModelInstance{}, &entity.TenantModel{}); err != nil {
		t.Fatal(err)
	}
	oldDB := dao.DB
	dao.DB = db
	t.Cleanup(func() { dao.DB = oldDB })
	active := "1"
	extra, err := json.Marshal(map[string]string{"base_url": srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range []any{
		&entity.UserTenant{ID: "membership", UserID: "tenant", TenantID: "tenant", Role: "owner", InvitedBy: "tenant", Status: &active},
		&entity.TenantModelProvider{ID: "provider", UserID: "tenant", TenantID: "tenant", ProviderName: "OpenAI-API-Compatible"},
		&entity.TenantModelInstance{ID: "instance", ProviderID: "provider", InstanceName: "default", Status: "active", Extra: string(extra)},
		&entity.TenantModel{ID: "model", ProviderID: "provider", InstanceID: "instance", ModelName: "test-model", ModelType: int(entity.ModelTypeChat), Status: "active"},
	} {
		if err := db.Create(row).Error; err != nil {
			t.Fatal(err)
		}
	}
	invoker := &kcChatInvoker{factory: service.NewModelFactory(), tenantID: "tenant", llmID: "model", db: db}
	for _, tc := range []struct {
		name    string
		content any
		reason  any
		length  bool
	}{
		{"valid", `{"ok":true}`, "stop", false},
		{"length valid", `{"ok":true}`, "length", true},
		{"length repairable", `{ok: true,}`, "length", true},
		{"length empty", "", "length", true},
		{"length null", nil, "length", true},
		{"length malformed", "{", "length", true},
		{"missing", `{"ok":true}`, nil, false},
		{"unknown", `{"ok":true}`, "unknown", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs.TakeAll()
			envelope := map[string]any{"choices": []any{map[string]any{"message": map[string]any{"content": tc.content}, "finish_reason": tc.reason}}}
			if tc.name == "valid" {
				envelope["usage"] = map[string]int{"prompt_tokens": 0, "completion_tokens": 17}
			} else if tc.name == "length null" {
				envelope["usage"] = map[string]int{"completion_tokens": 0}
			}
			body, err := json.Marshal(envelope)
			if err != nil {
				t.Fatal(err)
			}
			payload.Store(string(body))
			calls.Store(0)
			result, err := kc.GenJSON(t.Context(), invoker, kc.ChatRequest{UserPrompt: "test"})
			var lengthErr *kc.OutputLengthError
			if tc.length {
				if !errors.As(err, &lengthErr) || result != nil || calls.Load() != 1 {
					t.Fatalf("result=%v err=%v calls=%d", result, err, calls.Load())
				}
			} else if err != nil || result["ok"] != true || calls.Load() != 1 {
				t.Fatalf("result=%v err=%v calls=%d", result, err, calls.Load())
			}
			events := logs.FilterMessage("knowledge_compiler: provider attempt finished").All()
			if len(events) != 1 {
				t.Fatalf("provider events = %d, want 1", len(events))
			}
			fields := events[0].ContextMap()
			if tc.length && (fields["category"] != "output_length" || fields["finish_reason"] != "length") {
				t.Fatalf("length diagnostic = %v", fields)
			}
			switch tc.name {
			case "valid":
				if fields["prompt_tokens"] != int64(0) || fields["completion_tokens"] != int64(17) || fields["finish_reason"] != "stop" {
					t.Fatalf("valid diagnostic = %v", fields)
				}
			case "length null":
				if fields["prompt_tokens"] != nil || fields["completion_tokens"] != int64(0) {
					t.Fatalf("partial usage diagnostic = %v", fields)
				}
			default:
				if fields["prompt_tokens"] != nil || fields["completion_tokens"] != nil {
					t.Fatalf("unavailable usage diagnostic = %v", fields)
				}
			}
			if (tc.name == "unknown" || tc.name == "missing") && fields["finish_reason"] != nil {
				t.Fatalf("unavailable finish diagnostic = %v", fields)
			}
		})
	}
	t.Run("group predicate", func(t *testing.T) {
		calls.Store(0)
		payload.Store(`{"choices":[{"message":{"content":"{}"},"finish_reason":"length"}]}`)
		resolves := 0
		err := dao.InvokeWithGroupFailover(t.Context(), db, "tenant", entity.ModelTypeChat, "gp-12345678-1234-1234-1234-123456789abc",
			func(context.Context) (int, error) { resolves++; return 1, nil }, nil,
			func(ctx context.Context, _ int) error {
				_, err := kc.GenJSON(ctx, invoker, kc.ChatRequest{})
				return err
			},
			func(int) string { return "model" }, compilerChatFailoverCanRetry)
		var lengthErr *kc.OutputLengthError
		if !errors.As(err, &lengthErr) || calls.Load() != 1 || resolves != 1 {
			t.Fatalf("err=%v calls=%d resolves=%d", err, calls.Load(), resolves)
		}
	})
	t.Run("metadata propagation", func(t *testing.T) {
		payload.Store(`{"choices":[{"message":{"content":"{}"},"finish_reason":"stop"}]}`)
		resp, err := invoker.Chat(t.Context(), kc.ChatRequest{})
		if err != nil || resp == nil || resp.FinishReason != "stop" {
			t.Fatalf("response=%+v err=%v", resp, err)
		}
	})
	t.Run("transport retry", func(t *testing.T) {
		payload.Store("disconnect")
		calls.Store(0)
		logs.TakeAll()
		ctx := kc.WithRetryDelay(t.Context(), time.Millisecond)
		_, err := kc.GenJSON(ctx, invoker, kc.ChatRequest{}, 1)
		events := logs.FilterMessage("knowledge_compiler: provider attempt finished").All()
		if err == nil || calls.Load() != 2 || len(events) != 2 {
			t.Fatalf("err=%v calls=%d provider events=%d", err, calls.Load(), len(events))
		}
		first, second := events[0].ContextMap(), events[1].ContextMap()
		if first["chat_id"] != second["chat_id"] || first["attempt"] != int64(1) || second["attempt"] != int64(2) ||
			first["category"] != "transport" || second["category"] != "transport" || first["error"] != nil || second["error"] != nil {
			t.Fatalf("unexpected diagnostics: %v, %v", first, second)
		}
	})
}
