package task

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"ragflow/internal/common"
	"ragflow/internal/dao"
	"ragflow/internal/entity"
	kc "ragflow/internal/ingestion/component/knowledge_compiler/common"
	"ragflow/internal/ingestion/component/knowledge_compiler/mindmap"
	"ragflow/internal/service"

	"github.com/glebarez/sqlite"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"gorm.io/gorm"
)

func TestCompilerTraceRetryAndDatasetNavigation(t *testing.T) {
	const env = "KNOWLEDGE_COMPILER_TRACE_DIR"
	const secret = "synthetic-credential-for-trace-test"
	const repaired = "<think>synthetic reasoning</think>\n```json\n{ok: true,}\n```"
	replies := []string{
		"not json", repaired, "{}",
		"invalid mindmap", `{"id":"sample","children":[]}`,
		`{"name":"Sample Topic","summary":"A synthetic summary."}`, "Merged synthetic summary.",
		"unauthorized", "fallback text",
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(calls.Add(1)) - 1
		if i >= len(replies) {
			t.Error("unexpected provider call")
			http.Error(w, "unexpected call", http.StatusBadRequest)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+secret {
			t.Error("provider authentication changed")
		}
		if replies[i] == "unauthorized" {
			http.Error(w, secret, http.StatusUnauthorized)
			return
		}
		reason := "stop"
		if i == 2 {
			reason = "length"
		}
		fmt.Fprintf(w, `{"choices":[{"message":{"content":%q,"reasoning_content":"\nsynthetic reasoning"},"finish_reason":%q}],"usage":{"prompt_tokens":0,"completion_tokens":12}}`, replies[i], reason)
	}))
	defer server.Close()

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(1)
	defer pool.Close()
	if err := db.AutoMigrate(&entity.User{}, &entity.UserTenant{}, &entity.TenantModelProvider{}, &entity.TenantModelInstance{}, &entity.TenantModel{}); err != nil {
		t.Fatal(err)
	}
	previousDB := dao.DB
	dao.DB = db
	defer func() { dao.DB = previousDB }()
	extra, err := json.Marshal(map[string]string{"base_url": server.URL})
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range []any{
		&entity.UserTenant{ID: "membership", UserID: "tenant", TenantID: "tenant", Role: "owner", InvitedBy: "tenant", Status: new("1")},
		&entity.TenantModelProvider{ID: "provider", UserID: "tenant", TenantID: "tenant", ProviderName: "OpenAI-API-Compatible"},
		&entity.TenantModelInstance{ID: "instance", ProviderID: "provider", InstanceName: "default", Status: "active", APIKey: secret, Extra: string(extra)},
		&entity.TenantModel{ID: "model", ProviderID: "provider", InstanceID: "instance", ModelName: "sample-model", ModelType: int(entity.ModelTypeChat), Status: "active"},
		&entity.TenantModel{ID: "fallback", ProviderID: "provider", InstanceID: "instance", ModelName: "sample-fallback", ModelType: int(entity.ModelTypeChat), Status: "active"},
	} {
		if err := db.Create(row).Error; err != nil {
			t.Fatal(err)
		}
	}

	core, logs := observer.New(zap.InfoLevel)
	previousLogger := common.Logger
	common.Logger = zap.New(core)
	defer func() { common.Logger = previousLogger }()
	factory := service.NewModelFactory()
	invoker := &kcChatInvoker{factory: factory, tenantID: "tenant", llmID: "model", db: db}
	navLLM := service.NewNavMergeLLM(factory, "model")
	ctx := kc.WithRetryDelay(t.Context(), time.Millisecond)
	run := func() kc.Outputs {
		t.Helper()
		calls.Store(0)
		logs.TakeAll()
		result, err := kc.GenJSON(kc.WithChatPhase(ctx, "wiki_map"), invoker, kc.ChatRequest{UserPrompt: "synthetic input"}, 1)
		if err != nil || result["ok"] != true {
			t.Fatalf("compiler JSON retry: %v %v", result, err)
		}
		_, err = kc.GenJSON(ctx, invoker, kc.ChatRequest{})
		var length *kc.OutputLengthError
		if !errors.As(err, &length) {
			t.Fatalf("length error changed: %v", err)
		}
		output, err := mindmap.Run(ctx, kc.Deps{Chat: invoker}, kc.Param{}, kc.Inputs{
			DocID: "document", Chunks: []kc.Chunk{{ID: "sample", Text: "Synthetic evidence."}},
		})
		if err != nil || len(output.Products) == 0 {
			t.Fatalf("Mindmap compile: %v %v", output, err)
		}
		name, summary, err := navLLM.CreateSummary(ctx, "tenant", "Synthetic PageIndex document summary")
		if err != nil || name != "Sample Topic" || summary != "A synthetic summary." {
			t.Fatalf("navigation summary: %q, %q, %v", name, summary, err)
		}
		merged, err := navLLM.Merge(ctx, "tenant", []string{"Existing synthetic summary.", summary})
		if err != nil || merged != "Merged synthetic summary." {
			t.Fatalf("navigation merge: %q, %v", merged, err)
		}
		groupCtx, finish := kc.BeginChat(kc.WithChatPhase(ctx, "wiki_dataset_rewrite"))
		err = dao.InvokeWithGroupFailover(groupCtx, db, "tenant", entity.ModelTypeChat, "gp-88b17c7a88b17c7a88b17c7a88b17c7a",
			func(context.Context) (string, error) { return "model", nil },
			func(context.Context) (string, error) { return "fallback", nil },
			func(callCtx context.Context, model string) error {
				response, err := invoker.Chat(callCtx, kc.ChatRequest{LLMID: model, DisableRetry: true})
				if err == nil && response.Content != "fallback text" {
					t.Errorf("unexpected failover response %q", response.Content)
				}
				return err
			}, func(model string) string { return model }, compilerChatFailoverCanRetry)
		finish(err)
		if err != nil || int(calls.Load()) != len(replies) {
			t.Fatalf("provider calls=%d err=%v", calls.Load(), err)
		}
		got := make(map[string]int64)
		for _, event := range logs.FilterMessage("knowledge_compiler: chat finished").All() {
			fields := event.ContextMap()
			got[fields["phase"].(string)] += fields["provider_attempts"].(int64)
		}
		if got["nav_summary"] != 1 || got["nav_merge"] != 1 || got["wiki_dataset_rewrite"] != 2 {
			t.Fatalf("dataset provider attempt counts = %v", got)
		}
		return output
	}

	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv(env, "")
	disabled := run()
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 0 {
		t.Fatalf("disabled tracing wrote files: %v %v", files, err)
	}
	t.Setenv(env, dir)
	enabled := run()
	if !reflect.DeepEqual(disabled, enabled) {
		t.Fatal("tracing changed compiler products")
	}

	lines := waitForCompilerTrace(t, dir, len(replies))
	var records []map[string]any
	for _, line := range lines {
		if bytes.Contains(line, []byte(secret)) || bytes.Contains(line, []byte(server.URL)) {
			t.Fatal("trace contains provider credentials or URL")
		}
		var record map[string]any
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	first, second := records[0], records[1]
	if first["chat_id"] != second["chat_id"] || second["attempt"] != float64(2) || second["json_attempt"] != float64(2) ||
		second["response"].(map[string]any)["choices"].([]any)[0].(map[string]any)["content"] != repaired {
		t.Fatal("compiler retries did not retain the pre-repair response and correlation")
	}
	if records[3]["batch_id"] == nil || records[3]["batch_id"] != records[4]["batch_id"] || records[4]["json_attempt"] != float64(2) {
		t.Fatal("Mindmap retries did not share batch correlation")
	}
	if records[5]["phase"] != "nav_summary" || records[6]["phase"] != "nav_merge" ||
		records[5]["generation"].(map[string]any)["response_format"] != nil {
		t.Fatal("navigation trace missing or provider JSON parameters changed")
	}
	if records[7]["chat_id"] != records[8]["chat_id"] || records[7]["http_status"] != float64(401) ||
		records[7]["response"] != nil || records[8]["model"] != "sample-fallback" || records[8]["attempt"] != float64(2) {
		t.Fatal("group failover did not trace both actual models")
	}
	t.Logf("synthetic trace example %s", lines[1])
	t.Logf("synthetic trace example %s", lines[5])
	t.Logf("synthetic trace example %s", lines[7])
}

func waitForCompilerTrace(t *testing.T, dir string, count int) [][]byte {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		paths, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
		if err != nil {
			t.Fatal(err)
		}
		if len(paths) == 1 {
			body, err := os.ReadFile(paths[0])
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Count(body, []byte{'\n'}) == count && strings.HasSuffix(string(body), "\n") {
				return bytes.Split(bytes.TrimSuffix(body, []byte{'\n'}), []byte{'\n'})
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("did not get %d complete trace lines", count)
	return nil
}
