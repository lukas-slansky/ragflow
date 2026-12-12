package task

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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
	"gorm.io/gorm"
)

func TestCompilerToOpenAICompatibleTimeoutAndRetries(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		select {
		case <-time.After(150 * time.Millisecond):
			_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"{\"ok\":true}"}}]}`)
		case <-r.Context().Done():
		}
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
	ctx := kc.WithRetryDelay(t.Context(), time.Millisecond)
	t.Setenv(common.EnvKnowledgeCompilerChatTimeout, "1s")
	result, err := kc.GenJSON(ctx, invoker, kc.ChatRequest{UserPrompt: "extract"})
	if err != nil || result["ok"] != true || calls.Load() != 1 {
		t.Fatalf("result = %v, error = %v, calls = %d", result, err, calls.Load())
	}

	t.Setenv(common.EnvKnowledgeCompilerChatTimeout, "30ms")
	calls.Store(0)
	_, err = kc.GenJSON(ctx, invoker, kc.ChatRequest{UserPrompt: "extract"})
	if !errors.Is(err, context.DeadlineExceeded) || calls.Load() != 6 {
		t.Fatalf("error = %v, calls = %d; want deadline exceeded and six requests", err, calls.Load())
	}
}
