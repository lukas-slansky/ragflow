package models

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func traceTestAttempt(ctx context.Context, sink *compilerTraceSink, id uint64) context.Context {
	return context.WithValue(ctx, compilerTraceKey{}, &compilerTraceAttempt{
		sink:   sink,
		record: compilerTraceRecord{CompilerChatAttempt: CompilerChatAttempt{ChatID: id, Attempt: 1}},
	})
}

func readTraceTestRecord(t *testing.T, sink *compilerTraceSink) compilerTraceRecord {
	t.Helper()
	select {
	case line := <-sink.queue:
		sink.release()
		var result compilerTraceRecord
		if err := json.Unmarshal(line, &result); err != nil {
			t.Fatal(err)
		}
		return result
	default:
		t.Fatal("missing trace record")
		return compilerTraceRecord{}
	}
}

func TestCompilerTraceOpenAICompatible(t *testing.T) {
	const rawText = "<think>synthetic reasoning</think>\n```json\n{answer: true,}\n```"
	const apiKey = "credential-sentinel"
	const queryCredential = "query-credential-sentinel"
	var received struct {
		Messages json.RawMessage `json:"messages"`
		Model    string          `json:"model"`
		Thinking json.RawMessage `json:"chat_template_kwargs"`
	}
	mode := "success"
	var mu sync.Mutex
	setMode := func(next string) {
		mu.Lock()
		mode = next
		mu.Unlock()
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			t.Error(err)
		}
		switch mode {
		case "success":
			fmt.Fprintf(w, `{"choices":[{"message":{"content":%q,"reasoning_content":"\nseparate"},"finish_reason":"provider_stop"},{"message":{"content":null,"reasoning_content":""},"finish_reason":""}],"usage":{"prompt_tokens":0,"completion_tokens":12}}`, rawText)
		case "error":
			http.Error(w, apiKey, http.StatusUnauthorized)
		case "echo":
			fmt.Fprintf(w, `{"choices":[{"message":{"content":%q}}]}`, apiKey)
		}
	}))
	defer server.Close()
	sink := newCompilerTraceSink(compilerTraceFileLimit)
	driver := NewOpenAIAPICompatibleModel(map[string]string{"default": server.URL}, URLSuffix{Chat: "chat/completions?access_token=" + queryCredential})
	zero, disabled := 0.0, false
	config := &ChatConfig{Temperature: &zero, Thinking: &disabled}
	call := func(ctx context.Context, text string) (*ChatResponse, error) {
		return driver.ChatWithMessages(ctx, "qwen3-preview", []Message{{Role: "system", Content: ""}, {Role: "user", Content: text}},
			&APIConfig{ApiKey: new(apiKey)}, config, nil)
	}
	ctx := traceTestAttempt(t.Context(), sink, 19)
	untraced, err := call(t.Context(), "synthetic input")
	if err != nil || len(sink.queue) != 0 {
		t.Fatalf("untraced call err=%v records=%d", err, len(sink.queue))
	}
	traced, err := call(ctx, "synthetic input")
	if err != nil || !reflect.DeepEqual(traced, untraced) || strings.Contains(*traced.Answer, "<think>") {
		t.Fatalf("tracing changed the driver response: %v", err)
	}
	record := readTraceTestRecord(t, sink)
	wantChoices := fmt.Sprintf(`[{"content":%q,"finish_reason":"provider_stop","reasoning_content":"\nseparate"},{"content":null,"finish_reason":"","reasoning_content":""}]`, rawText)
	var actualChoices, expectedChoices any
	if err := json.Unmarshal(record.Response.Choices, &actualChoices); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(wantChoices), &expectedChoices); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if record.ChatID != 19 || record.Dispatch != 1 || record.Model != received.Model ||
		string(record.Messages) != string(received.Messages) || string(record.Generation["temperature"]) != "0" ||
		string(record.Generation["chat_template_kwargs"]) != string(received.Thinking) || string(received.Thinking) != `{"enable_thinking":true}` ||
		record.RequestStatus != "captured" || record.ResponseStatus != "captured" ||
		!reflect.DeepEqual(actualChoices, expectedChoices) || string(record.Response.Usage) != `{"completion_tokens":12,"prompt_tokens":0}` {
		mu.Unlock()
		t.Fatalf("trace is missing raw request/response data: %+v", record)
	}
	mu.Unlock()
	setMode("error")
	_, err = call(ctx, queryCredential)
	record = readTraceTestRecord(t, sink)
	encoded, encodeErr := json.Marshal(record)
	if err == nil || encodeErr != nil || record.Dispatch != 2 || record.HTTPStatus != 401 ||
		record.Response != nil || record.ResponseStatus != "http_error" || record.RequestStatus != "credential_omitted" ||
		strings.Contains(string(encoded), apiKey) || strings.Contains(string(encoded), queryCredential) {
		t.Fatalf("unexpected error capture %+v, err=%v", record, err)
	}
	setMode("echo")
	if _, err := call(ctx, "synthetic input"); err != nil {
		t.Fatal(err)
	}
	if got := readTraceTestRecord(t, sink); got.Response != nil || got.ResponseStatus != "credential_omitted" {
		t.Fatalf("provider credential echo was not omitted: %+v", got)
	}
}

func TestCompilerTraceBasicAuthorizationOmission(t *testing.T) {
	mode := "full"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, ok := r.BasicAuth()
		if !ok || user != "synthetic-user" || password != "synthetic-password" {
			t.Error("fixture received unexpected authentication")
		}
		content := r.Header.Get("Authorization")
		switch mode {
		case "encoded":
			_, content, _ = strings.Cut(content, " ")
		case "ordinary":
			content = "ordinary response"
		}
		fmt.Fprintf(w, `{"choices":[{"message":{"content":%q},"finish_reason":"stop"}]}`, content)
	}))
	defer server.Close()
	driver := NewOpenAIAPICompatibleModel(map[string]string{
		"default": strings.Replace(server.URL, "://", "://synthetic-user:synthetic-password@", 1),
	}, URLSuffix{Chat: "chat/completions"})
	sink := newCompilerTraceSink(compilerTraceFileLimit)
	for _, testMode := range []string{"full", "encoded", "ordinary"} {
		t.Run(testMode, func(t *testing.T) {
			mode = testMode
			call := func(ctx context.Context) (*ChatResponse, error) {
				return driver.ChatWithMessages(ctx, "model", []Message{{Role: "user", Content: "input"}}, nil, nil, nil)
			}
			ordinary, err := call(t.Context())
			if err != nil {
				t.Fatal("untraced call failed")
			}
			traced, err := call(traceTestAttempt(t.Context(), sink, 1))
			if err != nil || !reflect.DeepEqual(ordinary, traced) || traced == nil || traced.Answer == nil {
				t.Fatal("tracing changed the driver response")
			}
			record := readTraceTestRecord(t, sink)
			if testMode == "ordinary" {
				if record.ResponseStatus != "captured" || record.Response == nil || !strings.Contains(string(record.Response.Choices), "ordinary response") {
					t.Fatal("ordinary response was not captured")
				}
			} else if record.ResponseStatus != "credential_omitted" || record.Response != nil {
				t.Fatal("Basic authorization was not omitted")
			}
		})
	}
}

func TestCompilerTraceResponsePresenceAndOmission(t *testing.T) {
	for _, tc := range []struct{ body, status, choices, usage string }{
		{`{"choices":[{"message":{}}]}`, "captured", "[{}]", ""},
		{`{"choices":[],"usage":null}`, "captured", "[]", "null"},
		{`{"choices":null,"usage":{}}`, "captured", "null", "{}"},
		{`{"choices":[{"message":{"content":[{"type":"image"}]}}]}`, "unsupported_response", "", ""},
		{`{"choices":[{"message":{"tool_calls":[]}}]}`, "unsupported_response", "", ""},
		{`{"choices":[{"text":"unsupported completion format"}]}`, "unsupported_response", "", ""},
		{`{"message":{"content":"native driver"}}`, "unsupported_response", "", ""},
		{`{"error":{"details":"private"}}`, "upstream_error", "", ""},
		{"{", "invalid_response_envelope", "", ""},
		{strings.Repeat("x", compilerTraceRecordLimit+1), "size_limit", "", ""},
	} {
		got, status := captureCompilerResponse([]byte(tc.body), nil)
		if status != tc.status {
			t.Fatalf("status = %q, want %q", status, tc.status)
		}
		if got != nil && (string(got.Choices) != tc.choices || string(got.Usage) != tc.usage) {
			t.Fatalf("unexpected capture: %+v", got)
		}
	}
}

func TestCompilerTraceConcurrentQueueAndLimits(t *testing.T) {
	sink := newCompilerTraceSink(compilerTraceFileLimit)
	var group sync.WaitGroup
	for id := range 3 * compilerTraceQueueSize {
		group.Go(func() {
			if sink.tryReserve() {
				sink.submit(compilerTraceRecord{CompilerChatAttempt: CompilerChatAttempt{ChatID: uint64(id + 1)}})
			}
		})
	}
	group.Wait()
	if len(sink.queue) != compilerTraceQueueSize || sink.dropped.Load() != 2*compilerTraceQueueSize {
		t.Fatal("queue capacity was not enforced")
	}
	seen := make(map[uint64]bool)
	for range compilerTraceQueueSize {
		record := readTraceTestRecord(t, sink)
		if record.ChatID == 0 || seen[record.ChatID] {
			t.Fatalf("records interleaved or duplicated: %+v", record)
		}
		seen[record.ChatID] = true
	}

	if sink.tryReserve() {
		sink.submit(compilerTraceRecord{Messages: json.RawMessage(`"` + strings.Repeat("x", compilerTraceRecordLimit) + `"`)})
	}
	if record := readTraceTestRecord(t, sink); record.RequestStatus != "record_omitted" || record.Messages != nil {
		t.Fatal("record limit did not mark the omitted payload")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	capped := newCompilerTraceSink(512)
	for range compilerTraceQueueSize {
		if capped.tryReserve() {
			capped.submit(compilerTraceRecord{Outcome: "sample"})
		}
	}
	capped.open(dir)
	files, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	if err != nil || len(files) != 1 {
		t.Fatalf("expected one private trace file: %v %v", files, err)
	}
	info, err := os.Stat(files[0])
	if err != nil || info.Size() <= 0 || info.Size() > capped.limit || info.Mode().Perm() != 0600 || capped.tryReserve() {
		t.Fatalf("invalid trace limit or permissions: %v %v", info, err)
	}
	bytes, err := os.ReadFile(files[0])
	if err != nil || !strings.HasSuffix(string(bytes), "\n") {
		t.Fatal("trace ended with an incomplete record")
	}
	for line := range strings.SplitSeq(strings.TrimSpace(string(bytes)), "\n") {
		if !json.Valid([]byte(line)) {
			t.Fatal("trace contains invalid JSON")
		}
	}
}

func TestCompilerTraceInvalidDestinationAndWriteError(t *testing.T) {
	for _, path := range []string{"relative/path", filepath.Join(t.TempDir(), "missing")} {
		sink := newCompilerTraceSink(compilerTraceFileLimit)
		sink.open(path)
		if sink.tryReserve() {
			t.Fatal("invalid destination stayed enabled")
		}
	}
	path := filepath.Join(t.TempDir(), "trace.jsonl")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	sink := newCompilerTraceSink(compilerTraceFileLimit)
	if sink.tryReserve() {
		sink.submit(compilerTraceRecord{Outcome: "sample"})
	}
	sink.write(file)
	if sink.tryReserve() || len(sink.slots) != 0 {
		t.Fatal("write error leaked queue capacity or left tracing active")
	}
}
