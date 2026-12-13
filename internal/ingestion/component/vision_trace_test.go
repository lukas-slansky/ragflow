package component

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	agentruntime "ragflow/internal/agent/runtime"
	"ragflow/internal/common"
	"ragflow/internal/entity"
	models "ragflow/internal/entity/models"
	"ragflow/internal/ingestion/component/globals"
	"ragflow/internal/ingestion/component/progress"
	"ragflow/internal/parser/parser"
	"ragflow/internal/utility"

	"gorm.io/gorm"
)

func TestParserVisionInferenceTrace(t *testing.T) {
	const traceEnv = "KNOWLEDGE_COMPILER_TRACE_DIR"
	const credential = "synthetic-vision-secret"
	const remoteImage = "https://example.invalid/synthetic-image?private=fixture"
	const rawAnswer = "```markdown\nA synthetic figure.\n```"
	type part struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		ImageURL struct {
			URL string `json:"url"`
		} `json:"image_url"`
	}
	type message struct {
		Content []part `json:"content"`
	}
	requests := make(chan []byte, 12)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var wire struct {
			Messages []message `json:"messages"`
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || json.Unmarshal(body, &wire) != nil || len(wire.Messages) != 1 || len(wire.Messages[0].Content) != 2 {
			t.Error("unexpected provider request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+credential {
			t.Error("unexpected provider authentication")
		}
		requests <- body
		parts := wire.Messages[0].Content
		answer := rawAnswer
		switch {
		case strings.HasPrefix(parts[0].Text, "timeout"):
			<-r.Context().Done()
			return
		case strings.HasPrefix(parts[0].Text, "credential echo"):
			answer = credential
		case strings.HasPrefix(parts[0].Text, "image echo"):
			answer = parts[1].ImageURL.URL
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []any{map[string]any{"message": map[string]any{"content": answer}, "finish_reason": "stop"}},
		})
	}))
	defer server.Close()
	driver := models.NewOpenAIAPICompatibleModel(map[string]string{"default": server.URL}, models.URLSuffix{Chat: "chat/completions"})
	swapVisionGlobals(t, func(context.Context, *gorm.DB, string, entity.ModelType) (models.ModelDriver, string, string, *models.APIConfig, int, error) {
		return driver, "synthetic-model", "", &models.APIConfig{ApiKey: new(credential)}, 0, nil
	}, defaultVisionChatInvoker, nil)
	t.Setenv(common.EnvVisionChatTimeout, "1")
	ctx := agentruntime.WithState(t.Context(), agentruntime.NewCanvasState("run-vision", ""))
	globals.SetTaskID(ctx, "task-vision")
	inputs := map[string]any{"tenant_id": "tenant", "doc_id": "doc-vision"}
	inlineImage := visionTestPNGBase64(t)
	run := func() ([]parser.ParseResult, [][]byte) {
		t.Helper()
		var results []parser.ParseResult
		for _, fixture := range []struct{ prompt, image string }{
			{"embedded", inlineImage}, {"remote", remoteImage}, {"credential echo", inlineImage},
			{"image echo", inlineImage}, {"timeout", inlineImage},
		} {
			result, _, err := maybeDispatchVisionEnhancement(ctx, nil, utility.FileTypeDOCX,
				parser.ParseResult{JSON: []parser.DocItem{parser.NewTextJSONItem("intro"), parser.ImageItem{Image: fixture.image}}},
				inputs, visionSettings{systemPrompt: fixture.prompt}, progress.Window{})
			if err != nil {
				t.Fatal("figure enhancement failed")
			}
			results = append(results, result)
		}
		setups := defaultSetups()
		setups["image"]["ocr_enabled"] = false
		imageResult, handled, err := maybeDispatchImage(ctx, parser.NewPictureParser(), nil, utility.FileTypeVISUAL,
			"test.png", picturePNG(t), inputs, setups, true, visionSettings{systemPrompt: "standalone"})
		if err != nil || !handled {
			t.Fatal("standalone enhancement failed")
		}
		results = append(results, imageResult)
		if len(requests) != len(results) {
			t.Fatal("unexpected number of provider calls")
		}
		var wire [][]byte
		for range results {
			wire = append(wire, <-requests)
		}
		return results, wire
	}

	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal("could not set private trace directory permissions")
	}
	t.Setenv(traceEnv, "")
	without, withoutWire := run()
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatal("disabled trace created a file")
	}
	t.Setenv(traceEnv, dir)
	with, withWire := run()
	for i := range with {
		if !bytes.Equal(withoutWire[i], withWire[i]) ||
			!reflect.DeepEqual(without[i].JSON, with[i].JSON) ||
			!reflect.DeepEqual(without[i].Warnings, with[i].Warnings) {
			t.Fatalf("trace changed provider request or parser result for case %d", i)
		}
	}
	if !strings.Contains(fmt.Sprint(with[4].Warnings), "context deadline exceeded") {
		t.Fatal("timeout did not reach parser warnings")
	}

	var lines [][]byte
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		files, _ := filepath.Glob(filepath.Join(dir, "*.jsonl"))
		if len(files) == 1 {
			data, _ := os.ReadFile(files[0])
			if bytes.Count(data, []byte{'\n'}) == len(with) {
				lines = bytes.Split(bytes.TrimSuffix(data, []byte{'\n'}), []byte{'\n'})
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(lines) != len(with) {
		t.Fatal("trace is missing records")
	}
	for i, line := range lines {
		if bytes.Contains(line, []byte(credential)) || bytes.Contains(line, []byte(remoteImage)) ||
			bytes.Contains(line, []byte(inlineImage)) || bytes.Contains(line, []byte("base64,")) {
			t.Fatal("trace contains credentials or image content")
		}
		var record struct {
			ParserVision   models.ParserVisionTrace `json:"parser_vision"`
			Phase          string                   `json:"phase"`
			Attempt        int                      `json:"attempt"`
			Dispatch       int                      `json:"dispatch"`
			ErrorKind      string                   `json:"error_kind"`
			RequestStatus  string                   `json:"request_status"`
			ResponseStatus string                   `json:"response_status"`
			Messages       json.RawMessage          `json:"messages"`
			Generation     map[string]json.RawMessage
			Response       *struct {
				Choices []struct{ Content string }
			}
		}
		var wire struct{ Messages []message }
		if json.Unmarshal(line, &record) != nil || json.Unmarshal(withWire[i], &wire) != nil {
			t.Fatal("invalid fixture or trace JSON")
		}
		phase, item := "vision_figure", 1
		if i == 5 {
			phase, item = "vision_image", 0
		}
		if record.Phase != phase || record.ParserVision != (models.ParserVisionTrace{
			TaskID: "task-vision", RunID: "run-vision", DocID: "doc-vision", Item: item,
		}) || record.Attempt != 1 || record.Dispatch != 1 || record.RequestStatus != "captured_images_omitted" ||
			string(record.Generation["stream"]) != "false" {
			t.Fatalf("missing request metadata for case %d", i)
		}
		var messages []struct {
			Content []struct {
				Text  string
				Image struct {
					Omitted bool
					Source  string
					MIME    string `json:"mime_type"`
					Width   int
					Height  int
					Size    int `json:"encoded_bytes"`
				}
			}
		}
		if json.Unmarshal(record.Messages, &messages) != nil || len(messages) != 1 || len(messages[0].Content) != 2 ||
			messages[0].Content[0].Text != wire.Messages[0].Content[0].Text {
			t.Fatalf("missing effective prompt for case %d", i)
		}
		image := messages[0].Content[1].Image
		dimension := 20
		if i == 5 {
			dimension = 12
		}
		if !image.Omitted || (i == 1 && (image.Source != "remote" || image.Size != 0 || image.Width != 0 || image.Height != 0)) ||
			(i != 1 && (image.Source != "inline" || image.MIME != "image/png" || image.Width != dimension || image.Height != dimension ||
				image.Size != len(strings.SplitN(wire.Messages[0].Content[1].ImageURL.URL, ",", 2)[1]))) {
			t.Fatalf("incorrect image metadata for case %d", i)
		}
		switch i {
		case 2:
			if record.ResponseStatus != "credential_omitted" || record.Response != nil {
				t.Fatal("credential echo was not omitted")
			}
		case 3:
			if record.ResponseStatus != "image_content_omitted" || record.Response != nil {
				t.Fatal("image echo was not omitted")
			}
		case 4:
			if record.ErrorKind != "timeout" || record.ResponseStatus != "transport_error" || record.Response != nil {
				t.Fatal("timeout was not traced")
			}
		default:
			if record.ResponseStatus != "captured" || record.Response == nil || len(record.Response.Choices) != 1 ||
				record.Response.Choices[0].Content != rawAnswer {
				t.Fatal("raw response was not captured")
			}
		}
	}
}
