package models

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"runtime"
	"testing"
)

func TestParserVisionTraceRemoteCredentials(t *testing.T) {
	const username = "image-account-sentinel"
	const password = "image+password-sentinel"
	const token = "image+token-sentinel"
	const ordinary = "ordinary description"
	ref := url.URL{
		Scheme: "https", Host: "example.invalid", Path: "/figure.png",
		User: url.UserPassword(username, password), RawQuery: "access_token=" + url.QueryEscape(token),
	}
	for _, tc := range []struct {
		name, prompt, answer, requestStatus, responseStatus string
	}{
		{"ordinary", "describe the figure", ordinary, "captured_images_omitted", "captured"},
		{"query_value_echo", "describe the figure", token, "captured_images_omitted", "credential_omitted"},
		{"password_echo", "describe the figure", password, "captured_images_omitted", "credential_omitted"},
		{"username_echo", "describe the figure", username, "captured_images_omitted", "credential_omitted"},
		{"query_value_in_prompt", token, ordinary, "credential_omitted", "captured"},
		{"escaped_query_value_echo", "describe the figure", url.QueryEscape(token), "captured_images_omitted", "credential_omitted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			incoming := make(chan map[string]any, 2)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var wire map[string]any
				if json.NewDecoder(r.Body).Decode(&wire) != nil {
					t.Error("invalid provider request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				incoming <- wire
				_ = json.NewEncoder(w).Encode(map[string]any{
					"choices": []any{map[string]any{"message": map[string]string{"content": tc.answer}, "finish_reason": "stop"}},
				})
			}))
			defer server.Close()
			driver := NewOpenAIAPICompatibleModel(map[string]string{"default": server.URL}, URLSuffix{Chat: "chat/completions"})
			messages := []Message{{Role: "user", Content: []any{
				map[string]any{"type": "text", "text": tc.prompt},
				map[string]any{"type": "image_url", "image_url": map[string]any{"url": ref.String()}},
			}}}
			off, err := driver.ChatWithMessages(t.Context(), "vision-model", messages, nil, nil, nil)
			if err != nil {
				t.Fatal("untraced provider call failed")
			}
			sink := newCompilerTraceSink(compilerTraceFileLimit)
			ctx := traceTestAttempt(t.Context(), sink, 1)
			ctx.Value(compilerTraceKey{}).(*compilerTraceAttempt).record.ParserVision = &ParserVisionTrace{DocID: username}
			on, err := driver.ChatWithMessages(ctx, "vision-model", messages, nil, nil, nil)
			if err != nil || on == nil || on.Answer == nil || *on.Answer != tc.answer || !reflect.DeepEqual(on, off) {
				t.Fatal("tracing changed the provider result")
			}
			if len(incoming) != 2 || !reflect.DeepEqual(<-incoming, <-incoming) {
				t.Fatal("tracing changed the provider request")
			}
			record := readTraceTestRecord(t, sink)
			if record.RequestStatus != tc.requestStatus || record.ResponseStatus != tc.responseStatus ||
				record.ParserVision.DocID != "" || (record.Response != nil) != (tc.responseStatus == "captured") ||
				(len(record.Messages) != 0) != (tc.requestStatus == "captured_images_omitted") {
				t.Fatal("trace did not apply the expected credential omission")
			}
			raw, err := json.Marshal(record)
			if err != nil || traceJSONContainsSecret(raw, []string{username, password, token, url.QueryEscape(token), ref.String()}) {
				t.Fatal("trace retained a remote image credential or reference")
			}
		})
	}
}

func TestParserVisionTraceTIFFMetadataAllocation(t *testing.T) {
	// A TIFF whose first image directory follows 12 MiB of pixel data.
	header := []byte{'I', 'I', 42, 0, 0, 0, 0, 0}
	binary.LittleEndian.PutUint32(header[4:], 12<<20)
	payload := base64.StdEncoding.EncodeToString(header)
	for _, mime := range []string{"image/tiff", "image/png"} {
		t.Run(mime, func(t *testing.T) {
			uri := "data:" + mime + ";base64," + payload
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			meta, _ := visionTraceImageMetadata(uri)
			runtime.ReadMemStats(&after)
			if !meta.Omitted || meta.MIME != mime || meta.EncodedSize != len(payload) || meta.Width != 0 || meta.Height != 0 {
				t.Fatal("incorrect metadata for TIFF header")
			}
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 1<<20 {
				t.Fatalf("metadata allocated %d bytes for a TIFF header", allocated)
			}
		})
	}
}

func TestParserVisionTracePassiveMetadata(t *testing.T) {
	const png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAusB9Y9l5xkAAAAASUVORK5CYII="
	meta, payload := visionTraceImageMetadata("data:image/png;base64," + png)
	if !meta.Omitted || meta.Source != "inline" || meta.MIME != "image/png" || meta.EncodedSize != len(png) ||
		meta.Width != 0 || meta.Height != 0 || payload != png {
		t.Fatal("expected data URI metadata without inferred dimensions")
	}
}
