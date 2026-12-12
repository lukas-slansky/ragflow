package models

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestNonStreamingFinishReason(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason any
		want   FinishReason
	}{
		{"stop", "stop", FinishReasonStop}, {"length", "length", FinishReasonLength},
		{"missing", nil, ""}, {"unknown", "content_filter", ""}, {"nonstring", map[string]any{"x": 1}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := json.Marshal(map[string]any{"choices": []any{map[string]any{"message": map[string]any{"content": "ok"}, "finish_reason": tc.reason}}})
			if err != nil {
				t.Fatal(err)
			}
			resp, err := HandleNonStreamingResponse(t.Context(), body, nil, nil, OpenAIParserConfig)
			if err != nil || resp == nil || resp.FinishReason != tc.want || resp.Answer == nil || *resp.Answer != "ok" {
				t.Fatalf("response=%+v err=%v", resp, err)
			}
			encoded, err := json.Marshal(resp)
			if err != nil {
				t.Fatal(err)
			}
			var data map[string]any
			if err := json.Unmarshal(encoded, &data); err != nil {
				t.Fatal(err)
			}
			if _, ok := data["finish_reason"]; ok {
				t.Fatal("internal finish metadata leaked into serialized response")
			}
		})
	}
}

func TestNonStreamingEmptyLengthKeepsError(t *testing.T) {
	resp, err := HandleNonStreamingResponse(t.Context(), []byte(`{"choices":[{"message":{"content":null},"finish_reason":"length"}]}`), nil, nil, OpenAIParserConfig)
	var lengthErr *EmptyLengthResponseError
	if resp != nil || !errors.As(err, &lengthErr) || err.Error() != "no choices in response" {
		t.Fatalf("response=%v err=%v", resp, err)
	}
}
