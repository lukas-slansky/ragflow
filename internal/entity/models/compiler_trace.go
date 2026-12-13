package models

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"ragflow/internal/common"
)

type compilerTraceKey struct{}

// CompilerChatAttempt identifies one compiler model invocation in its existing diagnostics.
type CompilerChatAttempt struct {
	ChatID      uint64 `json:"chat_id,omitempty"`
	Phase       string `json:"phase"`
	BatchID     uint64 `json:"batch_id,omitempty"`
	Attempt     uint64 `json:"attempt"`
	JSONAttempt int    `json:"json_attempt,omitempty"`
}

type compilerTraceRecord struct {
	SchemaVersion int       `json:"schema_version"`
	Timestamp     time.Time `json:"timestamp"`
	CompilerChatAttempt
	ParserVision   *ParserVisionTrace         `json:"parser_vision,omitempty"`
	Dispatch       uint64                     `json:"dispatch,omitempty"`
	Driver         string                     `json:"driver,omitempty"`
	Model          string                     `json:"model,omitempty"`
	Messages       json.RawMessage            `json:"messages,omitempty"`
	Generation     map[string]json.RawMessage `json:"generation,omitempty"`
	Response       *compilerTraceResponse     `json:"response,omitempty"`
	HTTPStatus     int                        `json:"http_status,omitempty"`
	DurationUS     int64                      `json:"duration_us"`
	Outcome        string                     `json:"outcome"`
	ErrorKind      string                     `json:"error_kind,omitempty"`
	RequestStatus  string                     `json:"request_status"`
	ResponseStatus string                     `json:"response_status"`
}

type compilerTraceResponse struct {
	Choices json.RawMessage `json:"choices,omitempty"`
	Usage   json.RawMessage `json:"usage,omitempty"`
}

type compilerTraceAttempt struct {
	record     compilerTraceRecord
	sink       *compilerTraceSink
	dispatches atomic.Uint64
}

// WithCompilerChatTrace enables capture only for an explicitly labelled compiler attempt.
func WithCompilerChatTrace(ctx context.Context, correlation CompilerChatAttempt, model *ChatModel) (context.Context, func()) {
	ctx, finish := withInferenceTrace(ctx, compilerTraceRecord{CompilerChatAttempt: correlation}, model)
	return ctx, func() { finish(nil) }
}

func withInferenceTrace(ctx context.Context, record compilerTraceRecord, model *ChatModel) (context.Context, func(error)) {
	if strings.TrimSpace(common.GetEnv(compilerTraceDirEnv)) == "" || model == nil || model.ModelDriver == nil {
		return ctx, func(error) {}
	}
	sink := compilerTrace()
	if sink == nil || sink.stopped.Load() {
		return ctx, func(error) {}
	}
	started := time.Now()
	record.SchemaVersion, record.Timestamp, record.Driver = 1, started.UTC(), model.ModelDriver.Name()
	if model.ModelName != nil {
		record.Model = *model.ModelName
	}
	if len(record.Model) > 1024 {
		record.Model = ""
	}
	if model.APIConfig != nil && model.APIConfig.ApiKey != nil && traceContainsSecret(record.Model, []string{*model.APIConfig.ApiKey}) {
		record.Model = ""
	}
	attempt := &compilerTraceAttempt{record: record, sink: sink}
	return context.WithValue(ctx, compilerTraceKey{}, attempt), func(err error) {
		if attempt.dispatches.Load() != 0 || !sink.tryReserve() {
			return
		}
		record.DurationUS = time.Since(started).Microseconds()
		record.Outcome, record.RequestStatus, record.ResponseStatus = "unobserved", "transport_unobserved", "transport_unobserved"
		if record.ParserVision != nil {
			record.ErrorKind = visionTraceErrorKind(err)
		}
		sink.submit(record)
	}
}

func beginCompilerTraceDispatch(req *http.Request, apiConfig *APIConfig, requestBody map[string]any) func([]byte, int, string, error) {
	attempt, _ := req.Context().Value(compilerTraceKey{}).(*compilerTraceAttempt)
	if attempt == nil {
		return nil
	}
	dispatch := attempt.dispatches.Add(1)
	if !attempt.sink.tryReserve() {
		return nil
	}
	started := time.Now()
	return func(body []byte, status int, outcome string, err error) {
		record := attempt.record
		record.Dispatch, record.Timestamp = dispatch, started.UTC()
		record.HTTPStatus, record.Outcome, record.DurationUS = status, outcome, time.Since(started).Microseconds()
		secrets := compilerTraceSecrets(req, apiConfig)
		if traceContainsSecret(record.Model, secrets) {
			record.Model = ""
		}
		var images []string
		if record.ParserVision != nil {
			record.ErrorKind = visionTraceErrorKind(err)
			record.ParserVision = record.ParserVision.sanitized(secrets)
			images, secrets = record.captureVisionRequest(requestBody, secrets)
		} else {
			record.captureRequest(req, secrets)
		}
		if outcome == "response_received" {
			if record.ParserVision != nil && images == nil {
				record.ResponseStatus = "image_omission_unverified"
			} else {
				record.Response, record.ResponseStatus = captureCompilerResponse(body, secrets, images...)
			}
		} else {
			record.ResponseStatus = outcome
		}
		attempt.sink.submit(record)
	}
}

// captureRequest reads the independent reader created by net/http for the
// existing serialized POST. The live request body is never read by tracing.
func (r *compilerTraceRecord) captureRequest(req *http.Request, secrets []string) {
	r.RequestStatus = "unsupported_request"
	if req.GetBody == nil {
		return
	}
	if req.ContentLength > compilerTraceRecordLimit {
		r.RequestStatus = "size_limit"
		return
	}
	reader, err := req.GetBody()
	if err != nil {
		r.RequestStatus = "unreadable_request"
		return
	}
	defer reader.Close()
	body, err := io.ReadAll(io.LimitReader(reader, compilerTraceRecordLimit+1))
	if err != nil {
		r.RequestStatus = "unreadable_request"
		return
	}
	if len(body) > compilerTraceRecordLimit {
		r.RequestStatus = "size_limit"
		return
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(body, &fields) != nil || !isCompilerTextMessages(fields["messages"]) {
		return
	}
	r.captureRequestFields(fields, secrets, nil)
}

func (r *compilerTraceRecord) captureRequestFields(fields map[string]json.RawMessage, secrets, images []string) {
	if traceJSONContainsSecret(fields["messages"], secrets) || traceJSONContainsSecret(fields["model"], secrets) {
		r.RequestStatus = "credential_omitted"
		return
	}
	if traceJSONContainsSecret(fields["messages"], images) || traceJSONContainsSecret(fields["model"], images) {
		r.RequestStatus = "image_content_omitted"
		return
	}
	if raw := fields["model"]; len(raw) != 0 {
		var model string
		if json.Unmarshal(raw, &model) != nil {
			return
		}
		r.Model = model
	}
	generation := make(map[string]json.RawMessage)
	for key, raw := range fields {
		switch key {
		case "model", "messages":
			continue
		}
		if !isCompilerGenerationField(key, raw) {
			return
		}
		if traceJSONContainsSecret(raw, secrets) {
			r.RequestStatus = "credential_omitted"
			return
		}
		if traceJSONContainsSecret(raw, images) {
			r.RequestStatus = "image_content_omitted"
			return
		}
		generation[key] = raw
	}
	r.Messages, r.Generation, r.RequestStatus = fields["messages"], generation, "captured"
}

func isCompilerTextMessages(raw json.RawMessage) bool {
	var messages []map[string]json.RawMessage
	if json.Unmarshal(raw, &messages) != nil || len(messages) == 0 {
		return false
	}
	for _, message := range messages {
		var role string
		if json.Unmarshal(message["role"], &role) != nil || role == "" || !isTraceText(message["content"]) {
			return false
		}
		for key, value := range message {
			switch key {
			case "role", "content", "name", "reasoning_content":
				if !isTraceText(value) {
					return false
				}
			default:
				return false
			}
		}
	}
	return true
}

func isTraceText(raw json.RawMessage) bool {
	var value *string
	return json.Unmarshal(raw, &value) == nil
}

func isCompilerGenerationField(key string, raw json.RawMessage) bool {
	switch key {
	case "temperature", "top_p", "top_k", "min_p", "max_tokens", "max_completion_tokens", "presence_penalty", "frequency_penalty", "seed", "n":
		var value *float64
		return json.Unmarshal(raw, &value) == nil
	case "stream", "do_sample", "enable_thinking", "reasoning_split":
		var value *bool
		return json.Unmarshal(raw, &value) == nil
	case "reasoning_effort", "verbosity":
		return isTraceText(raw)
	case "stop":
		var values []string
		return isTraceText(raw) || json.Unmarshal(raw, &values) == nil
	case "thinking", "response_format", "chat_template_kwargs", "reasoning":
		var fields map[string]json.RawMessage
		if json.Unmarshal(raw, &fields) != nil {
			return false
		}
		for name, value := range fields {
			switch {
			case name == "type" && (key == "thinking" || key == "response_format"), name == "effort" && key == "reasoning":
				if !isTraceText(value) {
					return false
				}
			case name == "enable_thinking" && key == "chat_template_kwargs", (name == "enabled" || name == "exclude") && key == "reasoning":
				var flag *bool
				if json.Unmarshal(value, &flag) != nil {
					return false
				}
			case name == "max_tokens" && key == "reasoning", name == "budget_tokens" && key == "thinking":
				var tokens *int
				if json.Unmarshal(value, &tokens) != nil {
					return false
				}
			default:
				return false
			}
		}
		return true
	default:
		return false
	}
}

func captureCompilerResponse(body []byte, secrets []string, images ...string) (*compilerTraceResponse, string) {
	if len(body) > compilerTraceRecordLimit {
		return nil, "size_limit"
	}
	var envelope map[string]json.RawMessage
	if json.Unmarshal(body, &envelope) != nil {
		return nil, "invalid_response_envelope"
	}
	if upstream, ok := envelope["error"]; ok && string(upstream) != "null" {
		return nil, "upstream_error"
	}
	choices, ok := envelope["choices"]
	if !ok {
		return nil, "unsupported_response"
	}
	var items []map[string]json.RawMessage
	if json.Unmarshal(choices, &items) != nil {
		return nil, "unsupported_response"
	}
	result := &compilerTraceResponse{}
	selected := make([]map[string]json.RawMessage, 0, len(items))
	for _, item := range items {
		if item == nil {
			return nil, "unsupported_response"
		}
		for key, raw := range item {
			switch key {
			case "message", "finish_reason", "index", "logprobs":
			default:
				if string(raw) != "null" {
					return nil, "unsupported_response"
				}
			}
		}
		fields := make(map[string]json.RawMessage, 4)
		if raw := item["finish_reason"]; raw != nil {
			fields["finish_reason"] = raw
		}
		if raw := item["message"]; raw != nil {
			var message map[string]json.RawMessage
			if json.Unmarshal(raw, &message) != nil {
				return nil, "unsupported_response"
			}
			for key, value := range message {
				switch key {
				case "content", "reasoning_content", "reasoning":
					fields[key] = value
				case "role":
				default:
					if string(value) != "null" {
						return nil, "unsupported_response"
					}
				}
			}
		}
		for _, raw := range fields {
			if !isTraceText(raw) {
				return nil, "unsupported_response"
			}
			if traceJSONContainsSecret(raw, secrets) {
				return nil, "credential_omitted"
			}
			if traceJSONContainsSecret(raw, images) {
				return nil, "image_content_omitted"
			}
		}
		selected = append(selected, fields)
	}
	if string(choices) == "null" {
		result.Choices = choices
	} else {
		encoded, err := json.Marshal(selected)
		if err != nil {
			return nil, "serialization_error"
		}
		result.Choices = encoded
	}
	if raw, present := envelope["usage"]; present {
		var usage map[string]json.RawMessage
		if json.Unmarshal(raw, &usage) != nil {
			return nil, "unsupported_response"
		}
		reported := make(map[string]json.RawMessage)
		for _, key := range []string{"prompt_tokens", "completion_tokens", "total_tokens", "input_tokens", "output_tokens"} {
			if raw, present := usage[key]; present {
				var value *int64
				if json.Unmarshal(raw, &value) != nil {
					return nil, "unsupported_response"
				}
				reported[key] = raw
			}
		}
		if string(raw) == "null" {
			result.Usage = raw
		} else {
			encoded, err := json.Marshal(reported)
			if err != nil {
				return nil, "serialization_error"
			}
			result.Usage = encoded
		}
	}
	return result, "captured"
}

func compilerTraceSecrets(req *http.Request, apiConfig *APIConfig) []string {
	var values []string
	if apiConfig != nil && apiConfig.ApiKey != nil {
		values = append(values, *apiConfig.ApiKey)
	}
	for key, headers := range req.Header {
		if !isTraceCredentialName(key) {
			continue
		}
		for _, value := range headers {
			values = append(values, value)
			if _, token, found := strings.Cut(value, " "); found {
				values = append(values, token)
			}
		}
	}
	if req.URL.User != nil {
		password, _ := req.URL.User.Password()
		values = append(values, req.URL.User.Username(), password)
		if req.Header.Get("Authorization") == "" {
			encoded := base64.StdEncoding.EncodeToString([]byte(req.URL.User.Username() + ":" + password))
			values = append(values, "Basic "+encoded, encoded)
		}
	}
	for key, valuesForKey := range req.URL.Query() {
		if isTraceCredentialName(key) {
			values = append(values, valuesForKey...)
		}
	}
	return values
}

func isTraceCredentialName(name string) bool {
	name = strings.ToLower(name)
	for _, fragment := range []string{"auth", "key", "secret", "token", "signature", "password", "credential", "cookie"} {
		if strings.Contains(name, fragment) {
			return true
		}
	}
	return false
}

func traceContainsSecret(text string, secrets []string) bool {
	for _, secret := range secrets {
		if secret = strings.TrimSpace(secret); secret != "" && strings.Contains(text, secret) {
			return true
		}
	}
	return false
}

func traceJSONContainsSecret(raw json.RawMessage, secrets []string) bool {
	if len(secrets) == 0 || len(raw) == 0 {
		return false
	}
	// Compare decoded strings as well as the encoded bytes so JSON escapes
	// cannot hide a configured credential.
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	for {
		token, err := decoder.Token()
		if err != nil {
			return false
		}
		if value, ok := token.(string); ok && traceContainsSecret(value, secrets) {
			return true
		}
	}
}
