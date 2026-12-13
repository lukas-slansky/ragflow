package models

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"strings"
)

// ParserVisionTrace joins a provider attempt to a parser run and an image item.
type ParserVisionTrace struct {
	TaskID      string `json:"task_id,omitempty"`
	RunID       string `json:"run_id,omitempty"`
	DocID       string `json:"doc_id,omitempty"`
	Item        int    `json:"item_index"`
	ImageWidth  int    `json:"-"`
	ImageHeight int    `json:"-"`
}

// WithParserVisionTrace opts a parser image attempt into the shared inference trace.
func WithParserVisionTrace(ctx context.Context, phase string, attempt uint64, item ParserVisionTrace, model *ChatModel) (context.Context, func(error)) {
	var secrets []string
	if model != nil && model.APIConfig != nil && model.APIConfig.ApiKey != nil {
		secrets = []string{*model.APIConfig.ApiKey}
	}
	return withInferenceTrace(ctx, compilerTraceRecord{
		CompilerChatAttempt: CompilerChatAttempt{Phase: phase, Attempt: attempt},
		ParserVision:        item.sanitized(secrets),
	}, model)
}

func (item ParserVisionTrace) sanitized(secrets []string) *ParserVisionTrace {
	for _, id := range []*string{&item.TaskID, &item.RunID, &item.DocID} {
		if len(*id) > 128 || strings.IndexFunc(*id, func(r rune) bool {
			return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == ':')
		}) >= 0 || traceContainsSecret(*id, secrets) {
			*id = ""
		}
	}
	return &item
}

func visionTraceErrorKind(err error) string {
	var networkErr net.Error
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &networkErr) && networkErr.Timeout():
		return "timeout"
	default:
		return "error"
	}
}

type visionTraceImage struct {
	Omitted     bool   `json:"omitted"`
	Source      string `json:"source"`
	MIME        string `json:"mime_type,omitempty"`
	Width       int    `json:"width,omitempty"`
	Height      int    `json:"height,omitempty"`
	EncodedSize int    `json:"encoded_bytes,omitempty"`
}

// captureVisionRequest projects the parser's single-image chat shape from the
// driver-built request. A large image never enters the trace encoder.
func (r *compilerTraceRecord) captureVisionRequest(body map[string]any, secrets []string) ([]string, []string) {
	r.RequestStatus = "unsupported_request"
	messages, ok := body["messages"].([]map[string]any)
	if !ok || len(messages) != 1 || len(messages[0]) != 2 || messages[0]["role"] != "user" {
		return nil, secrets
	}
	parts, ok := messages[0]["content"].([]any)
	if !ok || len(parts) != 2 {
		return nil, secrets
	}
	text, textOK := parts[0].(map[string]any)
	imagePart, imageOK := parts[1].(map[string]any)
	if !textOK || !imageOK || len(text) != 2 || len(imagePart) != 2 || text["type"] != "text" || imagePart["type"] != "image_url" {
		return nil, secrets
	}
	prompt, promptOK := text["text"].(string)
	imageURL, urlOK := imagePart["image_url"].(map[string]any)
	if !promptOK || !urlOK || len(imageURL) != 1 {
		return nil, secrets
	}
	reference, ok := imageURL["url"].(string)
	if !ok || reference == "" {
		return nil, secrets
	}
	image, payload := visionTraceImageMetadata(reference)
	if image.Source == "inline" && r.ParserVision.ImageWidth > 0 && r.ParserVision.ImageHeight > 0 {
		image.Width, image.Height = r.ParserVision.ImageWidth, r.ParserVision.ImageHeight
	}
	images := []string{reference, payload}
	if image.Source == "remote" {
		credentials, ok := remoteImageTraceCredentials(reference)
		if !ok {
			r.Model = ""
			r.ParserVision = &ParserVisionTrace{Item: r.ParserVision.Item}
			r.RequestStatus = "image_omission_unverified"
			return nil, secrets
		}
		secrets = append(secrets, credentials...)
		r.ParserVision = r.ParserVision.sanitized(credentials)
	}
	if traceContainsSecret(r.Model, images) || traceContainsSecret(r.Model, secrets) {
		r.Model = ""
	}
	if len(prompt) > compilerTraceRecordLimit {
		r.RequestStatus = "size_limit"
		return images, secrets
	}
	safeMessages := []map[string]any{{
		"role": "user",
		"content": []map[string]any{
			{"type": "text", "text": prompt},
			{"type": "image_url", "image": image},
		},
	}}
	fields := make(map[string]json.RawMessage, len(body))
	remaining := compilerTraceRecordLimit
	for key, value := range body {
		if key == "messages" {
			value = safeMessages
		}
		raw, err := json.Marshal(value)
		if err != nil {
			return images, secrets
		}
		remaining -= len(key) + len(raw)
		if remaining < 0 {
			r.RequestStatus = "size_limit"
			return images, secrets
		}
		fields[key] = raw
	}
	r.captureRequestFields(fields, secrets, images)
	if r.RequestStatus == "captured" {
		r.RequestStatus = "captured_images_omitted"
	}
	return images, secrets
}

func remoteImageTraceCredentials(reference string) ([]string, bool) {
	const maxReferenceBytes = 8 << 10
	const maxQueryFields = 32
	if len(reference) > maxReferenceBytes {
		return nil, false
	}
	parsed, err := url.Parse(reference)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "https" && parsed.Scheme != "http") {
		return nil, false
	}
	var credentials []string
	if parsed.User != nil {
		password, _ := parsed.User.Password()
		credentials = append(credentials, parsed.User.Username(), password)
		_, authority, _ := strings.Cut(reference, "://")
		if end := strings.IndexAny(authority, "/?#"); end >= 0 {
			authority = authority[:end]
		}
		at := strings.LastIndexByte(authority, '@')
		if at < 0 {
			return nil, false
		}
		userinfo := authority[:at]
		user, password, _ := strings.Cut(userinfo, ":")
		credentials = append(credentials, user, password)
	}
	if strings.ContainsRune(parsed.RawQuery, ';') || strings.Count(parsed.RawQuery, "&") >= maxQueryFields {
		return nil, false
	}
	for field := range strings.SplitSeq(parsed.RawQuery, "&") {
		_, raw, found := strings.Cut(field, "=")
		if !found || raw == "" {
			continue
		}
		value, err := url.QueryUnescape(raw)
		if err != nil {
			return nil, false
		}
		credentials = append(credentials, raw, value)
	}
	return credentials, true
}

func visionTraceImageMetadata(raw string) (visionTraceImage, string) {
	metadata := visionTraceImage{Omitted: true, Source: "remote"}
	if !strings.HasPrefix(strings.ToLower(raw[:min(len(raw), 5)]), "data:") {
		return metadata, ""
	}
	metadata.Source = "inline"
	header, payload, ok := strings.Cut(raw, ",")
	if !ok {
		return metadata, ""
	}
	metadata.EncodedSize = len(payload)
	if len(header) > 64 {
		return metadata, payload
	}
	mime, ok := strings.CutSuffix(strings.ToLower(header[5:]), ";base64")
	if !ok {
		return metadata, payload
	}
	switch mime {
	case "image/png", "image/jpeg", "image/gif", "image/webp", "image/tiff", "image/bmp":
		metadata.MIME = mime
	}
	return metadata, payload
}
