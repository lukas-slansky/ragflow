package common

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"regexp"
	"strings"
	"time"

	"github.com/kaptinlin/jsonrepair"

	"ragflow/internal/agent/runtime"
	"ragflow/internal/common"
)

// jsonRetryMax is how many times a non-JSON (or otherwise transiently failed)
// LLM reply is retried before GenJSON gives up. The highest-frequency LLM
// integration must not drop a knowledge unit on a single formatting hiccup, so
// a one-off malformed reply triggers a fresh LLM call instead of an immediate
// failure.
const jsonRetryMax = 5

// jsonRetryDelay is the initial exponential-backoff delay between retries.
const jsonRetryDelay = 2 * time.Second

// fencedJSONRE matches a ```json ... ``` or ``` ... ``` fenced block. Models
// frequently wrap JSON in such fences even when JSONMode is requested, which
// previously slipped through as an unparseable "_raw" payload and was silently
// dropped by the extraction parser (a data-loss path). We strip the fence and
// retry before giving up.
var fencedJSONRE = regexp.MustCompile("(?s)```(?:json)?\\s*(.*?)\\s*```")

// retryDelayCtxKey carries a test-only override for jsonRetryDelay. Production
// code never sets it, so the real backoff budget is preserved at runtime.
type retryDelayCtxKey struct{}

// WithRetryDelay returns a ctx that makes GenJSON use d as the initial
// exponential-backoff delay instead of jsonRetryDelay. It exists so tests that
// exercise the LLM-failure retry path need not wait out the real ~60s budget
// per failed call. Pass 0 or a negative value to keep the default.
func WithRetryDelay(ctx context.Context, d time.Duration) context.Context {
	return context.WithValue(ctx, retryDelayCtxKey{}, d)
}

func RetryDelayFromCtx(ctx context.Context) (time.Duration, bool) {
	d, ok := ctx.Value(retryDelayCtxKey{}).(time.Duration)
	return d, ok && d > 0
}

// GenJSON dispatches a chat call in JSON mode and parses the response into a
// map. It first tries the raw content, then a fenced ```json ... ``` block the
// model may have wrapped around the JSON, and finally the outermost {...} span
// (handles "Here is the JSON: {...}" prose). A genuine parse failure is
// returned as an error (NOT a silent {"_raw": ...}) so the caller fails loudly
// or retries rather than silently dropping the extraction — the
// highest-frequency LLM integration must not lose knowledge units on a
// formatting hiccup.
// GenJSON asks the model for a JSON reply and parses it. retryMax is an
// optional override for jsonRetryMax: pass 0 to disable retries entirely
// (used where the caller already budgets external calls itself, e.g. the
// entity-merge disambiguator — retrying there would blow through the budget).
func GenJSON(ctx context.Context, chat ChatInvoker, req ChatRequest, retryMax ...int) (map[string]any, error) {
	return genJSON(ctx, chat, req, tryUnmarshalJSONErr, retryMax...)
}

// GenJSONOrArray behaves like GenJSON, except top-level JSON arrays [...] are
// accepted and wrapped into {"items": [...]} for callers whose contract is a
// homogeneous item list.
func GenJSONOrArray(ctx context.Context, chat ChatInvoker, req ChatRequest, retryMax ...int) (map[string]any, error) {
	return genJSON(ctx, chat, req, tryUnmarshalJSONOrArrayErr, retryMax...)
}

func genJSON(ctx context.Context, chat ChatInvoker, req ChatRequest, unmarshalFn func(string) (map[string]any, error), retryMax ...int) (_ map[string]any, resultErr error) {
	ctx, finish := BeginChat(ctx)
	defer func() { finish(resultErr) }()
	maxRetries := jsonRetryMax
	if len(retryMax) > 0 {
		maxRetries = retryMax[0]
	}
	req.JSONMode = true
	// GenJSON owns retries for both transport failures and malformed JSON. Tell
	// the production ChatInvoker to make exactly one provider request per outer
	// GenJSON attempt, avoiding multiplicative nested retries.
	req.DisableRetry = true
	var lastErr error
	// baseDelay is the (possibly test-overridden) initial delay; the capped
	// exponential backoff recomputes every attempt from this same base.
	baseDelay := jsonRetryDelay
	if d, ok := RetryDelayFromCtx(ctx); ok {
		baseDelay = d
	}
	failureReporter := RetryFailureReporter{}
	for attempt := 0; attempt <= maxRetries; attempt++ {
		resp, err := chat.Chat(WithJSONAttempt(ctx, attempt+1), req)
		category := "malformed_json"
		if err != nil {
			category = chatErrorCategory(ctx, err)
			// Permanent chat errors (auth, unknown model, context-length,
			// cancelled ctx) cannot succeed on a retry; escape immediately.
			var lengthErr *OutputLengthError
			if errors.As(err, &lengthErr) || !common.IsTransientError(err) {
				recordJSONAttempt(ctx, attempt+1, category, err, false)
				if message, ok := failureReporter.FailureMessage(attempt+1, maxRetries+1, 0, err, true); ok {
					runtime.ReportProgressMessage(ctx, "Compiler", message)
				}
				return nil, err
			}
			// Transient chat failure (timeout / transport / provider); retry
			// with a fresh LLM call.
			lastErr = err
		} else {
			if resp != nil && resp.FinishReason == "length" {
				err := &OutputLengthError{}
				recordJSONAttempt(ctx, attempt+1, "output_length", err, false)
				return nil, err
			}
			if repaired, repairErr := RepairJSONText(resp.Content); repairErr == nil {
				if m, unmarshalErr := unmarshalFn(repaired); unmarshalErr == nil {
					recordJSONAttempt(ctx, attempt+1, "none", nil, false)
					if message, ok := failureReporter.RecoveryMessage(attempt + 1); ok {
						runtime.ReportProgressMessage(ctx, "Compiler", message)
					}
					return m, nil
				}
			} else {
				candidates := jsonCandidates(resp.Content)
				for _, candidate := range candidates {
					if m, err := unmarshalFn(candidate); err == nil {
						recordJSONAttempt(ctx, attempt+1, "none", nil, false)
						return m, nil
					}
				}
			}
			lastErr = fmt.Errorf("knowledge_compiler: LLM response is not parseable JSON (%d bytes)", len(resp.Content))
		}
		recordJSONAttempt(ctx, attempt+1, category, lastErr, attempt < maxRetries && ctx.Err() == nil)
		if attempt == maxRetries {
			if message, ok := failureReporter.FailureMessage(attempt+1, maxRetries+1, 0, lastErr, true); ok {
				runtime.ReportProgressMessage(ctx, "Compiler", message)
			}
			break
		}
		// Compute the capped delay for the current attempt (1-indexed:
		// attempt 0 -> baseDelay) before reporting and sleeping, so the
		// progress message names the wait the caller is about to take.
		d := common.ExponentialBackoff(baseDelay, time.Minute, attempt+1)
		if message, ok := failureReporter.FailureMessage(attempt+1, maxRetries+1, d, lastErr, false); ok {
			runtime.ReportProgressMessage(ctx, "Compiler", message)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(d + time.Duration(rand.Int63n(int64(d/2)+1))):
			// Jittered backoff so concurrent GenJSON jobs (parallel wiki/plan
			// batches) do not back off in lockstep and pile up on the provider.
		}
	}
	return nil, lastErr
}

// RepairJSONText extracts and repairs a JSON object or array from an LLM response.
// It accepts plain JSON, fenced JSON, JSON surrounded by prose, and common
// malformed forms such as trailing commas or unquoted keys. The returned text
// is guaranteed to be a valid JSON object or array.
func RepairJSONText(s string) (string, error) {
	s = common.StripThinkTrailing(s)
	var lastErr error
	for _, candidate := range jsonCandidates(s) {
		candidate = strings.TrimSpace(candidate)
		if candidate == "" {
			lastErr = fmt.Errorf("empty JSON candidate")
			continue
		}
		if isJSONObjectOrArray(candidate) {
			return candidate, nil
		}
		repaired, err := jsonrepair.Repair(candidate)
		if err != nil {
			lastErr = err
			continue
		}
		if isJSONObjectOrArray(repaired) {
			return repaired, nil
		}
		lastErr = fmt.Errorf("repaired candidate is not a JSON object or array")
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no JSON candidate")
	}
	return "", lastErr
}

func isJSONObjectOrArray(s string) bool {
	s = strings.TrimSpace(s)
	if len(s) < 2 || (s[0] != '{' && s[0] != '[') {
		return false
	}
	return json.Valid([]byte(s))
}

// CompactError produces a bounded, single-line error suitable for progress
// messages. Provider errors may contain credentials, so redact common secret
// fields and API-key-shaped values before exposing the result to users.
func CompactError(err error) string {
	if err == nil {
		return "unknown error"
	}
	const maxLength = 1000
	message := strings.Join(strings.Fields(err.Error()), " ")
	message = errorCredentialRE.ReplaceAllString(message, "$1=[REDACTED]")
	message = errorAPIKeyRE.ReplaceAllString(message, "[REDACTED]")
	if len(message) > maxLength {
		return message[:maxLength] + "..."
	}
	return message
}

var errorCredentialRE = regexp.MustCompile(`(?i)(api[-_ ]?key|access[-_ ]?token|authorization|password|secret)\s*["']?\s*[:=]\s*["']?[^,\s}"']+`)
var errorAPIKeyRE = regexp.MustCompile(`\bsk-[A-Za-z0-9_-]+`)

// jsonCandidates yields progressively "cleaned" versions of an LLM reply that
// may contain JSON: the raw text, a fenced ```json ... ``` block, and the
// outermost {...} span.
func jsonCandidates(s string) []string {
	cands := []string{s}
	if loc := fencedJSONRE.FindStringSubmatch(s); len(loc) == 2 {
		cands = append(cands, loc[1])
	}
	if i := strings.Index(s, "{"); i >= 0 {
		if j := strings.LastIndex(s, "}"); j > i {
			cands = append(cands, s[i:j+1])
		}
	}
	if i := strings.Index(s, "["); i >= 0 {
		if j := strings.LastIndex(s, "]"); j > i {
			cands = append(cands, s[i:j+1])
		}
	}
	return cands
}

func tryUnmarshalJSON(s string) (map[string]any, bool) {
	m, err := tryUnmarshalJSONErr(s)
	return m, err == nil
}

func tryUnmarshalJSONErr(s string) (map[string]any, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, fmt.Errorf("empty candidate")
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		return nil, err
	}
	return m, nil
}

func tryUnmarshalJSONOrArrayErr(s string) (map[string]any, error) {
	if m, err := tryUnmarshalJSONErr(s); err == nil {
		return m, nil
	}
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, fmt.Errorf("empty candidate")
	}
	var arr []any
	if err := json.Unmarshal([]byte(s), &arr); err == nil {
		return map[string]any{"items": arr}, nil
	}
	return nil, fmt.Errorf("candidate is neither JSON object nor array")
}
