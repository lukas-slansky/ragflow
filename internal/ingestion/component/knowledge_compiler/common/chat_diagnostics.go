package common

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"time"

	appcommon "ragflow/internal/common"
	"ragflow/internal/entity/models"

	"go.uber.org/zap"
)

type chatPhaseKey struct{}
type chatBatchKey struct{}
type chatTraceKey struct{}
type jsonAttemptKey struct{}

var diagnosticSequence atomic.Uint64

// NewDiagnosticID allocates a process-local log correlation ID.
func NewDiagnosticID() uint64 { return diagnosticSequence.Add(1) }

// WithChatPhase labels calls with a code-defined phase name.
func WithChatPhase(ctx context.Context, phase string) context.Context {
	return context.WithValue(ctx, chatPhaseKey{}, phase)
}

// WithChatBatch associates chat calls with the MAP batch that owns them.
func WithChatBatch(ctx context.Context, id uint64) context.Context {
	return context.WithValue(ctx, chatBatchKey{}, id)
}

// WithJSONAttempt associates an inference call with its JSON retry loop.
func WithJSONAttempt(ctx context.Context, attempt int) context.Context {
	return context.WithValue(ctx, jsonAttemptKey{}, attempt)
}

// TraceProviderAttempt attaches the next diagnostic attempt to the context used
// by the driver. RecordProviderAttempt logs its outcome when the call returns.
func TraceProviderAttempt(ctx context.Context, model *models.ChatModel) (context.Context, func()) {
	trace, ok := ctx.Value(chatTraceKey{}).(*chatTrace)
	if !ok {
		return ctx, func() {}
	}
	jsonAttempt, _ := ctx.Value(jsonAttemptKey{}).(int)
	return models.WithCompilerChatTrace(ctx, models.CompilerChatAttempt{
		ChatID: trace.id, Phase: trace.phase, BatchID: trace.batchID,
		Attempt: uint64(trace.attempts + 1), JSONAttempt: jsonAttempt,
	}, model)
}

type chatTrace struct {
	id       uint64
	phase    string
	batchID  uint64
	attempts int
}

func (t *chatTrace) fields() []zap.Field {
	fields := []zap.Field{zap.Uint64("chat_id", t.id), zap.String("phase", t.phase)}
	if t.batchID != 0 {
		fields = append(fields, zap.Uint64("batch_id", t.batchID))
	}
	return fields
}

// BeginChat starts a logical chat or joins the trace owned by GenJSON. A direct
// compiler chat owns its own trace, including retries and group failover.
func BeginChat(ctx context.Context) (context.Context, func(error)) {
	if ctx.Value(chatTraceKey{}) != nil {
		return ctx, func(error) {}
	}
	phase, _ := ctx.Value(chatPhaseKey{}).(string)
	if phase == "" {
		phase = "compile"
	}
	batchID, _ := ctx.Value(chatBatchKey{}).(uint64)
	trace := &chatTrace{id: NewDiagnosticID(), phase: phase, batchID: batchID}
	started := time.Now()
	return context.WithValue(ctx, chatTraceKey{}, trace), func(err error) {
		appcommon.Info("knowledge_compiler: chat finished", append(trace.fields(),
			zap.Duration("duration", time.Since(started)), zap.Int("provider_attempts", trace.attempts),
			zap.String("outcome", DiagnosticOutcome(ctx, err)),
		)...)
	}
}

// DiagnosticOutcome distinguishes a parent ending the work from an individual
// provider attempt timing out while the parent is still live.
func DiagnosticOutcome(ctx context.Context, err error) string {
	switch {
	case err == nil:
		return "success"
	case ctx.Err() != nil || errors.Is(err, context.Canceled):
		return "cancelled"
	default:
		return "failure"
	}
}

func chatErrorCategory(ctx context.Context, err error) string {
	var length *OutputLengthError
	var network net.Error
	switch {
	case err == nil:
		return "none"
	case DiagnosticOutcome(ctx, err) == "cancelled":
		return "cancellation"
	case errors.As(err, &length):
		return "output_length"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.As(err, &network):
		return "transport"
	case appcommon.IsTransientError(err):
		return "transient"
	default:
		return "permanent"
	}
}

// RecordProviderAttempt records an invocation before JSON parsing. Group
// failover and transport retries each count as separate provider attempts.
func RecordProviderAttempt(ctx context.Context, duration time.Duration, finishReason string, promptTokens, completionTokens *int, err error) {
	trace, ok := ctx.Value(chatTraceKey{}).(*chatTrace)
	if !ok {
		return
	}
	trace.attempts++
	fields := append(trace.fields(),
		zap.Int("attempt", trace.attempts), zap.Duration("duration", duration),
		zap.String("outcome", DiagnosticOutcome(ctx, err)), zap.String("category", chatErrorCategory(ctx, err)),
	)
	switch finishReason {
	case "stop", "length":
		fields = append(fields, zap.String("finish_reason", finishReason))
	}
	if promptTokens != nil {
		fields = append(fields, zap.Int("prompt_tokens", *promptTokens))
	}
	if completionTokens != nil {
		fields = append(fields, zap.Int("completion_tokens", *completionTokens))
	}
	appcommon.Info("knowledge_compiler: provider attempt finished", fields...)
}

func recordJSONAttempt(ctx context.Context, attempt int, category string, err error, retry bool) {
	trace := ctx.Value(chatTraceKey{}).(*chatTrace)
	appcommon.Info("knowledge_compiler: JSON attempt finished", append(trace.fields(),
		zap.Int("attempt", attempt), zap.String("outcome", DiagnosticOutcome(ctx, err)),
		zap.String("category", category), zap.Bool("retry_planned", retry),
	)...)
}
