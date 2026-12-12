package models

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestOpenAICompatibleCompilerTimeout(t *testing.T) {
	withTestTimeouts(t, 50*time.Millisecond, time.Second)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(150 * time.Millisecond):
			_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}]}`)
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	model := NewOpenAIAPICompatibleModel(map[string]string{"default": srv.URL}, URLSuffix{Chat: "chat/completions"})
	call := func(ctx context.Context) error {
		_, err := model.ChatWithMessages(ctx, "test", []Message{{Role: "user", Content: "hi"}}, &APIConfig{}, nil, nil)
		return err
	}

	t.Run("compiler completes beyond provider default", func(t *testing.T) {
		if err := call(WithCompilerChatTimeout(t.Context(), time.Second)); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("unrelated request retains provider default", func(t *testing.T) {
		if err := call(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("error = %v, want deadline exceeded", err)
		}
	})
	t.Run("other provider ignores compiler budget", func(t *testing.T) {
		other := NewVllmModel(map[string]string{"default": srv.URL}, URLSuffix{Chat: "chat/completions"})
		_, err := other.ChatWithMessages(WithCompilerChatTimeout(t.Context(), time.Second), "test", []Message{{Role: "user", Content: "hi"}}, &APIConfig{}, nil, nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("error = %v, want deadline exceeded", err)
		}
	})
	t.Run("configured deadline", func(t *testing.T) {
		if err := call(WithCompilerChatTimeout(t.Context(), 30*time.Millisecond)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("error = %v, want deadline exceeded", err)
		}
	})
	t.Run("earlier parent deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		defer cancel()
		if err := call(WithCompilerChatTimeout(ctx, time.Second)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("error = %v, want deadline exceeded", err)
		}
	})
	t.Run("parent cancellation", func(t *testing.T) {
		started := make(chan struct{})
		serverCanceled := make(chan struct{})
		release := make(chan struct{})
		blocked := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if _, err := io.Copy(io.Discard, r.Body); err != nil {
				return
			}
			close(started)
			select {
			case <-r.Context().Done():
				close(serverCanceled)
			case <-release:
			}
		}))
		defer func() {
			close(release)
			blocked.CloseClientConnections()
			blocked.Close()
		}()
		model := NewOpenAIAPICompatibleModel(map[string]string{"default": blocked.URL}, URLSuffix{Chat: "chat/completions"})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := model.ChatWithMessages(WithCompilerChatTimeout(ctx, time.Second), "test", []Message{{Role: "user", Content: "hi"}}, &APIConfig{}, nil, nil)
			done <- err
		}()
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("request did not reach server")
		}
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("error = %v, want canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("client did not return after cancellation")
		}
		select {
		case <-serverCanceled:
		case <-time.After(2 * time.Second):
			t.Fatal("server did not observe request cancellation")
		}
	})
}
