package common

import (
	"testing"
	"time"
)

func TestKnowledgeCompilerChatTimeout(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  time.Duration
	}{
		{"", 20 * time.Minute},
		{"60m", time.Hour},
		{"invalid", 20 * time.Minute},
		{"0", 20 * time.Minute},
		{"-1m", 20 * time.Minute},
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv(EnvKnowledgeCompilerChatTimeout, tc.value)
			if got := KnowledgeCompilerChatTimeout(); got != tc.want {
				t.Fatalf("timeout = %v, want %v", got, tc.want)
			}
		})
	}
}
