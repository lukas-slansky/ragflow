package models

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"ragflow/internal/common"

	"go.uber.org/zap"
)

const (
	compilerTraceDirEnv      = "KNOWLEDGE_COMPILER_TRACE_DIR"
	compilerTraceRecordLimit = 1 << 20
	compilerTraceFileLimit   = 64 << 20
	compilerTraceQueueSize   = 16
)

var compilerTrace = sync.OnceValue(func() *compilerTraceSink {
	dir := strings.TrimSpace(common.GetEnv(compilerTraceDirEnv))
	if dir == "" {
		return nil
	}
	sink := newCompilerTraceSink(compilerTraceFileLimit)
	go sink.open(dir)
	return sink
})

type compilerTraceSink struct {
	mu      sync.Mutex
	queue   chan []byte
	slots   chan struct{}
	limit   int64
	stopped atomic.Bool
	dropped atomic.Uint64
}

func newCompilerTraceSink(limit int64) *compilerTraceSink {
	return &compilerTraceSink{
		queue: make(chan []byte, compilerTraceQueueSize),
		slots: make(chan struct{}, compilerTraceQueueSize),
		limit: limit,
	}
}

func (s *compilerTraceSink) open(dir string) {
	dir = filepath.Clean(dir)
	info, err := os.Lstat(dir)
	if !filepath.IsAbs(dir) || err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		s.stop("invalid_directory")
		return
	}
	file, err := os.CreateTemp(dir, "knowledge-compiler-*.jsonl")
	if err != nil {
		s.stop("open_failed")
		return
	}
	defer file.Close()
	s.write(file)
}

func (s *compilerTraceSink) stop(reason string) {
	s.mu.Lock()
	s.stopped.Store(true)
	draining := true
	for draining {
		select {
		case <-s.queue:
			s.release()
		default:
			draining = false
		}
	}
	s.mu.Unlock()
	common.Warn("knowledge_compiler: inference tracing stopped", zap.String("reason", reason),
		zap.Uint64("queue_drops", s.dropped.Load()))
}

// tryReserve bounds captures in progress and records waiting for disk together.
func (s *compilerTraceSink) tryReserve() bool {
	if s.stopped.Load() {
		return false
	}
	select {
	case s.slots <- struct{}{}:
		return true
	default:
		s.dropped.Add(1)
		return false
	}
}

func (s *compilerTraceSink) release() { <-s.slots }

func (s *compilerTraceSink) submit(record compilerTraceRecord) {
	line, err := json.Marshal(record)
	if err != nil || len(line)+1 > compilerTraceRecordLimit {
		record.Messages, record.Generation, record.Response = nil, nil, nil
		record.RequestStatus, record.ResponseStatus = "record_omitted", "record_omitted"
		line, err = json.Marshal(record)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil || len(line)+1 > compilerTraceRecordLimit || s.stopped.Load() {
		s.release()
		return
	}
	// Each queued record owns a slot, so a producer with a slot can always send.
	s.queue <- append(line, '\n')
}

func (s *compilerTraceSink) write(file *os.File) {
	var written int64
	dropWarning := false
	for line := range s.queue {
		if !dropWarning && s.dropped.Load() != 0 {
			common.Warn("knowledge_compiler: inference trace records dropped", zap.String("reason", "queue_full"))
			dropWarning = true
		}
		size := int64(len(line))
		if size > s.limit-written {
			s.release()
			s.stop("file_limit")
			return
		}
		n, err := file.Write(line)
		s.release()
		if err != nil || n != len(line) {
			if n > 0 {
				_ = file.Truncate(written)
			}
			s.stop("write_failed")
			return
		}
		written += size
		if written == s.limit {
			s.stop("file_limit")
			return
		}
	}
}
