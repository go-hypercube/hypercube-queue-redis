package redisqueue

import (
	"context"
	"errors"
	"testing"

	"github.com/go-hypercube/go-hypercube/queue"
)

// TestBatchExplicitCancellationOverridesBackendDeadline preserves cancellation published as an item completes.
func TestBatchExplicitCancellationOverridesBackendDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	q := New(nil)
	err := q.batch(ctx, []*queue.Message{{QueueName: "jobs"}}, func(*queue.Message) error {
		cancel()
		return context.DeadlineExceeded
	})
	if !errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("batch cancellation = %v, want explicit caller cancellation", err)
	}
}
