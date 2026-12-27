package redisqueue_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/queue"
	redisqueue "github.com/go-hypercube/hypercube-queue-redis"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// TestBackendContextErrorsRemainDetectableBeforeContextTimerFires preserves explicit cancellation as an operation-wide failure.
func TestBackendContextErrorsRemainDetectableBeforeContextTimerFires(t *testing.T) {
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(cause.Error(), func(t *testing.T) {
			f := newTestQueue(t)
			ctx := context.Background()
			require.NoError(t, f.q.Push(ctx, &queue.Message{QueueName: "jobs"}))
			delivery := popOne(t, f.q, "jobs")
			client := &contextFailureClient{UniversalClient: f.client, err: fmt.Errorf("backend wait: %w", cause)}
			q := redisqueue.New(client, redisqueue.WithKeyPrefix(f.prefix))
			for _, call := range []struct {
				name  string
				apply func() error
			}{
				{"Push", func() error { return q.Push(ctx, &queue.Message{QueueName: "jobs"}) }},
				{"Ack", func() error { return q.Ack(ctx, delivery) }},
				{"Retry", func() error { return q.Retry(ctx, delivery) }},
				{"DeadLetter", func() error { return q.DeadLetter(ctx, delivery) }},
			} {
				t.Run(call.name, func(t *testing.T) {
					err := call.apply()
					require.NoError(t, ctx.Err(), "simulate a backend observing cancellation before ctx.Err is published")
					require.ErrorIs(t, err, cause)
					var batch *queue.BatchError
					require.False(t, errors.As(err, &batch), "context failures are operation-wide")
				})
			}
			require.NoError(t, f.q.Ack(ctx, delivery))
		})
	}
}

// contextFailureClient returns a scripted error without starting backend I/O.
type contextFailureClient struct {
	// UniversalClient supplies unused client methods.
	redis.UniversalClient
	// err is the native script result cause.
	err error
	// before advances controlled state immediately before the result is returned.
	before func()
}

// EvalSha produces a completed script result at the controlled deadline boundary.
func (c *contextFailureClient) EvalSha(ctx context.Context, _ string, _ []string, _ ...any) *redis.Cmd {
	if c.before != nil {
		c.before()
	}
	result := redis.NewCmd(ctx)
	result.SetErr(c.err)
	return result
}

// delayedDeadlineContext exposes an elapsed I/O deadline before its context timer publishes Err.
type delayedDeadlineContext struct {
	// Context supplies uncanceled Done, Err and Value behavior.
	context.Context
	// deadline is changed by the scripted backend before returning its result.
	deadline atomic.Int64
	// bounded controls whether a caller deadline exists.
	bounded bool
	// published simulates the context timer publishing deadline expiry with the result.
	published atomic.Bool
}

// Deadline exposes the controlled caller deadline independently of Err.
func (c *delayedDeadlineContext) Deadline() (time.Time, bool) {
	return time.Unix(0, c.deadline.Load()), c.bounded
}

// Err publishes expiry independently of the scripted I/O timeout.
func (c *delayedDeadlineContext) Err() error {
	if c.published.Load() {
		return context.DeadlineExceeded
	}
	return c.Context.Err()
}

// TestScriptTimeoutDeadlineBoundary exercises native timeout normalization through maintenance and batch entry points.
func TestScriptTimeoutDeadlineBoundary(t *testing.T) {
	for _, operation := range []string{"PruneDeadLetters", "RunMaintenance", "Push"} {
		t.Run(operation, func(t *testing.T) {
			for _, scenario := range []string{"elapsed", "published-deadline", "earlier-backend-timeout", "no-deadline", "unrelated-error", "non-timeout-network-error", "wrapped-timeout"} {
				t.Run(scenario, func(t *testing.T) {
					ctx := &delayedDeadlineContext{Context: t.Context(), bounded: scenario != "no-deadline"}
					ctx.deadline.Store(time.Now().Add(time.Hour).UnixNano())
					native := &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}
					var cause error = native
					if scenario == "unrelated-error" {
						cause = errors.New("backend unavailable")
					}
					if scenario == "non-timeout-network-error" {
						native.Err = errors.New("connection reset")
					}
					if scenario == "wrapped-timeout" {
						cause = fmt.Errorf("script transport: %w", native)
					}
					client := &contextFailureClient{err: cause, before: func() {
						if scenario != "earlier-backend-timeout" {
							ctx.deadline.Store(time.Unix(1, 0).UnixNano())
						}
						ctx.published.Store(scenario == "published-deadline")
					}}
					q := redisqueue.New(client)
					var err error
					switch operation {
					case "PruneDeadLetters":
						_, err = q.PruneDeadLetters(ctx)
					case "RunMaintenance":
						err = q.RunMaintenance(ctx, time.Hour)
					case "Push":
						err = q.Push(ctx, &queue.Message{QueueName: "jobs"}, &queue.Message{QueueName: "jobs"})
					}
					if scenario == "published-deadline" {
						require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
					} else {
						require.NoError(t, ctx.Err(), "the context timer has not published cancellation")
					}
					elapsedTimeout := scenario == "elapsed" || scenario == "wrapped-timeout" || scenario == "published-deadline"
					var batch *queue.BatchError
					if operation == "Push" && !elapsedTimeout {
						require.ErrorAs(t, err, &batch)
						require.Len(t, batch.Failed, 2)
						for _, item := range batch.Failed {
							require.ErrorIs(t, item.Err, cause)
						}
					} else {
						require.False(t, errors.As(err, &batch), "deadline failures must be operation-wide")
						require.ErrorIs(t, err, cause)
						if scenario != "unrelated-error" {
							require.ErrorIs(t, err, native)
							var got *net.OpError
							require.ErrorAs(t, err, &got)
							require.Same(t, native, got)
						}
					}
					if elapsedTimeout {
						require.ErrorIs(t, err, context.DeadlineExceeded)
					} else {
						require.NotErrorIs(t, err, context.DeadlineExceeded)
					}
				})
			}
		})
	}
}
