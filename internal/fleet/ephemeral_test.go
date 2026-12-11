// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fleet_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCollectorBoundedConcurrencyAndPartialFailures(t *testing.T) {
	contexts := make([]string, 20)
	for i := range contexts {
		contexts[i] = fmt.Sprintf("c-%02d", i)
	}
	f, _ := setup(t, fleet.Options{Concurrency: 8}, contexts...)
	require.NoError(t, f.Dial(context.Background(), contexts...))

	var inFlight, maxInFlight atomic.Int32
	c := fleet.NewCollector[string](4, 60*time.Millisecond)
	sum := c.Collect(context.Background(), f.Sessions(), func(ctx context.Context, s *fleet.Session) (string, error) {
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}

		switch s.Name() {
		case "c-03":
			return "", errors.New("boom")
		case "c-07":
			<-ctx.Done()
			return "", ctx.Err()
		default:
			time.Sleep(5 * time.Millisecond)
			return string(s.Name()), nil
		}
	})

	assert.LessOrEqual(t, int(maxInFlight.Load()), 4, "must respect concurrency bound")
	assert.Len(t, sum.Results, 20)
	assert.True(t, sum.HasFailures())
	assert.Len(t, sum.Failures, 2)
	assert.Len(t, sum.OK(), 18)

	assert.Equal(t, "c-03", string(sum.Results[3].Cluster))
	require.Error(t, sum.Results[3].Err)
	assert.False(t, sum.Results[3].TimedOut)

	assert.Equal(t, "c-07", string(sum.Results[7].Cluster))
	require.Error(t, sum.Results[7].Err)
	assert.True(t, sum.Results[7].TimedOut)
}

func TestDialAsyncEventsAndReconcile(t *testing.T) {
	gate := make(chan struct{})
	f, _ := setup(t, fleet.Options{
		Concurrency: 2,
		Dialer: func(ctx context.Context, cfg *client.Config) (client.Connection, error) {
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return client.NewConnection(cfg, slog.Default())
		},
	}, "a", "b", "c")

	var (
		mu     sync.Mutex
		events []fleet.Event
	)
	unsub := f.Subscribe(func(ev fleet.Event) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	})
	defer unsub()

	// DialAsync returns immediately while dials are gated.
	require.NoError(t, f.DialAsync(context.Background(), "a", "b"))
	sum := f.Summary()
	assert.Equal(t, 2, sum.Total)
	assert.Equal(t, 2, sum.Connecting)

	// Unblock dials and wait for both to become Live.
	close(gate)
	require.Eventually(t, func() bool {
		return f.Summary().Live == 2
	}, 2*time.Second, 10*time.Millisecond)

	// Mark "a" as Syncing, then Stale, and verify Summary & events.
	sa, ok := f.Get("a")
	require.True(t, ok)
	sa.MarkSyncing()
	assert.Equal(t, 1, f.Summary().Syncing)
	sa.MarkStale(errors.New("lagging"))
	assert.Equal(t, 1, f.Summary().Stale)

	// Reconcile to ["b", "c"]: "a" is evicted, "b" stays Live, "c" is added & becomes Live.
	require.NoError(t, f.Reconcile(context.Background(), []string{"b", "c"}))
	require.Eventually(t, func() bool {
		s := f.Summary()
		return s.Total == 2 && s.Live == 2
	}, 2*time.Second, 10*time.Millisecond)

	_, hasA := f.Get("a")
	assert.False(t, hasA)
	_, hasB := f.Get("b")
	assert.True(t, hasB)
	_, hasC := f.Get("c")
	assert.True(t, hasC)

	mu.Lock()
	defer mu.Unlock()
	var added, changed, removed int
	for _, ev := range events {
		switch ev.Kind {
		case fleet.EventAdded:
			added++
		case fleet.EventStateChanged:
			changed++
		case fleet.EventRemoved:
			removed++
		}
	}
	assert.Equal(t, 3, added)
	assert.GreaterOrEqual(t, changed, 3)
	assert.Equal(t, 1, removed)
}

func TestDialAsyncCloseNoGoroutineLeak(t *testing.T) {
	contexts := make([]string, 30)
	for i := range contexts {
		contexts[i] = fmt.Sprintf("ephemeral-%02d", i)
	}
	f, _ := setup(t, fleet.Options{
		Concurrency: 4,
		DialTimeout: 5 * time.Second,
		Dialer: func(ctx context.Context, _ *client.Config) (client.Connection, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}, contexts...)
	baseGoroutines := runtime.NumGoroutine()
	require.NoError(t, f.DialAsync(context.Background(), contexts...))
	time.Sleep(20 * time.Millisecond)
	f.Close()

	require.Eventually(t, func() bool {
		return runtime.NumGoroutine() <= baseGoroutines+4
	}, 2*time.Second, 20*time.Millisecond, "goroutines should not leak after Fleet.Close()")
}

func TestReconcileUnknownContextKeepsFleet(t *testing.T) {
	f, _ := setup(t, fleet.Options{}, "a", "b")
	require.NoError(t, f.Dial(context.Background(), "a", "b"))

	err := f.Reconcile(context.Background(), []string{"typo"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "typo")
	assert.Len(t, f.Sessions(), 2, "a bad desired set must not evict working sessions")
}

func TestAsyncAfterCloseStartsNothing(t *testing.T) {
	var dials atomic.Int32
	f, _ := setup(t, fleet.Options{
		Dialer: func(_ context.Context, _ *client.Config) (client.Connection, error) {
			dials.Add(1)
			return nil, errors.New("must not dial")
		},
	}, "a")
	f.Close()

	err := f.DialAsync(context.Background(), "a")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "closed")
	err = f.RedialAsync(context.Background(), "a")
	require.Error(t, err)
	time.Sleep(20 * time.Millisecond)
	assert.Zero(t, dials.Load())
}
