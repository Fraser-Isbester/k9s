// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fleet

import (
	"context"
	"errors"
	"sync"
	"time"
)

const (
	defaultCollectorConcurrency = 16
	defaultCollectorTimeout     = 5 * time.Second
)

// CollectResult holds the outcome of a fan-out operation for one cluster.
type CollectResult[T any] struct {
	Cluster  ClusterName
	Session  *Session
	Value    T
	Err      error
	TimedOut bool
	Duration time.Duration
}

// CollectSummary aggregates the outcomes of a Collector run.
type CollectSummary[T any] struct {
	Results  []CollectResult[T]
	Failures []CollectResult[T]
}

// OK returns only the results that succeeded without error.
func (s CollectSummary[T]) OK() []CollectResult[T] {
	ok := make([]CollectResult[T], 0, len(s.Results)-len(s.Failures))
	for _, r := range s.Results {
		if r.Err == nil {
			ok = append(ok, r)
		}
	}

	return ok
}

// HasFailures reports whether at least one cluster failed or timed out.
func (s CollectSummary[T]) HasFailures() bool {
	return len(s.Failures) > 0
}

// Collector runs a per-cluster function across a set of sessions with bounded
// concurrency, per-cluster timeouts, and partial-failure tracking.
type Collector[T any] struct {
	Concurrency int
	Timeout     time.Duration
}

// NewCollector returns a Collector with the given concurrency limit and
// per-cluster timeout. Zero/negative values fall back to defaults (16, 5s).
func NewCollector[T any](concurrency int, timeout time.Duration) *Collector[T] {
	if concurrency < 1 {
		concurrency = defaultCollectorConcurrency
	}
	if timeout <= 0 {
		timeout = defaultCollectorTimeout
	}

	return &Collector[T]{
		Concurrency: concurrency,
		Timeout:     timeout,
	}
}

// Collect runs fn across sessions using a bounded worker pool and per-cluster
// timeouts. Results preserve the order of sessions. A failure or timeout on one
// cluster never cancels or blocks other clusters.
func (c *Collector[T]) Collect(
	ctx context.Context,
	sessions []*Session,
	fn func(context.Context, *Session) (T, error),
) CollectSummary[T] {
	if len(sessions) == 0 {
		return CollectSummary[T]{}
	}
	conc := c.Concurrency
	if conc < 1 {
		conc = defaultCollectorConcurrency
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = defaultCollectorTimeout
	}

	results := make([]CollectResult[T], len(sessions))
	workers := min(conc, len(sessions))

	type job struct {
		idx int
		s   *Session
	}
	jobs := make(chan job)

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for j := range jobs {
				start := time.Now()
				res := CollectResult[T]{
					Cluster: j.s.Name(),
					Session: j.s,
				}
				if err := ctx.Err(); err != nil {
					res.Err = err
					res.Duration = time.Since(start)
					results[j.idx] = res
					continue
				}
				cctx, cancel := context.WithTimeout(ctx, timeout)
				val, err := fn(cctx, j.s)
				cancel()
				res.Value = val
				res.Err = err
				res.TimedOut = errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil
				res.Duration = time.Since(start)
				results[j.idx] = res
			}
		}()
	}

	for i, s := range sessions {
		jobs <- job{idx: i, s: s}
	}
	close(jobs)
	wg.Wait()

	var failures []CollectResult[T]
	for _, r := range results {
		if r.Err != nil {
			failures = append(failures, r)
		}
	}

	return CollectSummary[T]{
		Results:  results,
		Failures: failures,
	}
}
