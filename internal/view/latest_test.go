// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLatestKeepsNewestAndRunsOnce(t *testing.T) {
	var (
		l      latest[int]
		queued []func()
		shown  []int
	)
	queue := func(f func()) { queued = append(queued, f) }
	show := func(v *int) { shown = append(shown, *v) }

	for i := range 5 {
		l.publish(&i, queue, show)
	}
	require.Len(t, queued, 1, "one update is queued while it has not run")
	queued[0]()
	assert.Equal(t, []int{4}, shown)

	// A value published after the update ran queues a new one.
	v := 7
	l.publish(&v, queue, show)
	require.Len(t, queued, 2)
	queued[1]()
	assert.Equal(t, []int{4, 7}, shown)

	// An update that finds nothing to show shows nothing.
	v = 8
	l.publish(&v, queue, show)
	l.v.Store(nil)
	queued[2]()
	assert.Equal(t, []int{4, 7}, shown)
}

func TestLatestConcurrentPublishersEndOnTheNewest(t *testing.T) {
	var (
		l    latest[int]
		last atomic.Int64
		mx   sync.Mutex
		runs []func()
	)
	queue := func(f func()) {
		mx.Lock()
		runs = append(runs, f)
		mx.Unlock()
	}
	show := func(v *int) { last.Store(int64(*v)) }

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				v := g*1000 + i
				l.publish(&v, queue, show)
			}
		}()
	}
	wg.Wait()

	mx.Lock()
	for _, f := range runs {
		f()
	}
	mx.Unlock()
	assert.NotZero(t, last.Load())
	assert.NotNil(t, runs)

	// Nothing is left behind: a value published now is shown.
	v := -1
	l.publish(&v, func(f func()) { f() }, show)
	assert.Equal(t, int64(-1), last.Load())
}
