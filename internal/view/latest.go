// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"sync/atomic"

	"github.com/derailed/k9s/internal/model1"
)

// tableFrame is what a browser has to paint.
type tableFrame struct {
	cdata, mdata *model1.TableData
	noData       bool
}

// latest hands the newest value published to a single queued update. While the
// queued update has not run, newer values replace the one it will show, so a
// busy UI goroutine never works through stale values and none is lost.
type latest[T any] struct {
	v      atomic.Pointer[T]
	queued atomic.Bool
}

// publish makes v the value to show next. It queues show unless an update is
// already queued.
func (l *latest[T]) publish(v *T, queue func(func()), show func(*T)) {
	l.v.Store(v)
	if !l.queued.CompareAndSwap(false, true) {
		return
	}
	queue(func() {
		l.queued.Store(false)
		if v := l.v.Swap(nil); v != nil {
			show(v)
		}
	})
}
