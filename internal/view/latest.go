// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"sync"
	"sync/atomic"

	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
)

// tableFrame is what a browser has to paint.
type tableFrame struct {
	mdata  *model1.TableData
	noData bool
}

// pending is what changed in the tables published and not shown yet.
type pending struct {
	mx            sync.Mutex
	reset         bool
	changed, gone map[string]struct{}
}

// note adds a change to what is pending.
func (p *pending) note(chg model.TableChange) {
	p.mx.Lock()
	defer p.mx.Unlock()

	if chg.Reset {
		p.reset = true
	}
	if p.reset {
		return
	}
	if p.changed == nil {
		p.changed, p.gone = make(map[string]struct{}), make(map[string]struct{})
	}
	for _, id := range chg.Changed {
		p.changed[id] = struct{}{}
		delete(p.gone, id)
	}
	for _, id := range chg.Deleted {
		p.gone[id] = struct{}{}
		delete(p.changed, id)
	}
}

// take returns what is pending, and empties it.
func (p *pending) take() model.TableChange {
	p.mx.Lock()
	defer p.mx.Unlock()

	chg := model.TableChange{Reset: p.reset}
	if !p.reset {
		for id := range p.changed {
			chg.Changed = append(chg.Changed, id)
		}
		for id := range p.gone {
			chg.Deleted = append(chg.Deleted, id)
		}
	}
	p.reset, p.changed, p.gone = false, nil, nil

	return chg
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
