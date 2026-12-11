// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/dao"
	"k8s.io/apimachinery/pkg/runtime"
)

// idleRelist is the most that what a table listed is trusted when the watch of
// its resource says nothing changed. Listing then is the safety net, not the
// way changes are found.
const idleRelist = 30 * time.Second

// relistEvery is how long a listing is kept. A watch that can't tell it broke
// would hide a cluster that went away, so it is also a few refresh rates, and
// less than a fleet keeps what a cluster last said: a cluster that does not
// answer is noticed as it was before.
func (t *Table) relistEvery() time.Duration {
	_, ttl := t.fanoutTimings()

	return min(idleRelist, 4*t.refreshRate, ttl/2)
}

// changeGate tells if what a table lists may have changed, for the tables
// whose objects are rendered by the api server: listing those is what is to be
// spared. It is fed by the watches of metadata a changeWatch holds.
type changeGate struct {
	events atomic.Uint64

	mx sync.Mutex
	// synced tells, per watch, that it is told of every change.
	synced map[subKey]func() bool
}

func (g *changeGate) add(k subKey, synced func() bool) {
	g.mx.Lock()
	defer g.mx.Unlock()

	if g.synced == nil {
		g.synced = make(map[subKey]func() bool)
	}
	g.synced[k] = synced
}

func (g *changeGate) remove(k subKey) {
	g.mx.Lock()
	defer g.mx.Unlock()

	delete(g.synced, k)
}

// fresh tells if the objects in ns are watched and every change since the
// returned number of events is told. A change makes the number grow.
func (g *changeGate) fresh(ns string) (uint64, bool) {
	// Read first: an event that comes after is not covered by what is listed.
	n := g.events.Load()

	g.mx.Lock()
	defer g.mx.Unlock()

	for k, synced := range g.synced {
		if k.ns == ns && synced() {
			return n, true
		}
	}

	return n, false
}

// listSource is what a table keeps of what it lists from a cluster.
type listSource struct {
	// gate is the one of the watch that is running, if any.
	gate atomic.Pointer[changeGate]

	mx   sync.Mutex
	memo listMemo
}

// listMemo is a listing kept for as long as nothing tells it changed.
type listMemo struct {
	gate *changeGate
	key  string
	gen  uint64
	at   time.Time
	oo   []runtime.Object
}

// listMemoized lists like list does, but does not ask the api server again
// for the listing it was last given while the watch of the resource tells
// nothing changed.
func (t *Table) listMemoized(ctx context.Context, a dao.Accessor, src *listSource, withObj bool) ([]runtime.Object, error) {
	g := src.gate.Load()
	if _, ok := a.(dao.Watched); !ok || g == nil {
		return t.list(ctx, a)
	}
	// What the object of a group selects is asked before a kept listing is
	// taken for good: it is part of what the listing is of.
	if f, ok := ctx.Value(internal.KeyFactory).(dao.Factory); ok {
		var err error
		if ctx, err = soleClusterSelector(ctx, f); err != nil {
			return nil, err
		}
	}
	ns := t.listNamespace()
	fields, _ := ctx.Value(internal.KeyFields).(string)
	key := fmt.Sprintf("%s\x00%s\x00%s\x00%t", ns, t.listSelector(ctx), fields, withObj)
	gen, ok := g.fresh(ns)

	src.mx.Lock()
	m := src.memo
	src.mx.Unlock()
	if ok && m.gate == g && m.key == key && m.gen == gen && time.Since(m.at) < t.relistEvery() {
		return m.oo, nil
	}

	at := time.Now()
	oo, err := t.list(ctx, a)

	src.mx.Lock()
	defer src.mx.Unlock()
	if err != nil || !ok {
		src.memo = listMemo{}
	} else {
		src.memo = listMemo{gate: g, key: key, gen: gen, at: at, oo: oo}
	}

	return oo, err
}
