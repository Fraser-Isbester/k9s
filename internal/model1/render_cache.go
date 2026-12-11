// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1

import (
	"errors"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/vul"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

// RenderKey says which version of an object a row was rendered from.
type RenderKey struct {
	// RV is the resource version of the object.
	RV string
	// Aux is a digest of whatever else the row shows that is not in the
	// object, such as its metrics.
	Aux uint64
}

// Keyed objects can name themselves before they are rendered: the row of an
// object the cache holds under that key is the row the object renders to.
type Keyed interface {
	RenderKey() (id string, k RenderKey, ok bool)
}

// Expirer renderers say when the cells of a row that depend on the time change.
type Expirer interface {
	// Expires returns the first time after now the time dependent cells of the
	// row o renders to read differently, the zero time if they never do. A time
	// that is not after now tells the row is volatile and is not to be reused.
	Expires(o any, now time.Time) time.Time
}

type renderEntry struct {
	key     RenderKey
	row     Row
	staleAt time.Time
	pass    uint32
}

// RenderCache holds the rows objects rendered to, so only the objects that
// changed are rendered again. Caching is opt in by type: only objects that can
// tell their version, see Keyed, are held. Rows are shared, they must not be
// modified.
//
// The cache has no lock, it is owned by whoever renders into it, one at a time.
type RenderCache struct {
	pass    uint32
	entries map[string]*renderEntry
	misses  []miss
}

// NewRenderCache returns an empty cache.
func NewRenderCache() *RenderCache {
	return &RenderCache{entries: make(map[string]*renderEntry)}
}

// Invalidate forgets every row. It is to be called when what rows render to
// changes without their objects doing so: view settings, namespace...
func (c *RenderCache) Invalidate() {
	clear(c.entries)
}

// Len returns the number of rows held.
func (c *RenderCache) Len() int {
	return len(c.entries)
}

type miss struct {
	idx   int
	id    string
	key   RenderKey
	cache bool
}

// HydrateCached renders objects into rows, like Hydrate does, but takes the
// rows of the objects the cache holds a still fresh one for. It returns how
// many objects it had to render.
//
// A row is fresh as long as the object has the same key and its time
// dependent cells, see Expirer, read the same. Those are never held for less
// than floor, which is how stale a time cell may get: the rate tables refresh
// at. Rows of objects that are no longer listed are dropped.
func HydrateCached(ns string, oo []runtime.Object, rr Rows, r Renderer, c *RenderCache, now time.Time, floor time.Duration) (rendered int, err error) {
	if c == nil {
		return len(oo), Hydrate(ns, oo, rr, r)
	}

	c.pass++
	c.misses = c.misses[:0]
	var touched int
	for i, o := range oo {
		id, key, ok := renderKeyOf(o)
		if !ok {
			c.misses = append(c.misses, miss{idx: i})
			continue
		}
		if e := c.entries[id]; e != nil && e.key == key && (e.staleAt.IsZero() || now.Before(e.staleAt)) {
			rr[i] = e.row
			e.pass = c.pass
			touched++
			continue
		}
		c.misses = append(c.misses, miss{idx: i, id: id, key: key, cache: true})
	}

	mm := c.misses
	if err := parallelRender(len(mm), func(j int) error {
		idx := mm[j].idx
		err := r.Render(oo[idx], ns, &rr[idx])
		if errors.Is(err, ErrCustomColumn) {
			mm[j].cache = false
		}
		if err = handleRenderErr(err); err == nil && rr[idx].Age.IsZero() {
			populateCreationTimestamp(oo[idx], &rr[idx])
		}

		return err
	}); err != nil {
		return len(mm), err
	}

	var (
		hdr         = r.Header(ns)
		ageIdx, tcs = scanTimeCols(hdr)
		scanned     = vul.ImgScanner != nil && hdr.hasVS()
	)
	for j := range mm {
		if !mm[j].cache {
			continue
		}
		row := &rr[mm[j].idx]
		e := c.entries[mm[j].id]
		if e == nil {
			e = new(renderEntry)
			c.entries[mm[j].id] = e
		}
		e.key, e.row, e.pass = mm[j].key, *row, c.pass
		e.staleAt = staleAt(r, oo[mm[j].idx], row, ageIdx, tcs, scanned, now, floor)
		touched++
	}
	if len(c.entries) > touched {
		for id, e := range c.entries {
			if e.pass != c.pass {
				delete(c.entries, id)
			}
		}
	}

	return len(mm), nil
}

// staleAt returns the time a freshly rendered row is not to be reused past.
func staleAt(r Renderer, o any, row *Row, ageIdx int, otherTime, scanned bool, now time.Time, floor time.Duration) time.Time {
	var exp time.Time
	switch ex, ok := r.(Expirer); {
	case scanned:
		// Scores arrive whenever the scanner is done with an image.
		exp = now
	case ok:
		exp = ex.Expires(o, now)
	case otherTime:
		exp = now
	case ageIdx >= 0 && row.Age.IsZero():
		exp = now
	case ageIdx >= 0:
		exp = AgeExpiry(row.Age, now)
	}
	if exp.IsZero() {
		return exp
	}

	return later(exp, now.Add(floor))
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}

	return a
}

// scanTimeCols returns the index of the AGE column of a header, -1 if it has
// none, and if it has any other column that reads a time.
func scanTimeCols(h Header) (ageIdx int, other bool) {
	ageIdx = -1
	for i := range h {
		switch {
		case !h[i].Time:
		case h[i].Name == ageCol:
			ageIdx = i
		default:
			other = true
		}
	}

	return ageIdx, other
}

func (h Header) hasVS() bool {
	for i := range h {
		if h[i].VS {
			return true
		}
	}

	return false
}

// renderKeyOf names an object and the version of it that is rendered.
func renderKeyOf(o runtime.Object) (id string, k RenderKey, ok bool) {
	switch v := o.(type) {
	case Keyed:
		return v.RenderKey()
	case *unstructured.Unstructured:
		return UnstructuredKey(v)
	}

	return "", RenderKey{}, false
}

// UnstructuredKey returns the cache key of an object that renders on its own.
func UnstructuredKey(u *unstructured.Unstructured) (id string, k RenderKey, ok bool) {
	if u == nil {
		return "", RenderKey{}, false
	}
	k.RV = u.GetResourceVersion()
	if k.RV == "" {
		return "", RenderKey{}, false
	}

	return client.FQN(u.GetNamespace(), u.GetName()), k, true
}

// ----------------------------------------------------------------------------
// Ages...

// AgeExpiry returns the first time after now the age of something created at
// the given time is not read the way it is now, as human durations are, see
// duration.HumanDuration. It is the zero time if there is no creation time.
func AgeExpiry(created, now time.Time) time.Time {
	if created.IsZero() {
		return time.Time{}
	}
	d := now.Sub(created)
	if d < 0 {
		return now.Add(time.Second)
	}
	u := ageUnit(d)

	return now.Add(u - d%u)
}

// ageUnit is the finest part of a duration that is shown, hence how long
// before the text changes.
func ageUnit(d time.Duration) time.Duration {
	const day = 24 * time.Hour

	switch {
	case d < 10*time.Minute:
		return time.Second
	case d < 8*time.Hour:
		return time.Minute
	case d < 8*day:
		return time.Hour
	case d < 8*365*day:
		return day
	}

	return 365 * day
}
