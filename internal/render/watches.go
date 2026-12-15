// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render

import (
	"context"
	"fmt"
	"strings"

	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/tcell/v2"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const colCluster = "CLUSTER"

// WatchEntry represents an active background watch for the :watches view.
type WatchEntry struct {
	ID      string
	Label   string
	Kind    string
	Cluster string
	Target  string
	Action  string
	Expires string
}

// WatchCatalog lists active watches.
type WatchCatalog func() []*WatchEntry

type watchCatalogKey struct{}

// WithWatchCatalog attaches a WatchCatalog to ctx.
func WithWatchCatalog(ctx context.Context, fn WatchCatalog) context.Context {
	return context.WithValue(ctx, watchCatalogKey{}, fn)
}

// WatchCatalogFrom extracts a WatchCatalog from ctx.
func WatchCatalogFrom(ctx context.Context) (WatchCatalog, bool) {
	fn, ok := ctx.Value(watchCatalogKey{}).(WatchCatalog)
	return fn, ok
}

// GetObjectKind returns a schema object.
func (*WatchEntry) GetObjectKind() schema.ObjectKind { return nil }

// DeepCopyObject returns a copy.
func (e *WatchEntry) DeepCopyObject() runtime.Object {
	c := *e
	return &c
}

// Watch renders active background watches.
type Watch struct {
	Base
}

// ColorerFunc colors a watch row.
func (Watch) ColorerFunc() model1.ColorerFunc {
	return func(ns string, h model1.Header, re *model1.RowEvent) tcell.Color {
		if i, ok := h.IndexOf("ACTION", true); ok && i < len(re.Row.Fields) {
			if strings.EqualFold(strings.TrimSpace(re.Row.Fields[i]), "triage") {
				return model1.HighlightColor
			}
		}
		if i, ok := h.IndexOf("EXPIRES", true); ok && i < len(re.Row.Fields) {
			if strings.EqualFold(strings.TrimSpace(re.Row.Fields[i]), "expired") {
				return model1.ErrColor
			}
		}

		return model1.DefaultColorer(ns, h, re)
	}
}

// Header returns a header row.
func (Watch) Header(string) model1.Header {
	return model1.Header{
		model1.HeaderColumn{Name: "ID"},
		model1.HeaderColumn{Name: "LABEL"},
		model1.HeaderColumn{Name: "KIND"},
		model1.HeaderColumn{Name: colCluster},
		model1.HeaderColumn{Name: "TARGET"},
		model1.HeaderColumn{Name: "ACTION"},
		model1.HeaderColumn{Name: "EXPIRES"},
	}
}

// Render renders a watch to screen.
func (Watch) Render(o any, _ string, r *model1.Row) error {
	e, ok := o.(*WatchEntry)
	if !ok {
		return fmt.Errorf("expected *WatchEntry, but got %T", o)
	}

	r.ID = e.ID
	r.Fields = model1.Fields{
		e.ID,
		e.Label,
		e.Kind,
		e.Cluster,
		e.Target,
		e.Action,
		e.Expires,
	}

	return nil
}
