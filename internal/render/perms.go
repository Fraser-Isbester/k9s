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

// PermEntry represents one cluster's permission preflight row for the :perms view.
type PermEntry struct {
	Cluster   string
	Tier      string
	Read      string
	Debug     string
	Remediate string
	Telemetry string
	Missing   string
	Error     string
}

// PermCatalog lists cluster permission rows.
type PermCatalog func(ctx context.Context) []*PermEntry

type permCatalogKey struct{}

// WithPermCatalog attaches a PermCatalog to ctx.
func WithPermCatalog(ctx context.Context, fn PermCatalog) context.Context {
	return context.WithValue(ctx, permCatalogKey{}, fn)
}

// PermCatalogFrom extracts a PermCatalog from ctx.
func PermCatalogFrom(ctx context.Context) (PermCatalog, bool) {
	fn, ok := ctx.Value(permCatalogKey{}).(PermCatalog)
	return fn, ok
}

// GetObjectKind returns a schema object.
func (*PermEntry) GetObjectKind() schema.ObjectKind { return nil }

// DeepCopyObject returns a copy.
func (e *PermEntry) DeepCopyObject() runtime.Object {
	c := *e
	return &c
}

// Perm renders cluster permission preflight results.
type Perm struct {
	Base
}

// ColorerFunc colors a permission row by tier posture.
func (Perm) ColorerFunc() model1.ColorerFunc {
	return func(ns string, h model1.Header, re *model1.RowEvent) tcell.Color {
		if i, ok := h.IndexOf("TIER", true); ok && i < len(re.Row.Fields) {
			switch strings.ToUpper(strings.TrimSpace(re.Row.Fields[i])) {
			case "ERROR", "NONE":
				return model1.ErrColor
			case "FULL":
				return model1.HighlightColor
			}
		}

		return model1.DefaultColorer(ns, h, re)
	}
}

// Header returns a header row.
func (Perm) Header(string) model1.Header {
	return model1.Header{
		model1.HeaderColumn{Name: colCluster},
		model1.HeaderColumn{Name: "TIER"},
		model1.HeaderColumn{Name: "READ"},
		model1.HeaderColumn{Name: "DEBUG"},
		model1.HeaderColumn{Name: "REMEDIATE"},
		model1.HeaderColumn{Name: "TELEMETRY"},
		model1.HeaderColumn{Name: "MISSING"},
	}
}

// Render renders a cluster permission row to screen.
func (Perm) Render(o any, _ string, r *model1.Row) error {
	e, ok := o.(*PermEntry)
	if !ok {
		return fmt.Errorf("expected *PermEntry, but got %T", o)
	}

	missing := e.Missing
	if e.Error != "" && missing == "" {
		missing = e.Error
	}

	r.ID = e.Cluster
	r.Fields = model1.Fields{
		e.Cluster,
		e.Tier,
		e.Read,
		e.Debug,
		e.Remediate,
		e.Telemetry,
		missing,
	}

	return nil
}
