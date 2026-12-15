// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"context"
	"fmt"

	"github.com/derailed/k9s/internal/render"
	"k8s.io/apimachinery/pkg/runtime"
)

var _ Accessor = (*Watches)(nil)

// Watches lists active background watches.
type Watches struct {
	NonResource
}

// List returns a row per active watch.
func (*Watches) List(ctx context.Context, _ string) ([]runtime.Object, error) {
	catalog, ok := render.WatchCatalogFrom(ctx)
	if !ok || catalog == nil {
		return nil, nil
	}
	entries := catalog()
	oo := make([]runtime.Object, len(entries))
	for i, e := range entries {
		oo[i] = e
	}

	return oo, nil
}

// Get returns a single watch by ID.
func (w *Watches) Get(ctx context.Context, path string) (runtime.Object, error) {
	oo, err := w.List(ctx, "")
	if err != nil {
		return nil, err
	}
	for _, o := range oo {
		if e, ok := o.(*render.WatchEntry); ok && e.ID == path {
			return e, nil
		}
	}

	return nil, fmt.Errorf("watch %q not found", path)
}
