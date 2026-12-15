// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"context"
	"fmt"

	"github.com/derailed/k9s/internal/render"
	"k8s.io/apimachinery/pkg/runtime"
)

var _ Accessor = (*Perms)(nil)

// Perms lists cluster permission preflight results.
type Perms struct {
	NonResource
}

// List returns a row per cluster.
func (*Perms) List(ctx context.Context, _ string) ([]runtime.Object, error) {
	catalog, ok := render.PermCatalogFrom(ctx)
	if !ok || catalog == nil {
		return nil, nil
	}
	entries := catalog(ctx)
	oo := make([]runtime.Object, len(entries))
	for i, e := range entries {
		oo[i] = e
	}

	return oo, nil
}

// Get returns a single cluster permission entry.
func (p *Perms) Get(ctx context.Context, path string) (runtime.Object, error) {
	oo, err := p.List(ctx, "")
	if err != nil {
		return nil, err
	}
	for _, o := range oo {
		if e, ok := o.(*render.PermEntry); ok && e.Cluster == path {
			return e, nil
		}
	}

	return nil, fmt.Errorf("permissions for cluster %q not found", path)
}
