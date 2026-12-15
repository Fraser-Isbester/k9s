// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"context"
	"fmt"

	"github.com/derailed/k9s/internal/render"
	"k8s.io/apimachinery/pkg/runtime"
)

var _ Accessor = (*Agents)(nil)

// Agents lists active agent sessions.
type Agents struct {
	NonResource
}

// List returns a row per agent session.
func (*Agents) List(ctx context.Context, _ string) ([]runtime.Object, error) {
	catalog, ok := render.AgentCatalogFrom(ctx)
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

// Get returns a single agent session by ID.
func (a *Agents) Get(ctx context.Context, path string) (runtime.Object, error) {
	oo, err := a.List(ctx, "")
	if err != nil {
		return nil, err
	}
	for _, o := range oo {
		if e, ok := o.(*render.AgentEntry); ok && e.Session == path {
			return e, nil
		}
	}

	return nil, fmt.Errorf("agent session %q not found", path)
}
