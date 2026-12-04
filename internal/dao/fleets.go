// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"context"
	"errors"
	"fmt"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/render"
	"k8s.io/apimachinery/pkg/runtime"
)

var _ Accessor = (*Fleets)(nil)

// Fleets lists the fleets defined in the config.
type Fleets struct {
	NonResource
}

// List returns a row per fleet.
func (*Fleets) List(ctx context.Context, _ string) ([]runtime.Object, error) {
	catalog, ok := ctx.Value(internal.KeyFleetCatalog).(render.FleetCatalog)
	if !ok {
		return nil, errors.New("no fleet catalog available")
	}
	entries := catalog()
	oo := make([]runtime.Object, len(entries))
	for i, e := range entries {
		oo[i] = e
	}

	return oo, nil
}

// Get returns a fleet.
func (f *Fleets) Get(ctx context.Context, path string) (runtime.Object, error) {
	oo, err := f.List(ctx, "")
	if err != nil {
		return nil, err
	}
	for _, o := range oo {
		if e, ok := o.(*render.FleetEntry); ok && e.Name == path {
			return e, nil
		}
	}

	return nil, fmt.Errorf("fleet %q not found", path)
}
