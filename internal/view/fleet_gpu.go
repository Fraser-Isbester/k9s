// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"slices"

	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/gpu"
	"github.com/derailed/k9s/internal/model"
)

// gpuMembers describes the clusters of the fleet to the GPU view, the current context
// first. Without a fleet, it is the one cluster the app talks to.
func (a *App) gpuMembers() []gpu.Member {
	mm := a.meshMembers()
	out := make([]gpu.Member, len(mm))
	for i := range mm {
		out[i] = gpu.Member{
			Name:    mm[i].Name,
			Display: mm[i].Display,
			Health:  mm[i].Health,
			Ready:   mm[i].Ready,
			Factory: mm[i].Factory,
		}
	}

	return out
}

// gpuEnv is what the GPU model reads the clusters from.
func (a *App) gpuEnv() *gpu.Env {
	return &gpu.Env{Members: a.gpuMembers}
}

// headerFleetView is the fleet as the header shows it, with what each cluster
// tells of its GPUs. With a single cluster, it is a view of that one.
func (a *App) headerFleetView() *model.FleetView {
	v := a.fleetView()
	env := a.gpuEnv()
	mm := a.gpuMembers()
	load := func(m gpu.Member) func(context.Context) (gpu.Summary, error) {
		if m.Factory == nil {
			return nil
		}

		return func(ctx context.Context) (gpu.Summary, error) { return env.Load(ctx, &m) }
	}

	if v == nil {
		if len(mm) != 1 {
			return nil
		}

		return &model.FleetView{Members: []model.FleetRef{{Name: mm[0].Name, Health: fleet.Ready, GPU: load(mm[0])}}}
	}
	for i := range v.Members {
		ref := &v.Members[i]
		if j := slices.IndexFunc(mm, func(m gpu.Member) bool { return m.Name == ref.Name }); j >= 0 {
			ref.GPU = load(mm[j])
		}
	}

	return v
}
