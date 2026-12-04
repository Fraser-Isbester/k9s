// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"github.com/derailed/k9s/internal/gpu"
)

// gpuMembers describes the clusters of the fleet to the GPU view, the primary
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
