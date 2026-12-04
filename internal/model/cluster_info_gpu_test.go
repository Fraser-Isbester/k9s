// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/gpu"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFleetMetaGPUIsSumOfMembers(t *testing.T) {
	c := newFleetInfo(5 * time.Second)
	sum := func(s gpu.Summary) func(context.Context) (gpu.Summary, error) {
		return func(context.Context) (gpu.Summary, error) { return s, nil }
	}
	down := func(context.Context) (gpu.Summary, error) { return gpu.Summary{}, errors.New("no nodes") }
	view := &FleetView{Members: []FleetRef{
		{Name: "a", Health: fleet.Ready, Version: ver("v1"), GPU: sum(gpu.Summary{Alloc: 6, Total: 8, Measured: 8, UtilSum: 400, Idle: 1, IdleKnown: true})},
		{Name: "b", Health: fleet.Ready, Version: ver("v1"), GPU: sum(gpu.Summary{Alloc: 31, Total: 56, Measured: 56, UtilSum: 2400})},
		{Name: "none", Health: fleet.Ready, Version: ver("v1"), GPU: sum(gpu.Summary{})},
		{Name: "failing", Health: fleet.Ready, Version: ver("v1"), GPU: down},
		{Name: "away", Health: fleet.Failed, Version: ver("v1"), GPU: sum(gpu.Summary{Alloc: 1, Total: 1})},
		{Name: "nogpu", Health: fleet.Ready, Version: ver("v1")},
	}}

	meta := c.fleetMeta(view)
	require.NotNil(t, meta.GPU)
	assert.Equal(t, GPUMeta{Alloc: 37, Total: 64, Util: 44, UtilKnown: true, Idle: 1, IdleKnown: true, Reporting: 3}, *meta.GPU)

	// What those that have GPUs don't tell is not told as zero.
	view.Members[0].GPU = sum(gpu.Summary{Alloc: 6, Total: 8})
	view.Members[1].GPU = sum(gpu.Summary{Alloc: 31, Total: 56})
	meta = c.fleetMeta(view)
	assert.Equal(t, GPUMeta{Alloc: 37, Total: 64, Reporting: 3}, *meta.GPU)

	// A member that stops answering no longer counts.
	view.Members[1].GPU = down
	meta = c.fleetMeta(view)
	assert.Equal(t, GPUMeta{Alloc: 6, Total: 8, Reporting: 2}, *meta.GPU)

	// Without GPUs there is nothing to tell.
	view.Members[0].GPU = sum(gpu.Summary{})
	assert.Nil(t, c.fleetMeta(view).GPU)
}

func TestClusterMetaDeltaOfGPU(t *testing.T) {
	a, b := NewClusterMeta(), NewClusterMeta()
	assert.False(t, a.Deltas(b))

	b.GPU = &GPUMeta{Alloc: 1, Total: 2}
	assert.True(t, a.Deltas(b))
	a.GPU = &GPUMeta{Alloc: 1, Total: 2}
	assert.False(t, a.Deltas(b), "the same sums, in another place")

	b.GPU.Util = 4
	assert.True(t, a.Deltas(b))
}
