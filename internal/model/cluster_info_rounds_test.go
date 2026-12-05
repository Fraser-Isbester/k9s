// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/gpu"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func cpuLoad(cpu int64) client.ClusterMetrics {
	return client.ClusterMetrics{UsedCPU: cpu, AllocCPU: 1000, UsedMEM: cpu, AllocMEM: 1000}
}

// A member that answers round N after round N+1 is over must not take back
// what round N+1 told.
func TestFleetMetaLateAnswerDoesNotClobberNewer(t *testing.T) {
	c := newFleetInfo(50 * time.Millisecond)
	gate := make(chan struct{})
	deaf := func() {
		// Ignores the deadline of its round, as a stuck client would.
		<-gate
	}
	slow := FleetRef{
		Name: "m", Health: fleet.Ready,
		Load: func(context.Context) (client.ClusterMetrics, error) {
			deaf()
			return cpuLoad(100), nil
		},
		GPU: func(context.Context) (gpu.Summary, error) {
			deaf()
			return gpu.Summary{}, errors.New("late failure")
		},
		Version: func(context.Context) (string, error) {
			deaf()
			return "v-old", nil
		},
	}
	fresh := FleetRef{
		Name: "m", Health: fleet.Ready,
		Load:    func(context.Context) (client.ClusterMetrics, error) { return cpuLoad(900), nil },
		GPU:     func(context.Context) (gpu.Summary, error) { return gpu.Summary{Alloc: 2, Total: 4}, nil },
		Version: ver("v-new"),
	}

	c.fleetMeta(&FleetView{Members: []FleetRef{slow}})
	meta := c.fleetMeta(&FleetView{Members: []FleetRef{fresh}})
	require.Equal(t, 1, meta.Measured)
	require.Equal(t, "v-new", meta.Members[0].Version)

	close(gate)
	c.stragglers.Wait()

	c.mx.RLock()
	defer c.mx.RUnlock()
	assert.Equal(t, cpuLoad(900), c.loads["m"])
	assert.Equal(t, gpu.Summary{Alloc: 2, Total: 4}, c.gpus["m"], "a late failure does not erase it")
	assert.Equal(t, "v-new", c.versions["m"])
}

// A slow cluster's answer is still worth showing when nothing newer exists.
func TestFleetMetaLateAnswerStandsWhenNothingNewer(t *testing.T) {
	c := newFleetInfo(50 * time.Millisecond)
	gate := make(chan struct{})
	view := &FleetView{Members: []FleetRef{{
		Name: "m", Health: fleet.Ready, Version: ver("v1"),
		Load: func(context.Context) (client.ClusterMetrics, error) {
			<-gate
			return cpuLoad(100), nil
		},
	}}}

	assert.Zero(t, c.fleetMeta(view).Measured, "the round gives up on the member")

	close(gate)
	c.stragglers.Wait()

	c.mx.RLock()
	assert.Equal(t, cpuLoad(100), c.loads["m"], "the late answer is kept for the next refresh")
	c.mx.RUnlock()
	assert.Equal(t, 1, c.fleetMeta(view).Measured)
}

// A member that stops answering keeps its last figures, told as late, until
// it answers again.
func TestFleetMetaTimeoutKeepsTheFigureAsLate(t *testing.T) {
	c := newFleetInfo(50 * time.Millisecond)
	var hung atomic.Bool
	wait := func(ctx context.Context) error {
		if !hung.Load() {
			return nil
		}
		<-ctx.Done()

		return ctx.Err()
	}
	view := &FleetView{Members: []FleetRef{{
		Name: "m", Health: fleet.Ready, Version: ver("v1"),
		Load: func(ctx context.Context) (client.ClusterMetrics, error) {
			return cpuLoad(100), wait(ctx)
		},
		GPU: func(ctx context.Context) (gpu.Summary, error) {
			return gpu.Summary{Alloc: 2, Total: 4}, wait(ctx)
		},
	}}}

	meta := c.fleetMeta(view)
	require.Equal(t, 1, meta.Measured)
	require.Zero(t, meta.Late)
	require.Zero(t, meta.GPU.Late)

	hung.Store(true)
	meta = c.fleetMeta(view)
	c.stragglers.Wait()
	assert.Equal(t, 1, meta.Measured, "the figure stays")
	assert.Equal(t, 10, meta.Cpu)
	assert.Equal(t, 1, meta.Late)
	require.NotNil(t, meta.GPU)
	assert.Equal(t, 4, meta.GPU.Total)
	assert.Equal(t, 1, meta.GPU.Late)

	hung.Store(false)
	meta = c.fleetMeta(view)
	assert.Equal(t, 1, meta.Measured)
	assert.Zero(t, meta.Late, "an answer clears the mark")
	assert.Zero(t, meta.GPU.Late)
}

// The answer of round N that came during round N+1 is not round N+1's: when
// that one times out too the figure stays, as late.
func TestFleetMetaLateAnswerThenTimeoutIsLate(t *testing.T) {
	c := newFleetInfo(50 * time.Millisecond)
	gate := make(chan struct{})
	slow := &FleetView{Members: []FleetRef{{
		Name: "m", Health: fleet.Ready, Version: ver("v1"),
		Load: func(context.Context) (client.ClusterMetrics, error) {
			<-gate
			return cpuLoad(100), nil
		},
	}}}
	hung := &FleetView{Members: []FleetRef{{
		Name: "m", Health: fleet.Ready, Version: ver("v1"),
		Load: func(ctx context.Context) (client.ClusterMetrics, error) {
			<-ctx.Done()
			return client.ClusterMetrics{}, ctx.Err()
		},
	}}}

	c.fleetMeta(slow)
	close(gate)
	c.stragglers.Wait()

	meta := c.fleetMeta(hung)
	assert.Equal(t, 1, meta.Measured)
	assert.Equal(t, 1, meta.Late)
}

// A member that says it has nothing to tell is believed: no figure stays.
func TestFleetMetaFailureDropsTheFigure(t *testing.T) {
	c := newFleetInfo(time.Second)
	var failing atomic.Bool
	view := &FleetView{Members: []FleetRef{{
		Name: "m", Health: fleet.Ready, Version: ver("v1"),
		Load: func(context.Context) (client.ClusterMetrics, error) {
			if failing.Load() {
				return client.ClusterMetrics{}, errors.New("no metrics")
			}

			return cpuLoad(100), nil
		},
	}}}

	require.Equal(t, 1, c.fleetMeta(view).Measured)
	failing.Store(true)
	meta := c.fleetMeta(view)
	assert.Zero(t, meta.Measured)
	assert.Zero(t, meta.Late)
}

func TestRefreshCoalescesCallers(t *testing.T) {
	c := newFleetInfo(time.Second)
	var rounds atomic.Int32
	enter, release := make(chan struct{}), make(chan struct{})
	c.refreshFn = func() {
		if rounds.Add(1) == 1 {
			enter <- struct{}{}
			<-release
		}
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); c.Refresh() }()
	<-enter

	const callers = 5
	for range callers {
		wg.Add(1)
		go func() { defer wg.Done(); c.Refresh() }()
	}
	require.Eventually(t, func() bool {
		c.mx.RLock()
		defer c.mx.RUnlock()
		return c.nextRefresh != nil && c.nextRefresh.callers == callers
	}, 5*time.Second, time.Millisecond)
	close(release)
	wg.Wait()

	assert.Equal(t, int32(2), rounds.Load(), "the callers that came meanwhile share one more round")
}
