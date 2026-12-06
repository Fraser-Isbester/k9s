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

// An answer from before a cluster left the fleet is not taken once the
// cluster is back, even when it has nothing newer to tell.
func TestFleetMetaAnswerFromBeforeLeavingIsDropped(t *testing.T) {
	c := newFleetInfo(50 * time.Millisecond)
	gate := make(chan struct{})
	deaf := FleetRef{
		Name: "m", Health: fleet.Ready,
		Load: func(context.Context) (client.ClusterMetrics, error) {
			<-gate
			return cpuLoad(100), nil
		},
		GPU: func(context.Context) (gpu.Summary, error) {
			<-gate
			return gpu.Summary{Alloc: 1, Total: 2}, nil
		},
		Version: func(context.Context) (string, error) {
			<-gate
			return "v-old", nil
		},
	}
	hung := func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	back := FleetRef{
		Name: "m", Health: fleet.Ready,
		Load:    func(ctx context.Context) (client.ClusterMetrics, error) { return client.ClusterMetrics{}, hung(ctx) },
		GPU:     func(ctx context.Context) (gpu.Summary, error) { return gpu.Summary{}, hung(ctx) },
		Version: func(ctx context.Context) (string, error) { return "", hung(ctx) },
	}
	other := FleetRef{Name: "o", Health: fleet.Ready, Version: ver("v1")}

	c.fleetMeta(&FleetView{Members: []FleetRef{deaf, other}})
	c.fleetMeta(&FleetView{Members: []FleetRef{other}})
	done := make(chan *FleetMeta)
	go func() { done <- c.fleetMeta(&FleetView{Members: []FleetRef{back, other}}) }()
	close(gate)
	meta := <-done
	c.stragglers.Wait()

	assert.Zero(t, meta.Measured)
	assert.Nil(t, meta.GPU)
	c.mx.RLock()
	defer c.mx.RUnlock()
	assert.NotContains(t, c.loads, "m")
	assert.NotContains(t, c.gpus, "m")
	assert.NotContains(t, c.versions, "m")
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

func member(name string, cpu int64, gpus int) FleetRef {
	return FleetRef{
		Name: name, Health: fleet.Ready, Version: ver("v1"),
		Load: func(context.Context) (client.ClusterMetrics, error) { return cpuLoad(cpu), nil },
		GPU:  func(context.Context) (gpu.Summary, error) { return gpu.Summary{Total: gpus}, nil },
	}
}

// A cluster that leaves the fleet no longer counts, and is not shown as late.
func TestFleetMetaShrinkForgetsTheLeaver(t *testing.T) {
	c := newFleetInfo(time.Second)
	a, b, x := member("a", 100, 4), member("b", 200, 4), member("x", 900, 8)

	meta := c.fleetMeta(&FleetView{Members: []FleetRef{a, b, x}})
	require.Equal(t, 3, meta.Measured)
	require.Equal(t, 40, meta.Cpu)
	require.Equal(t, 16, meta.GPU.Total)

	for range 2 {
		meta = c.fleetMeta(&FleetView{Members: []FleetRef{a, b}})
		assert.Equal(t, 2, meta.Measured)
		assert.Zero(t, meta.Late)
		assert.Equal(t, 15, meta.Cpu)
		require.NotNil(t, meta.GPU)
		assert.Equal(t, 8, meta.GPU.Total)
		assert.Equal(t, 2, meta.GPU.Reporting)
		assert.Zero(t, meta.GPU.Late)
	}
}

// An answer from before a cluster left that comes during a later round does
// not count it again.
func TestFleetMetaStragglerOfLeaverIsDropped(t *testing.T) {
	c := newFleetInfo(50 * time.Millisecond)
	gate, wrote := make(chan struct{}), make(chan struct{})
	x := FleetRef{
		Name: "x", Health: fleet.Ready,
		Load: func(context.Context) (client.ClusterMetrics, error) {
			<-gate
			return cpuLoad(900), nil
		},
		GPU: func(context.Context) (gpu.Summary, error) { return gpu.Summary{Total: 8}, nil },
		Version: func(context.Context) (string, error) {
			close(wrote)
			return "v-old", nil
		},
	}
	a := member("a", 100, 4)

	c.fleetMeta(&FleetView{Members: []FleetRef{a, x}})

	// The straggler stores its figures while the next round runs.
	c.fetchTimeout = 5 * time.Second
	unblock := a
	unblock.Load = func(context.Context) (client.ClusterMetrics, error) {
		close(gate)
		<-wrote
		return cpuLoad(100), nil
	}
	meta := c.fleetMeta(&FleetView{Members: []FleetRef{unblock}})
	c.stragglers.Wait()
	assert.Equal(t, 1, meta.Measured)
	assert.Zero(t, meta.Late)
	assert.Equal(t, 10, meta.Cpu)
	require.NotNil(t, meta.GPU)
	assert.Equal(t, 4, meta.GPU.Total)
	assert.Zero(t, meta.GPU.Late)

	meta = c.fleetMeta(&FleetView{Members: []FleetRef{a}})
	assert.Equal(t, 1, meta.Measured)
	assert.Zero(t, meta.Late)
}

// A cluster that leaves and comes back does not show what it told before it
// left.
func TestFleetMetaRejoinStartsAfresh(t *testing.T) {
	c := newFleetInfo(50 * time.Millisecond)
	a, x := member("a", 100, 4), member("x", 900, 8)
	x.Version = ver("v-old")

	require.Equal(t, 2, c.fleetMeta(&FleetView{Members: []FleetRef{a, x}}).Measured)
	c.fleetMeta(&FleetView{Members: []FleetRef{a}})

	hung := x
	hung.Load = func(ctx context.Context) (client.ClusterMetrics, error) {
		<-ctx.Done()
		return client.ClusterMetrics{}, ctx.Err()
	}
	hung.GPU = func(ctx context.Context) (gpu.Summary, error) {
		<-ctx.Done()
		return gpu.Summary{}, ctx.Err()
	}
	hung.Version = func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}
	meta := c.fleetMeta(&FleetView{Members: []FleetRef{a, hung}})
	c.stragglers.Wait()
	assert.Empty(t, meta.Members[1].Version, "the version from before it left is gone")
	require.NotNil(t, meta.GPU)
	assert.Equal(t, 4, meta.GPU.Total)
	assert.Zero(t, meta.GPU.Late)
	c.mx.RLock()
	_, held := c.loads["x"]
	c.mx.RUnlock()
	assert.False(t, held, "the load from before it left is gone")

	x.Load = func(context.Context) (client.ClusterMetrics, error) { return cpuLoad(500), nil }
	x.Version = ver("v-new")
	meta = c.fleetMeta(&FleetView{Members: []FleetRef{a, x}})
	assert.Equal(t, 2, meta.Measured)
	assert.Zero(t, meta.Late)
	assert.Equal(t, 30, meta.Cpu)
	assert.Equal(t, "v-new", meta.Members[1].Version)
	assert.Equal(t, 12, meta.GPU.Total)
}
