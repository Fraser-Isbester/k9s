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
