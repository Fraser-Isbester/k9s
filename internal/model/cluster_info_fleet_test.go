// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newFleetInfo(timeout time.Duration) *ClusterInfo {
	return &ClusterInfo{fetchTimeout: timeout}
}

func ver(v string) func(context.Context) (string, error) {
	return func(context.Context) (string, error) { return v, nil }
}

func TestFleetMeta(t *testing.T) {
	c := newFleetInfo(time.Second)
	var calls atomic.Int32
	failed := func(context.Context) (string, error) {
		calls.Add(1)
		return "", errors.New("boom")
	}

	meta := c.fleetMeta(&FleetView{
		Name: "prod",
		Members: []FleetRef{
			{Name: "a", Alias: "alpha", Color: "red", Health: fleet.Ready, Version: ver("v1.30.1")},
			{Name: "b", Health: fleet.Failed},
			{Name: "c", Health: fleet.Degraded, Version: failed},
			{Name: "d", Health: fleet.Connecting},
		},
	})

	assert.Equal(t, "prod", meta.Name)
	assert.Equal(t, 1, meta.Ready())
	assert.Equal(t, []FleetMember{
		{Name: "a", Alias: "alpha", Color: "red", Version: "v1.30.1", Health: fleet.Ready},
		{Name: "b", Health: fleet.Failed},
		{Name: "c", Health: fleet.Degraded},
		{Name: "d", Health: fleet.Connecting},
	}, meta.Members)
	assert.Equal(t, "alpha", meta.Members[0].Label())
	assert.Equal(t, "b", meta.Members[1].Label())
	assert.Equal(t, int32(1), calls.Load(), "only reachable members are asked")
}

func TestFleetMetaLabel(t *testing.T) {
	assert.Equal(t, "ad-hoc", (&FleetMeta{}).Label())
	assert.Equal(t, "prod", (&FleetMeta{Name: "prod"}).Label())
}

func TestFleetMetaSlowMemberDoesNotStall(t *testing.T) {
	c := newFleetInfo(100 * time.Millisecond)
	release := make(chan struct{})
	slow := func(ctx context.Context) (string, error) {
		select {
		case <-release:
			return "v1.29.0", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	view := &FleetView{Members: []FleetRef{
		{Name: "a", Health: fleet.Ready, Version: ver("v1.30.1")},
		{Name: "b", Health: fleet.Ready, Version: slow},
		{Name: "c", Health: fleet.Ready, Version: ver("v1.28.0")},
	}}

	start := time.Now()
	meta := c.fleetMeta(view)

	assert.Less(t, time.Since(start), 2*time.Second)
	assert.Equal(t, "v1.30.1", meta.Members[0].Version)
	assert.Empty(t, meta.Members[1].Version, "the slow member has no answer yet")
	assert.Equal(t, "v1.28.0", meta.Members[2].Version, "the others are not held back")
	assert.Equal(t, 3, meta.Ready())
}

func TestFleetMetaKeepsLastVersionOfSlowMember(t *testing.T) {
	c := newFleetInfo(100 * time.Millisecond)
	var hang atomic.Bool
	member := func(ctx context.Context) (string, error) {
		if hang.Load() {
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "v1.30.1", nil
	}
	view := &FleetView{Members: []FleetRef{{Name: "a", Health: fleet.Ready, Version: member}}}

	require.Equal(t, "v1.30.1", c.fleetMeta(view).Members[0].Version)

	hang.Store(true)
	assert.Equal(t, "v1.30.1", c.fleetMeta(view).Members[0].Version, "last known version")
}

func TestFleetMetaBoundsConcurrency(t *testing.T) {
	c := newFleetInfo(5 * time.Second)
	var running, peak atomic.Int32
	probe := func(context.Context) (string, error) {
		n := running.Add(1)
		defer running.Add(-1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)

		return "v1", nil
	}
	view := &FleetView{}
	for i := range 3 * fleetFetchers {
		view.Members = append(view.Members, FleetRef{Name: fmt.Sprintf("c%d", i), Health: fleet.Ready, Version: probe})
	}

	meta := c.fleetMeta(view)

	assert.LessOrEqual(t, peak.Load(), int32(fleetFetchers))
	for _, m := range meta.Members {
		assert.Equal(t, "v1", m.Version, m.Name)
	}
}

func TestClusterMetaDeltasFleet(t *testing.T) {
	a := &FleetMeta{Name: "prod", Members: []FleetMember{{Name: "a", Health: fleet.Ready}}}
	b := &FleetMeta{Name: "prod", Members: []FleetMember{{Name: "a", Health: fleet.Failed}}}
	same := &FleetMeta{Name: "prod", Members: []FleetMember{{Name: "a", Health: fleet.Ready}}}

	assert.False(t, (&ClusterMeta{Fleet: a}).Deltas(&ClusterMeta{Fleet: same}))
	assert.True(t, (&ClusterMeta{Fleet: a}).Deltas(&ClusterMeta{Fleet: b}), "a member's health changed")
	assert.True(t, (&ClusterMeta{}).Deltas(&ClusterMeta{Fleet: a}), "entering fleet mode")
	assert.True(t, (&ClusterMeta{Fleet: a}).Deltas(&ClusterMeta{}), "leaving fleet mode")
	assert.False(t, (&ClusterMeta{}).Deltas(&ClusterMeta{}))
}

func TestFleetMetaLoadIsSumOverSum(t *testing.T) {
	c := newFleetInfo(5 * time.Second)
	ver := func(context.Context) (string, error) { return "v1.30.1", nil }
	load := func(usedCPU, allocCPU, usedMEM, allocMEM int64) func(context.Context) (client.ClusterMetrics, error) {
		return func(context.Context) (client.ClusterMetrics, error) {
			return client.ClusterMetrics{UsedCPU: usedCPU, AllocCPU: allocCPU, UsedMEM: usedMEM, AllocMEM: allocMEM}, nil
		}
	}
	down := func(context.Context) (client.ClusterMetrics, error) {
		return client.ClusterMetrics{}, errors.New("no metrics")
	}
	view := &FleetView{Members: []FleetRef{
		// 90% of a small cluster and 10% of a big one: 18%, not the 50% mean.
		{Name: "small", Health: fleet.Ready, Version: ver, Load: load(900, 1000, 90, 100)},
		{Name: "big", Health: fleet.Ready, Version: ver, Load: load(900, 9000, 90, 900)},
		{Name: "nometrics", Health: fleet.Ready, Version: ver},
		{Name: "failing", Health: fleet.Ready, Version: ver, Load: down},
		{Name: "away", Health: fleet.Failed, Version: ver, Load: load(1000, 1000, 100, 100)},
	}}

	meta := c.fleetMeta(view)
	assert.Equal(t, 2, meta.Measured)
	assert.Equal(t, 18, meta.Cpu)
	assert.Equal(t, 18, meta.Mem)

	// A member that stops answering no longer counts.
	view.Members[1].Load = down
	meta = c.fleetMeta(view)
	assert.Equal(t, 1, meta.Measured)
	assert.Equal(t, 90, meta.Cpu)
}

// The load of a fleet is not told over the members that answered first: it
// waits for those that are ready and have a usage, up to a bound.
func TestFleetMetaLoadWaitsForEveryMember(t *testing.T) {
	c := newFleetInfo(100 * time.Millisecond)
	ver := func(context.Context) (string, error) { return "v1.30.1", nil }
	load := func(used, alloc int64) func(context.Context) (client.ClusterMetrics, error) {
		return func(context.Context) (client.ClusterMetrics, error) {
			return client.ClusterMetrics{UsedCPU: used, AllocCPU: alloc, UsedMEM: used, AllocMEM: alloc}, nil
		}
	}
	release := make(chan struct{})
	slow := func(ctx context.Context) (client.ClusterMetrics, error) {
		select {
		case <-release:
			return load(100, 1000)(ctx)
		case <-ctx.Done():
			return client.ClusterMetrics{}, ctx.Err()
		}
	}
	view := &FleetView{Members: []FleetRef{
		{Name: "fast", Health: fleet.Ready, Version: ver, Load: load(900, 1000)},
		{Name: "slow", Health: fleet.Ready, Version: ver, Load: slow},
	}}

	meta := c.fleetMeta(view)
	assert.Zero(t, meta.Measured, "the slow member has not answered: no figure")
	assert.Zero(t, meta.Cpu)
	assert.Equal(t, 100*time.Millisecond, c.fetchTimeout)

	close(release)
	require.Eventually(t, func() bool {
		meta = c.fleetMeta(view)
		return meta.Measured == 2
	}, 5*time.Second, 20*time.Millisecond)
	assert.Equal(t, 50, meta.Cpu)
}

// A member that is still connecting may have a usage to tell: the figure waits.
func TestFleetMetaLoadWaitsForConnectingMember(t *testing.T) {
	c := newFleetInfo(time.Second)
	ver := func(context.Context) (string, error) { return "v1.30.1", nil }
	fast := func(context.Context) (client.ClusterMetrics, error) {
		return client.ClusterMetrics{UsedCPU: 900, AllocCPU: 1000, UsedMEM: 900, AllocMEM: 1000}, nil
	}
	view := &FleetView{Members: []FleetRef{
		{Name: "fast", Health: fleet.Ready, Version: ver, Load: fast},
		{Name: "late", Health: fleet.Connecting},
	}}

	assert.Zero(t, c.fleetMeta(view).Measured)

	view.Members[1] = FleetRef{Name: "late", Health: fleet.Ready, Version: ver, Load: fast}
	assert.Equal(t, 2, c.fleetMeta(view).Measured)

	// A fleet that had a figure keeps it while a member comes back.
	view.Members[1] = FleetRef{Name: "late", Health: fleet.Connecting}
	c.data = &ClusterMeta{Fleet: &FleetMeta{Measured: 2, Cpu: 90, Mem: 90}}
	meta := c.fleetMeta(view)
	assert.Equal(t, 2, meta.Measured)
	assert.Equal(t, 90, meta.Cpu)
}

// A member that never answers does not hold the figure back for ever.
func TestFleetMetaLoadSettlesWithoutAnAnswer(t *testing.T) {
	c := newFleetInfo(50 * time.Millisecond)
	ver := func(context.Context) (string, error) { return "v1.30.1", nil }
	fast := func(context.Context) (client.ClusterMetrics, error) {
		return client.ClusterMetrics{UsedCPU: 900, AllocCPU: 1000, UsedMEM: 900, AllocMEM: 1000}, nil
	}
	stuck := func(ctx context.Context) (client.ClusterMetrics, error) {
		<-ctx.Done()
		return client.ClusterMetrics{}, ctx.Err()
	}
	view := &FleetView{Members: []FleetRef{
		{Name: "fast", Health: fleet.Ready, Version: ver, Load: fast},
		{Name: "stuck", Health: fleet.Ready, Version: ver, Load: stuck},
	}}

	assert.Zero(t, c.fleetMeta(view).Measured)

	c.mx.Lock()
	c.settleFrom = time.Now().Add(-time.Hour)
	c.mx.Unlock()
	meta := c.fleetMeta(view)
	assert.Equal(t, 1, meta.Measured, "past the bound, what answered is the figure")
	assert.Equal(t, 90, meta.Cpu)
}
