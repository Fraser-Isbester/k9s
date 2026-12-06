// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClusterInfoFleetGPU(t *testing.T) {
	ci := newInfoView(t)
	prev, curr := fleetMeta(
		model.FleetMember{Name: "alpha", Health: fleet.Ready},
		model.FleetMember{Name: "beta", Health: fleet.Ready},
		model.FleetMember{Name: "gamma", Health: fleet.Ready},
	)
	curr.Fleet.GPU = &model.GPUMeta{Alloc: 37, Total: 64, Util: 41, UtilKnown: true, Reporting: 3}

	ci.render(prev, curr)
	got := texts(ci)
	require.Len(t, got, 6)
	assert.Equal(t, "GPU:|alloc 37/64 · util 41%", got[5])

	t.Run("what is not known is left out", func(t *testing.T) {
		curr.Fleet.GPU = &model.GPUMeta{Alloc: 3, Total: 6, Reporting: 3}
		ci.render(prev, curr)
		assert.Equal(t, "GPU:|alloc 3/6", texts(ci)[5])
	})

	t.Run("idle GPUs are told, in color", func(t *testing.T) {
		curr.Fleet.GPU = &model.GPUMeta{Alloc: 37, Total: 64, Util: 41, UtilKnown: true, Idle: 9, IdleKnown: true, Reporting: 3}
		ci.render(prev, curr)
		assert.Equal(t, "GPU:|alloc 37/64 · util 41% · [mediumvioletred::b]9 idle[-::-]", texts(ci)[5])
	})

	t.Run("not every cluster told", func(t *testing.T) {
		curr.Fleet.GPU = &model.GPUMeta{Alloc: 37, Total: 64, Util: 41, UtilKnown: true, Reporting: 2}
		ci.render(prev, curr)
		assert.Equal(t, "GPU:|alloc 37/64 · util 41% (2/3)", texts(ci)[5])
	})

	t.Run("a cluster that stopped answering leaves its last figures, marked", func(t *testing.T) {
		curr.Fleet.GPU = &model.GPUMeta{Alloc: 37, Total: 64, Reporting: 3, Late: 1}
		curr.Fleet.Measured, curr.Fleet.Late = 3, 1
		ci.render(prev, curr)
		got := texts(ci)
		assert.Contains(t, got[5], "alloc 37/64 [")
		assert.Contains(t, got[5], "stale")
		var marked int
		for _, l := range got[:5] {
			if strings.Contains(l, "stale") {
				marked++
			}
		}
		assert.Equal(t, 2, marked, "CPU and MEM")
		curr.Fleet.Late = 0
	})

	t.Run("the header keeps its height", func(t *testing.T) {
		curr.Fleet.Members[0].Metrics.Custom = true
		curr.Fleet.Members[0].Metrics.Source = "prom"
		ci.render(prev, curr)
		assert.LessOrEqual(t, len(texts(ci)), 7)
	})

	t.Run("no GPUs, no row", func(t *testing.T) {
		curr.Fleet.GPU = nil
		ci.render(prev, curr)
		assert.Len(t, texts(ci), 5)
	})
}

func TestClusterInfoSingleGPU(t *testing.T) {
	ci := newInfoView(t)
	prev, curr := singleMeta()
	curr.GPU = &model.GPUMeta{Alloc: 6, Total: 8, Util: 41, UtilKnown: true, Reporting: 1}

	ci.render(prev, curr)
	got := texts(ci)
	require.Len(t, got, 7, "the header has room for 7 rows")
	assert.Equal(t, "Context:|alpha [RW]", got[0])
	assert.Equal(t, "User:|fred", got[1], "the cluster gives its row to the GPUs")
	assert.Equal(t, "GPU:|alloc 6/8 · util 41%", got[6])

	curr.GPU = nil
	ci.render(prev, curr)
	got = texts(ci)
	require.Len(t, got, 7)
	assert.Equal(t, "Cluster:|alpha-cluster", got[1])
	assert.Equal(t, "MEM:|"+ci.GetCell(6, 1).Text, got[6])
}

// headerMeta refreshes the header model of an app and returns what it says.
func headerMeta(t *testing.T, e *fleetEnv) *model.ClusterMeta {
	t.Helper()

	a := e.app
	a.Config.K9s.SkipLatestRevCheck = true
	l := new(metaListener)
	a.clusterModel.AddListener(l)
	a.clusterModel.SetFleetSource(a.headerFleetView)
	a.clusterModel.Refresh()

	meta := l.get()
	require.NotNil(t, meta)

	return meta
}

func TestHeaderGPUOfFleet(t *testing.T) {
	e := gpuFleet(t)

	meta := headerMeta(t, e)
	require.NotNil(t, meta.Fleet)
	g := meta.Fleet.GPU
	require.NotNil(t, g, "the clusters have GPUs")
	assert.Equal(t, model.GPUMeta{Alloc: 3, Total: 6, Util: 38, UtilKnown: true, Idle: 1, IdleKnown: true, Reporting: 3}, *g)

	t.Run("a cluster that is down is not counted, and said so", func(t *testing.T) {
		e.clusters["gamma"].SetReachable(false)
		for range int(e.app.Config.K9s.MaxConnRetry) + 1 {
			e.app.checkFleet(t.Context())
		}
		meta := headerMeta(t, e)
		require.NotNil(t, meta.Fleet.GPU)
		assert.Equal(t, 4, meta.Fleet.GPU.Total)
		assert.Equal(t, 2, meta.Fleet.GPU.Reporting)
	})
}

func TestHeaderGPUOfFleetWithoutGPUs(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	e.clusters["alpha"].Add(fakecluster.NewObject("v1", "Node", "", "n1"))
	e.dial(t)

	meta := headerMeta(t, e)
	require.NotNil(t, meta.Fleet)
	assert.Nil(t, meta.Fleet.GPU, "no row for what is not there")
}

func TestHeaderGPUOfSingleCluster(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	e.clusters["alpha"].Add(fakecluster.GPUNode("a1", 4), fakecluster.GPUPod("ml", "train", "a1", 3, time.Now().Add(-time.Hour)))

	meta := headerMeta(t, e)
	require.NotNil(t, meta.GPU)
	assert.Equal(t, model.GPUMeta{Alloc: 3, Total: 4, Reporting: 1}, *meta.GPU, "allocation without a source")
	assert.Nil(t, meta.Fleet)
}

func TestHeaderGPUOfSingleClusterWithoutGPUs(t *testing.T) {
	e := newFleetApp(t, false, "alpha")

	meta := headerMeta(t, e)
	assert.Nil(t, meta.GPU)
}
