// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type captureListener struct {
	last *model.ClusterMeta
}

func (l *captureListener) ClusterInfoChanged(_, curr *model.ClusterMeta) { l.last = curr }
func (l *captureListener) ClusterInfoUpdated(curr *model.ClusterMeta)    { l.last = curr }

func TestClusterInfoZeroLiveClustersGracefulDegradation(t *testing.T) {
	cfg := &config.K9s{SkipLatestRevCheck: true}

	// Nil factory must not panic on Refresh.
	ci := model.NewClusterInfo(nil, "v0.0.0", cfg)
	ci.SetFleetFetchTimeout(100 * time.Millisecond)

	var listener captureListener
	ci.AddListener(&listener)

	// 1. All clusters Connecting -> "syncing 0/2…"
	ci.SetFleetSource(func() *model.FleetView {
		return &model.FleetView{
			Name: "prod",
			Members: []model.FleetRef{
				{Name: "east", Health: fleet.Connecting},
				{Name: "west", Health: fleet.Syncing},
			},
		}
	})
	ci.Refresh()
	require.NotNil(t, listener.last)
	require.NotNil(t, listener.last.Fleet)
	assert.Equal(t, 0, listener.last.Fleet.Ready())
	assert.Equal(t, "syncing 0/2…", listener.last.Fleet.Status())

	// 2. All clusters Offline -> "offline"
	ci.SetFleetSource(func() *model.FleetView {
		return &model.FleetView{
			Name: "prod",
			Members: []model.FleetRef{
				{Name: "east", Health: fleet.Offline},
				{Name: "west", Health: fleet.Offline},
			},
		}
	})
	ci.Refresh()
	require.NotNil(t, listener.last.Fleet)
	assert.Equal(t, 0, listener.last.Fleet.Ready())
	assert.Equal(t, "offline", listener.last.Fleet.Status())

	// 3. Initial cluster "east" is offline while "west" is Live -> "1/2 live" and metrics reported.
	ci.SetFleetSource(func() *model.FleetView {
		return &model.FleetView{
			Name: "prod",
			Members: []model.FleetRef{
				{Name: "east", Health: fleet.Offline},
				{
					Name:   "west",
					Health: fleet.Live,
					Version: func(context.Context) (string, error) {
						return "v1.31.0", nil
					},
					Load: func(context.Context) (client.ClusterMetrics, error) {
						return client.ClusterMetrics{UsedCPU: 50, AllocCPU: 100, UsedMEM: 25, AllocMEM: 100}, nil
					},
				},
			},
		}
	})
	ci.Refresh()
	require.NotNil(t, listener.last.Fleet)
	assert.Equal(t, 1, listener.last.Fleet.Ready())
	assert.Equal(t, "1/2 live", listener.last.Fleet.Status())
	assert.Equal(t, 50, listener.last.Cpu)
	assert.Equal(t, 25, listener.last.Mem)

	// 4. Empty fleet (0 members) -> degrades gracefully without panicking.
	ci.SetFleetSource(func() *model.FleetView {
		return &model.FleetView{Name: "prod"}
	})
	ci.Refresh()
	require.NotNil(t, listener.last)
	assert.Nil(t, listener.last.Fleet)
}
