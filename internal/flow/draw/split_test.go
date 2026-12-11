// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"strings"
	"testing"

	"github.com/derailed/k9s/internal/flow"
	"github.com/stretchr/testify/assert"
)

func TestRenderWithSplitModesAndDrainedVsGap(t *testing.T) {
	snap := &flow.Snapshot{
		Service: flow.ServiceRef{Namespace: "shop", Name: "web"},
		Lanes: []flow.Lane{
			{
				Cluster: flow.ClusterRef{Name: "alpha"},
				State:   flow.LaneLive,
				Basis:   flow.BasisRequests,
				RPS:     flow.Some(100),
				Share:   flow.Share{Frac: flow.Some(1.0)},
				History: []flow.Measure{flow.Some(50), flow.Some(100), flow.Measure{}, flow.Some(0)},
			},
			{
				Cluster: flow.ClusterRef{Name: "beta"},
				State:   flow.LaneLive,
				Basis:   flow.BasisRequests,
				RPS:     flow.Some(0),
				History: []flow.Measure{flow.Some(10), flow.Some(0), flow.Measure{}, flow.Some(0)},
			},
		},
	}

	cShared, _ := RenderWith(snap, Cursor{Pod: -1}, 100, 12, testPalette(), Options{
		Mode:  Wide,
		Split: true,
		Scale: ScaleShared,
	})
	outShared := strings.Join(rows(cShared), "\n")
	assert.Contains(t, outShared, "TRAFFIC SPLIT (shared)")
	assert.Contains(t, outShared, "drained")
	assert.Contains(t, outShared, "▁")

	cPerLane, _ := RenderWith(snap, Cursor{Pod: -1}, 100, 12, testPalette(), Options{
		Mode:  Wide,
		Split: true,
		Scale: ScalePerLane,
	})
	outPerLane := strings.Join(rows(cPerLane), "\n")
	assert.Contains(t, outPerLane, "TRAFFIC SPLIT (per-lane)")
	assert.True(t, strings.Contains(outPerLane, "alpha") && strings.Contains(outPerLane, "beta"))
}
