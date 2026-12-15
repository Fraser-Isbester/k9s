// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"slices"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/gpu"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestGPUUXTitleFaultsAndModes(t *testing.T) {
	v := NewGPU(client.GpuGVR).(*GPU)
	v.stats.Set(&gpu.Summary{
		Alloc:      64,
		Total:      72,
		Devices:    72,
		Measured:   72,
		UtilSum:    72 * 78,
		Idle:       1,
		IdleKnown:  true,
		Faults:     2,
		Stragglers: 1,
		Zombies:    1,
	}, nil, nil, render.DefaultGPULimits())

	// Devices mode
	vv := v.titleVariants(72)
	assert.Equal(t, "72 · alloc 64/72 · util 78% · idle 1 · 2 faults · 1 straggler · 1 zombie", vv[0])

	// Nodes mode
	v.setGroupMode(gpuGroupNodes)
	assert.Equal(t, "9 nodes · alloc 64/72 · util 78% · idle 1 · 2 faults · 1 straggler · 1 zombie", v.titleVariants(9)[0])

	// Topology Domains mode
	v.setGroupMode(gpuGroupDomains)
	assert.Equal(t, "2 domains · alloc 64/72 · util 78% · idle 1 · 2 faults · 1 straggler · 1 zombie", v.titleVariants(2)[0])

	// Zero GPUs: concise "no GPUs" without n/a noise
	v.setGroupMode(gpuGroupDevices)
	v.stats.Set(&gpu.Summary{}, []string{"c1"}, nil, render.DefaultGPULimits())
	assert.Equal(t, "0 · no GPUs", v.titleVariants(0)[0])

	// GPUs present without metrics: omits util/idle n/a noise
	v.stats.Set(&gpu.Summary{Alloc: 2, Total: 4, Faults: 1}, nil, nil, render.DefaultGPULimits())
	assert.Equal(t, "4 · alloc 2/4 · 1 fault · no metrics", v.titleVariants(4)[0])
}

func TestGPUUXDropOrder(t *testing.T) {
	var (
		r  render.GPU
		oo []runtime.Object
	)
	for _, n := range []string{"alpha", "bravo", "charlie"} {
		oo = append(oo, &render.GPUEntry{
			Name: n, Cluster: n, Fleet: true, Node: "gpu-node-" + n, Index: "0", Model: "A100",
			Namespace: "ml", Pod: "train-" + n, Topology: "clique:nvl72-a",
		})
	}
	rows, hdr, err := model1.RenderRows("", &r, oo, nil, time.Now(), 0)
	require.NoError(t, err)

	makeData := func() *model1.TableData {
		d := model1.NewTableData(client.GpuGVR)
		d.Update(rows)
		d.SetHeader("", slices.Clone(hdr))

		return d
	}

	t.Run("narrow terminal keeps SM%, DRAM%, WORKLOADS, FAULTS", func(t *testing.T) {
		d := makeData()
		fitColumns(d, 80, gpuDropOrder)
		h := hidden(d.Header())
		assert.Contains(t, h, "POWER")
		assert.Contains(t, h, "MODEL")
		assert.Contains(t, h, "TENSOR%")
		assert.Contains(t, h, "TOPOLOGY")
		assert.NotContains(t, h, "SM%")
		assert.NotContains(t, h, "DRAM%")
		assert.NotContains(t, h, "WORKLOADS")
		assert.NotContains(t, h, "FAULTS")
	})

	t.Run("domain mode keeps TOPOLOGY and FAULTS visible", func(t *testing.T) {
		d := makeData()
		fitColumns(d, 80, gpuDomainDropOrder)
		h := hidden(d.Header())
		assert.NotContains(t, h, "TOPOLOGY")
		assert.NotContains(t, h, "SM%")
		assert.NotContains(t, h, "DRAM%")
		assert.NotContains(t, h, "WORKLOADS")
		assert.NotContains(t, h, "FAULTS")
	})
}

func TestGPUUXKeyBindings(t *testing.T) {
	v := NewGPU(client.GpuGVR).(*GPU)
	aa := ui.NewKeyActions()
	v.bindKeys(aa)

	_, hasShiftG := aa.Get(ui.KeyShiftG)
	_, hasShiftT := aa.Get(ui.KeyShiftT)
	_, hasI := aa.Get(ui.KeyI)
	assert.True(t, hasShiftG, "Shift-G bound")
	assert.True(t, hasShiftT, "Shift-T bound")
	assert.True(t, hasI, "I bound")
}
