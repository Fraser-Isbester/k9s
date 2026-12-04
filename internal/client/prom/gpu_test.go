// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom_test

import (
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGPUQueriesGolden(t *testing.T) {
	m := prom.DefaultGPUMetrics()
	w := 10 * time.Minute

	assert.Equal(t,
		`{__name__=~"DCGM_FI_DEV_GPU_UTIL|DCGM_FI_DEV_FB_USED|DCGM_FI_DEV_FB_FREE|DCGM_FI_DEV_GPU_TEMP|DCGM_FI_DEV_POWER_USAGE"}`,
		prom.GPUCurrent(m, ""))
	assert.Equal(t,
		`{__name__=~"DCGM_FI_DEV_GPU_UTIL|DCGM_FI_DEV_FB_USED|DCGM_FI_DEV_FB_FREE|DCGM_FI_DEV_GPU_TEMP|DCGM_FI_DEV_POWER_USAGE",cluster="a"}`,
		prom.GPUCurrent(m, `cluster="a"`))
	assert.Equal(t, `timestamp(DCGM_FI_DEV_GPU_UTIL)`, prom.GPUSampleTime(m, ""))
	assert.Equal(t, `timestamp(DCGM_FI_DEV_GPU_UTIL{cluster="a"})`, prom.GPUSampleTime(m, `cluster="a"`))
	assert.Equal(t, `max_over_time(DCGM_FI_DEV_GPU_UTIL[10m])`, prom.GPUWindowMax(m, "", w))
	assert.Equal(t, `max_over_time(DCGM_FI_DEV_GPU_UTIL{cluster="a"}[10m])`, prom.GPUWindowMax(m, `cluster="a"`, w))
	assert.Equal(t, `count_over_time(DCGM_FI_DEV_GPU_UTIL[10m])`, prom.GPUWindowCount(m, "", w))
}

func TestGPUQueriesCustomMetrics(t *testing.T) {
	m := prom.GPUMetrics{Util: "gpu_gfx_activity", MemUsed: "gpu_used_vram", MemTotal: "gpu_total_vram", MemUnit: 1}

	assert.Equal(t, `{__name__=~"gpu_gfx_activity|gpu_used_vram|gpu_total_vram"}`, prom.GPUCurrent(m, ""))

	noUtil := prom.GPUMetrics{MemUsed: "gpu_used_vram"}
	assert.Equal(t, `timestamp(gpu_used_vram)`, prom.GPUSampleTime(noUtil, ""))
	assert.Empty(t, prom.GPUWindowMax(noUtil, "", time.Minute))
	assert.Empty(t, prom.GPUWindowCount(noUtil, "", time.Minute))
	assert.Empty(t, prom.GPUCurrent(prom.GPUMetrics{}, ""))
	assert.Empty(t, prom.GPUSampleTime(prom.GPUMetrics{}, ""))
}

func sample(name string, lbl map[string]string, v float64) prom.Sample {
	l := map[string]string{"__name__": name}
	for k, v := range lbl {
		l[k] = v
	}
	return prom.Sample{Labels: l, Value: v, At: time.UnixMilli(1735689600000)}
}

func TestDeviceSamplesFromRealShapes(t *testing.T) {
	cur, _, err := prom.Parse(load(t, "dcgm_vector.json"))
	require.NoError(t, err)

	dd := prom.DeviceSamples(prom.DefaultGPUMetrics(), prom.DefaultGPULabels(), cur, nil, nil, nil)
	require.Len(t, dd, 1)
	d := dd[0]
	// Without honor_labels the pod is the exporter's own: it is reported as is,
	// k9s verifies holders against the API.
	assert.Equal(t, "gpu-node-1", d.Node) // from Hostname
	assert.Equal(t, "0", d.Index)
	assert.Equal(t, "GPU-aaaa", d.UUID)
	assert.Equal(t, "NVIDIA A100-SXM4-40GB", d.Model)
	assert.InDelta(t, 73, d.Values[prom.FieldUtil], 0)
	assert.InDelta(t, 10240, d.Values[prom.FieldMemUsed], 0)
	assert.NotContains(t, d.Values, prom.FieldMemTotal)
	assert.Equal(t, []prom.Holder{{Namespace: "gpu-operator", Pod: "nvidia-dcgm-exporter-abcde", Container: "nvidia-dcgm-exporter"}}, d.Holders)
	assert.False(t, d.HasWindow)
}

func TestDeviceSamplesExportedLabelsWin(t *testing.T) {
	cur, _, err := prom.Parse(load(t, "dcgm_exported.json"))
	require.NoError(t, err)

	dd := prom.DeviceSamples(prom.DefaultGPUMetrics(), prom.DefaultGPULabels(), cur, nil, nil, nil)
	require.Len(t, dd, 1)
	d := dd[0]
	assert.Equal(t, "gpu-node-1", d.Node) // kubernetes_node beats Hostname
	assert.Equal(t, []prom.Holder{{Namespace: "ml", Pod: "train-1", Container: "trainer"}}, d.Holders)
	assert.InDelta(t, 40960, d.Values[prom.FieldMemTotal], 0, "total is used + free")
}

func TestDeviceSamplesGrouping(t *testing.T) {
	m, l := prom.DefaultGPUMetrics(), prom.DefaultGPULabels()
	dev := func(extra map[string]string) map[string]string {
		lbl := map[string]string{"Hostname": "n1", "UUID": "GPU-1", "gpu": "0", "modelName": "A100"}
		for k, v := range extra {
			lbl[k] = v
		}
		return lbl
	}
	other := map[string]string{"Hostname": "n2", "UUID": "GPU-2", "gpu": "0"}

	cur := prom.Vector{
		sample("DCGM_FI_DEV_GPU_UTIL", dev(map[string]string{"exported_pod": "p1", "exported_namespace": "ns"}), 10),
		sample("DCGM_FI_DEV_GPU_UTIL", dev(map[string]string{"exported_pod": "p2", "exported_namespace": "ns"}), 10),
		sample("DCGM_FI_DEV_GPU_UTIL", dev(map[string]string{"exported_pod": "p1", "exported_namespace": "ns"}), 10),
		sample("DCGM_FI_DEV_FB_USED", dev(map[string]string{"exported_pod": "p1", "exported_namespace": "ns"}), 100),
		sample("DCGM_FI_DEV_FB_FREE", dev(map[string]string{"exported_pod": "p1", "exported_namespace": "ns"}), 900),
		sample("DCGM_FI_DEV_GPU_UTIL", dev(map[string]string{"GPU_I_ID": "3"}), 50),
		sample("DCGM_FI_DEV_GPU_TEMP", other, 71),
		sample("DCGM_FI_DEV_POWER_USAGE", other, 250.5),
		sample("SOMETHING_ELSE", other, 1),
	}
	ts := prom.Vector{{Labels: other, Value: 1735689590.5}}
	wmax := prom.Vector{{Labels: other, Value: 88}, {Labels: dev(map[string]string{"exported_pod": "p1"}), Value: 12}}
	wcount := prom.Vector{{Labels: other, Value: 60}, {Labels: dev(map[string]string{"exported_pod": "p1"}), Value: 60}, {Labels: dev(map[string]string{"exported_pod": "p2"}), Value: 60}}

	dd := prom.DeviceSamples(m, l, cur, ts, wmax, wcount)
	require.Len(t, dd, 3)

	// A device shared by two pods is one device with two holders.
	shared := dd[0]
	assert.Equal(t, "n1", shared.Node)
	assert.Empty(t, shared.Instance)
	assert.Equal(t, []prom.Holder{{Namespace: "ns", Pod: "p1"}, {Namespace: "ns", Pod: "p2"}}, shared.Holders)
	assert.InDelta(t, 1000, shared.Values[prom.FieldMemTotal], 0)
	assert.InDelta(t, 12, shared.MaxUtil, 0)
	assert.Equal(t, 60, shared.Samples, "samples are not summed across holders")
	assert.True(t, shared.HasWindow)

	// A MIG instance is told apart from its parent.
	mig := dd[1]
	assert.Equal(t, "3", mig.Instance)
	assert.False(t, mig.HasWindow)
	assert.Empty(t, mig.Holders)

	idle := dd[2]
	assert.Equal(t, "n2", idle.Node)
	assert.InDelta(t, 71, idle.Values[prom.FieldTemp], 0)
	assert.InDelta(t, 250.5, idle.Values[prom.FieldPower], 0)
	assert.InDelta(t, 88, idle.MaxUtil, 0)
	assert.Equal(t, int64(1735689590500), idle.SampledAt.UnixMilli())
}

func TestDeviceSamplesDeviceWithoutIdentity(t *testing.T) {
	dd := prom.DeviceSamples(prom.DefaultGPUMetrics(), prom.DefaultGPULabels(),
		prom.Vector{sample("DCGM_FI_DEV_GPU_UTIL", map[string]string{"Hostname": "n"}, 1)}, nil, nil, nil)
	require.Len(t, dd, 1)
	assert.Equal(t, "n", dd[0].Node)
}

func TestDeviceSamplesNothing(t *testing.T) {
	assert.Empty(t, prom.DeviceSamples(prom.DefaultGPUMetrics(), prom.DefaultGPULabels(), nil, nil, nil, nil))
}
