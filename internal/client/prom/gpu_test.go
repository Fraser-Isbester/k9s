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

	const wantAll = `DCGM_FI_DEV_GPU_UTIL|DCGM_FI_DEV_FB_USED|DCGM_FI_DEV_FB_FREE|DCGM_FI_DEV_GPU_TEMP|DCGM_FI_DEV_POWER_USAGE|DCGM_FI_DEV_XID_ERRORS|DCGM_FI_DEV_ECC_DBE_VOL_TOTAL|DCGM_FI_DEV_NVLINK_REPLAY_ERROR_COUNT|DCGM_FI_DEV_NVLINK_CRC_FLIT_ERROR_COUNT_TOTAL|DCGM_FI_DEV_POWER_VIOLATION|DCGM_FI_DEV_THERMAL_VIOLATION|DCGM_FI_PROF_SM_ACTIVE|DCGM_FI_PROF_PIPE_TENSOR_ACTIVE|DCGM_FI_PROF_DRAM_ACTIVE|DCGM_FI_PROF_NVLINK_RX_BYTES|DCGM_FI_PROF_NVLINK_TX_BYTES|DCGM_FI_PROF_PCIE_RX_BYTES|DCGM_FI_PROF_PCIE_TX_BYTES`
	const wantFaults = `DCGM_FI_DEV_XID_ERRORS|DCGM_FI_DEV_ECC_DBE_VOL_TOTAL|DCGM_FI_DEV_NVLINK_REPLAY_ERROR_COUNT|DCGM_FI_DEV_NVLINK_CRC_FLIT_ERROR_COUNT_TOTAL|DCGM_FI_DEV_POWER_VIOLATION|DCGM_FI_DEV_THERMAL_VIOLATION`

	assert.Equal(t, `{__name__=~"`+wantAll+`"}`, prom.GPUCurrent(m, ""))
	assert.Equal(t, `{__name__=~"`+wantAll+`",cluster="a"}`, prom.GPUCurrent(m, `cluster="a"`))
	assert.Equal(t, `{__name__=~"`+wantFaults+`"}`, prom.GPUFaults(m, ""))
	assert.Equal(t, `{__name__=~"`+wantFaults+`",cluster="a"}`, prom.GPUFaults(m, `cluster="a"`))
	assert.Empty(t, prom.GPUFaults(prom.GPUMetrics{}, ""))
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

func TestDeviceSamplesHardwareFaults(t *testing.T) {
	lbl := map[string]string{"Hostname": "gpu-n1", "UUID": "GPU-fault", "gpu": "0", "modelName": "NVIDIA H100 80GB HBM3"}
	cur := prom.Vector{
		sample("DCGM_FI_DEV_GPU_UTIL", lbl, 42),
		sample("DCGM_FI_DEV_GPU_TEMP", lbl, 84),
		sample("DCGM_FI_DEV_XID_ERRORS", lbl, 79),
		sample("DCGM_FI_DEV_ECC_DBE_VOL_TOTAL", lbl, 3),
		sample("DCGM_FI_DEV_NVLINK_REPLAY_ERROR_COUNT", lbl, 12),
		sample("DCGM_FI_DEV_NVLINK_CRC_FLIT_ERROR_COUNT_TOTAL", lbl, 2),
		sample("DCGM_FI_DEV_POWER_VIOLATION", lbl, 1),
		sample("DCGM_FI_DEV_THERMAL_VIOLATION", lbl, 5),
	}

	dd := prom.DeviceSamples(prom.DefaultGPUMetrics(), prom.DefaultGPULabels(), cur, nil, nil, nil)
	require.Len(t, dd, 1)
	d := dd[0]
	assert.InDelta(t, 42, d.Values[prom.FieldUtil], 0)
	assert.InDelta(t, 84, d.Values[prom.FieldTemp], 0)
	assert.InDelta(t, 79, d.Values[prom.FieldXID], 0)
	assert.InDelta(t, 3, d.Values[prom.FieldECCDBE], 0)
	assert.InDelta(t, 12, d.Values[prom.FieldNVLinkReplay], 0)
	assert.InDelta(t, 2, d.Values[prom.FieldNVLinkCRC], 0)
	assert.InDelta(t, 1, d.Values[prom.FieldPowerViolation], 0)
	assert.InDelta(t, 5, d.Values[prom.FieldThermalViolation], 0)
}

func TestDeviceSamplesProfilingMetrics(t *testing.T) {
	lbl := map[string]string{"Hostname": "gpu-n1", "UUID": "GPU-prof", "gpu": "0", "modelName": "NVIDIA H100 80GB HBM3"}
	cur := prom.Vector{
		sample("DCGM_FI_DEV_GPU_UTIL", lbl, 92),
		sample("DCGM_FI_PROF_SM_ACTIVE", lbl, 0.89),
		sample("DCGM_FI_PROF_PIPE_TENSOR_ACTIVE", lbl, 0.76),
		sample("DCGM_FI_PROF_DRAM_ACTIVE", lbl, 0.68),
		sample("DCGM_FI_PROF_NVLINK_RX_BYTES", lbl, 310e9),
		sample("DCGM_FI_PROF_NVLINK_TX_BYTES", lbl, 295e9),
		sample("DCGM_FI_PROF_PCIE_RX_BYTES", lbl, 12.5e9),
		sample("DCGM_FI_PROF_PCIE_TX_BYTES", lbl, 8.2e9),
	}

	dd := prom.DeviceSamples(prom.DefaultGPUMetrics(), prom.DefaultGPULabels(), cur, nil, nil, nil)
	require.Len(t, dd, 1)
	d := dd[0]
	assert.InDelta(t, 92, d.Values[prom.FieldUtil], 0)
	assert.InDelta(t, 0.89, d.Values[prom.FieldSMActive], 1e-9)
	assert.InDelta(t, 0.76, d.Values[prom.FieldTensorActive], 1e-9)
	assert.InDelta(t, 0.68, d.Values[prom.FieldDRAMActive], 1e-9)
	assert.InDelta(t, 310e9, d.Values[prom.FieldNVLinkRx], 1e-3)
	assert.InDelta(t, 295e9, d.Values[prom.FieldNVLinkTx], 1e-3)
	assert.InDelta(t, 12.5e9, d.Values[prom.FieldPCIeRx], 1e-3)
	assert.InDelta(t, 8.2e9, d.Values[prom.FieldPCIeTx], 1e-3)
}
