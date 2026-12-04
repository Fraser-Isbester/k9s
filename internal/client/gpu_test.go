// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const mib = 1 << 20

func dcgm(name, node, uuid, v string, extra map[string]string) fakecluster.PromSample {
	l := map[string]string{"__name__": name, "Hostname": node, "UUID": uuid, "gpu": "0", "modelName": "A100"}
	for k, v := range extra {
		l[k] = v
	}
	return fakecluster.PromSample{Labels: l, Value: v}
}

func dcgmProm(q string) (code int, body string) {
	holder := map[string]string{"exported_namespace": "ml", "exported_pod": "train-1", "exported_container": "trainer"}
	switch {
	case strings.HasPrefix(q, "{__name__=~"):
		return 200, vec(
			dcgm("DCGM_FI_DEV_GPU_UTIL", "n1", "GPU-1", "73", holder),
			dcgm("DCGM_FI_DEV_FB_USED", "n1", "GPU-1", "10240", holder),
			dcgm("DCGM_FI_DEV_FB_FREE", "n1", "GPU-1", "30720", holder),
			dcgm("DCGM_FI_DEV_GPU_TEMP", "n1", "GPU-1", "66", holder),
			dcgm("DCGM_FI_DEV_POWER_USAGE", "n1", "GPU-1", "301.5", holder),
			dcgm("DCGM_FI_DEV_GPU_UTIL", "n2", "GPU-2", "0", nil),
		)
	case strings.HasPrefix(q, "timestamp("):
		return 200, vec(
			fakecluster.PromSample{Labels: dcgm("", "n1", "GPU-1", "", holder).Labels, Value: "1735689590"},
			fakecluster.PromSample{Labels: dcgm("", "n2", "GPU-2", "", nil).Labels, Value: "1735689591"},
		)
	case strings.HasPrefix(q, "max_over_time("):
		return 200, vec(
			fakecluster.PromSample{Labels: dcgm("", "n1", "GPU-1", "", holder).Labels, Value: "99"},
			fakecluster.PromSample{Labels: dcgm("", "n2", "GPU-2", "", nil).Labels, Value: "1"},
		)
	case strings.HasPrefix(q, "count_over_time("):
		return 200, vec(
			fakecluster.PromSample{Labels: dcgm("", "n1", "GPU-1", "", holder).Labels, Value: "40"},
			fakecluster.PromSample{Labels: dcgm("", "n2", "GPU-2", "", nil).Labels, Value: "40"},
		)
	}

	return 200, vec()
}

func TestGPUDevices(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.GPU.IdleWindow = 10 * time.Minute
	})
	var (
		mx   sync.Mutex
		seen []string
	)
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		mx.Lock()
		seen = append(seen, q)
		mx.Unlock()
		return dcgmProm(q)
	})

	dd, err := e.mx.GPUDevices(context.Background())
	require.NoError(t, err)
	require.Len(t, dd, 2)
	assert.Equal(t, 4, e.proxyRequests(), "4 queries for the whole cluster")

	d := dd[0]
	assert.Equal(t, "n1/GPU-1", d.Key())
	assert.Equal(t, "n1", d.Node)
	assert.Equal(t, "0", d.Index)
	assert.Equal(t, "A100", d.Model)
	assert.Equal(t, []client.GPUHolder{{Namespace: "ml", Pod: "train-1", Container: "trainer"}}, d.Holders)
	assert.Equal(t, client.GPUUtil|client.GPUMemUsed|client.GPUMemTotal|client.GPUTemp|client.GPUPower|client.GPUWindow, d.Have)
	assert.InDelta(t, 73, d.Util, 0)
	assert.Equal(t, int64(10240*mib), d.MemUsed)
	assert.Equal(t, int64(40960*mib), d.MemTotal)
	assert.InDelta(t, 66, d.TempC, 0)
	assert.InDelta(t, 301.5, d.PowerW, 0)
	assert.InDelta(t, 99, d.MaxUtil, 0)
	assert.Equal(t, 40, d.Samples)
	assert.Equal(t, int64(1735689590), d.SampledAt.Unix())

	idle := dd[1]
	assert.Equal(t, "n2", idle.Node)
	assert.Empty(t, idle.Holders)
	assert.Equal(t, client.GPUUtil|client.GPUWindow, idle.Have)

	mx.Lock()
	defer mx.Unlock()
	assert.Contains(t, seen, `timestamp(DCGM_FI_DEV_GPU_UTIL{cluster="c1"})`)
	assert.Contains(t, seen, `max_over_time(DCGM_FI_DEV_GPU_UTIL{cluster="c1"}[10m])`)

	_, err = e.mx.GPUDevices(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 4, e.proxyRequests(), "cached")

	gs, ok := e.mx.GPUSpec()
	require.True(t, ok)
	assert.InDelta(t, 5, gs.IdleThreshold, 0)
	assert.InDelta(t, 90, gs.TempCritical, 0)
	assert.Equal(t, prom.DefaultGPUMetrics(), gs.Metrics)
}

func TestGPUDevicesFailureIsVisible(t *testing.T) {
	e := newPromEnv(t, false, nil)
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		if strings.HasPrefix(q, "count_over_time(") {
			return 500, "boom"
		}
		return dcgmProm(q)
	})

	_, err := e.mx.GPUDevices(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), `metrics source thanos on "c1"`)
}

func mixedProm(clusters string) func(string) (int, string) {
	return func(q string) (int, string) {
		if strings.HasPrefix(q, "count(count by (cluster)") {
			return 200, vec(fakecluster.PromSample{Value: clusters})
		}

		return dcgmProm(q)
	}
}

func TestGPUDevicesWithoutMatchers(t *testing.T) {
	noMatchers := func(s *client.MetricsSpec) { s.Matchers = "" }

	t.Run("a source of one cluster needs none", func(t *testing.T) {
		e := newPromEnv(t, false, noMatchers)
		e.cluster.SetPrometheus(promNS, promSvc, mixedProm("1"))

		dd, err := e.mx.GPUDevices(context.Background())
		require.NoError(t, err)
		assert.Len(t, dd, 2)
		assert.Equal(t, 5, e.proxyRequests(), "the 4 queries and the one that counts the clusters")
	})

	t.Run("a source of several clusters fails visibly", func(t *testing.T) {
		e := newPromEnv(t, false, noMatchers)
		e.cluster.SetPrometheus(promNS, promSvc, mixedProm("3"))

		dd, err := e.mx.GPUDevices(context.Background())
		require.Error(t, err)
		assert.Empty(t, dd, "the devices of other clusters are not listed as this one's")
		assert.Contains(t, err.Error(), "matchers required")
		assert.Contains(t, err.Error(), `"c1"`)
		assert.Equal(t, client.MetricsFailed, e.mx.Status().State)
	})
}

func TestGPUDevicesNoDevices(t *testing.T) {
	e := newPromEnv(t, false, nil)
	e.cluster.SetPrometheus(promNS, promSvc, func(string) (int, string) { return 200, vec() })

	dd, err := e.mx.GPUDevices(context.Background())
	require.NoError(t, err)
	assert.Empty(t, dd)
}

func TestGPUDevicesCustomExporter(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.GPU.Metrics = prom.GPUMetrics{Util: "gpu_gfx_activity", MemUsed: "gpu_used_vram", MemTotal: "gpu_total_vram", MemUnit: 1}
		s.GPU.Labels = prom.GPULabels{GPU: []string{"gpu_id"}, Node: []string{"hostname"}, Model: []string{"card_model"}}
	})
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		if !strings.HasPrefix(q, "{__name__=~") {
			return 200, vec()
		}
		l := func(name string) map[string]string {
			return map[string]string{"__name__": name, "gpu_id": "2", "hostname": "amd1", "card_model": "MI300"}
		}
		return 200, vec(
			fakecluster.PromSample{Labels: l("gpu_gfx_activity"), Value: "12"},
			fakecluster.PromSample{Labels: l("gpu_used_vram"), Value: "1000"},
			fakecluster.PromSample{Labels: l("gpu_total_vram"), Value: "8000"},
		)
	})

	dd, err := e.mx.GPUDevices(context.Background())
	require.NoError(t, err)
	require.Len(t, dd, 1)
	assert.Equal(t, "amd1/2", dd[0].Key())
	assert.Equal(t, "MI300", dd[0].Model)
	assert.Equal(t, int64(1000), dd[0].MemUsed)
	assert.Equal(t, int64(8000), dd[0].MemTotal)
	assert.Equal(t, client.GPUUtil|client.GPUMemUsed|client.GPUMemTotal, dd[0].Have)
}

func TestGPUDeviceKey(t *testing.T) {
	assert.Equal(t, "n/GPU-1", (&client.GPUDevice{Node: "n", UUID: "GPU-1", Index: "0"}).Key())
	assert.Equal(t, "n/0", (&client.GPUDevice{Node: "n", Index: "0"}).Key())
	assert.Equal(t, "n/GPU-1/3", (&client.GPUDevice{Node: "n", UUID: "GPU-1", Instance: "3"}).Key())
}
