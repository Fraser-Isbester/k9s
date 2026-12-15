// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package gpu_test

import (
	"errors"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/gpu"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	t0   = time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	spec = &client.GPUSpec{IdleThreshold: 5, IdleWindow: 10 * time.Minute}
)

func dev(node, idx string, holders ...client.GPUHolder) client.GPUDevice {
	return client.GPUDevice{
		Node: node, Index: idx, UUID: "GPU-" + node + idx, Holders: holders,
		Have: client.GPUUtil | client.GPUWindow, Util: 1, MaxUtil: 1, Samples: 40,
	}
}

func holder(ns, pod string) client.GPUHolder { return client.GPUHolder{Namespace: ns, Pod: pod} }

func running(ns, name, node string, gpus int, age time.Duration) gpu.Pod {
	return gpu.Pod{Namespace: ns, Name: name, Node: node, Phase: "Running", GPUs: gpus, Started: t0.Add(-age)}
}

func TestIsIdle(t *testing.T) {
	old := running("ml", "p", "n1", 1, time.Hour)
	d := func(mut func(*client.GPUDevice)) *client.GPUDevice {
		x := dev("n1", "0")
		mut(&x)
		return &x
	}
	uu := map[string]struct {
		d    *client.GPUDevice
		pod  *gpu.Pod
		spec *client.GPUSpec
		want gpu.IdleState
	}{
		"idle":                {d(func(*client.GPUDevice) {}), &old, spec, gpu.Idle},
		"under the threshold": {d(func(x *client.GPUDevice) { x.MaxUtil = 4.99 }), &old, spec, gpu.Idle},
		"at the threshold":    {d(func(x *client.GPUDevice) { x.MaxUtil = 5 }), &old, spec, gpu.NotIdle},
		"busy":                {d(func(x *client.GPUDevice) { x.MaxUtil = 80 }), &old, spec, gpu.NotIdle},
		"no pod":              {d(func(*client.GPUDevice) {}), nil, spec, gpu.NotIdle},
		"no spec":             {d(func(*client.GPUDevice) {}), &old, nil, gpu.IdleUnknown},
		"no window":           {d(func(x *client.GPUDevice) { x.Have &^= client.GPUWindow }), &old, spec, gpu.IdleUnknown},
		"one sample":          {d(func(x *client.GPUDevice) { x.Samples = 1 }), &old, spec, gpu.IdleUnknown},
		"two samples":         {d(func(x *client.GPUDevice) { x.Samples = 2 }), &old, spec, gpu.Idle},
		"young pod": {d(func(*client.GPUDevice) {}), func() *gpu.Pod {
			p := running("ml", "p", "n1", 1, 9*time.Minute)
			return &p
		}(), spec, gpu.IdleUnknown},
		"pod as old as the window": {d(func(*client.GPUDevice) {}), func() *gpu.Pod {
			p := running("ml", "p", "n1", 1, 10*time.Minute)
			return &p
		}(), spec, gpu.Idle},
		"pod not running": {d(func(*client.GPUDevice) {}), func() *gpu.Pod {
			p := running("ml", "p", "n1", 1, time.Hour)
			p.Phase = "Pending"
			return &p
		}(), spec, gpu.IdleUnknown},
		"pod without a start": {d(func(*client.GPUDevice) {}), &gpu.Pod{Phase: "Running"}, spec, gpu.IdleUnknown},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, gpu.IsIdle(u.d, u.pod, u.spec, t0))
		})
	}
}

func TestJoinHolders(t *testing.T) {
	nodes := []gpu.Node{{Name: "n1", GPUs: 3}, {Name: "n2", GPUs: 1}}
	fin := running("ml", "done", "n1", 1, time.Hour)
	fin.Phase = "Failed"
	pods := []gpu.Pod{
		running("ml", "ok", "n1", 1, time.Hour),
		running("ml", "elsewhere", "n2", 1, time.Hour),
		fin,
		running("ops", "exporter", "n1", 0, time.Hour),
	}
	devs := []client.GPUDevice{
		dev("n1", "0", holder("ml", "ok")),
		dev("n1", "1", holder("ml", "elsewhere")),
		dev("n1", "2", holder("ml", "done"), holder("ops", "exporter"), holder("ml", "ghost")),
		dev("n2", "0"),
	}

	dd := gpu.Join(devs, nodes, pods, spec, t0)

	require.Len(t, dd, 4)
	assert.Equal(t, "ml/ok", dd[0].Pod)
	assert.Equal(t, gpu.Idle, dd[0].Idle)
	assert.Empty(t, dd[1].Pod, "the pod is on another node")
	assert.Empty(t, dd[2].Pod, "finished, asks for no GPU, unknown")
	assert.Equal(t, gpu.NotIdle, dd[2].Idle, "nothing holds it: it is free, not idle")
	assert.Empty(t, dd[3].Pod)
}

func TestJoinSharedDevice(t *testing.T) {
	pods := []gpu.Pod{
		running("a", "late", "n1", 1, time.Hour),
		running("a", "early", "n1", 1, 2*time.Hour),
	}
	d := dev("n1", "0", holder("a", "late"), holder("a", "early"), holder("a", "late"))

	dd := gpu.Join([]client.GPUDevice{d}, []gpu.Node{{Name: "n1", GPUs: 1}}, pods, spec, t0)

	require.Len(t, dd, 1)
	assert.Equal(t, "a/early", dd[0].Pod, "the pod that has been there the longest")
	assert.Equal(t, 1, dd[0].Shared)
}

func TestJoinNodeNames(t *testing.T) {
	nodes := []gpu.Node{{Name: "n1.dc.example", GPUs: 1}, {Name: "n10.dc.example", GPUs: 1}}
	devs := []client.GPUDevice{dev("n1", "0"), dev("n10", "0"), dev("nope", "0"), dev("n1.dc.example", "0")}

	dd := gpu.Join(devs, nodes, nil, spec, t0)

	got := map[string]string{}
	for _, d := range dd {
		got[d.Node+"/"+d.UUID] = d.NodeName
	}
	assert.Equal(t, "n1.dc.example", got["n1/GPU-n10"])
	assert.Equal(t, "n10.dc.example", got["n10/GPU-n100"], "n1 is not a prefix of n10.dc.example")
	assert.Empty(t, got["nope/GPU-nope0"], "no node goes by that name")
	assert.Equal(t, "n1.dc.example", got["n1.dc.example/GPU-n1.dc.example0"])
}

func TestJoinAmbiguousNodeNameMatchesNone(t *testing.T) {
	nodes := []gpu.Node{{Name: "n1.a.example", GPUs: 1}, {Name: "n1.b.example", GPUs: 1}}

	dd := gpu.Join([]client.GPUDevice{dev("n1", "0")}, nodes, nil, spec, t0)

	for _, d := range dd {
		if d.Node == "n1" {
			assert.Empty(t, d.NodeName, "n1 could be either node")
		}
	}
}

func TestJoinMakesUpTheMissingDevices(t *testing.T) {
	nodes := []gpu.Node{{Name: "n1", GPUs: 4}, {Name: "n2", GPUs: 2}}
	pods := []gpu.Pod{
		running("ml", "big", "n1", 3, time.Hour),
		running("ml", "small", "n1", 1, time.Hour),
		running("ml", "other", "n2", 1, time.Hour),
	}
	// n1 reports one device, held by big. n2 reports none.
	dd := gpu.Join([]client.GPUDevice{dev("n1", "0", holder("ml", "big"))}, nodes, pods, spec, t0)

	require.Len(t, dd, 6)
	assert.False(t, dd[0].AllocOnly)
	assert.Equal(t, "ml/big", dd[0].Pod)
	var made []string
	for _, d := range dd[1:] {
		require.True(t, d.AllocOnly)
		made = append(made, d.Node+":"+d.Pod)
	}
	assert.Equal(t, []string{"n1:ml/big", "n1:ml/big", "n1:ml/small", "n2:ml/other", "n2:"}, made,
		"each pod gets what it asks for beyond what the exporter says it holds")
	assert.Equal(t, gpu.IdleUnknown, dd[1].Idle)
	assert.Equal(t, gpu.NotIdle, dd[5].Idle)
}

func TestSummarize(t *testing.T) {
	read := gpu.Inventory{Alloc: 3, Total: 8, Devices: []gpu.Device{
		{GPUDevice: client.GPUDevice{Have: client.GPUUtil, Util: 100}, Pod: "a/b", Idle: gpu.NotIdle},
		{GPUDevice: client.GPUDevice{Have: client.GPUUtil, Util: 50}, Pod: "a/c", Idle: gpu.Idle},
		{GPUDevice: client.GPUDevice{}, AllocOnly: true, Idle: gpu.IdleUnknown},
	}}
	failed := gpu.Inventory{Err: errors.New("down"), Alloc: 100, Total: 100}

	s := gpu.Summarize(read, failed)

	assert.Equal(t, gpu.Summary{Alloc: 3, Total: 8, Devices: 3, Measured: 2, UtilSum: 150, Idle: 1, IdleKnown: true}, s)
	u, ok := s.AvgUtil()
	assert.True(t, ok)
	assert.InDelta(t, 75, u, 0)
	assert.Equal(t, "alloc 3/8 · util 75% · idle 1", s.Text())
}

func TestSummaryTellsWhatItDoesNotKnow(t *testing.T) {
	s := gpu.Summarize(gpu.Inventory{Alloc: 2, Total: 4, Devices: []gpu.Device{
		{AllocOnly: true, Pod: "a/b", Idle: gpu.IdleUnknown},
	}})

	_, ok := s.AvgUtil()
	assert.False(t, ok)
	assert.Equal(t, "alloc 2/4 · no metrics", s.Text(), "omits util/idle n/a noise when unmeasured")
	empty := gpu.Summarize()
	assert.Equal(t, "no GPUs", empty.Text())

	withFault := gpu.Summary{Alloc: 2, Total: 4, Faults: 1, Zombies: 1}
	assert.Equal(t, "alloc 2/4 · no metrics · 1 fault · 1 zombie", withFault.Text())
}
