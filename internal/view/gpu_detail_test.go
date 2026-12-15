// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sampleDetailEntry() (entry *render.GPUEntry, peers []*render.GPUEntry) {
	e := &render.GPUEntry{
		Name: "nvl72-east", Cluster: "nvl72-east", Fleet: true,
		Node: "gb200-01", Index: "0", Model: "GB200",
		Have: client.GPUUtil | client.GPUMemUsed | client.GPUMemTotal |
			client.GPUTemp | client.GPUPower | client.GPUXID |
			client.GPUECCDBE | client.GPUNVLinkErr | client.GPUThrottle |
			client.GPUSMActive | client.GPUTensorActive | client.GPUDRAMActive |
			client.GPUNVLinkBW | client.GPUPCIeBW,
		Util: 88, MemUsed: 73 << 30, MemTotal: 80 << 30, TempC: 84, PowerW: 680,
		SMActive: 89, HasSM: true,
		TensorActive: 74, HasTensor: true,
		DRAMActive: 81, HasDRAM: true,
		NVLinkRxGBs: 310.5, NVLinkTxGBs: 295.2,
		PCIeRxGBs: 12.4, PCIeTxGBs: 8.1,
		SharingMode: "time-sliced",
		Pods:        []string{"infer/vllm-0", "infer/embed-2", "eval/runner-9"},
		Diagnosis:   "Memory-BW bound (decode)",
		XIDError:    79,
		XIDDesc:     "GPU has fallen off the bus",
		ECCDBE:      2,
		NVLinkErr:   4,
		Topology:    "clique:nvl72-rack-01",
		Faults:      []string{"XID:79", "ECC:DBE", "NVLINK", "THROTTLE"},
		Sampled:     time.Now(),
	}
	peer1 := &render.GPUEntry{
		Name: "nvl72-east", Cluster: "nvl72-east", Fleet: true,
		Node: "gb200-01", Index: "1", Model: "GB200",
		HasSM: true, SMActive: 91, Topology: "clique:nvl72-rack-01",
	}
	peer2 := &render.GPUEntry{
		Name: "nvl72-east", Cluster: "nvl72-east", Fleet: true,
		Node: "gb200-01", Index: "2", Model: "GB200",
		HasSM: true, SMActive: 12, Straggler: true, Topology: "clique:nvl72-rack-01",
	}

	return e, []*render.GPUEntry{e, peer1, peer2}
}

func TestGPUDetailRenderSections(t *testing.T) {
	entry, peers := sampleDetailEntry()
	d := NewGPUDetail(nil, entry, peers)
	require.NoError(t, d.Init(context.Background()))

	txt := d.RenderedText()

	// Efficiency & Diagnosis
	assert.Contains(t, txt, "Efficiency & Diagnosis")
	assert.Contains(t, txt, "SM Active:")
	assert.Contains(t, txt, "89%")
	assert.Contains(t, txt, "Tensor Core:")
	assert.Contains(t, txt, "74%")
	assert.Contains(t, txt, "HBM Bandwidth:")
	assert.Contains(t, txt, "81%")
	assert.Contains(t, txt, "HBM Capacity:")
	assert.Contains(t, txt, "73G/80G")
	assert.Contains(t, txt, "Kernel Active:")
	assert.Contains(t, txt, "88%")
	assert.Contains(t, txt, "Memory-BW bound (decode)")
	assert.Contains(t, txt, "█")

	// Hardware Health & Interconnect
	assert.Contains(t, txt, "Hardware Health & Interconnect")
	assert.Contains(t, txt, "XID:79 — GPU has fallen off the bus")
	assert.Contains(t, txt, "2 uncorrectable")
	assert.Contains(t, txt, "Rx 310.5 GB/s · Tx 295.2 GB/s")
	assert.Contains(t, txt, "(4 errors)")
	assert.Contains(t, txt, "Rx 12.4 GB/s · Tx 8.1 GB/s")
	assert.Contains(t, txt, "680W / 84°C")
	assert.Contains(t, txt, "THROTTLED")

	// Sharing Pods list
	assert.Contains(t, txt, "Sharing Pods (3 · time-sliced)")
	assert.Contains(t, txt, "▶ infer/vllm-0")
	assert.Contains(t, txt, "infer/embed-2")
	assert.Contains(t, txt, "eval/runner-9")

	// Domain Peers strip
	assert.Contains(t, txt, "Domain Peers (clique:nvl72-rack-01)")
	assert.Contains(t, txt, "*gb200-01/0 SM:89%")
	assert.Contains(t, txt, "gb200-01/1 SM:91% (OK)")
	assert.Contains(t, txt, "gb200-01/2 SM:12% (STRAGGLER)")
}

func TestGPUDetailProfilingOffFallback(t *testing.T) {
	entry := &render.GPUEntry{
		Name: "c1", Node: "n1", Index: "0", Model: "L4",
		Have: client.GPUUtil | client.GPUTemp | client.GPUPower,
		Util: 84, TempC: 60, PowerW: 70,
		SharingMode: "free",
		Topology:    "block:blk-1",
	}
	d := NewGPUDetail(nil, entry, []*render.GPUEntry{entry})
	require.NoError(t, d.Init(context.Background()))

	txt := d.RenderedText()
	assert.Contains(t, txt, "n/a (profiling off)")
	assert.Contains(t, txt, "84% (coarse GPU_UTIL)")
	assert.Contains(t, txt, "no pods allocated")
	assert.Contains(t, txt, "*n1/0 SM:~84% (OK)")
}

func TestGPUDetailPodSelectionAndNavigation(t *testing.T) {
	entry, peers := sampleDetailEntry()
	d := NewGPUDetail(nil, entry, peers)
	require.NoError(t, d.Init(context.Background()))

	assert.Equal(t, "infer/vllm-0", d.SelectedPod())

	// Move down with j and Down arrow
	d.keyboard(tcell.NewEventKey(tcell.KeyRune, 'j', tcell.ModNone))
	assert.Equal(t, "infer/embed-2", d.SelectedPod())
	assert.Contains(t, d.RenderedText(), "▶ infer/embed-2")

	d.keyboard(tcell.NewEventKey(tcell.KeyDown, 0, tcell.ModNone))
	assert.Equal(t, "eval/runner-9", d.SelectedPod())

	// Wrap around to first pod
	d.keyboard(tcell.NewEventKey(tcell.KeyRune, 'j', tcell.ModNone))
	assert.Equal(t, "infer/vllm-0", d.SelectedPod())

	// Move up with k wraps to last pod
	d.keyboard(tcell.NewEventKey(tcell.KeyRune, 'k', tcell.ModNone))
	assert.Equal(t, "eval/runner-9", d.SelectedPod())

	d.keyboard(tcell.NewEventKey(tcell.KeyUp, 0, tcell.ModNone))
	assert.Equal(t, "infer/embed-2", d.SelectedPod())
}

func TestGPUDetailActionsOnFleetApp(t *testing.T) {
	e := gpuFleet(t)
	g, b := gpuView(t, e, 6)
	a := e.app
	a.Content.Push(g)

	// Enter on an allocated GPU device row opens GPUDetail
	path := pathOf("beta", "b1|0|vision/infer")
	selectPath(t, b, path)
	g.enter(a, nil, nil, path)

	detail, ok := a.Content.Top().(*GPUDetail)
	require.True(t, ok, "expected *GPUDetail, got %T", a.Content.Top())
	assert.Equal(t, "GPU Detail", detail.Name())
	assert.Equal(t, "vision/infer", detail.SelectedPod())

	// Enter on GPUDetail jumps to selected Pod pinned to its cluster & namespace
	detail.keyboard(tcell.NewEventKey(tcell.KeyEnter, 0, tcell.ModNone))
	top, ok := a.Content.Top().(ResourceViewer)
	require.True(t, ok, "expected ResourceViewer (Pod), got %T", a.Content.Top())
	assert.Equal(t, "Pod", top.Name())
	ctx := top.GetContextFn()(context.Background())
	assert.Equal(t, "beta", ctx.Value(internal.KeyClusterPin))
	ns, own := browserOf(t, top).ownNamespace()
	assert.True(t, own)
	assert.Equal(t, "vision", ns)
	assert.Equal(t, `(^|\s)infer(\s|$)`, browserOf(t, top).CmdBuff().GetText())

	// Pop back to GPUDetail
	a.PrevCmd(nil)
	_, ok = a.Content.Top().(*GPUDetail)
	require.True(t, ok)

	// Press 'l' opens Log view for selected Pod
	detail.keyboard(tcell.NewEventKey(tcell.KeyRune, 'l', tcell.ModNone))
	lv, ok := a.Content.Top().(*Log)
	require.True(t, ok, "expected *Log, got %T", a.Content.Top())
	assert.Equal(t, "beta", lv.cluster)

	// Pop back to GPUDetail
	a.PrevCmd(nil)
	_, ok = a.Content.Top().(*GPUDetail)
	require.True(t, ok)

	// Press 'n' jumps to Node view for this GPU's node
	detail.keyboard(tcell.NewEventKey(tcell.KeyRune, 'n', tcell.ModNone))
	no, ok := a.Content.Top().(ResourceViewer)
	require.True(t, ok, "expected ResourceViewer (Node), got %T", a.Content.Top())
	assert.Equal(t, "Node", no.Name())

	// Pop back to GPUDetail, then Esc pops back to previous view
	a.PrevCmd(nil)
	_, ok = a.Content.Top().(*GPUDetail)
	require.True(t, ok)

	detail.keyboard(tcell.NewEventKey(tcell.KeyEscape, 0, tcell.ModNone))
	assert.Equal(t, g, a.Content.Top(), "Esc should return to :gpu")
}

func TestGPUDetailFreeDeviceWarnsOnPodJump(t *testing.T) {
	e := gpuFleet(t)
	g, _ := gpuView(t, e, 6)
	a := e.app

	// Enter on a free GPU still opens GPUDetail
	g.enter(a, nil, nil, pathOf("alpha", "a1|1|"))
	detail, ok := a.Content.Top().(*GPUDetail)
	require.True(t, ok, "expected *GPUDetail for free GPU, got %T", a.Content.Top())
	assert.Empty(t, detail.SelectedPod())

	// Pressing Enter or l on a free GPU warns and stays on GPUDetail
	detail.keyboard(tcell.NewEventKey(tcell.KeyEnter, 0, tcell.ModNone))
	assert.Equal(t, detail, a.Content.Top())
	m := nextFlash(t, a)
	assert.Equal(t, model.FlashWarn, m.Level)
	assert.Contains(t, m.Text, "not allocated to any pod")
}
