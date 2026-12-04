// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render

import (
	"fmt"
	"slices"
	"strconv"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/tview"
	"k8s.io/apimachinery/pkg/runtime"
)

var (
	_ model1.Preparer = (*Pod)(nil)
	_ model1.Preparer = (*Node)(nil)

	gpuPodHeader  = withGPUCols(defaultPodHeader, colGPU, "GPU%", "GMEM")
	gpuNodeHeader = wideOnly(withGPUCols(defaultNOHeader, colGPU, "GPU%", "GMEM%"), "GPU/A", "GPU/C", "SH-GPU/A", "SH-GPU/C")
)

// gpuListed is an object of a cluster that has GPUs.
type gpuListed interface {
	hasGPUCols() bool
}

func (p *PodWithMetrics) hasGPUCols() bool  { return p.GPUCols }
func (n *NodeWithMetrics) hasGPUCols() bool { return n.GPUCols }

// Prepare tells the renderer what it is about to render. A table has columns
// for GPUs only if its objects tell their cluster has some. It is the objects,
// not the rows rendered of them, that tell: rows held from an earlier refresh
// are not rendered again, but they have these columns as long as the objects
// still ask for them, which their render keys tell. A table whose columns the
// user chose has none.
func (b *Base) Prepare(oo []runtime.Object) {
	b.gpuCols = false
	if !b.specs.isEmpty() {
		return
	}
	for _, o := range oo {
		if g, ok := o.(gpuListed); ok && g.hasGPUCols() {
			b.gpuCols = true
			return
		}
	}
}

// withGPUCols adds GPU columns to a header, in front of its last column, which
// is the age. They are not about the metrics-server: they are shown whether it
// is there or not.
func withGPUCols(h model1.Header, count, util, mem string) model1.Header {
	right := model1.Attrs{Align: tview.AlignRight}
	out := make(model1.Header, 0, len(h)+3)
	out = append(out, h[:len(h)-1]...)
	out = append(out,
		model1.HeaderColumn{Name: count, Attrs: right},
		model1.HeaderColumn{Name: util, Attrs: right},
		model1.HeaderColumn{Name: mem, Attrs: right},
	)

	return append(out, h[len(h)-1])
}

// wideOnly returns a header whose named columns are shown only wide. The
// columns the GPU columns stand in for are such: the nodes' own GPU counts are
// those of the resource lists, which the GPU columns tell better.
func wideOnly(h model1.Header, names ...string) model1.Header {
	out := slices.Clone(h)
	for i := range out {
		if slices.Contains(names, out[i].Name) {
			out[i].Wide = true
		}
	}

	return out
}

// podGPUCells are the cells a pod has in the GPU columns: the GPUs it asks
// for, how busy they are and the memory they use. A pod that asks for none has
// nothing to tell, a pod the source says nothing of is not known to use none.
func podGPUCells(pwm *PodWithMetrics, asked int64) model1.Fields {
	if asked <= 0 {
		return model1.Fields{"", "", ""}
	}

	return model1.Fields{strconv.FormatInt(asked, 10), podGPUUtil(pwm.GPU), podGPUMem(pwm.GPU)}
}

func podGPUUtil(p *client.PodGPU) string {
	if u, ok := p.Util(); ok {
		return fmt.Sprintf("%.0f%%", u)
	}

	return NAValue
}

func podGPUMem(p *client.PodGPU) string {
	if p == nil || !p.MemKnown {
		return NAValue
	}
	u, unit := scaleBytes(p.MemUsed)

	return compact(float64(p.MemUsed)/u) + unit
}

// nodeGPUCells are the cells a node has in the GPU columns: the GPUs the pods
// ask for out of those it can allocate, how busy they are and how much of
// their memory is in use. A node without GPUs has nothing to tell.
func nodeGPUCells(n *client.NodeGPU) model1.Fields {
	if n == nil || n.Total <= 0 {
		return model1.Fields{"", "", ""}
	}

	util, mem := NAValue, NAValue
	if u, ok := n.Util(); ok {
		util = fmt.Sprintf("%.0f%%", u)
	}
	if n.MemKnown && n.MemTotal > 0 {
		mem = fmt.Sprintf("%.0f%%", 100*float64(n.MemUsed)/float64(n.MemTotal))
	}

	return model1.Fields{fmt.Sprintf("%d/%d", n.Alloc, n.Total), util, mem}
}

// podGPU folds what the GPU columns of a pod show into the digest of its
// row, as shown: a reading that moves but reads the same does not repaint.
func (d *digest) podGPU(p *PodWithMetrics) *digest {
	if !p.GPUCols {
		return d
	}

	return d.int(1).str(podGPUUtil(p.GPU)).str(podGPUMem(p.GPU))
}

// nodeGPU folds what the GPU columns of a node show into the digest of its row.
func (d *digest) nodeGPU(n *NodeWithMetrics) *digest {
	if !n.GPUCols {
		return d
	}
	cc := nodeGPUCells(n.GPU)

	return d.int(1).str(cc[0]).str(cc[1]).str(cc[2])
}
