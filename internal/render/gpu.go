// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render

import (
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/duration"
)

const (
	colGPU   = "GPU"
	colUtil  = "UTIL"
	colMem   = "MEM"
	colMemP  = "%MEM"
	colTemp  = "TEMP"
	colPower = "POWER"
	colPod   = "POD"
	colIdle  = "IDLE"
	colNode  = "NODE"
	colModel = "MODEL"

	gpuIdleText = "idle"
)

// GPUIdle tells if a device that is allocated to a pod does any work.
type GPUIdle int8

const (
	// GPUIdleUnknown is for an allocated device that can't be told yet.
	GPUIdleUnknown GPUIdle = iota
	// GPUBusy is for a device that is not idle, or not allocated.
	GPUBusy
	// GPUIdling is for a device that is allocated to a pod and does nothing.
	GPUIdling
)

// GPULimits are the thresholds that flag a device.
type GPULimits struct {
	// UtilHot is a utilization in percent from which a device is hot.
	UtilHot float64
	// TempWarn and TempCrit are temperatures in °C.
	TempWarn, TempCrit float64
	// StaleAfter is the age from which a sample is stale.
	StaleAfter time.Duration
}

// DefaultGPULimits returns the thresholds used when nothing tells otherwise.
func DefaultGPULimits() GPULimits {
	return GPULimits{UtilHot: 90, TempWarn: 80, TempCrit: 90, StaleAfter: 2 * time.Minute}
}

// GPUEntry is a GPU of a cluster, or the GPUs of a node when Group is set.
type GPUEntry struct {
	// Name identifies the cluster: it is the name of its session.
	Name string
	// Cluster is what to call the cluster.
	Cluster string
	// Fleet is true if the entry is one of several clusters': rows are then
	// qualified with their cluster and show it.
	Fleet bool

	Node string
	// NodeUnmatched is true if no node of the cluster goes by Node.
	NodeUnmatched bool
	// Index tells the device on its node. Blank for a device that is made up
	// from the node's capacity.
	Index string
	// Seq tells apart the devices of a node that have no index.
	Seq   int
	Model string

	// Have tells which of the readings below are known.
	Have              client.GPUField
	Util              float64
	MemUsed, MemTotal int64
	TempC, PowerW     float64
	// Sampled is when the exporter reported last. Zero if never.
	Sampled time.Time
	Age     time.Duration

	Namespace, Pod string
	// Shared is the number of other pods that hold the device.
	Shared int
	Idle   GPUIdle
	// AllocOnly is true for a device that is made up from the node's capacity:
	// nothing is known of it but who holds it.
	AllocOnly bool

	// Group is true for an entry that stands for the GPUs of a node.
	Group     bool
	Devices   int
	Allocated int
	IdleCount int
	// IdleUnknown is the number of allocated devices that can't be told yet.
	IdleUnknown int
	Namespaces  int
	Pods        int
}

// GetObjectKind returns a schema object.
func (*GPUEntry) GetObjectKind() schema.ObjectKind { return nil }

// DeepCopyObject returns a copy.
func (e *GPUEntry) DeepCopyObject() runtime.Object {
	c := *e

	return &c
}

// GPU renders the GPUs of a fleet. Its rows are made up on every refresh and
// carry no resource version: nothing about them is to be cached.
type GPU struct {
	Base

	fleet atomic.Bool
}

// Header returns a header row. The cluster column is for entries of a fleet,
// which the rows rendered before it tell. It goes before the age.
func (g *GPU) Header(string) model1.Header {
	h := make(model1.Header, 0, 14)
	// A reading that is not known is blank in the cell and shown as n/a. It
	// sorts after the readings that are known, whichever way they are sorted.
	right := model1.Attrs{Align: tview.AlignRight, Decorator: naIfBlank, NALast: true}

	h = append(h,
		model1.HeaderColumn{Name: colNode},
		model1.HeaderColumn{Name: colGPU, Attrs: right},
		model1.HeaderColumn{Name: colModel},
		model1.HeaderColumn{Name: colUtil, Attrs: right},
		model1.HeaderColumn{Name: colMem, Attrs: right},
		model1.HeaderColumn{Name: colMemP, Attrs: right},
		model1.HeaderColumn{Name: colTemp, Attrs: right},
		model1.HeaderColumn{Name: colPower, Attrs: right},
		model1.HeaderColumn{Name: colNamespace},
		model1.HeaderColumn{Name: colPod},
		model1.HeaderColumn{Name: colIdle},
	)
	if g.fleet.Load() {
		h = append(h, model1.HeaderColumn{Name: model1.ClusterColName})
	}

	return append(h, model1.HeaderColumn{Name: colAge, Attrs: model1.Attrs{Time: true, Align: tview.AlignRight}})
}

// Render renders a GPU to screen.
func (g *GPU) Render(o any, _ string, r *model1.Row) error {
	e, ok := o.(*GPUEntry)
	if !ok {
		return fmt.Errorf("expected *GPUEntry, but got %T", o)
	}
	g.fleet.Store(e.Fleet)

	r.ID = client.ClusterFQN(e.clusterKey(), e.id())
	r.Age = e.Sampled
	r.Fields = make(model1.Fields, 0, 13)
	if e.Fleet {
		r.Cluster = e.Name
	}
	node := e.Node
	if e.NodeUnmatched {
		node += "?"
	}

	if e.Group {
		r.Fields = append(r.Fields, node, fmt.Sprintf("%d/%d", e.Allocated, e.Devices), e.Model,
			gpuPercent(e.Have&client.GPUUtil != 0, e.Util), gpuMem(e), gpuMemPercent(e),
			gpuTemp(e), gpuPower(e), count(e.Namespaces, "ns", e.Namespace), count(e.Pods, "pods", e.Pod),
			groupIdle(e))
		g.finish(r, e)

		return nil
	}

	pod := e.Pod
	if pod != "" && e.Shared > 0 {
		pod += fmt.Sprintf(" +%d", e.Shared)
	}
	idx := e.Index
	if idx == "" {
		idx = "-"
	}
	idle := idleText(e.Idle)
	if e.AllocOnly && idle == "?" {
		// Nothing is known of such a device, which is not a question to be asked.
		idle = NAValue
	}
	r.Fields = append(r.Fields, node, idx, e.Model,
		gpuPercent(e.Have&client.GPUUtil != 0, e.Util), gpuMem(e), gpuMemPercent(e),
		gpuTemp(e), gpuPower(e), e.Namespace, pod, idle)
	g.finish(r, e)

	return nil
}

// finish adds to the fields of a row what ends it: the cluster, if the entry is
// of a fleet, and the age.
func (*GPU) finish(r *model1.Row, e *GPUEntry) {
	if e.Fleet {
		r.Fields = append(r.Fields, e.Cluster)
	}
	r.Fields = append(r.Fields, gpuAge(e))
}

// ColorerFunc colors a GPU row with the default thresholds.
func (*GPU) ColorerFunc() model1.ColorerFunc {
	return GPUColorer(DefaultGPULimits)
}

// GPUColorer colors a GPU row: dim where the numbers are missing or old, red
// where it overheats, orange where it runs hot, the highlight where a pod
// holds a device that does nothing.
func GPUColorer(limits func() GPULimits) model1.ColorerFunc {
	return func(ns string, h model1.Header, re *model1.RowEvent) tcell.Color {
		l := limits()
		cell := func(name string) string {
			if i, ok := h.IndexOf(name, true); ok && i < len(re.Row.Fields) {
				return strings.TrimSpace(re.Row.Fields[i])
			}

			return ""
		}

		util, utilOK := leadingNumber(cell(colUtil))
		temp, tempOK := leadingNumber(cell(colTemp))
		switch {
		case !utilOK && !tempOK, !re.Row.Age.IsZero() && time.Since(re.Row.Age) > l.StaleAfter:
			return model1.CompletedColor
		case tempOK && temp >= l.TempCrit:
			return model1.ErrColor
		case utilOK && util >= l.UtilHot, tempOK && temp >= l.TempWarn:
			return model1.PendingColor
		case cell(colIdle) == gpuIdleText:
			return model1.HighlightColor
		}

		return model1.DefaultColorer(ns, h, re)
	}
}

// clusterKey qualifies the path of an entry of a fleet with its cluster.
func (e *GPUEntry) clusterKey() string {
	if e.Fleet {
		return e.Name
	}

	return ""
}

// id is the row path of an entry within its cluster: for a node, its name; for
// a device, its node, its index and the pod that holds it.
func (e *GPUEntry) id() string {
	if e.Group {
		return e.Node
	}
	idx := e.Index
	if idx == "" {
		idx = "#" + strconv.Itoa(e.Seq)
	}
	pod := e.Pod
	if pod != "" {
		pod = e.Namespace + "/" + pod
	}

	return e.Node + "|" + idx + "|" + pod
}

// GPUPod returns the namespace and name of the pod a device row is of, or
// blank if it is not allocated or the path is that of a node.
func GPUPod(path string) (ns, pod string) {
	p := client.PlainPath(path)
	parts := strings.Split(p, "|")
	if len(parts) != 3 || parts[2] == "" {
		return "", ""
	}

	return client.Namespaced(parts[2])
}

// GPUNode returns the node a row path is of.
func GPUNode(path string) string {
	p := client.PlainPath(path)
	n, _, _ := strings.Cut(p, "|")

	return n
}

// groupIdle tells how many devices of a node idle. It is a question mark where
// none of the allocated ones can be told yet, and the number is followed by one
// where some can't.
func groupIdle(e *GPUEntry) string {
	switch {
	case e.IdleUnknown > 0 && e.IdleUnknown == e.Allocated:
		return "?"
	case e.IdleUnknown > 0:
		return strconv.Itoa(e.IdleCount) + "? " + gpuIdleText
	default:
		return strconv.Itoa(e.IdleCount) + " " + gpuIdleText
	}
}

func naIfBlank(s string) string {
	if s == "" {
		return NAValue
	}

	return s
}

func idleText(i GPUIdle) string {
	switch i {
	case GPUIdling:
		return gpuIdleText
	case GPUIdleUnknown:
		return "?"
	case GPUBusy:
		return ""
	}

	return ""
}

// count shows a number of things, or the thing itself where it is alone.
func count(n int, unit, one string) string {
	switch {
	case n == 0:
		return ""
	case n == 1:
		return one
	default:
		return fmt.Sprintf("%d %s", n, unit)
	}
}

func gpuPercent(ok bool, v float64) string {
	if !ok {
		return ""
	}

	return fmt.Sprintf("%.0f%%", v)
}

func gpuTemp(e *GPUEntry) string {
	if e.Have&client.GPUTemp == 0 {
		return ""
	}

	return fmt.Sprintf("%.0f°C", e.TempC)
}

func gpuPower(e *GPUEntry) string {
	if e.Have&client.GPUPower == 0 {
		return ""
	}

	return fmt.Sprintf("%.0fW", e.PowerW)
}

func gpuAge(e *GPUEntry) string {
	if e.Sampled.IsZero() {
		return NAValue
	}

	return duration.HumanDuration(e.Age)
}

// gpuMem is the memory in use out of the total, with the unit once: 12.3/24Gi.
func gpuMem(e *GPUEntry) string {
	used, total := e.Have&client.GPUMemUsed != 0, e.Have&client.GPUMemTotal != 0
	switch {
	case used && total:
		u, unit := scaleBytes(e.MemTotal)

		return fmt.Sprintf("%s/%s%s", compact(float64(e.MemUsed)/u), compact(float64(e.MemTotal)/u), unit)
	case used:
		u, unit := scaleBytes(e.MemUsed)

		return compact(float64(e.MemUsed)/u) + unit
	default:
		return ""
	}
}

func gpuMemPercent(e *GPUEntry) string {
	both := client.GPUMemUsed | client.GPUMemTotal
	if e.Have&both != both || e.MemTotal <= 0 {
		return ""
	}

	return fmt.Sprintf("%.0f%%", 100*float64(e.MemUsed)/float64(e.MemTotal))
}

// scaleBytes returns the unit that shows b in a few digits.
func scaleBytes(b int64) (div float64, unit string) {
	switch {
	case b >= 1<<40:
		return 1 << 40, "Ti"
	case b >= 1<<30:
		return 1 << 30, "Gi"
	case b >= 1<<20:
		return 1 << 20, "Mi"
	default:
		return 1 << 10, "Ki"
	}
}

// compact prints a number with one decimal below 100, none above.
func compact(v float64) string {
	if v >= 100 {
		return strconv.FormatFloat(v, 'f', 0, 64)
	}

	return strings.TrimSuffix(strconv.FormatFloat(v, 'f', 1, 64), ".0")
}

// leadingNumber reads the number a cell starts with: 87% is 87, 71°C is 71.
func leadingNumber(s string) (float64, bool) {
	end := 0
	for end < len(s) && (s[end] >= '0' && s[end] <= '9' || s[end] == '.') {
		end++
	}
	if end == 0 {
		return 0, false
	}
	v, err := strconv.ParseFloat(s[:end], 64)

	return v, err == nil
}
