// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render

import (
	"fmt"
	"slices"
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
	colNode      = "NODE"
	colGPU       = "GPU"
	colModel     = "MODEL"
	colSM        = "SM%"
	colTensor    = "TENSOR%"
	colDRAM      = "DRAM%"
	colHBM       = "HBM"
	colTemp      = "TEMP"
	colPower     = "POWER"
	colWorkloads = "WORKLOADS"
	colTopology  = "TOPOLOGY"
	colFaults    = "FAULTS"

	gpuFreeText = "free"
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
	// DCGM profiling efficiency & interconnect telemetry.
	SMActive     float64
	HasSM        bool
	TensorActive float64
	HasTensor    bool
	DRAMActive   float64
	HasDRAM      bool
	NVLinkRxGBs  float64
	NVLinkTxGBs  float64
	PCIeRxGBs    float64
	PCIeTxGBs    float64
	// Sampled is when the exporter reported last. Zero if never.
	Sampled time.Time
	Age     time.Duration

	Namespace, Pod string
	// Shared is the number of other pods that hold the device.
	Shared int
	// SharingMode describes how the physical GPU is shared:
	// "exclusive", "time-sliced", "mps", "mig", or "free".
	SharingMode string
	// Pods lists all pods ("ns/name") sharing this physical GPU.
	Pods []string
	// Diagnosis is a 0-token bottleneck/health diagnosis string.
	Diagnosis string
	// Hardware fault details for the GPU detail view.
	XIDError  int
	XIDDesc   string
	ECCDBE    int64
	NVLinkErr int64
	Idle      GPUIdle
	// AllocOnly is true for a device that is made up from the node's capacity:
	// nothing is known of it but who holds it.
	AllocOnly bool

	// Topology is the detected topology domain (e.g. clique:nvl72-a, block:b12).
	Topology string
	// Faults lists active hardware fault badges (e.g. XID:79, ECC:DBE, NVLINK, THROTTLE).
	Faults []string
	// Straggler is true when the device underperforms its topology domain peers.
	Straggler bool
	// Zombie is true when the device is allocated to a Running pod with near-zero util.
	Zombie bool

	// Group is true for an entry that stands for the GPUs of a node or topology domain.
	Group bool
	// ByDomain is true when Group stands for a topology domain rather than a single node.
	ByDomain  bool
	Nodes     int
	Devices   int
	Allocated int
	IdleCount int
	// IdleUnknown is the number of allocated devices that can't be told yet.
	IdleUnknown    int
	Namespaces     int
	PodCount       int
	FaultCount     int
	StragglerCount int
	ZombieCount    int
}

// GetObjectKind returns a schema object.
func (*GPUEntry) GetObjectKind() schema.ObjectKind { return nil }

// DeepCopyObject returns a copy.
func (e *GPUEntry) DeepCopyObject() runtime.Object {
	c := *e
	if e.Faults != nil {
		c.Faults = make([]string, len(e.Faults))
		copy(c.Faults, e.Faults)
	}
	if e.Pods != nil {
		c.Pods = make([]string, len(e.Pods))
		copy(c.Pods, e.Pods)
	}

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
	h := make(model1.Header, 0, 16)
	// A reading that is not known is blank in the cell and shown as n/a. It
	// sorts after the readings that are known, whichever way they are sorted.
	right := model1.Attrs{Align: tview.AlignRight, Decorator: naIfBlank, NALast: true}

	h = append(h,
		model1.HeaderColumn{Name: colNode},
		model1.HeaderColumn{Name: colGPU, Attrs: right},
		model1.HeaderColumn{Name: colModel},
		model1.HeaderColumn{Name: colSM, Attrs: right},
		model1.HeaderColumn{Name: colTensor, Attrs: right},
		model1.HeaderColumn{Name: colDRAM, Attrs: right},
		model1.HeaderColumn{Name: colHBM, Attrs: right},
		model1.HeaderColumn{Name: colTemp, Attrs: right},
		model1.HeaderColumn{Name: colPower, Attrs: right},
		model1.HeaderColumn{Name: colWorkloads},
		model1.HeaderColumn{Name: colTopology},
		model1.HeaderColumn{Name: colFaults},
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
	r.Fields = make(model1.Fields, 0, 15)
	if e.Fleet {
		r.Cluster = e.Name
	}
	node := e.Node
	if e.NodeUnmatched {
		node += "?"
	}

	if e.Group {
		if e.ByDomain {
			node = count(e.Nodes, "nodes", e.Node)
		}
		r.Fields = append(r.Fields, node, fmt.Sprintf("%d/%d", e.Allocated, e.Devices), e.Model,
			gpuSM(e), gpuPercent(e.HasTensor, e.TensorActive), gpuPercent(e.HasDRAM, e.DRAMActive),
			gpuHBM(e), gpuTemp(e), gpuPower(e), gpuWorkloads(e), e.Topology, gpuFaults(e))
		g.finish(r, e)

		return nil
	}

	idx := e.Index
	if idx == "" {
		idx = "-"
	}
	r.Fields = append(r.Fields, node, idx, e.Model,
		gpuSM(e), gpuPercent(e.HasTensor, e.TensorActive), gpuPercent(e.HasDRAM, e.DRAMActive),
		gpuHBM(e), gpuTemp(e), gpuPower(e), gpuWorkloads(e), e.Topology, gpuFaults(e))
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

		faults := cell(colFaults)
		sm, smOK := leadingNumber(cell(colSM))
		temp, tempOK := leadingNumber(cell(colTemp))
		switch {
		case hasErrorFault(faults):
			return model1.ErrColor
		case !smOK && !tempOK, !re.Row.Age.IsZero() && time.Since(re.Row.Age) > l.StaleAfter:
			return model1.CompletedColor
		case tempOK && temp >= l.TempCrit:
			return model1.ErrColor
		case hasWarnFault(faults):
			return model1.PendingColor
		case smOK && sm >= l.UtilHot, tempOK && temp >= l.TempWarn:
			return model1.PendingColor
		}

		return model1.DefaultColorer(ns, h, re)
	}
}

// RowID returns the table row ID of this GPU entry.
func (e *GPUEntry) RowID() string {
	return client.ClusterFQN(e.clusterKey(), e.id())
}

// clusterKey qualifies the path of an entry of a fleet with its cluster.
func (e *GPUEntry) clusterKey() string {
	if e.Fleet {
		return e.Name
	}

	return ""
}

// id is the row path of an entry within its cluster: for a node, its name; for
// a topology domain, "domain|" + its topology; for a device, its node, its
// index and the pod that holds it.
func (e *GPUEntry) id() string {
	if e.Group {
		if e.ByDomain {
			return "domain|" + e.Topology
		}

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

// GPUDomain returns the topology domain a domain-grouped row path is of.
func GPUDomain(path string) (string, bool) {
	p := client.PlainPath(path)

	return strings.CutPrefix(p, "domain|")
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

func naIfBlank(s string) string {
	if s == "" {
		return NAValue
	}

	return s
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

func gpuSM(e *GPUEntry) string {
	if e.HasSM {
		return fmt.Sprintf("%.0f%%", e.SMActive)
	}
	if e.Have&client.GPUUtil != 0 {
		return fmt.Sprintf("~%.0f%%", e.Util)
	}

	return ""
}

func gpuPercent(ok bool, v float64) string {
	if !ok {
		return ""
	}

	return fmt.Sprintf("%.0f%%", v)
}

func gpuWorkloads(e *GPUEntry) string {
	if e.Group {
		if e.PodCount == 0 {
			return gpuFreeText
		}
		one := e.Pod
		if e.Namespace != "" && e.Pod != "" {
			one = e.Namespace + "/" + e.Pod
		}

		return count(e.PodCount, "pods", one)
	}

	primary := ""
	if len(e.Pods) > 0 {
		primary = e.Pods[0]
	} else if e.Pod != "" {
		if e.Namespace != "" {
			primary = e.Namespace + "/" + e.Pod
		} else {
			primary = e.Pod
		}
	}
	n := len(e.Pods)
	if n == 0 && e.Pod != "" {
		n = 1 + e.Shared
	}

	switch e.SharingMode {
	case gpuFreeText:
		return gpuFreeText
	case "mig":
		if primary == "" {
			return "MIG · " + gpuFreeText
		}

		return "MIG · " + primary
	case "mps":
		if n == 0 {
			return gpuFreeText
		}

		return fmt.Sprintf("%d pods (MPS)", n)
	case "time-sliced":
		if n > 1 {
			return fmt.Sprintf("%d pods (TS)", n)
		}
		if primary != "" {
			return primary + " (TS)"
		}

		return gpuFreeText
	default:
		if n > 1 {
			return fmt.Sprintf("%d pods (TS)", n)
		}
		if primary != "" {
			return primary
		}

		return gpuFreeText
	}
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

// gpuHBM is the compact HBM memory in use out of the total: 73/80G.
func gpuHBM(e *GPUEntry) string {
	used, total := e.Have&client.GPUMemUsed != 0, e.Have&client.GPUMemTotal != 0
	switch {
	case used && total:
		u, unit := scaleBytesCompact(e.MemTotal)

		return fmt.Sprintf("%s/%s%s", compact(float64(e.MemUsed)/u), compact(float64(e.MemTotal)/u), unit)
	case used:
		u, unit := scaleBytesCompact(e.MemUsed)

		return compact(float64(e.MemUsed)/u) + unit
	default:
		return ""
	}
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

// scaleBytesCompact returns a single-letter unit for compact HBM display (73/80G).
func scaleBytesCompact(b int64) (div float64, unit string) {
	switch {
	case b >= 1<<40:
		return 1 << 40, "T"
	case b >= 1<<30:
		return 1 << 30, "G"
	case b >= 1<<20:
		return 1 << 20, "M"
	default:
		return 1 << 10, "K"
	}
}

// compact prints a number with one decimal below 100, none above.
func compact(v float64) string {
	if v >= 100 {
		return strconv.FormatFloat(v, 'f', 0, 64)
	}

	return strings.TrimSuffix(strconv.FormatFloat(v, 'f', 1, 64), ".0")
}

// leadingNumber reads the number a cell starts with: 87% is 87, ~84% is 84, 71°C is 71.
func leadingNumber(s string) (float64, bool) {
	s = strings.TrimPrefix(s, "~")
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

// gpuFaults renders the FAULTS column: on device rows, comma-separated badges
// (XID:79, ECC:DBE, NVLINK, THROTTLE, STRAGGLER, ZOMBIE); on grouped rows,
// summarized counts.
func gpuFaults(e *GPUEntry) string {
	if e.Group {
		var parts []string
		if e.FaultCount > 0 {
			parts = append(parts, pluralCount(e.FaultCount, "fault"))
		}
		if e.StragglerCount > 0 {
			parts = append(parts, pluralCount(e.StragglerCount, "straggler"))
		}
		if e.ZombieCount > 0 {
			parts = append(parts, pluralCount(e.ZombieCount, "zombie"))
		}
		if len(parts) > 0 {
			return strings.Join(parts, ", ")
		}
	}

	badges := make([]string, 0, len(e.Faults)+2)
	for _, f := range e.Faults {
		if f != "" && !slices.Contains(badges, f) {
			badges = append(badges, f)
		}
	}
	if e.Straggler && !slices.Contains(badges, "STRAGGLER") {
		badges = append(badges, "STRAGGLER")
	}
	if e.Zombie && !slices.Contains(badges, "ZOMBIE") {
		badges = append(badges, "ZOMBIE")
	}

	return strings.Join(badges, ",")
}

func pluralCount(n int, singular string) string {
	if n == 1 {
		return "1 " + singular
	}

	return fmt.Sprintf("%d %ss", n, singular)
}

func hasErrorFault(s string) bool {
	if s == "" {
		return false
	}

	return strings.Contains(s, "XID:") ||
		strings.Contains(s, "ECC:") ||
		strings.Contains(s, "NVLINK") ||
		strings.Contains(s, "fault")
}

func hasWarnFault(s string) bool {
	if s == "" {
		return false
	}

	return strings.Contains(s, "THROTTLE") ||
		strings.Contains(s, "STRAGGLER") ||
		strings.Contains(s, "ZOMBIE") ||
		strings.Contains(s, "straggler") ||
		strings.Contains(s, "zombie")
}
