// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom

import (
	"math"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Names of the DeviceSample.Values entries.
const (
	FieldUtil             = "Util"
	FieldMemUsed          = "MemUsed"
	FieldMemFree          = "MemFree"
	FieldMemTotal         = "MemTotal"
	FieldTemp             = "Temp"
	FieldPower            = "Power"
	FieldXID              = "XID"
	FieldECCDBE           = "ECCDBE"
	FieldNVLinkReplay     = "NVLinkReplay"
	FieldNVLinkCRC        = "NVLinkCRC"
	FieldPowerViolation   = "PowerViolation"
	FieldThermalViolation = "ThermalViolation"
	FieldSMActive         = "SMActive"
	FieldTensorActive     = "TensorActive"
	FieldDRAMActive       = "DRAMActive"
	FieldNVLinkRx         = "NVLinkRx"
	FieldNVLinkTx         = "NVLinkTx"
	FieldPCIeRx           = "PCIeRx"
	FieldPCIeTx           = "PCIeTx"
)

// GPUMetrics names the series an exporter publishes. An empty name means the
// exporter has no such series.
type GPUMetrics struct {
	Util, MemUsed, MemFree, MemTotal, Temp, Power string
	// Hardware fault telemetry series (DCGM or equivalent).
	XID, ECCDBE, NVLinkReplay, NVLinkCRC, PowerViolation, ThermalViolation string
	// Profiling telemetry series (DCGM PROF_* metrics, optional).
	SMActive, TensorActive, DRAMActive string
	NVLinkRx, NVLinkTx, PCIeRx, PCIeTx string
	// MemUnit is the number of bytes per unit of MemUsed/MemFree/MemTotal: 1<<20 for DCGM.
	MemUnit int64
}

// GPULabels lists, for each piece of information, the labels to read it from.
// The first non empty one wins.
type GPULabels struct{ GPU, UUID, Model, Node, Namespace, Pod, Container, Instance []string }

// DefaultGPUMetrics returns the DCGM exporter series.
func DefaultGPUMetrics() GPUMetrics {
	return GPUMetrics{
		Util:             "DCGM_FI_DEV_GPU_UTIL",
		MemUsed:          "DCGM_FI_DEV_FB_USED",
		MemFree:          "DCGM_FI_DEV_FB_FREE",
		Temp:             "DCGM_FI_DEV_GPU_TEMP",
		Power:            "DCGM_FI_DEV_POWER_USAGE",
		XID:              "DCGM_FI_DEV_XID_ERRORS",
		ECCDBE:           "DCGM_FI_DEV_ECC_DBE_VOL_TOTAL",
		NVLinkReplay:     "DCGM_FI_DEV_NVLINK_REPLAY_ERROR_COUNT",
		NVLinkCRC:        "DCGM_FI_DEV_NVLINK_CRC_FLIT_ERROR_COUNT_TOTAL",
		PowerViolation:   "DCGM_FI_DEV_POWER_VIOLATION",
		ThermalViolation: "DCGM_FI_DEV_THERMAL_VIOLATION",
		SMActive:         "DCGM_FI_PROF_SM_ACTIVE",
		TensorActive:     "DCGM_FI_PROF_PIPE_TENSOR_ACTIVE",
		DRAMActive:       "DCGM_FI_PROF_DRAM_ACTIVE",
		NVLinkRx:         "DCGM_FI_PROF_NVLINK_RX_BYTES",
		NVLinkTx:         "DCGM_FI_PROF_NVLINK_TX_BYTES",
		PCIeRx:           "DCGM_FI_PROF_PCIE_RX_BYTES",
		PCIeTx:           "DCGM_FI_PROF_PCIE_TX_BYTES",
		MemUnit:          1 << 20,
	}
}

// DefaultGPULabels returns the labels of the DCGM exporter. The exported_*
// ones come first: unless the scrape honors labels, pod is the exporter's own.
func DefaultGPULabels() GPULabels {
	return GPULabels{
		GPU:       []string{"gpu"},
		UUID:      []string{"UUID"},
		Model:     []string{"modelName"},
		Node:      []string{"node", "kubernetes_node", "Hostname"},
		Namespace: []string{"exported_namespace", "namespace"},
		Pod:       []string{"exported_pod", "pod"},
		Container: []string{"exported_container", "container"},
		Instance:  []string{"GPU_I_ID"},
	}
}

func (m GPUMetrics) fields() []struct{ field, name string } { //nolint:gocritic // a value keeps call sites simple.
	return []struct{ field, name string }{
		{FieldUtil, m.Util}, {FieldMemUsed, m.MemUsed}, {FieldMemFree, m.MemFree},
		{FieldMemTotal, m.MemTotal}, {FieldTemp, m.Temp}, {FieldPower, m.Power},
		{FieldXID, m.XID}, {FieldECCDBE, m.ECCDBE},
		{FieldNVLinkReplay, m.NVLinkReplay}, {FieldNVLinkCRC, m.NVLinkCRC},
		{FieldPowerViolation, m.PowerViolation}, {FieldThermalViolation, m.ThermalViolation},
		{FieldSMActive, m.SMActive}, {FieldTensorActive, m.TensorActive}, {FieldDRAMActive, m.DRAMActive},
		{FieldNVLinkRx, m.NVLinkRx}, {FieldNVLinkTx, m.NVLinkTx},
		{FieldPCIeRx, m.PCIeRx}, {FieldPCIeTx, m.PCIeTx},
	}
}

func (m GPUMetrics) faultFields() []struct{ field, name string } { //nolint:gocritic // a value keeps call sites simple.
	return []struct{ field, name string }{
		{FieldXID, m.XID}, {FieldECCDBE, m.ECCDBE},
		{FieldNVLinkReplay, m.NVLinkReplay}, {FieldNVLinkCRC, m.NVLinkCRC},
		{FieldPowerViolation, m.PowerViolation}, {FieldThermalViolation, m.ThermalViolation},
	}
}

// GPUCurrent selects the latest value of every configured series. matchers are
// extra label matchers, without braces.
func GPUCurrent(m GPUMetrics, matchers string) string { //nolint:gocritic // a value keeps call sites simple.
	var names []string
	for _, f := range m.fields() {
		if f.name != "" {
			names = append(names, regexp.QuoteMeta(f.name))
		}
	}
	if len(names) == 0 {
		return ""
	}

	return `{__name__=~` + Quote(strings.Join(names, "|")) + moreMatchers(matchers) + `}`
}

// GPUFaults selects the latest value of every configured hardware fault series
// (XID errors, uncorrectable ECC, NVLink replay/CRC errors, power/thermal
// throttling violations). matchers are extra label matchers, without braces.
func GPUFaults(m GPUMetrics, matchers string) string { //nolint:gocritic // a value keeps call sites simple.
	var names []string
	for _, f := range m.faultFields() {
		if f.name != "" {
			names = append(names, regexp.QuoteMeta(f.name))
		}
	}
	if len(names) == 0 {
		return ""
	}

	return `{__name__=~` + Quote(strings.Join(names, "|")) + moreMatchers(matchers) + `}`
}

// sampleMetric is the series used to tell when the exporter last reported.
func (m GPUMetrics) sampleMetric() string { //nolint:gocritic // a value keeps call sites simple.
	for _, n := range []string{m.Util, m.MemUsed, m.Temp, m.Power} {
		if n != "" {
			return n
		}
	}

	return ""
}

// GPUSampleTime returns the age of the exporter's latest sample as a query: the
// timestamp of an instant vector is the evaluation time, not the sample's.
func GPUSampleTime(m GPUMetrics, matchers string) string { //nolint:gocritic // a value keeps call sites simple.
	n := m.sampleMetric()
	if n == "" {
		return ""
	}

	return "timestamp(" + n + selector(matchers) + ")"
}

// GPUWindowMax returns the peak utilization over w, or "" without a util series.
func GPUWindowMax(m GPUMetrics, matchers string, w time.Duration) string { //nolint:gocritic // a value keeps call sites simple.
	if m.Util == "" {
		return ""
	}

	return "max_over_time(" + m.Util + selector(matchers) + "[" + duration(w) + "])"
}

// GPUWindowCount returns how many utilization samples fall in w, or "" without a util series.
func GPUWindowCount(m GPUMetrics, matchers string, w time.Duration) string { //nolint:gocritic // a value keeps call sites simple.
	if m.Util == "" {
		return ""
	}

	return "count_over_time(" + m.Util + selector(matchers) + "[" + duration(w) + "])"
}

// Holder is a pod the exporter reports as using a device.
type Holder struct{ Namespace, Pod, Container string }

// DeviceSample is everything known about one device.
type DeviceSample struct {
	Node, Index, UUID, Model, Instance string
	Holders                            []Holder
	// Values is keyed by the Field* names, in the exporter's own units.
	Values    map[string]float64
	MaxUtil   float64
	Samples   int
	HasWindow bool
	SampledAt time.Time
}

// DeviceSamples groups the four vectors per device key (node, uuid|gpu, instance).
func DeviceSamples(m GPUMetrics, l GPULabels, cur, ts, wmax, wcount Vector) []DeviceSample { //nolint:gocritic // a value keeps call sites simple.
	fieldOf := make(map[string]string)
	for _, f := range m.fields() {
		if f.name != "" {
			fieldOf[f.name] = f.field
		}
	}

	var (
		devs = map[string]*DeviceSample{}
		keys []string
		key  = func(lbl map[string]string) string {
			id := first(lbl, l.UUID)
			if id == "" {
				id = first(lbl, l.GPU)
			}
			return strings.Join([]string{first(lbl, l.Node), id, first(lbl, l.Instance)}, "\x00")
		}
	)
	for i := range cur {
		s := &cur[i]
		f, ok := fieldOf[s.Labels["__name__"]]
		if !ok {
			continue
		}
		k := key(s.Labels)
		d, ok := devs[k]
		if !ok {
			d = &DeviceSample{
				Node:     first(s.Labels, l.Node),
				Index:    first(s.Labels, l.GPU),
				UUID:     first(s.Labels, l.UUID),
				Model:    first(s.Labels, l.Model),
				Instance: first(s.Labels, l.Instance),
				Values:   map[string]float64{},
			}
			devs[k] = d
			keys = append(keys, k)
		}
		// A device shared by several pods is reported once per holder.
		if _, dup := d.Values[f]; !dup {
			d.Values[f] = s.Value
		}
		if s.At.After(d.SampledAt) {
			d.SampledAt = s.At
		}
		h := Holder{Namespace: first(s.Labels, l.Namespace), Pod: first(s.Labels, l.Pod), Container: first(s.Labels, l.Container)}
		if h.Pod != "" && !slices.Contains(d.Holders, h) {
			d.Holders = append(d.Holders, h)
		}
	}

	for i := range ts {
		if d, ok := devs[key(ts[i].Labels)]; ok && ts[i].Value > 0 {
			d.SampledAt = time.UnixMilli(int64(math.Round(ts[i].Value * 1000)))
		}
	}
	seenMax, seenCount := map[string]bool{}, map[string]bool{}
	for i := range wmax {
		k := key(wmax[i].Labels)
		if d, ok := devs[k]; ok {
			d.MaxUtil = max(d.MaxUtil, wmax[i].Value)
			seenMax[k] = true
		}
	}
	for i := range wcount {
		k := key(wcount[i].Labels)
		if d, ok := devs[k]; ok {
			d.Samples = max(d.Samples, int(wcount[i].Value))
			seenCount[k] = true
		}
	}

	out := make([]DeviceSample, 0, len(keys))
	for _, k := range keys {
		d := devs[k]
		d.HasWindow = seenMax[k] && seenCount[k]
		if _, ok := d.Values[FieldMemTotal]; !ok {
			used, hu := d.Values[FieldMemUsed]
			free, hf := d.Values[FieldMemFree]
			if hu && hf {
				d.Values[FieldMemTotal] = used + free
			}
		}
		out = append(out, *d)
	}
	slices.SortFunc(out, func(a, b DeviceSample) int {
		return strings.Compare(a.Node+"\x00"+a.Index+"\x00"+a.UUID+"\x00"+a.Instance, b.Node+"\x00"+b.Index+"\x00"+b.UUID+"\x00"+b.Instance)
	})

	return out
}

func first(lbl map[string]string, names []string) string {
	for _, n := range names {
		if v := lbl[n]; v != "" {
			return v
		}
	}

	return ""
}
