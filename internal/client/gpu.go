// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"context"
	"math"
	"strconv"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
)

// GPUField is a set of the readings a GPUDevice carries.
type GPUField uint16

const (
	// GPUUtil is the utilization.
	GPUUtil GPUField = 1 << iota
	// GPUMemUsed is the used memory.
	GPUMemUsed
	// GPUMemTotal is the total memory.
	GPUMemTotal
	// GPUTemp is the temperature.
	GPUTemp
	// GPUPower is the power draw.
	GPUPower
	// GPUWindow is the utilization over the idle window.
	GPUWindow
	// GPUXID is the last XID error code.
	GPUXID
	// GPUECCDBE is the uncorrectable double-bit ECC error count.
	GPUECCDBE
	// GPUNVLinkErr is the NVLink replay/CRC error count.
	GPUNVLinkErr
	// GPUThrottle is thermal or power throttling violation.
	GPUThrottle
	// GPUSMActive is true SM occupancy from DCGM_FI_PROF_SM_ACTIVE.
	GPUSMActive
	// GPUTensorActive is tensor core pipeline activity from DCGM_FI_PROF_PIPE_TENSOR_ACTIVE.
	GPUTensorActive
	// GPUDRAMActive is HBM/DRAM bandwidth activity from DCGM_FI_PROF_DRAM_ACTIVE.
	GPUDRAMActive
	// GPUNVLinkBW is NVLink Rx/Tx throughput from DCGM_FI_PROF_NVLINK_*_BYTES.
	GPUNVLinkBW
	// GPUPCIeBW is PCIe Rx/Tx throughput from DCGM_FI_PROF_PCIE_*_BYTES.
	GPUPCIeBW
)

// GPUHolder is a container the exporter says uses a device.
type GPUHolder struct{ Namespace, Pod, Container string }

// GPUDevice is a GPU as its exporter reports it.
type GPUDevice struct {
	Node, Index, UUID, Model, Instance string
	// Holders are the pods reported as using the device: unverified.
	Holders []GPUHolder
	// Have tells which of the readings below are set.
	Have              GPUField
	Util              float64 // %
	MemUsed, MemTotal int64   // bytes
	TempC, PowerW     float64
	// Profiling telemetry readings (optional DCGM PROF_* metrics).
	SMActive     float64 // % (0-100)
	TensorActive float64 // % (0-100)
	DRAMActive   float64 // % (0-100)
	NVLinkRxGBs  float64 // GB/s
	NVLinkTxGBs  float64 // GB/s
	PCIeRxGBs    float64 // GB/s
	PCIeTxGBs    float64 // GB/s
	// Hardware fault telemetry readings.
	XIDError         int
	ECCDBE           int64
	NVLinkReplayErr  int64
	NVLinkCRCErr     int64
	PowerViolation   float64
	ThermalViolation float64
	// Faults lists structured active hardware fault badges (e.g. "XID:79", "ECC:DBE", "NVLINK", "THROTTLE").
	Faults []string
	// MaxUtil and Samples describe GPUSpec.IdleWindow.
	MaxUtil   float64
	Samples   int
	SampledAt time.Time
}

// ComputeFaults derives structured hardware fault badges from the device's
// telemetry readings (XID errors, uncorrectable ECC, NVLink replay/CRC errors,
// power/thermal throttling violations).
func (d *GPUDevice) ComputeFaults() []string {
	var faults []string
	if d.XIDError > 0 {
		faults = append(faults, "XID:"+strconv.Itoa(d.XIDError))
	}
	if d.ECCDBE > 0 {
		faults = append(faults, "ECC:DBE")
	}
	if d.NVLinkReplayErr > 0 || d.NVLinkCRCErr > 0 {
		faults = append(faults, "NVLINK")
	}
	if d.PowerViolation > 0 || d.ThermalViolation > 0 {
		faults = append(faults, "THROTTLE")
	}

	return faults
}

// Key identifies the device within a cluster.
func (d *GPUDevice) Key() string {
	id := d.UUID
	if id == "" {
		id = d.Index
	}
	k := d.Node + "/" + id
	if d.Instance != "" {
		k += "/" + d.Instance
	}

	return k
}

// gpuMemo is the last devices answered, with a generation that tells it from
// the ones before.
type gpuMemo struct {
	devs []GPUDevice
	gen  uint64
	at   time.Time
}

// GPUSnapshot returns the devices GPUDevices does, and where it can, the answer
// of the last call that is younger than the TTL of the source. The generation
// changes with every answer that is not that one, so that a caller can tell
// whether what it made of the devices is still good. The devices are shared:
// they must not be changed.
func (m *MetricsServer) GPUSnapshot(ctx context.Context) (devs []GPUDevice, gen uint64, err error) {
	if _, ok := m.GPUSpec(); !ok {
		return nil, 0, ErrNoGPUSource
	}

	m.gpuMx.Lock()
	defer m.gpuMx.Unlock()
	if l := m.gpuLast; l != nil && time.Since(l.at) < m.spec.normalized().TTL {
		return l.devs, l.gen, nil
	}
	devs, err = m.GPUDevices(ctx)
	if err != nil {
		return nil, 0, err
	}
	gen = 1
	if m.gpuLast != nil {
		gen = m.gpuLast.gen + 1
	}
	m.gpuLast = &gpuMemo{devs: devs, gen: gen, at: time.Now()}

	return devs, gen, nil
}

// GPUDevices returns the cluster's GPU devices: 4 cached queries cluster-wide.
func (m *MetricsServer) GPUDevices(ctx context.Context) ([]GPUDevice, error) {
	spec, ok := m.GPUSpec()
	if !ok {
		return nil, ErrNoGPUSource
	}
	matchers := m.spec.Matchers
	qq := [4]string{
		prom.GPUCurrent(spec.Metrics, matchers),
		prom.GPUSampleTime(spec.Metrics, matchers),
		prom.GPUWindowMax(spec.Metrics, matchers, spec.IdleWindow),
		prom.GPUWindowCount(spec.Metrics, matchers, spec.IdleWindow),
	}

	// One batch: the status tells of all four, and without matchers the
	// devices of several clusters are not listed as this one's.
	var (
		vv   [4]prom.Vector
		at   = make([]int, 0, len(qq))
		some = make([]string, 0, len(qq))
	)
	for i := range qq {
		if qq[i] != "" {
			at, some = append(at, i), append(some, qq[i])
		}
	}
	aa, err := m.QueryBatch(ctx, Batch{}, some...)
	if err != nil {
		return nil, err
	}
	for j, i := range at {
		vv[i] = aa[j].Vec
	}

	ss := prom.DeviceSamples(spec.Metrics, spec.Labels, vv[0], vv[1], vv[2], vv[3])
	dd := make([]GPUDevice, 0, len(ss))
	for i := range ss {
		dd = append(dd, newGPUDevice(&ss[i], spec.Metrics.MemUnit))
	}

	return dd, nil
}

func newGPUDevice(s *prom.DeviceSample, unit int64) GPUDevice {
	d := GPUDevice{
		Node: s.Node, Index: s.Index, UUID: s.UUID, Model: s.Model, Instance: s.Instance,
		MaxUtil: s.MaxUtil, Samples: s.Samples, SampledAt: s.SampledAt,
	}
	for _, h := range s.Holders {
		d.Holders = append(d.Holders, GPUHolder(h))
	}
	if v, ok := s.Values[prom.FieldUtil]; ok {
		d.Util, d.Have = v, d.Have|GPUUtil
	}
	if v, ok := s.Values[prom.FieldMemUsed]; ok {
		d.MemUsed, d.Have = bytesOf(v, unit), d.Have|GPUMemUsed
	}
	if v, ok := s.Values[prom.FieldMemTotal]; ok {
		d.MemTotal, d.Have = bytesOf(v, unit), d.Have|GPUMemTotal
	}
	if v, ok := s.Values[prom.FieldTemp]; ok {
		d.TempC, d.Have = v, d.Have|GPUTemp
	}
	if v, ok := s.Values[prom.FieldPower]; ok {
		d.PowerW, d.Have = v, d.Have|GPUPower
	}
	if v, ok := s.Values[prom.FieldXID]; ok {
		d.XIDError, d.Have = int(math.Round(v)), d.Have|GPUXID
	}
	if v, ok := s.Values[prom.FieldECCDBE]; ok {
		d.ECCDBE, d.Have = int64(math.Round(v)), d.Have|GPUECCDBE
	}
	if v, ok := s.Values[prom.FieldNVLinkReplay]; ok {
		d.NVLinkReplayErr, d.Have = int64(math.Round(v)), d.Have|GPUNVLinkErr
	}
	if v, ok := s.Values[prom.FieldNVLinkCRC]; ok {
		d.NVLinkCRCErr, d.Have = int64(math.Round(v)), d.Have|GPUNVLinkErr
	}
	if v, ok := s.Values[prom.FieldPowerViolation]; ok {
		d.PowerViolation, d.Have = v, d.Have|GPUThrottle
	}
	if v, ok := s.Values[prom.FieldThermalViolation]; ok {
		d.ThermalViolation, d.Have = v, d.Have|GPUThrottle
	}
	if v, ok := s.Values[prom.FieldSMActive]; ok {
		d.SMActive, d.Have = profPercent(v), d.Have|GPUSMActive
	}
	if v, ok := s.Values[prom.FieldTensorActive]; ok {
		d.TensorActive, d.Have = profPercent(v), d.Have|GPUTensorActive
	}
	if v, ok := s.Values[prom.FieldDRAMActive]; ok {
		d.DRAMActive, d.Have = profPercent(v), d.Have|GPUDRAMActive
	}
	if v, ok := s.Values[prom.FieldNVLinkRx]; ok {
		d.NVLinkRxGBs, d.Have = bytesPerSecToGBs(v), d.Have|GPUNVLinkBW
	}
	if v, ok := s.Values[prom.FieldNVLinkTx]; ok {
		d.NVLinkTxGBs, d.Have = bytesPerSecToGBs(v), d.Have|GPUNVLinkBW
	}
	if v, ok := s.Values[prom.FieldPCIeRx]; ok {
		d.PCIeRxGBs, d.Have = bytesPerSecToGBs(v), d.Have|GPUPCIeBW
	}
	if v, ok := s.Values[prom.FieldPCIeTx]; ok {
		d.PCIeTxGBs, d.Have = bytesPerSecToGBs(v), d.Have|GPUPCIeBW
	}
	d.Faults = d.ComputeFaults()
	if s.HasWindow {
		d.Have |= GPUWindow
	}

	return d
}

func bytesOf(v float64, unit int64) int64 {
	return int64(math.Round(v * float64(unit)))
}

// profPercent normalizes DCGM PROF_*_ACTIVE readings to 0-100%.
// DCGM publishes ratios in [0.0, 1.0]; values > 1.0 are treated as already in percent.
func profPercent(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v <= 1.0 {
		return v * 100
	}
	if v > 100 {
		return 100
	}

	return v
}

func bytesPerSecToGBs(v float64) float64 {
	if v < 0 {
		return 0
	}

	return v / 1e9
}
