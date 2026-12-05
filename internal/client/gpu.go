// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
)

// GPUField is a set of the readings a GPUDevice carries.
type GPUField uint8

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
	// MaxUtil and Samples describe GPUSpec.IdleWindow.
	MaxUtil   float64
	Samples   int
	SampledAt time.Time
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

	var (
		vv    [4]prom.Vector
		ee    [4]error
		clErr error
		wg    sync.WaitGroup
	)
	for i := range qq {
		if qq[i] == "" {
			continue
		}
		wg.Go(func() { vv[i], ee[i] = m.Query(ctx, qq[i]) })
	}
	// Without matchers, devices of several clusters would be listed as this one's.
	wg.Go(func() { clErr = m.CheckSingleCluster(ctx) })
	wg.Wait()
	if e := firstErr(ee[:]...); e != nil {
		return nil, e
	}
	if errors.Is(clErr, errMatchersRequired) {
		// The queries that ran along settled the status since: settle it again.
		return nil, m.failMatchers()
	}
	if clErr != nil {
		return nil, clErr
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
	if s.HasWindow {
		d.Have |= GPUWindow
	}

	return d
}

func bytesOf(v float64, unit int64) int64 {
	return int64(math.Round(v * float64(unit)))
}
