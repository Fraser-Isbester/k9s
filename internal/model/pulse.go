package model

import (
	"cmp"
	"context"
	"fmt"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/health"
)

// PulseListener represents a health model listener.
type PulseListener interface {
	// PulseChanged notifies the model data changed.
	PulseChanged(*health.Check)

	// PulseFailed notifies the health check failed.
	PulseFailed(error)

	// MetricsChanged update metrics time series.
	MetricsChanged(dao.TimeSeries)
}

// Pulse tracks multiple resources health.
type Pulse struct {
	gvr       *client.GVR
	namespace string
	listeners []PulseListener
	health    *PulseHealth

	// fleet is set while the pulse is of a fleet or of one of its members.
	fleet        *pulseFleet
	fleetTimeout time.Duration
	load         LoadFn
}

// NewPulse returns a new pulse.
func NewPulse(gvr *client.GVR) *Pulse {
	return &Pulse{
		gvr: gvr,
	}
}

type HealthChan chan HealthPoint

// SetFleetTimings sets how long a cluster of a fleet may take to answer a
// pulse, 0 for the default, and how its load is read, nil for the default.
func (p *Pulse) SetFleetTimings(timeout time.Duration, load LoadFn) {
	p.fleetTimeout, p.load = timeout, load
}

// Watch monitors pulses. With a fleet in the context, and more than a cluster
// in it, the pulse is the sum of what its clusters report, or of one of them
// if the context pins the pulse to it. The clusters channel then tells which
// clusters are in the sums; it is nil otherwise.
func (p *Pulse) Watch(ctx context.Context) (HealthChan, dao.MetricsChan, ClustersChan, error) {
	// A pulse pinned to a cluster never reads another one in its place.
	if fl, ok := ctx.Value(internal.KeyFleet).(*fleet.Fleet); ok && fl != nil && (len(fl.Sessions()) > 1 || clusterPin(ctx) != "") {
		return p.watchFleet(ctx, fl)
	}

	f, ok := ctx.Value(internal.KeyFactory).(dao.Factory)
	if !ok {
		return nil, nil, nil, fmt.Errorf("expected Factory in context but got %T", ctx.Value(internal.KeyFactory))
	}
	if p.health == nil {
		p.health = NewPulseHealth(f)
	}

	healthChan := p.health.Watch(ctx, p.namespace)
	metricsChan := dao.DialRecorder(f.Client()).Watch(ctx, p.namespace)

	return healthChan, metricsChan, nil, nil
}

func (p *Pulse) watchFleet(ctx context.Context, fl *fleet.Fleet) (HealthChan, dao.MetricsChan, ClustersChan, error) {
	pin := clusterPin(ctx)
	if pin != "" {
		if _, ok := fl.Get(fleet.ClusterName(pin)); !ok {
			return nil, nil, nil, fmt.Errorf("unknown cluster %q", pin)
		}
	}
	pf := &pulseFleet{fl: fl, pin: pin, timeout: cmp.Or(p.fleetTimeout, pulseRate*8/10), load: p.load}
	if pf.load == nil {
		pf.load = defaultLoad
	}
	// The series of a previous watch is shown again when it is about the same.
	if p.fleet != nil {
		pf.key, pf.history = p.fleet.snapshot()
	}
	p.fleet = pf

	hc, mc, cc := pf.watch(ctx, p.namespace)

	return hc, mc, cc, nil
}

// Refresh update the model now.
func (*Pulse) Refresh(context.Context) {}

// GetNamespace returns the model namespace.
func (p *Pulse) GetNamespace() string {
	return p.namespace
}

// SetNamespace sets up model namespace.
func (p *Pulse) SetNamespace(ns string) {
	if client.IsAllNamespaces(ns) {
		ns = client.BlankNamespace
	}
	p.namespace = ns
}

// AddListener adds a listener.
func (p *Pulse) AddListener(l PulseListener) {
	p.listeners = append(p.listeners, l)
}

// RemoveListener delete a listener.
func (p *Pulse) RemoveListener(l PulseListener) {
	victim := -1
	for i, lis := range p.listeners {
		if lis == l {
			victim = i
			break
		}
	}

	if victim >= 0 {
		p.listeners = append(p.listeners[:victim], p.listeners[victim+1:]...)
	}
}
