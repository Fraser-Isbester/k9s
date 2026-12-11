// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"reflect"

	"github.com/derailed/k9s/internal/client"
)

// metricsSpecFor returns how the metrics of a context are served. A fleet that
// was started by name may bind its members to a source. nil is metrics-server.
func (a *App) metricsSpecFor(contextName string) *client.MetricsSpec {
	return a.Config.K9s.MetricsSpecFor(contextName, a.Config.FleetSelection().Name)
}

// bindMetrics has a connection serve its metrics as configured for a context.
// A connection that already does is left alone, as changing its spec drops
// what its source has cached.
func bindMetrics(conn client.Connection, spec *client.MetricsSpec) {
	if conn == nil || conn.Config() == nil {
		return
	}
	cfg := conn.Config()
	if cur := cfg.MetricsSpec(); cur == spec || (cur != nil && spec != nil && reflect.DeepEqual(cur, spec)) {
		return
	}
	cfg.SetMetricsSpec(spec)
}

// applyMetricsSpecs binds the current context and every session of the fleet to the
// source configured for its context. Sessions that survive a change of the
// fleet need it, as the binding of a fleet applies to its members only.
func (a *App) applyMetricsSpecs() {
	if conn := a.Conn(); conn != nil {
		bindMetrics(conn, a.metricsSpecFor(a.Config.ActiveContextName()))
	}
	if a.fleet == nil {
		return
	}
	for _, s := range a.fleet.Sessions() {
		bindMetrics(s.Conn(), a.metricsSpecFor(s.Context()))
	}
}
