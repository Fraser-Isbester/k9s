// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"fmt"
	"strings"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleet"
)

// MetricsInfo tells which source a cluster's usage comes from and how it
// fares. Its zero value is the default source, which has nothing to tell.
type MetricsInfo struct {
	// Known is set for a member of a fleet whose source was asked.
	Known bool
	// Custom is set when the usage does not come from the metrics-server the
	// cluster is read with by default.
	Custom bool
	Kind   client.MetricsKind
	State  client.MetricsState
	// Source describes the source: "prometheus monitoring/http:prometheus:9090".
	Source string
	// Err is why the source is not fine, if it is not.
	Err string
	// Unread is set when no usage could be read on the last refresh.
	Unread bool
}

func newMetricsInfo(st client.MetricsStatus, unread bool) MetricsInfo { //nolint:gocritic // a status is a value to read.
	if st.Default {
		return MetricsInfo{}
	}
	i := MetricsInfo{Custom: true, Kind: st.Kind, State: st.State, Source: st.Source, Unread: unread}
	if st.Err != nil {
		i.Err = st.Err.Error()
	}

	return i
}

// Short names the state in a few characters: "prom", "prom stale", "ms fallback", "prom ✗".
func (i MetricsInfo) Short() string {
	return client.MetricsStatus{Kind: i.Kind, State: i.State}.Short()
}

// memberMetrics describes how the usage of a member is served. It needs c.mx held.
func (c *ClusterInfo) memberMetrics(m *FleetRef) MetricsInfo {
	if m.Metrics == nil || (m.Health != fleet.Ready && m.Health != fleet.Degraded) {
		return MetricsInfo{}
	}
	_, read := c.loads[m.Name]

	i := newMetricsInfo(m.Metrics(), m.Load != nil && m.Health == fleet.Ready && !read)
	i.Known = true

	return i
}

// MetricsSummary says how the members' usage is served, for the header, such
// as `prom 3 · ms 1 · failed 1`. It is blank when every member uses the default
// source, as there is nothing to tell then. Members with a problem are named
// as long as that fits.
func (f *FleetMeta) MetricsSummary() string {
	var (
		custom bool
		groups [metricsGroups]metricsGroup
	)
	for i := range f.Members {
		m := &f.Members[i]
		if !m.Metrics.Known {
			continue
		}
		custom = custom || m.Metrics.Custom
		g := &groups[groupOf(&m.Metrics)]
		g.n++
		g.names = append(g.names, m.Label())
	}
	if !custom {
		return ""
	}

	build := func(names bool) string {
		parts := make([]string, 0, metricsGroups)
		for i := range groups {
			g := &groups[i]
			if g.n == 0 {
				continue
			}
			p := fmt.Sprintf("%s %d", groupLabels[i], g.n)
			if names && i >= firstProblem && g.n <= 2 {
				p += " (" + strings.Join(g.names, ", ") + ")"
			}
			parts = append(parts, p)
		}

		return strings.Join(parts, " · ")
	}
	if s := build(true); len([]rune(s)) <= maxSummaryWidth {
		return s
	}

	return build(false)
}

// MetricsWorst returns the worst state among the members that serve usage.
func (f *FleetMeta) MetricsWorst() client.MetricsState {
	var w client.MetricsState
	for i := range f.Members {
		if m := &f.Members[i].Metrics; m.Custom {
			w = max(w, m.State)
		}
	}

	return w
}

// MetricsStale is true when the usage of a member that is counted in the
// fleet's load is the last good answer, not a fresh one.
func (f *FleetMeta) MetricsStale() bool {
	for i := range f.Members {
		if m := &f.Members[i].Metrics; m.Custom && m.State == client.MetricsStale && !m.Unread {
			return true
		}
	}

	return false
}

const (
	maxSummaryWidth = 40
	metricsGroups   = 6
	firstProblem    = 2
)

var groupLabels = [metricsGroups]string{"prom", "ms", "stale", "fallback", "failed", "pending"}

type metricsGroup struct {
	n     int
	names []string
}

func groupOf(i *MetricsInfo) int {
	switch {
	case i.State == client.MetricsFailed:
		return 4
	case i.Unread:
		return 5
	case i.State == client.MetricsStale:
		return 2
	case i.State == client.MetricsFallback:
		return 3
	case i.Kind == client.PrometheusKind:
		return 0
	default:
		return 1
	}
}
