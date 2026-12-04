// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"fmt"
	"strings"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/render"
)

const (
	failedColor = "orangered"
	stateOK     = "ok"
)

// withSource tells where a usage figure comes from, when it is not the
// default source: the figure is marked when it is not fresh, and is not shown
// at all when the usage could not be read.
func (*ClusterInfo) withSource(perc string, i *model.MetricsInfo) string {
	short := i.Short()
	switch {
	case i.State == client.MetricsFailed || i.Unread:
		return fmt.Sprintf("[%s::b]%s[-::-] [%s::b]·%s[-::-]", failedColor, render.NAValue, failedColor, short)
	case i.State == client.MetricsOK:
		return fmt.Sprintf("%s [::d]·%s[-::-]", perc, short)
	default:
		return fmt.Sprintf("%s [%s::b]·%s[-::-]", perc, degradedColor, short)
	}
}

// metricsNote is the metrics of a cluster, as the header got them.
type metricsNote struct {
	name string
	info *model.MetricsInfo
}

// metricsSeen remembers the state each cluster's metrics source was last seen in.
type metricsSeen map[string]client.MetricsState

// noteMetrics flashes when the source of a cluster changes state: once per
// change, not on every refresh. Several changes at once make a single flash.
// A source that is not fine the first time it is seen is told about too.
// It tells whether it flashed.
func (c *ClusterInfo) noteMetrics(nn []metricsNote) bool {
	a := c.app
	a.metricsMx.Lock()
	if a.metricsSeen == nil {
		a.metricsSeen = make(metricsSeen)
	}
	var changed []metricsNote
	for _, n := range nn {
		prev, seen := a.metricsSeen[n.name]
		a.metricsSeen[n.name] = n.info.State
		if (seen && prev != n.info.State) || (!seen && n.info.State != client.MetricsOK) {
			changed = append(changed, n)
		}
	}
	a.metricsMx.Unlock()

	if len(changed) == 0 {
		return false
	}
	lvl, msg := metricsFlash(changed)
	a.flashLater(lvl, msg)

	return true
}

// forgetMetrics drops what is remembered of the clusters that are gone or not measured.
func (c *ClusterInfo) forgetMetrics(keep map[string]struct{}) {
	a := c.app
	a.metricsMx.Lock()
	defer a.metricsMx.Unlock()

	for n := range a.metricsSeen {
		if _, ok := keep[n]; !ok {
			delete(a.metricsSeen, n)
		}
	}
}

func metricsFlash(nn []metricsNote) (lvl model.FlashLevel, msg string) {
	lvl = model.FlashInfo
	for _, n := range nn {
		lvl = max(lvl, stateLevel(n.info.State))
	}
	if len(nn) == 1 {
		return lvl, describeMetrics(nn[0].name, nn[0].info)
	}

	parts := make([]string, 0, len(nn))
	for _, n := range nn {
		parts = append(parts, n.name+" "+stateWord(n.info.State))
	}

	return lvl, "Metrics: " + strings.Join(parts, ", ")
}

func stateLevel(s client.MetricsState) model.FlashLevel {
	switch s {
	case client.MetricsFailed:
		return model.FlashErr
	case client.MetricsStale, client.MetricsFallback:
		return model.FlashWarn
	default:
		return model.FlashInfo
	}
}

func stateWord(s client.MetricsState) string {
	switch s {
	case client.MetricsFailed:
		return "failed"
	case client.MetricsStale:
		return "stale"
	case client.MetricsFallback:
		return "fallback"
	default:
		return stateOK
	}
}

// describeMetrics words the change of one source. The error already names the
// source and the context.
func describeMetrics(name string, i *model.MetricsInfo) string {
	switch i.State {
	case client.MetricsFailed:
		return "Metrics failed: " + errOr(i, name)
	case client.MetricsStale:
		return "Metrics are stale, showing the last values: " + errOr(i, name)
	case client.MetricsFallback:
		return "Metrics: " + errOr(i, name) + ". Using metrics-server"
	default:
		return fmt.Sprintf("Metrics on %q are back to %s", name, i.Source)
	}
}

func errOr(i *model.MetricsInfo, name string) string {
	if i.Err != "" {
		return i.Err
	}

	return fmt.Sprintf("%s on %q", i.Source, name)
}

// metricsRow colors the summary of the fleet's sources by the worst of them.
func (*ClusterInfo) metricsRow(f *model.FleetMeta, summary string) string {
	switch f.MetricsWorst() {
	case client.MetricsFailed:
		return fmt.Sprintf("[%s::b]%s[-::-]", failedColor, summary)
	case client.MetricsStale, client.MetricsFallback:
		return fmt.Sprintf("[%s::b]%s[-::-]", degradedColor, summary)
	default:
		return summary
	}
}

// noteFleetMetrics tells of the members whose source changed state.
func (c *ClusterInfo) noteFleetMetrics(f *model.FleetMeta) bool {
	var nn []metricsNote
	keep := make(map[string]struct{}, len(f.Members))
	for i := range f.Members {
		m := &f.Members[i]
		if !m.Metrics.Custom {
			continue
		}
		keep[m.Label()] = struct{}{}
		nn = append(nn, metricsNote{m.Label(), &m.Metrics})
	}
	c.forgetMetrics(keep)

	return c.noteMetrics(nn)
}
