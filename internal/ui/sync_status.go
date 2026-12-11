// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui

import (
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/model"
	"k8s.io/apimachinery/pkg/util/duration"
)

// SyncStatus describes the real-time synchronization state of a table's
// backing store across one or more ephemeral clusters.
type SyncStatus struct {
	TotalClusters   int
	LiveClusters    int
	SyncingClusters int
	StaleClusters   int
	OfflineClusters int
	LastDeltaAt     time.Time
	Syncing         bool
}

// SyncStatusProvider is an optional interface that a Tabular model may
// implement to expose real-time sync status to the UI.
type SyncStatusProvider interface {
	SyncStatus() SyncStatus
}

// SetSyncStatus updates the table's real-time sync status indicator.
func (t *Table) SetSyncStatus(s SyncStatus) {
	t.mx.Lock()
	t.syncStatus = s
	t.mx.Unlock()
}

// SyncStatus returns the table's current sync status. If the underlying model
// implements SyncStatusProvider and no explicit status was set, it queries the
// model directly.
func (t *Table) SyncStatus() SyncStatus {
	t.mx.RLock()
	s := t.syncStatus
	t.mx.RUnlock()
	if s.TotalClusters > 0 {
		return s
	}
	if p, ok := t.GetModel().(SyncStatusProvider); ok {
		return p.SyncStatus()
	}
	if p, ok := t.GetModel().(interface{ SyncStatus() model.SyncStatus }); ok {
		ms := p.SyncStatus()
		return SyncStatus{
			TotalClusters:   ms.TotalClusters,
			LiveClusters:    ms.LiveClusters,
			SyncingClusters: ms.SyncingClusters,
			StaleClusters:   ms.StaleClusters,
			OfflineClusters: ms.OfflineClusters,
			LastDeltaAt:     ms.LastDeltaAt,
			Syncing:         ms.Syncing,
		}
	}

	return s
}

// SetStaleClusters records which clusters are currently stale or reconnecting.
// It returns true if the set changed.
func (t *Table) SetStaleClusters(stale map[string]bool) bool {
	t.mx.Lock()
	defer t.mx.Unlock()

	if maps.Equal(t.staleClusters, stale) {
		return false
	}
	if len(stale) == 0 {
		t.staleClusters = nil
		return true
	}
	t.staleClusters = maps.Clone(stale)
	return true
}

// isClusterStale reports whether the given cluster is currently stale or
// reconnecting so its rows can be subtly dimmed.
func (t *Table) isClusterStale(cluster string) bool {
	if cluster == "" {
		return false
	}
	t.mx.RLock()
	stale := t.staleClusters[cluster]
	t.mx.RUnlock()

	return stale
}

// syncTitle renders a tasteful, low-noise real-time sync indicator for the
// table title when SyncStatus is populated. Returns "" when SyncStatus has no
// clusters, allowing fallback to tallyTitle.
func (t *Table) syncTitle(styles *config.Frame) string {
	s := t.SyncStatus()
	if s.TotalClusters <= 0 {
		// A table that is not merged across clusters counts none.
		if s.Syncing {
			return SkinTitle("[fg:bg:-]syncing…[fg:bg:-] ", styles)
		}
		return ""
	}

	switch {
	case s.Syncing || s.SyncingClusters > 0:
		return SkinTitle(fmt.Sprintf("[fg:bg:-]syncing %d/%d…[fg:bg:-] ", s.LiveClusters, s.TotalClusters), styles)
	case s.StaleClusters > 0 || s.OfflineClusters > 0:
		var parts []string
		if s.StaleClusters > 0 {
			parts = append(parts, fmt.Sprintf("%d stale", s.StaleClusters))
		}
		if s.OfflineClusters > 0 {
			parts = append(parts, fmt.Sprintf("%d offline", s.OfflineClusters))
		}
		warnColor := t.styles.Body().LogoColorWarn.String()
		return fmt.Sprintf("[%s::b]%d/%d · %s[-::-] ", warnColor, s.LiveClusters, s.TotalClusters, strings.Join(parts, " · "))
	default:
		return SkinTitle(fmt.Sprintf("[count:bg:b]live · %d/%d[fg:bg:-] ", s.LiveClusters, s.TotalClusters), styles)
	}
}

// formatPaintAge formats an RFC3339 timestamp string into a human-readable
// Kubernetes age duration at paint time. If raw is not an RFC3339 timestamp
// (e.g. already pre-formatted like "5m" or "<unknown>"), it returns raw, false.
func formatPaintAge(raw string, now time.Time) (string, bool) {
	if len(raw) < 20 || raw[4] != '-' || raw[7] != '-' || (raw[10] != 'T' && raw[10] != ' ') {
		return raw, false
	}
	ts, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		ts, err = time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return raw, false
		}
	}
	d := now.Sub(ts)
	if d < 0 {
		d = 0
	}

	return duration.HumanDuration(d), true
}
