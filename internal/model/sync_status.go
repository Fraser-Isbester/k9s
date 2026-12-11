// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"fmt"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/model1"
)

// offlineWord is what a cluster that cannot be reached is called on screen.
const offlineWord = "offline"

// SyncStatus summarizes the real-time fleet/cluster sync state of a Table or RowStore.
// It is embedded in immutable TableSnapshot values so the UI can read it lock-free.
type SyncStatus struct {
	TotalClusters   int
	LiveClusters    int
	SyncingClusters int
	StaleClusters   int
	OfflineClusters int
	LastDeltaAt     time.Time
	Syncing         bool
}

// Equal reports whether two SyncStatus values represent the same UI-visible state.
// LastDeltaAt is excluded so unchanged status badges do not trigger unnecessary chrome redraws.
func (s SyncStatus) Equal(o SyncStatus) bool {
	return s.TotalClusters == o.TotalClusters &&
		s.LiveClusters == o.LiveClusters &&
		s.SyncingClusters == o.SyncingClusters &&
		s.StaleClusters == o.StaleClusters &&
		s.OfflineClusters == o.OfflineClusters &&
		s.Syncing == o.Syncing
}

// Summary formats a concise, low-noise status indicator for table chrome
// (e.g., "live · 98/100", "syncing 42/100…", "96/100 · 4 stale").
func (s SyncStatus) Summary() string {
	if s.TotalClusters <= 0 {
		if s.Syncing {
			return "syncing…"
		}
		return ""
	}
	if s.TotalClusters == 1 {
		switch {
		case s.Syncing || s.SyncingClusters > 0:
			return "syncing…"
		case s.StaleClusters > 0:
			return "stale"
		case s.OfflineClusters > 0:
			return offlineWord
		default:
			return "live"
		}
	}

	var parts []string
	switch {
	case s.Syncing || s.SyncingClusters > 0:
		parts = append(parts, fmt.Sprintf("syncing %d/%d…", s.LiveClusters, s.TotalClusters))
	case s.StaleClusters == 0 && s.OfflineClusters == 0:
		parts = append(parts, fmt.Sprintf("live · %d/%d", s.LiveClusters, s.TotalClusters))
	default:
		parts = append(parts, fmt.Sprintf("%d/%d", s.LiveClusters, s.TotalClusters))
	}
	if s.StaleClusters > 0 {
		parts = append(parts, fmt.Sprintf("%d stale", s.StaleClusters))
	}
	if s.OfflineClusters > 0 {
		parts = append(parts, fmt.Sprintf("%d "+offlineWord, s.OfflineClusters))
	}

	return strings.Join(parts, " · ")
}

// syncStatusFromClusters computes SyncStatus and a StaleSet from per-cluster statuses.
func syncStatusFromClusters(statuses []ClusterStatus, lastDelta time.Time) (status SyncStatus, stale map[string]struct{}) {
	st := SyncStatus{
		TotalClusters: len(statuses),
		LastDeltaAt:   lastDelta,
	}
	var staleSet map[string]struct{}
	for i := range statuses {
		cs := &statuses[i]
		switch cs.State {
		case ClusterOK:
			st.LiveClusters++
		case ClusterPending:
			st.SyncingClusters++
		case ClusterStale:
			st.StaleClusters++
			if staleSet == nil {
				staleSet = make(map[string]struct{})
			}
			staleSet[cs.Cluster] = struct{}{}
		case ClusterFailed, ClusterDenied:
			st.OfflineClusters++
			if staleSet == nil {
				staleSet = make(map[string]struct{})
			}
			staleSet[cs.Cluster] = struct{}{}
		case ClusterSkipped:
			// Cluster is live/reachable, just doesn't have this GVR.
			st.LiveClusters++
		}
	}
	st.Syncing = st.SyncingClusters > 0

	return st, staleSet
}

// TableSnapshot is an immutable point-in-time view of a Table or RowStore,
// published via atomic.Pointer so the UI read path requires zero locks.
type TableSnapshot struct {
	Version    uint64
	Data       *model1.TableData
	SyncStatus SyncStatus
	Clusters   []ClusterStatus
	StaleSet   map[string]struct{}
	UpdatedAt  time.Time
}

// IsStale reports whether rows belonging to cluster should be styled as stale/reconnecting.
func (s *TableSnapshot) IsStale(cluster string) bool {
	if s == nil || len(s.StaleSet) == 0 || cluster == "" {
		return false
	}
	_, ok := s.StaleSet[cluster]
	return ok
}

// SyncStatusListener is optionally implemented by TableListener implementations
// that want real-time notifications when SyncStatus changes.
type SyncStatusListener interface {
	TableSyncStatusChanged(SyncStatus)
}
