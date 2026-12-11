// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/duration"
)

type testPodRenderer struct{}

func (testPodRenderer) IsGeneric() bool { return false }

func (testPodRenderer) Header(string) model1.Header {
	return model1.Header{
		{Name: "NAMESPACE"},
		{Name: "NAME"},
		{Name: "AGE", Attrs: model1.Attrs{Time: true}},
	}
}

func (testPodRenderer) Render(o any, _ string, r *model1.Row) error {
	u, ok := o.(*unstructured.Unstructured)
	if !ok {
		return errors.New("expected unstructured")
	}
	r.ID = u.GetNamespace() + "/" + u.GetName()
	r.Fields = model1.Fields{u.GetNamespace(), u.GetName(), "0s"}
	r.Age = u.GetCreationTimestamp().Time
	return nil
}

func (testPodRenderer) ColorerFunc() model1.ColorerFunc { return model1.DefaultColorer }

func (testPodRenderer) Healthy(context.Context, any) error { return nil }

func (testPodRenderer) SetViewSetting(*config.ViewSetting) {}

func makeTestPod(name string, created time.Time) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetNamespace("default")
	u.SetName(name)
	u.SetCreationTimestamp(metav1.NewTime(created))
	return u
}

func TestRowStoreSingleClusterCoalescedEvents(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu    sync.Mutex
		snaps []*model.TableSnapshot
	)
	rs := model.NewRowStore(&model.Scope{
		GVR:       client.PodGVR,
		Namespace: client.NamespaceAll,
		Clusters:  []string{"c1"},
	}, testPodRenderer{}, func(s *model.TableSnapshot, _ model.TableChange) {
		mu.Lock()
		snaps = append(snaps, s)
		mu.Unlock()
	})
	// Initial snapshot is immediately available with Syncing: true.
	initSnap := rs.Snapshot()
	require.NotNil(t, initSnap)
	assert.True(t, initSnap.SyncStatus.Syncing)
	assert.Equal(t, 1, initSnap.SyncStatus.TotalClusters)
	assert.Equal(t, 1, initSnap.SyncStatus.SyncingClusters)

	rs.Start(ctx)
	defer rs.Stop()

	now := time.Now().Add(-5 * time.Minute)
	p1 := makeTestPod("pod-1", now)
	p2 := makeTestPod("pod-2", now)

	// Push coalesced events + cluster live state.
	rs.PushBatch([]model.ObjectEvent{
		{Cluster: "c1", Key: "default/pod-1", Kind: model.EventAdd, Object: p1},
		{Cluster: "c1", Key: "default/pod-1", Kind: model.EventUpdate, Object: p1},
		{Cluster: "c1", Key: "default/pod-2", Kind: model.EventAdd, Object: p2},
	})
	rs.SetClusterState("c1", model.ClusterOK, nil)

	require.Eventually(t, func() bool {
		s := rs.Snapshot()
		return s != nil && s.Data.RowCount() == 2 && !s.SyncStatus.Syncing
	}, 2*time.Second, 10*time.Millisecond)

	s := rs.Snapshot()
	assert.Equal(t, 1, s.SyncStatus.LiveClusters)
	assert.Equal(t, "live", s.SyncStatus.Summary())

	// Delete one pod in O(1).
	rs.Push(model.ObjectEvent{Cluster: "c1", Key: "default/pod-2", Kind: model.EventDelete})
	require.Eventually(t, func() bool {
		return rs.Snapshot().Data.RowCount() == 1
	}, 2*time.Second, 10*time.Millisecond)
}

func TestRowStoreMultiClusterFleetSyncStatusAndStale(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rs := model.NewRowStore(&model.Scope{
		GVR:       client.PodGVR,
		Namespace: client.NamespaceAll,
		Clusters:  []string{"c1", "c2", "c3"},
		Qualified: true,
	}, testPodRenderer{}, nil)
	rs.Start(ctx)
	defer rs.Stop()

	now := time.Now().Add(-2 * time.Minute)
	rs.PushBatch([]model.ObjectEvent{
		{Cluster: "c1", Key: "default/p1", Kind: model.EventAdd, Object: makeTestPod("p1", now)},
		{Cluster: "c2", Key: "default/p2", Kind: model.EventAdd, Object: makeTestPod("p2", now)},
	})
	rs.SetClusterState("c1", model.ClusterOK, nil)
	rs.SetClusterState("c2", model.ClusterStale, errors.New("timeout"))
	rs.SetClusterState("c3", model.ClusterFailed, errors.New("unreachable"))

	require.Eventually(t, func() bool {
		st := rs.SyncStatus()
		return st.LiveClusters == 1 && st.StaleClusters == 1 && st.OfflineClusters == 1 && !st.Syncing
	}, 2*time.Second, 10*time.Millisecond)

	snap := rs.Snapshot()
	assert.Equal(t, 2, snap.Data.RowCount())
	assert.False(t, snap.IsStale("c1"))
	assert.True(t, snap.IsStale("c2"))
	assert.True(t, snap.IsStale("c3"))
	assert.Equal(t, "1/3 · 1 stale · 1 offline", snap.SyncStatus.Summary())
}

func TestSyncStatusSummary(t *testing.T) {
	assert.Equal(t, "live · 98/98", model.SyncStatus{TotalClusters: 98, LiveClusters: 98}.Summary())
	assert.Equal(t, "syncing 42/100…", model.SyncStatus{TotalClusters: 100, LiveClusters: 42, SyncingClusters: 58, Syncing: true}.Summary())
	assert.Equal(t, "96/100 · 4 stale", model.SyncStatus{TotalClusters: 100, LiveClusters: 96, StaleClusters: 4}.Summary())
}

func TestRowFormatAge(t *testing.T) {
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	r := model1.Row{Age: base.Add(-190 * time.Second)}
	assert.Equal(t, r.Age, r.CreationTimestamp())
	assert.Equal(t, "3m10s", r.FormatAge(base))
	assert.Equal(t, "0s", model1.FormatDuration(0))
	assert.Equal(t, "45s", model1.FormatDuration(45*time.Second))
	assert.Equal(t, "125m", model1.FormatDuration(2*time.Hour+5*time.Minute))
	assert.Equal(t, "4d", model1.FormatDuration(4*24*time.Hour))
	assert.Equal(t, "0s", model1.FormatDuration(-time.Second))
	// A painted age reads as the rendered one: 90s is not 1m30s, which is wider
	// than the column the rendered ages measured.
	for _, d := range []time.Duration{0, 45 * time.Second, 90 * time.Second, 190 * time.Second, 125 * time.Minute, 30 * time.Hour, 100 * 24 * time.Hour, 3 * 365 * 24 * time.Hour} {
		assert.Equal(t, duration.HumanDuration(d), model1.FormatDuration(d), d)
	}
}

// Ensure corev1/runtime imports stay valid if extended.
var _ runtime.Object = (*corev1.Pod)(nil)
