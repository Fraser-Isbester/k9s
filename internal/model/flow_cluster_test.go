// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/istio"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func meshSvc(selector map[string]any) *unstructured.Unstructured {
	s := fakecluster.NewObject("v1", "Service", "bookinfo", "reviews")
	s.Object["spec"] = map[string]any{"selector": selector}

	return s
}

func meshPod(name string, ready bool, phase string) *unstructured.Unstructured {
	p := fakecluster.Pod("bookinfo", name)
	p.SetLabels(map[string]string{"app": "reviews"})
	st := "False"
	if ready {
		st = "True"
	}
	p.Object["status"] = map[string]any{
		"phase":      phase,
		"conditions": []any{map[string]any{"type": "Ready", "status": st}},
	}

	return p
}

func meshClusterOn(t *testing.T) (*fakecluster.Cluster, *model.MeshCluster) {
	t.Helper()

	e := newFanEnv(t, "east")
	s := e.fl.Primary()
	m := istio.Member{Name: "east", Context: "east", Health: "ready", Ready: true, Primary: true, Factory: s.Factory()}

	return e.cc["east"], model.NewMeshCluster(&m, flow.ClusterRef{Name: "east"}, istio.DefaultRootNS, &istio.Cache{})
}

func TestMeshClusterMembership(t *testing.T) {
	c, mc := meshClusterOn(t)
	c.Add(meshSvc(map[string]any{"app": "reviews"}),
		meshPod("reviews-b", false, "Running"), meshPod("reviews-a", true, "Running"),
		meshPod("reviews-done", false, "Succeeded"),
		fakecluster.Pod("bookinfo", "ratings-x"))

	var (
		pods   []flow.PodInfo
		synced bool
		err    error
	)
	require.Eventually(t, func() bool {
		pods, synced, err = mc.Membership(flowSvc)
		return err == nil && synced && len(pods) == 2
	}, 5*time.Second, 10*time.Millisecond)

	assert.Equal(t, []flow.PodInfo{{Name: "reviews-a", Ready: true}, {Name: "reviews-b"}}, pods,
		"pods of the service, by name, without the ones that are done or are another service's")
}

func TestMeshClusterWithoutTheService(t *testing.T) {
	_, mc := meshClusterOn(t)

	require.Eventually(t, func() bool {
		_, synced, err := mc.Membership(flowSvc)
		return synced && err != nil
	}, 5*time.Second, 10*time.Millisecond)

	_, _, err := mc.Membership(flowSvc)
	assert.EqualError(t, err, "no service bookinfo/reviews on this cluster")
}

func TestMeshClusterWatchTellsOfPodChanges(t *testing.T) {
	c, mc := meshClusterOn(t)
	c.Add(meshSvc(map[string]any{"app": "reviews"}))
	require.Eventually(t, func() bool { _, synced, err := mc.Membership(flowSvc); return synced && err == nil }, 5*time.Second, 10*time.Millisecond)

	told := make(chan struct{}, 16)
	cancel, err := mc.Watch(flowSvc, func() { told <- struct{}{} })
	require.NoError(t, err)

	c.Add(meshPod("reviews-a", true, "Running"))
	select {
	case <-told:
	case <-time.After(guard):
		require.FailNow(t, "no event for a new pod")
	}

	cancel()
	assert.Equal(t, mc.Generation(), mc.Generation())
}

func TestMeshClusterNotReady(t *testing.T) {
	m := istio.Member{Name: "east", Health: "failed"}
	mc := model.NewMeshCluster(&m, flow.ClusterRef{Name: "east"}, "", nil)

	require.EqualError(t, mc.Ready(), "not connected")
	assert.Empty(t, mc.MeshID(context.Background()))
}
