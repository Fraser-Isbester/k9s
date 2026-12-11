// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// withAnotherReplica gives every cluster a pod the service default/api also
// selects, listed ahead of default/web.
func withAnotherReplica(n string, c *fakecluster.Cluster) {
	c.Add(fullPod("default", "aaa", map[string]string{"cluster": n, "app": "api"}))
}

// forwardWeb has beta forward a port of default/web.
func forwardWeb(t *testing.T, e *routeEnv) {
	t.Helper()

	sessionOf(t, e, cB).Factory().AddForwarder(&holdingForward{
		id: dao.PortForwardID("default/web", "c", "9090:80"), portMap: "9090:80", addr: "127.0.0.1",
	})
}

func showPF(t *testing.T, e *routeEnv, b *Browser) {
	t.Helper()

	e.app.BenchFile = filepath.Join(t.TempDir(), "benchmarks.yaml")
	px := NewPortForwardExtender(b).(*PortForwardExtender)
	assert.Nil(t, px.showPFCmd(tcell.NewEventKey(tcell.KeyRune, 'f', tcell.ModNone)))
}

// The forwards of a service are those of its pod, whatever the pod is named.
func TestShowPortForwardOfAServiceListsThoseOfItsPod(t *testing.T) {
	e := newRouteEnv(t, withServices)
	forwardWeb(t, e)
	b := e.browser(t, client.SvcGVR)
	selectPath(t, b, pathOf(cB, "default/api"))

	showPF(t, e, b)

	pf := topBrowser(t, e)
	defer pf.Stop()
	assert.Equal(t, client.PfGVR, pf.GVR())
	loadRows(t, pf, 1)
	assert.Equal(t, []string{pathOf(cB, "default/web|c|9090:80")}, rowIDs(pf))
}

// Any pod of a workload may hold the forward, not only the first listed.
func TestShowPortForwardFindsTheForwardOfAnyReplica(t *testing.T) {
	e := newRouteEnv(t, withServices, withAnotherReplica)
	forwardWeb(t, e)
	b := e.browser(t, client.SvcGVR)
	selectPath(t, b, pathOf(cB, "default/api"))

	showPF(t, e, b)

	pf := topBrowser(t, e)
	defer pf.Stop()
	assert.Equal(t, client.PfGVR, pf.GVR())
	loadRows(t, pf, 1)
	assert.Equal(t, []string{pathOf(cB, "default/web|c|9090:80")}, rowIDs(pf))
}

// A row of several clusters opens on the cluster that forwards, on the pod
// that does.
func TestShowPortForwardOnAGroupedServiceOpensTheClusterThatForwards(t *testing.T) {
	e := newRouteEnv(t, withServices, withAnotherReplica).grouped()
	forwardWeb(t, e)
	b := groupRowOf(t, e, NewService(client.SvcGVR), groupIDOf("default/api"))

	showPF(t, e, b)

	pf := topBrowser(t, e)
	defer pf.Stop()
	assert.Equal(t, client.PfGVR, pf.GVR())
	loadRows(t, pf, 1)
	assert.Equal(t, []string{pathOf(cB, "default/web|c|9090:80")}, rowIDs(pf))
}

// withUnrelated gives every cluster a service that selects nothing and a
// deployment whose selector, all expressions, matches no pod.
func withUnrelated(_ string, c *fakecluster.Cluster) {
	dp := fakecluster.NewObject("apps/v1", "Deployment", "default", "expr")
	_ = unstructured.SetNestedSlice(dp.Object, []any{
		map[string]any{"key": "app", "operator": "In", "values": []any{"nope"}},
	}, "spec", "selector", "matchExpressions")
	c.Add(fakecluster.NewObject("v1", "Service", "default", "ext"), dp)
}

// A forward of a pod is not shown for what does not select the pod.
func TestShowPortForwardLeavesOutPodsTheRowDoesNotSelect(t *testing.T) {
	uu := map[string]struct {
		gvr  *client.GVR
		path string
	}{
		"service without a selector":     {client.SvcGVR, "default/ext"},
		"deployment of expressions only": {client.DpGVR, "default/expr"},
	}
	for name, u := range uu {
		t.Run(name, func(t *testing.T) {
			e := newRouteEnv(t, withUnrelated)
			forwardWeb(t, e)
			b := e.browser(t, u.gvr)
			selectPath(t, b, pathOf(cB, u.path))

			showPF(t, e, b)

			if v, ok := e.app.Content.Top().(ResourceViewer); ok {
				defer v.Stop()
				assert.NotEqual(t, client.PfGVR, v.GVR(), "no view of forwards is opened")
			}
		})
	}
}

// The forwards of another pod are left out, though its name starts the same.
func TestShowPortForwardListsThePodAlone(t *testing.T) {
	e := newRouteEnv(t, withServices)
	forwardWeb(t, e)
	sessionOf(t, e, cB).Factory().AddForwarder(&holdingForward{
		id: dao.PortForwardID("default/web-2", "c", "9092:80"), portMap: "9092:80", addr: "127.0.0.1",
	})
	b := e.browser(t, client.SvcGVR)
	selectPath(t, b, pathOf(cB, "default/api"))

	showPF(t, e, b)

	pf := topBrowser(t, e)
	defer pf.Stop()
	loadRows(t, pf, 1)
	assert.Never(t, func() bool {
		pf.Refresh()

		return len(rowIDs(pf)) != 1
	}, time.Second, 50*time.Millisecond)
	assert.Equal(t, []string{pathOf(cB, "default/web|c|9090:80")}, rowIDs(pf))
}
