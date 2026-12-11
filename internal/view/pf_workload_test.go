// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"path/filepath"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
)

// withAnotherReplica gives every cluster a pod the service default/api also
// selects, listed ahead of default/web.
func withAnotherReplica(n string, c *fakecluster.Cluster) {
	c.Add(fullPod("default", "aaa", map[string]string{"cluster": n, "app": "api"}))
}

func forwardWeb(t *testing.T, e *routeEnv, cluster string) {
	t.Helper()

	sessionOf(t, e, cluster).Factory().AddForwarder(&holdingForward{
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
	forwardWeb(t, e, cB)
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
	forwardWeb(t, e, cB)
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
	forwardWeb(t, e, cB)
	b := groupRowOf(t, e, NewService(client.SvcGVR), groupIDOf("default/api"))

	showPF(t, e, b)

	pf := topBrowser(t, e)
	defer pf.Stop()
	assert.Equal(t, client.PfGVR, pf.GVR())
	loadRows(t, pf, 1)
	assert.Equal(t, []string{pathOf(cB, "default/web|c|9090:80")}, rowIDs(pf))
}
