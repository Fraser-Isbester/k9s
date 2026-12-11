// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/port"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// freePort returns a local port nothing listens on.
func freePort(t *testing.T) string {
	t.Helper()

	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()

	_, p, err := net.SplitHostPort(l.Addr().String())
	require.NoError(t, err)

	return p
}

// dialSPDYOnly has forwards dial the way the fake cluster accepts.
func dialSPDYOnly(t *testing.T) {
	t.Helper()

	t.Setenv("KUBECTL_PORT_FORWARD_WEBSOCKETS", "false")
}

func tunnel(lp string) port.PortTunnels {
	return port.PortTunnels{port.NewPortTunnel("127.0.0.1", "c", lp, "80")}
}

// pfDials counts the port-forward upgrades a cluster accepted.
func pfDials(c *fakecluster.Cluster) int {
	return count(c, http.MethodPost, "/pods/web/portforward")
}

func sessionOf(t *testing.T, e *routeEnv, cluster string) *fleet.Session {
	t.Helper()

	s, ok := e.app.fleet.Get(fleet.ClusterName(cluster))
	require.True(t, ok)

	return s
}

func forwardedOn(t *testing.T, e *routeEnv, cluster string) bool {
	t.Helper()

	return sessionOf(t, e, cluster).Factory().Forwarders().IsPodForwarded("default/web")
}

func TestPortForwardStartsOnRowCluster(t *testing.T) {
	dialSPDYOnly(t)
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)

	require.NoError(t, startFwdCB(b, pathOf(cB, "default/web"), tunnel(freePort(t))))
	eventually(t, "beta forwarding", func() bool { return forwardedOn(t, e, cB) })
	eventually(t, "beta dialed", func() bool { return pfDials(e.b) == 1 })
	assert.Zero(t, pfDials(e.a), "alpha was never asked to forward")
	assert.False(t, forwardedOn(t, e, cA))

	// A pod of the same name on the current context forwards on another port, side by side.
	require.NoError(t, startFwdCB(b, pathOf(cA, "default/web"), tunnel(freePort(t))))
	eventually(t, "alpha dialed", func() bool { return forwardedOn(t, e, cA) && pfDials(e.a) == 1 })
	assert.Equal(t, 1, pfDials(e.b))
	assert.True(t, forwardedOn(t, e, cB), "beta's forward survives alpha's")
}

func TestPortForwardRefusedOnUnreachableCluster(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)
	e.failCluster(t, e.b)
	before := len(e.b.Requests())

	err := startFwdCB(b, pathOf(cB, "default/web"), tunnel(freePort(t)))
	require.ErrorContains(t, err, `cluster "beta" is unreachable`)
	assert.Len(t, e.b.Requests(), before, "nothing was asked of beta")
	assert.Zero(t, pfDials(e.a), "and alpha did not take its place")

	err = startFwdCB(b, pathOf("ghost", "default/web"), tunnel(freePort(t)))
	require.ErrorContains(t, err, `unknown cluster "ghost"`)
}

// holdingForward is a forward that holds a local port without a connection.
type holdingForward struct {
	watch.Forwarder
	id, portMap, addr string
}

func (h *holdingForward) ID() string      { return h.id }
func (*holdingForward) FQN() string       { return "default/web:c" }
func (h *holdingForward) Port() string    { return h.portMap }
func (h *holdingForward) Address() string { return h.addr }
func (*holdingForward) Stop()             {}
func (*holdingForward) Container() string { return "c" }
func (*holdingForward) Active() bool      { return true }
func (*holdingForward) Age() time.Time    { return time.Now() }

func TestPortForwardSameLocalPortOnTwoClustersRefused(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)
	lp := freePort(t)
	held := &holdingForward{id: dao.PortForwardID("default/web", "c", lp+":80"), portMap: lp + ":80", addr: "127.0.0.1"}
	sessionOf(t, e, cA).Factory().AddForwarder(held)

	err := startFwdCB(b, pathOf(cB, "default/web"), tunnel(lp))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "local port "+lp)
	assert.Contains(t, err.Error(), "default/web:c")
	assert.Contains(t, err.Error(), "cluster "+cA, "the holder is named")
	assert.Zero(t, pfDials(e.b))

	// Another address does not clash, a wildcard does.
	other := port.PortTunnels{port.NewPortTunnel("127.0.0.2", "c", lp, "80")}
	require.NoError(t, e.app.portHeldErr(other))
	wild := port.PortTunnels{port.NewPortTunnel("0.0.0.0", "c", lp, "80")}
	require.ErrorContains(t, e.app.portHeldErr(wild), "cluster "+cA)

	// The holder is named by its alias, if it has one.
	sel := e.app.Config.FleetSelection()
	sel.Aliases = map[string]string{cA: "use1"}
	e.app.Config.SetFleetSelection(sel)
	require.ErrorContains(t, e.app.portHeldErr(tunnel(lp)), "cluster use1")
}

func TestPortForwardDefaultsLocalPortToContainerPort(t *testing.T) {
	e := newRouteEnv(t)
	held := &holdingForward{id: "default/web|c|80:80", portMap: "80:80", addr: "127.0.0.1"}
	sessionOf(t, e, cA).Factory().AddForwarder(held)

	require.ErrorContains(t, e.app.portHeldErr(port.PortTunnels{port.NewPortTunnel("127.0.0.1", "c", "", "80")}), "local port 80")
}

func TestPodPortForwardIndicatorIsPerCluster(t *testing.T) {
	e := newRouteEnv(t)
	sessionOf(t, e, cB).Factory().AddForwarder(&holdingForward{
		id: dao.PortForwardID("default/web", "c", "9090:80"), portMap: "9090:80", addr: "127.0.0.1",
	})

	p := NewPod(client.PodGVR)
	require.NoError(t, p.Init(e.ctx()))
	b := browserOf(t, p)
	loadRows(t, b, 2)

	data := b.GetModel().Peek().Clone()
	p.(*Pod).portForwardIndicator(data)
	idx, ok := data.IndexOfHeader("PF")
	require.True(t, ok)
	got := map[string]string{}
	data.RowsRange(func(_ int, re model1.RowEvent) bool {
		got[re.Row.ID] = re.Row.Fields[idx]

		return true
	})
	assert.Equal(t, pfIndicator, got[pathOf(cB, "default/web")])
	assert.NotEqual(t, pfIndicator, got[pathOf(cA, "default/web")], "alpha's pod of the same name is not forwarded")
}

func TestContainerPortForwardIndicatorIsPerCluster(t *testing.T) {
	e := newRouteEnv(t)
	sessionOf(t, e, cB).Factory().AddForwarder(&holdingForward{
		id: dao.PortForwardID("default/web", "c", "9090:80"), portMap: "9090:80", addr: "127.0.0.1",
	})

	flagged := func(cluster string) string {
		v := NewContainer(client.CoGVR)
		v.SetContextFn(pinned(cluster, podCtx(e.app, "default/web", "")))
		require.NoError(t, v.Init(e.ctx()))
		b := browserOf(t, v)
		loadRows(t, b, 1)
		data := b.GetModel().Peek().Clone()
		v.(*Container).portForwardIndicator(data)
		idx, ok := data.IndexOfHeader("PF")
		require.True(t, ok)
		re, ok := data.FindRow("c")
		require.True(t, ok)

		return re.Row.Fields[idx]
	}
	assert.Equal(t, "[orange::b]Ⓕ", flagged(cB))
	assert.NotEqual(t, "[orange::b]Ⓕ", flagged(cA))
}

func TestShowPortForwardsPinnedToRowCluster(t *testing.T) {
	e := newRouteEnv(t)
	lb := sessionOf(t, e, cB)
	lb.Factory().AddForwarder(&holdingForward{
		id: dao.PortForwardID("default/web", "c", "9090:80"), portMap: "9090:80", addr: "127.0.0.1",
	})
	sessionOf(t, e, cA).Factory().AddForwarder(&holdingForward{
		id: dao.PortForwardID("default/web", "c", "9091:80"), portMap: "9091:80", addr: "127.0.0.1",
	})

	// The same view, pinned to a cluster, lists that cluster's forwards only.
	e.app.BenchFile = filepath.Join(t.TempDir(), "benchmarks.yaml")
	pv := NewPortForward(client.PfGVR)
	pv.SetContextFn(pinned(cB, pv.(*PortForward).portForwardContext))
	require.NoError(t, pv.Init(e.ctx()))
	b := browserOf(t, pv)
	loadRows(t, b, 1)
	assert.Equal(t, []string{pathOf(cB, "default/web|c|9090:80")}, rowIDs(b))

	// Unpinned, it lists every cluster, each row owned by its cluster.
	pv = NewPortForward(client.PfGVR)
	pv.SetContextFn(pv.(*PortForward).portForwardContext)
	require.NoError(t, pv.Init(e.ctx()))
	b = browserOf(t, pv)
	loadRows(t, b, 2)
	assert.ElementsMatch(t, []string{
		pathOf(cA, "default/web|c|9091:80"), pathOf(cB, "default/web|c|9090:80"),
	}, rowIDs(b))
	hdr := b.GetModel().Peek().Header()
	assert.Positive(t, hdr.ClusterColIndex(), "the cluster is not what a row starts with")
	assert.True(t, hdr.IsClusterHeader())
}

func TestDeletePortForwardActsOnRowCluster(t *testing.T) {
	e := newRouteEnv(t)
	fa := &countingForwarder{id: dao.PortForwardID("default/web", "c", "9091:80")}
	fb := &countingForwarder{id: dao.PortForwardID("default/web", "c", "9090:80")}
	sessionOf(t, e, cA).Factory().AddForwarder(fa)
	sessionOf(t, e, cB).Factory().AddForwarder(fb)

	pv := NewPortForward(client.PfGVR).(*PortForward)
	require.NoError(t, pv.Init(e.ctx()))

	require.NoError(t, pv.deleteForwards([]string{pathOf(cB, fb.id)}))
	assert.Equal(t, int32(1), fb.stops.Load())
	assert.Zero(t, fa.stops.Load(), "alpha's forward of the same pod is left alone")
	assert.Empty(t, sessionOf(t, e, cB).Factory().Forwarders())
	assert.Len(t, sessionOf(t, e, cA).Factory().Forwarders(), 1)

	err := pv.deleteForwards([]string{pathOf("ghost", fa.id), pathOf(cA, fa.id)})
	require.ErrorContains(t, err, `unknown cluster "ghost"`)
	assert.Equal(t, int32(1), fa.stops.Load(), "the rows that can be resolved are still deleted")

	fb2 := &countingForwarder{id: dao.PortForwardID("default/web", "c", "9092:80")}
	sessionOf(t, e, cB).Factory().AddForwarder(fb2)
	e.failCluster(t, e.b)
	err = pv.deleteForwards([]string{pathOf(cB, fb2.id)})
	require.ErrorContains(t, err, `cluster "beta" is unreachable`)
	assert.Zero(t, fb2.stops.Load())
}

func TestDeleteForwarderRefusesOtherCluster(t *testing.T) {
	e := newRouteEnv(t)
	fa := &countingForwarder{id: dao.PortForwardID("default/web", "c", "9091:80")}
	fb := sessionOf(t, e, cB).Factory()
	sessionOf(t, e, cA).Factory().AddForwarder(fa)

	require.ErrorIs(t, fb.DeleteForwarder(pathOf(cA, "default/web")), dao.ErrWrongCluster)
	require.NoError(t, sessionOf(t, e, cA).Factory().DeleteForwarder(pathOf(cA, "default/web")))
	assert.Equal(t, int32(1), fa.stops.Load())
}

func TestForwardsOfALeavingMemberAreStopped(t *testing.T) {
	e := newRouteEnv(t)
	fb := &countingForwarder{id: dao.PortForwardID("default/web", "c", "9090:80")}
	sessionOf(t, e, cB).Factory().AddForwarder(fb)

	_, err := e.app.swapConnection(cA)
	require.NoError(t, err)
	assert.Equal(t, int32(1), fb.stops.Load())
}

func TestPortForwardIsNotGatedByReadOnly(t *testing.T) {
	// Forwarding changes nothing on the cluster: a read-only context may do it,
	// as it always could.
	dialSPDYOnly(t)
	e := newRouteEnv(t)
	e.setContextRO(t, cB, true)
	b := e.browser(t, client.PodGVR)

	require.NoError(t, startFwdCB(b, pathOf(cB, "default/web"), tunnel(freePort(t))))
	eventually(t, "beta forwarding", func() bool { return forwardedOn(t, e, cB) })
}

func TestBenchSetsFollowTheRowContext(t *testing.T) {
	e := newRouteEnv(t)

	a, err := e.app.benchFor(pathOf(cA, "default/web"))
	require.NoError(t, err)
	b, err := e.app.benchFor(pathOf(cB, "default/web"))
	require.NoError(t, err)
	assert.Equal(t, cA, a.Context)
	assert.Equal(t, cB, b.Context)
	assert.NotEqual(t, a.File, b.File)
	assert.NotEqual(t, a.Dir, b.Dir)
	assert.True(t, strings.HasSuffix(b.Dir, cB), b.Dir)
	assert.FileExists(t, b.File)

	_, err = e.app.benchFor(pathOf("ghost", "default/web"))
	require.ErrorContains(t, err, `unknown cluster "ghost"`)

	own, err := e.app.benchFor("default/web")
	require.NoError(t, err)
	assert.Equal(t, cA, own.Context, "a path of no cluster is the active context's")
}

func TestPortForwardsViewTitleNamesNoCluster(t *testing.T) {
	e := newRouteEnv(t)
	v := NewPortForward(client.PfGVR)
	require.NoError(t, v.Init(e.ctx()))
	b := browserOf(t, v)
	b.UpdateTitle()
	assert.NotContains(t, b.GetTitle(), "@", "it lists every cluster")
}
