// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func pinned(ctx context.Context, cluster string) context.Context {
	return context.WithValue(ctx, internal.KeyClusterPin, cluster)
}

func clusterNames(ta *model.Table) []string {
	var nn []string
	for _, s := range ta.ClusterStatuses() {
		nn = append(nn, s.Cluster)
	}

	return nn
}

func TestFleetPinnedToOneCluster(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(pod("web"), pod("east-only"))
	e.cc["west"].Add(pod("web"))
	ta := e.table(client.PodGVR)
	ctx := pinned(e.ctx(), "west")

	assert.True(t, ta.FansOut(ctx))
	eventually(t, func() bool {
		return ta.Refresh(ctx) == nil && ta.RowCount() == 1
	}, "only west is listed")

	td := ta.Peek()
	cc := td.Header().ClusterColIndex()
	require.GreaterOrEqual(t, cc, 1, "the cluster is not what a row starts with")
	assert.Equal(t, []string{client.ClusterFQN("west", "default/web")}, ids(td))
	td.RowsRange(func(_ int, re model1.RowEvent) bool {
		assert.Equal(t, "west", re.Row.Cluster)
		assert.Equal(t, "west", re.Row.Fields[cc])
		return true
	})
	assert.Equal(t, []string{"west"}, clusterNames(ta))
	assert.Equal(t, model.ClusterOK, status(t, ta, "west").State)
	assert.Zero(t, e.cc["east"].RequestCount("/api/v1/pods")+e.cc["east"].RequestCount("/api/v1/namespaces/default/pods"),
		"east is never asked for pods")
}

func TestFleetPinNeedsAFleet(t *testing.T) {
	e := newFanEnv(t, "east")
	e.cc["east"].Add(pod("web"))
	ta := e.table(client.PodGVR)

	assert.False(t, ta.FansOut(pinned(e.ctx(), "east")), "a fleet of one is not merged")
	assert.False(t, ta.FansOut(pinned(e.ctx(), "")), "a blank pin is no pin")

	e = newFanEnv(t, "east", "west")
	assert.True(t, e.table(client.PodGVR).FansOut(pinned(e.ctx(), "")), "a blank pin lists the whole fleet")
	assert.False(t, e.table(client.PodGVR).FansOut(context.WithValue(pinned(context.Background(), "east"), internal.KeyFactory, e.fl.DefaultSession().Factory())),
		"no fleet in the context")
}

func TestFleetPinnedToUnknownCluster(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(pod("web"))
	e.cc["west"].Add(pod("web"))
	ta := e.table(client.PodGVR)

	// Merged first, so there is something that must not survive.
	eventually(t, func() bool {
		return ta.Refresh(e.ctx()) == nil && ta.RowCount() == 2
	}, "2 rows")
	require.Len(t, ta.ClusterStatuses(), 2)

	err := ta.Refresh(pinned(e.ctx(), "ghost"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ghost")
	assert.Empty(t, ta.ClusterStatuses())
}

func TestFleetSwitchingPinDoesNotLeakCachedRows(t *testing.T) {
	// Widgets are listed through the api server, pods through informers that
	// outlive an outage.
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(widget("east-w"))
	e.cc["west"].Add(widget("west-w"))
	ta := e.table(widgetGVR)

	eventually(t, func() bool {
		return ta.Refresh(e.ctx()) == nil && ta.RowCount() == 2
	}, "2 rows")
	assert.Equal(t, []string{"east", "west"}, clusterNames(ta))

	require.NoError(t, ta.Refresh(pinned(e.ctx(), "west")))
	assert.Equal(t, []string{client.ClusterFQN("west", "default/west-w")}, ids(ta.Peek()))
	assert.Equal(t, []string{"west"}, clusterNames(ta))

	// East was cached before the pin. It must not be served from there now.
	e.cc["east"].SetReachable(false)
	require.NoError(t, ta.Refresh(pinned(e.ctx(), "west")))
	assert.Equal(t, []string{client.ClusterFQN("west", "default/west-w")}, ids(ta.Peek()))

	require.Error(t, ta.Refresh(pinned(e.ctx(), "east")), "east is down and nothing of it may be cached")
	assert.Equal(t, []string{"east"}, clusterNames(ta))
	assert.Equal(t, model.ClusterFailed, status(t, ta, "east").State)

	// And back to the whole fleet.
	e.cc["east"].SetReachable(true)
	eventually(t, func() bool {
		return ta.Refresh(e.ctx()) == nil && ta.RowCount() == 2
	}, "east is back")
	assert.Equal(t, []string{"east", "west"}, clusterNames(ta))
}

// ----------------------------------------------------------------------------
// Routing of single objects.

func deletes(c *fakecluster.Cluster) int {
	var n int
	for _, r := range c.Requests() {
		if r.Method == http.MethodDelete {
			n++
		}
	}

	return n
}

func TestFleetRoutedDeleteHitsOnlyTheRightCluster(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(pod("web"))
	e.cc["west"].Add(pod("web"))
	ctx := e.ctx() // The current context, east, is the context's factory.
	eastBefore := len(e.cc["east"].Requests())

	require.NoError(t, e.table(client.PodGVR).Delete(ctx, client.ClusterFQN("west", "default/web"), nil, dao.DefaultGrace))

	assert.Equal(t, 1, deletes(e.cc["west"]))
	_, ok := e.cc["west"].Get(podRes, "default", "web")
	assert.False(t, ok)
	assert.Zero(t, deletes(e.cc["east"]))
	assert.Len(t, e.cc["east"].Requests(), eastBefore, "east saw nothing")
	_, ok = e.cc["east"].Get(podRes, "default", "web")
	assert.True(t, ok)

	// Unqualified paths still go to the context's cluster.
	require.NoError(t, e.table(client.PodGVR).Delete(ctx, "default/web", nil, dao.DefaultGrace))
	assert.Equal(t, 1, deletes(e.cc["east"]))
	assert.Equal(t, 1, deletes(e.cc["west"]))
}

func TestFleetRoutedDeleteOfForeignPathNeverReachesAnyCluster(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(pod("web"))
	e.cc["west"].Add(pod("web"))
	before := len(e.cc["east"].Requests()) + len(e.cc["west"].Requests())

	// Not routed: the factory of the context is east's, the path is west's.
	f := e.fl.DefaultSession().Factory()
	var p dao.Pod
	p.Init(f, client.PodGVR)
	err := p.Delete(context.Background(), client.ClusterFQN("west", "default/web"), nil, dao.DefaultGrace)

	require.ErrorIs(t, err, dao.ErrWrongCluster)
	assert.Equal(t, before, len(e.cc["east"].Requests())+len(e.cc["west"].Requests()))
	_, ok := e.cc["east"].Get(podRes, "default", "web")
	assert.True(t, ok)
}

func TestFleetGroupRowNeverReachesAnyCluster(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	e.cc["east"].Add(pod("web"))
	e.cc["west"].Add(pod("web"))
	ctx := e.ctx()
	before := len(e.cc["east"].Requests()) + len(e.cc["west"].Requests())
	id := client.GroupFQN("default/web")

	err := e.table(client.PodGVR).Delete(ctx, id, nil, dao.DefaultGrace)
	require.ErrorIs(t, err, client.ErrGroupRow)
	_, err = e.table(client.PodGVR).Get(ctx, id)
	require.ErrorIs(t, err, client.ErrGroupRow)

	// Not routed: the DAO is given the ID as it is.
	var p dao.Pod
	p.Init(e.fl.DefaultSession().Factory(), client.PodGVR)
	require.ErrorIs(t, p.Delete(context.Background(), id, nil, dao.DefaultGrace), client.ErrGroupRow)

	assert.Equal(t, before, len(e.cc["east"].Requests())+len(e.cc["west"].Requests()))
	_, ok := e.cc["east"].Get(podRes, "default", "web")
	assert.True(t, ok)
}

func TestFleetRoutedReads(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	east, west := pod("web"), pod("web")
	west.SetLabels(map[string]string{"cluster": "west-only"})
	e.cc["east"].Add(east)
	e.cc["west"].Add(west)
	ctx := e.ctx()
	eastBefore := len(e.cc["east"].Requests())
	path := client.ClusterFQN("west", "default/web")

	yaml, err := model.NewYAML(client.PodGVR, path).ToYAML(ctx, client.PodGVR, path, false)
	require.NoError(t, err)
	assert.Contains(t, yaml, "west-only")

	o, err := e.table(client.PodGVR).Get(ctx, path)
	require.NoError(t, err)
	pwm, ok := o.(*render.PodWithMetrics)
	require.True(t, ok)
	assert.Equal(t, "west-only", pwm.Raw.GetLabels()["cluster"])

	d := model.NewDescribe(client.PodGVR, path)
	require.NoError(t, d.Refresh(ctx))
	assert.Contains(t, strings.Join(d.Peek(), "\n"), "west-only")

	assert.Len(t, e.cc["east"].Requests(), eastBefore, "east saw nothing")
	assert.Positive(t, e.cc["west"].RequestCount("/api/v1/namespaces/default/pods"))
}
