// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
)

// withServices gives every cluster the service default/api, that selects the
// pods labeled app=api.
func withServices(_ string, c *fakecluster.Cluster) {
	svc := fakecluster.NewObject("v1", "Service", "default", "api")
	_ = unstructured.SetNestedStringMap(svc.Object, map[string]string{"app": "api"}, "spec", "selector")
	c.Add(svc)
}

func groupRowOf(t *testing.T, e *routeEnv, v ResourceViewer, id string) *Browser {
	t.Helper()

	require.NoError(t, v.Init(e.ctx()))
	b := browserOf(t, v)
	loadRows(t, b, 1)
	// Both clusters, not the first to answer: what is done to the row is done
	// to all it has.
	require.Eventually(t, func() bool {
		b.Refresh()
		g, _ := groupTargetOf(b.GetModel(), id)

		return len(g.have()) == 2
	}, 10*time.Second, 20*time.Millisecond, "the row of both clusters")
	b.refreshActions()
	selectPath(t, b, id)

	return b
}

// topBrowser returns the browser that was drilled down to.
func topBrowser(t *testing.T, e *routeEnv) *Browser {
	t.Helper()

	top, ok := e.app.Content.Top().(ResourceViewer)
	require.True(t, ok, "%T", e.app.Content.Top())

	return browserOf(t, top)
}

func enter() *tcell.EventKey { return tcell.NewEventKey(tcell.KeyEnter, 0, tcell.ModNone) }

func TestEnterOnAGroupedDeploymentShowsThePodsOfEveryCluster(t *testing.T) {
	e := newRouteEnv(t).grouped()
	id := groupIDOf("default/api")
	b := groupRowOf(t, e, NewDeploy(client.DpGVR), id)

	b.enterCmd(enter())

	pods := topBrowser(t, e)
	defer pods.Stop()
	assert.Equal(t, client.PodGVR, pods.GVR())
	assert.Empty(t, pods.Pin(), "not one cluster's")
	loadRows(t, pods, 2)
	assert.Equal(t, []string{pathOf(cA, "default/web"), pathOf(cB, "default/web")}, rowIDs(pods))
}

func TestEnterOnAGroupedServiceShowsThePodsOfEveryCluster(t *testing.T) {
	e := newRouteEnv(t, withServices).grouped()
	id := groupIDOf("default/api")
	b := groupRowOf(t, e, NewService(client.SvcGVR), id)

	b.enterCmd(enter())

	pods := topBrowser(t, e)
	defer pods.Stop()
	assert.Equal(t, client.PodGVR, pods.GVR())
	loadRows(t, pods, 2)
	assert.Equal(t, []string{pathOf(cA, "default/web"), pathOf(cB, "default/web")}, rowIDs(pods))
}

func TestZOnAGroupedDeploymentShowsTheReplicaSetsOfEveryCluster(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := groupRowOf(t, e, NewDeploy(client.DpGVR), groupIDOf("default/api"))
	z, ok := b.Actions().Get(ui.KeyZ)
	require.True(t, ok)
	assert.Equal(t, ui.GroupFleet, z.Opts.Groups)

	z.Action(tcell.NewEventKey(tcell.KeyRune, 'z', tcell.ModNone))

	rs := topBrowser(t, e)
	defer rs.Stop()
	assert.Equal(t, client.RsGVR, rs.GVR())
	assert.Empty(t, rs.Pin())
}

// Each cluster is listed with what its own object selects: the selector of one
// is never used for another.
func TestGroupChildrenAreListedByTheSelectorOfEachCluster(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := groupRowOf(t, e, NewBrowser(client.DpGVR), groupIDOf("default/api"))
	g, ok := groupTargetOf(b.GetModel(), b.GetSelectedItem())
	require.True(t, ok)

	t.Run("each its own", func(t *testing.T) {
		v := NewPod(client.PodGVR)
		groupChildrenView(g, v, func(m member) (labels.Selector, error) {
			if m.Cluster == cA {
				return labels.SelectorFromSet(map[string]string{"cluster": cA}), nil
			}

			return labels.SelectorFromSet(map[string]string{"app": "api"}), nil
		})
		require.NoError(t, v.Init(e.ctx()))
		pods := browserOf(t, v)
		loadRows(t, pods, 2)

		assert.Equal(t, []string{pathOf(cA, "default/web"), pathOf(cB, "default/web")}, rowIDs(pods))
	})

	t.Run("one selects nothing", func(t *testing.T) {
		v := NewPod(client.PodGVR)
		groupChildrenView(g, v, func(m member) (labels.Selector, error) {
			if m.Cluster == cA {
				return labels.SelectorFromSet(map[string]string{"cluster": "nowhere"}), nil
			}

			return labels.Everything(), nil
		})
		require.NoError(t, v.Init(e.ctx()))
		pods := browserOf(t, v)
		loadRows(t, pods, 1)

		assert.Equal(t, []string{pathOf(cB, "default/web")}, rowIDs(pods), "alpha's selector is its own")
	})

	t.Run("one is not read", func(t *testing.T) {
		v := NewPod(client.PodGVR)
		groupChildrenView(g, v, func(m member) (labels.Selector, error) {
			if m.Cluster == cB {
				return nil, errors.New("boom")
			}

			return labels.Everything(), nil
		})
		require.NoError(t, v.Init(e.ctx()))
		pods := browserOf(t, v)
		loadRows(t, pods, 1)

		assert.Equal(t, []string{pathOf(cA, "default/web")}, rowIDs(pods), "not listed with alpha's selector")
		sts := pods.GetModel().(interface{ ClusterStatuses() []model.ClusterStatus }).ClusterStatuses()
		require.Len(t, sts, 2)
		assert.Equal(t, model.ClusterOK, sts[0].State)
		assert.Equal(t, cB, sts[1].Cluster)
		assert.Equal(t, model.ClusterFailed, sts[1].State, "shown failing, as a cluster that does not answer is")
		require.Error(t, sts[1].Err)
		assert.Contains(t, sts[1].Err.Error(), "boom")
	})
}

func TestDescribeStepsThroughTheClustersOfAGroup(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := groupRowOf(t, e, NewDeploy(client.DpGVR), groupIDOf("default/api"))

	d, ok := b.Actions().Get(ui.KeyD)
	require.True(t, ok)
	assert.Equal(t, ui.GroupFirst, d.Opts.Groups)
	d.Action(tcell.NewEventKey(tcell.KeyRune, 'd', tcell.ModNone))

	lv, ok := e.app.Content.Top().(*LiveView)
	require.True(t, ok, "%T", e.app.Content.Top())
	defer lv.Stop()
	assert.Equal(t, pathOf(cA, "default/api"), lv.model.GetPath(), "the first cluster that has it")
	assert.Contains(t, lv.GetTitle(), "Describe")
	assert.Contains(t, lv.GetTitle(), "default/api @"+cA+" · 1/2")

	key := func(k tcell.Key) { lv.keyboard(tcell.NewEventKey(k, 0, tcell.ModNone)) }
	key(tcell.KeyTab)
	assert.Equal(t, pathOf(cB, "default/api"), lv.model.GetPath())
	assert.Contains(t, lv.GetTitle(), "default/api @"+cB+" · 2/2")
	key(tcell.KeyTab)
	assert.Contains(t, lv.GetTitle(), "@"+cA+" · 1/2", "it goes around")
	key(tcell.KeyBacktab)
	assert.Contains(t, lv.GetTitle(), "@"+cB+" · 2/2")
	assert.Equal(t, pathOf(cB, "default/api"), lv.model.GetPath())
}

func TestASlowSelectorIsNotReadTwiceAtOnce(t *testing.T) {
	g := groupTarget{Path: "default/api", Members: []member{{Cluster: cA, Path: pathOf(cA, "default/api")}}}
	started, release := make(chan struct{}), make(chan struct{})
	sels := clusterSelectors(g, func(member) (labels.Selector, error) {
		close(started)
		<-release

		return labels.Everything(), nil
	})

	done := make(chan error, 1)
	go func() {
		_, err := sels[cA]()
		done <- err
	}()
	<-started
	_, err := sels[cA]()
	require.ErrorIs(t, err, errNoSelector, "the read that is running is not joined by another")

	close(release)
	require.NoError(t, <-done)
}

func TestSteppingShowsNothingOfTheClusterLeft(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := groupRowOf(t, e, NewDeploy(client.DpGVR), groupIDOf("default/api"))
	d, _ := b.Actions().Get(ui.KeyD)
	d.Action(tcell.NewEventKey(tcell.KeyRune, 'd', tcell.ModNone))
	lv, ok := e.app.Content.Top().(*LiveView)
	require.True(t, ok, "%T", e.app.Content.Top())
	defer lv.Stop()

	require.Equal(t, 2, lv.members.Len())
	left := memberListener{v: lv, step: lv.step}
	lv.text.SetText("LEFTOVER")
	lv.keyboard(tcell.NewEventKey(tcell.KeyTab, 0, tcell.ModNone))
	assert.NotContains(t, lv.text.GetText(true), "LEFTOVER", "what was shown is of the cluster left")

	// The model of the cluster left answers late.
	left.changed([]string{"OF-THE-CLUSTER-LEFT"}, nil)
	left.failed(errors.New("OF-THE-CLUSTER-LEFT"))
	assert.NotContains(t, lv.text.GetText(true), "OF-THE-CLUSTER-LEFT")

	memberListener{v: lv, step: lv.step}.changed([]string{"OF-THIS-CLUSTER"}, nil)
	assert.Contains(t, lv.text.GetText(true), "OF-THIS-CLUSTER")
}

func TestLogsOfMarkedRowsTailEveryClusterOfAGroupRow(t *testing.T) {
	e := newRouteEnv(t).grouped()
	id := groupIDOf("default/api")
	b := groupRowOf(t, e, NewDeploy(client.DpGVR), id)
	le := &LogsExtender{ResourceViewer: b}

	got := le.memberPaths([]string{id, pathOf(cA, "default/other")})
	assert.Equal(t, []string{pathOf(cA, "default/api"), pathOf(cB, "default/api"), pathOf(cA, "default/other")}, got)
	assert.True(t, allResources(got))
}

func TestYAMLOfAGroupStepsToo(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := groupRowOf(t, e, NewDeploy(client.DpGVR), groupIDOf("default/api"))

	y, ok := b.Actions().Get(ui.KeyY)
	require.True(t, ok)
	assert.Equal(t, ui.GroupFirst, y.Opts.Groups)
	y.Action(tcell.NewEventKey(tcell.KeyRune, 'y', tcell.ModNone))

	lv, ok := e.app.Content.Top().(*LiveView)
	require.True(t, ok, "%T", e.app.Content.Top())
	defer lv.Stop()
	assert.Contains(t, lv.GetTitle(), "YAML")
	assert.Contains(t, lv.GetTitle(), "@"+cA+" · 1/2")
	_, bound := lv.actions.Get(tcell.KeyTab)
	assert.True(t, bound)
}

func TestMemberCursor(t *testing.T) {
	c := newMemberCursor([]member{{Cluster: "a"}, {Cluster: "b"}, {Cluster: "c"}})

	assert.Equal(t, "a", c.Current().Cluster)
	assert.Equal(t, "1/3", c.Tag())
	assert.Equal(t, "c", c.Step(-1).Cluster, "before the first is the last")
	assert.Equal(t, "3/3", c.Tag())
	assert.Equal(t, "a", c.Step(1).Cluster, "after the last is the first")
	assert.Equal(t, "b", c.Step(1).Cluster)
	assert.Equal(t, 3, c.Len())
}

// A group row is never refused what only reads, and never reaches what writes.
func TestGroupRowReachesNoMutation(t *testing.T) {
	e := newRouteEnv(t, withServices).grouped()
	id := groupIDOf("default/api")
	b := groupRowOf(t, e, NewDeploy(client.DpGVR), id)

	writes := func() int {
		var n int
		for _, c := range []*fakecluster.Cluster{e.a, e.b} {
			for _, rq := range c.Requests() {
				if rq.Method != "GET" && !strings.Contains(rq.Path, "selfsubjectaccessreviews") {
					n++
				}
			}
		}

		return n
	}
	before := writes()

	for _, k := range []struct {
		key  tcell.Key
		r    rune
		name string
	}{
		{tcell.KeyCtrlD, 0, "Delete"},
		{ui.KeyE, 'e', "Edit"},
		{ui.KeyS, 's', "Scale"},
		{ui.KeyR, 'r', "Restart"},
		{ui.KeyShiftF, 'F', "Port-Forward"},
		{ui.KeyI, 'i', "Set Image"},
	} {
		act, ok := b.Actions().Get(k.key)
		require.True(t, ok, k.name)
		assert.Equal(t, ui.GroupRefuse, act.Opts.Groups, k.name)
		act.Action(tcell.NewEventKey(tcell.KeyRune, k.r, tcell.ModNone))
		want := k.name + " acts on one cluster: Shift-G shows a row per cluster"
		eventually(t, k.name+" refused", func() bool { return len(e.flashes.matching(want)) > 0 })
	}
	assert.Equal(t, before, writes(), "nothing reached a cluster")
	assert.Empty(t, e.flashes.matching("is on 2 clusters"))
}

func TestFleetLogsOnAGroupRow(t *testing.T) {
	e := newRouteEnv(t).grouped()
	id := groupIDOf("default/api")
	b := groupRowOf(t, e, NewDeploy(client.DpGVR), id)

	for _, key := range []tcell.Key{ui.KeyL, ui.KeyP, ui.KeyShiftM} {
		act, ok := b.Actions().Get(key)
		require.True(t, ok)
		assert.Equal(t, ui.GroupFleet, act.Opts.Groups, act.Description)
	}
	l, _ := b.Actions().Get(ui.KeyL)
	l.Action(tcell.NewEventKey(tcell.KeyRune, 'l', tcell.ModNone))

	lv, ok := e.app.Content.Top().(*Log)
	require.True(t, ok, "%T", e.app.Content.Top())
	defer lv.Stop()
	ss := lv.model.Sources()
	require.Len(t, ss, 2, "a source per cluster")
	assert.Equal(t, "default/api", ss[0].Opts.Path, "the plain path of the object")
	assert.Equal(t, "default/api", ss[1].Opts.Path)
	assert.Equal(t, "⎈2/2", lv.tally)
}

func TestGroupRowRefusalNamesTheAction(t *testing.T) {
	e := newRouteEnv(t).grouped()
	msg, ok := e.app.groupRowMsg(&client.GroupRowError{ID: groupIDOf("default/api"), Action: "delete"})
	require.True(t, ok)
	assert.Equal(t, "Delete acts on one cluster: Shift-G shows a row per cluster", msg)
	_, ok = e.app.groupRowMsg(errors.New("other"))
	assert.False(t, ok)
}

// A namespace is one row, and using it is the fleet's namespace.
func TestUseOnAGroupedNamespaceSwitchesTheFleet(t *testing.T) {
	e := newRouteEnv(t).grouped()
	v := NewNamespace(client.NsGVR)
	require.NoError(t, v.Init(e.ctx()))
	b := browserOf(t, v)
	loadRows(t, b, 2)
	b.refreshActions()

	var ids []string
	for _, id := range rowIDs(b) {
		if client.IsGroupFQN(id) {
			ids = append(ids, id)
		}
	}
	assert.ElementsMatch(t, []string{groupIDOf("-/default"), groupIDOf("-/only-a")}, ids, "a row per namespace, not per cluster")

	selectPath(t, b, groupIDOf("-/only-a"))
	use, ok := b.Actions().Get(ui.KeyU)
	require.True(t, ok)
	assert.Equal(t, ui.GroupFleet, use.Opts.Groups)
	use.Action(tcell.NewEventKey(tcell.KeyRune, 'u', tcell.ModNone))

	assert.Equal(t, "only-a", e.app.Config.ActiveNamespace())
}

// stepModel is the model of a cluster stepped to: it notes what it is asked,
// in order, and fails to start when told to.
type stepModel struct {
	asked []string
	err   error
}

func (*stepModel) GetPath() string                                    { return "" }
func (m *stepModel) Filter(q string)                                  { m.asked = append(m.asked, "filter:"+q) }
func (*stepModel) GVR() *client.GVR                                   { return client.DpGVR }
func (*stepModel) ClearFilter()                                       {}
func (*stepModel) Peek() []string                                     { return nil }
func (*stepModel) SetOptions(context.Context, model.ViewerToggleOpts) {}
func (m *stepModel) Watch(context.Context) error                      { m.asked = append(m.asked, "start"); return m.err }
func (m *stepModel) Refresh(context.Context) error                    { m.asked = append(m.asked, "start"); return m.err }
func (m *stepModel) AddListener(model.ResourceViewerListener)         { m.asked = append(m.asked, "listen") }
func (*stepModel) RemoveListener(model.ResourceViewerListener)        {}

// The object of the cluster stepped to is searched for what the user searches
// before it is heard, and one that can't be read says so.
func TestSteppingSearchesFirstAndTellsWhatCantBeRead(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := groupRowOf(t, e, NewDeploy(client.DpGVR), groupIDOf("default/api"))
	d, _ := b.Actions().Get(ui.KeyD)
	d.Action(tcell.NewEventKey(tcell.KeyRune, 'd', tcell.ModNone))
	lv, ok := e.app.Content.Top().(*LiveView)
	require.True(t, ok, "%T", e.app.Content.Top())
	defer lv.Stop()

	m := &stepModel{err: errors.New("deployments is forbidden")}
	lv.modelOf = func(string) model.ResourceViewer { return m }
	lv.cmdBuff.SetText("image", "", true)
	lv.keyboard(tcell.NewEventKey(tcell.KeyTab, 0, tcell.ModNone))

	assert.Equal(t, []string{"filter:image", "listen", "start"}, m.asked)
	assert.Contains(t, lv.text.GetText(true), "forbidden", "a pane left blank tells nothing")
}
