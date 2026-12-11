// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dumpInfo prints the cells of the header: label, text, color and style.
func dumpInfo(c *ClusterInfo) string {
	var sb strings.Builder
	for r := range c.GetRowCount() {
		for col := range c.GetColumnCount() {
			cell := c.GetCell(r, col)
			fmt.Fprintf(&sb, "%q color=%v bg=%v attrs=%v exp=%d | ",
				cell.Text, cell.Color, cell.BackgroundColor, cell.Attributes, cell.Expansion)
		}
		sb.WriteString("\n")
	}

	return sb.String()
}

func singleMeta() (prev, curr *model.ClusterMeta) {
	prev = &model.ClusterMeta{
		Context: "alpha", Cluster: "alpha-cluster", User: "fred",
		K9sVer: "v0.50.0", K8sVer: "v1.30.1", Cpu: 10, Mem: 20,
	}
	curr = &model.ClusterMeta{
		Context: "alpha", Cluster: "alpha-cluster", User: "fred",
		K9sVer: "v0.50.0", K9sLatest: "v0.51.0", K8sVer: "v1.30.1", Cpu: 12, Mem: 18,
	}

	return prev, curr
}

// metaListener records what the cluster model reports.
type metaListener struct {
	mx   sync.Mutex
	last *model.ClusterMeta
}

func (l *metaListener) ClusterInfoChanged(_, cur *model.ClusterMeta) { l.set(cur) }
func (l *metaListener) ClusterInfoUpdated(cur *model.ClusterMeta)    { l.set(cur) }

func (l *metaListener) set(m *model.ClusterMeta) {
	l.mx.Lock()
	defer l.mx.Unlock()
	l.last = m
}

func (l *metaListener) get() *model.ClusterMeta {
	l.mx.Lock()
	defer l.mx.Unlock()

	return l.last
}

func fleetMeta(members ...model.FleetMember) (prev, curr *model.ClusterMeta) {
	prev, curr = singleMeta()
	curr.Fleet = &model.FleetMeta{Members: members}

	return prev, curr
}

func texts(c *ClusterInfo) []string {
	out := make([]string, 0, c.GetRowCount())
	for r := range c.GetRowCount() {
		out = append(out, c.GetCell(r, 0).Text+"|"+c.GetCell(r, 1).Text)
	}

	return out
}

func newInfoView(t *testing.T) *ClusterInfo {
	t.Helper()

	e := newFleetApp(t, false, "alpha")
	ci := NewClusterInfo(e.app)
	ci.Init()

	return ci
}

func TestClusterInfoFleetThreeMembersOneFailed(t *testing.T) {
	ci := newInfoView(t)
	prev, curr := fleetMeta(
		model.FleetMember{Name: "alpha", Version: "v1.30.1", Health: fleet.Ready},
		model.FleetMember{Name: "beta", Alias: "bee", Version: "v1.29.4", Health: fleet.Ready},
		model.FleetMember{Name: "gamma", Health: fleet.Failed},
	)
	curr.Fleet.Name = "prod"

	ci.render(prev, curr)

	assert.Equal(t, []string{
		"Fleet:|prod [RW] [orangered::b](2/3 ready)[-::-]",
		"Current:|alpha",
		"K9s Rev:|v0.50.0 ⚡️[cadetblue::b]v0.51.0",
		"CPU:|[orangered::b]n/a",
		"MEM:|[orangered::b]n/a",
	}, texts(ci))
}

func TestClusterInfoFleetAdHocAllReady(t *testing.T) {
	ci := newInfoView(t)
	prev, curr := fleetMeta(
		model.FleetMember{Name: "alpha", Version: "v1", Health: fleet.Ready},
		model.FleetMember{Name: "beta", Version: "v2", Health: fleet.Degraded},
	)

	ci.render(prev, curr)
	assert.Equal(t, "Fleet:|ad-hoc [RW] [mediumvioletred::b](1/2 ready)[-::-]", texts(ci)[0])

	prev, curr = fleetMeta(
		model.FleetMember{Name: "alpha", Version: "v1", Health: fleet.Ready},
		model.FleetMember{Name: "beta", Version: "v2", Health: fleet.Ready},
	)
	ci.render(prev, curr)
	assert.Equal(t, "Fleet:|ad-hoc [RW] (2/2 ready)", texts(ci)[0])
}

func TestClusterInfoFleetHeightIsFixed(t *testing.T) {
	ci := newInfoView(t)
	members := make([]model.FleetMember, 0, 50)
	for i := range 50 {
		members = append(members, model.FleetMember{Name: fmt.Sprintf("c%d", i), Version: "v1", Health: fleet.Ready})
	}
	prev, curr := fleetMeta(members...)

	ci.render(prev, curr)

	got := texts(ci)
	require.Len(t, got, 5, "the header does not grow with the fleet")
	assert.Equal(t, "Fleet:|ad-hoc [RW] (50/50 ready)", got[0])
	assert.NotContains(t, strings.Join(got, "\n"), "c49")
}

func TestClusterInfoFleetLoad(t *testing.T) {
	ci := newInfoView(t)
	prev, curr := fleetMeta(
		model.FleetMember{Name: "alpha", Health: fleet.Ready},
		model.FleetMember{Name: "beta", Health: fleet.Ready},
		model.FleetMember{Name: "gamma", Health: fleet.Ready},
	)
	prev.Cpu, prev.Mem = 18, 40
	curr.Cpu, curr.Mem = 18, 40
	curr.Fleet.Cpu, curr.Fleet.Mem, curr.Fleet.Measured = 18, 40, 3

	ci.render(prev, curr)
	got := texts(ci)
	assert.Equal(t, "CPU:|"+ui.AsPercDelta(18, 18), got[3])
	assert.Equal(t, "MEM:|"+ui.AsPercDelta(40, 40), got[4])

	// Fewer clusters measured than there are: the figure says so.
	curr.Fleet.Measured = 2
	ci.render(prev, curr)
	assert.Equal(t, "CPU:|"+ui.AsPercDelta(18, 18)+" (2/3)", texts(ci)[3])
}

func TestClusterInfoLeavesFleetMode(t *testing.T) {
	ci := newInfoView(t)
	prev, curr := fleetMeta(
		model.FleetMember{Name: "alpha", Health: fleet.Ready},
		model.FleetMember{Name: "beta", Health: fleet.Ready},
	)
	ci.render(prev, curr)

	prev, curr = singleMeta()
	ci.render(prev, curr)

	want, err := os.ReadFile("testdata/cluster_info_single.golden")
	require.NoError(t, err)
	assert.Equal(t, string(want), dumpInfo(ci), "back to the single cluster header")
}

// The header counts the members ready as soon as they are dialed, not at the
// next health check.
func TestFleetHeaderReadyRightAfterDial(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	a := e.app
	a.Config.K9s.SkipLatestRevCheck = true
	l := new(metaListener)
	a.clusterModel.AddListener(l)
	a.clusterModel.SetFleetSource(a.fleetView)

	// The first refresh runs before the members are dialed.
	a.clusterModel.Refresh()
	require.NotNil(t, l.get().Fleet)
	assert.Equal(t, 1, l.get().Fleet.Ready())

	a.startFleet(t.Context())
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		a.refreshWhenDialed(t.Context())
	}()
	eventually(t, "the header to count every member ready", func() bool {
		m := l.get()
		return m != nil && m.Fleet != nil && m.Fleet.Ready() == 3
	})
}

func TestFleetHeaderFromSessions(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	a := e.app
	a.Config.K9s.SkipLatestRevCheck = true
	a.Config.SetFleetSelection(config.FleetSelection{
		Name: "prod", Contexts: []string{"alpha", "beta", "gamma"}, Current: "alpha",
		Aliases: map[string]string{"beta": "bee"},
		Colors:  map[string]string{"beta": "red"},
	})
	l := new(metaListener)
	a.clusterModel.AddListener(l)
	a.clusterModel.SetFleetSource(a.fleetView)
	a.clusterModel.SetFleetFetchTimeout(300 * time.Millisecond)

	// gamma is down and beta answers too late.
	e.clusters["gamma"].SetReachable(false)
	for range int(a.Config.K9s.MaxConnRetry) + 1 {
		a.checkFleet(t.Context())
	}
	e.clusters["beta"].SetLatency(2 * time.Second)
	t.Cleanup(func() { e.clusters["beta"].SetLatency(0) })

	start := time.Now()
	a.clusterModel.Refresh()
	assert.Less(t, time.Since(start), 1500*time.Millisecond, "a slow member does not stall the refresh")

	meta := l.get()
	require.NotNil(t, meta)
	require.NotNil(t, meta.Fleet)
	assert.Equal(t, "prod", meta.Fleet.Name)
	require.Len(t, meta.Fleet.Members, 3)
	alpha, beta, gamma := meta.Fleet.Members[0], meta.Fleet.Members[1], meta.Fleet.Members[2]
	assert.Equal(t, "alpha", alpha.Name, "the current context comes first")
	assert.Equal(t, fleet.Ready, alpha.Health)
	assert.NotEmpty(t, alpha.Version)
	assert.Equal(t, "bee", beta.Alias)
	assert.Equal(t, "red", beta.Color)
	assert.Empty(t, beta.Version)
	assert.Equal(t, fleet.Failed, gamma.Health, "the health is the session's")
	assert.Empty(t, gamma.Version)
	assert.Equal(t, 2, meta.Fleet.Ready())
}

func TestFleetViewSingleMode(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta")

	assert.Nil(t, e.app.fleetView())
}

func TestClusterInfoSingleGolden(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	ci := NewClusterInfo(e.app)
	ci.Init()

	prev, curr := singleMeta()
	ci.render(prev, curr)
	got := dumpInfo(ci)

	const path = "testdata/cluster_info_single.golden"
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(path, []byte(got), 0o600))
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, string(want), got)
}
