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
		"Fleet:|prod [RW]",
		"Clusters:|[orangered::b]2/3 ready",
		"|● alpha  v1.30.1  ready",
		"|● bee  v1.29.4  ready",
		"|● [orangered::b]gamma  n/a  failed",
		"CPU (primary):|[orangered::b]n/a",
		"MEM (primary):|[orangered::b]n/a",
	}, texts(ci))
}

func TestClusterInfoFleetAdHocAllReady(t *testing.T) {
	ci := newInfoView(t)
	prev, curr := fleetMeta(
		model.FleetMember{Name: "alpha", Version: "v1", Health: fleet.Ready},
		model.FleetMember{Name: "beta", Version: "v2", Health: fleet.Degraded},
	)

	ci.render(prev, curr)

	got := texts(ci)
	assert.Equal(t, "Fleet:|ad-hoc [RW]", got[0])
	assert.Equal(t, "Clusters:|[orangered::b]1/2 ready", got[1])
	assert.Equal(t, "|● [mediumvioletred::b]beta  v2  degraded", got[3])

	prev, curr = fleetMeta(
		model.FleetMember{Name: "alpha", Version: "v1", Health: fleet.Ready},
		model.FleetMember{Name: "beta", Version: "v2", Health: fleet.Ready},
	)
	ci.render(prev, curr)
	assert.Equal(t, "Clusters:|2/2 ready", texts(ci)[1])
}

func TestClusterInfoFleetTruncates(t *testing.T) {
	ci := newInfoView(t)
	var members []model.FleetMember
	for _, n := range []string{"a", "b", "c", "d", "e"} {
		members = append(members, model.FleetMember{Name: n, Version: "v1", Health: fleet.Ready})
	}
	prev, curr := fleetMeta(members...)

	ci.render(prev, curr)

	got := texts(ci)
	require.Len(t, got, 7, "the header keeps its height")
	assert.Equal(t, "|● a  v1  ready", got[2])
	assert.Equal(t, "|● b  v1  ready", got[3])
	assert.Equal(t, "|+3 more", got[4])
	assert.Equal(t, "CPU (primary)|[orangered::b]n/a", strings.Replace(got[5], ":", "", 1))

	// Three fit, as they are.
	prev, curr = fleetMeta(members[:3]...)
	ci.render(prev, curr)
	got = texts(ci)
	assert.Equal(t, "|● c  v1  ready", got[4])
	assert.NotContains(t, strings.Join(got, "\n"), "more")
}

func TestClusterInfoFleetColors(t *testing.T) {
	ci := newInfoView(t)
	sect := ci.styles.K9s.Info.SectionColor.String()
	prev, curr := fleetMeta(
		model.FleetMember{Name: "alpha", Color: "red", Version: "v1", Health: fleet.Ready},
		model.FleetMember{Name: "beta", Color: "#00ff00", Version: "v1", Health: fleet.Ready},
		model.FleetMember{Name: "gamma", Color: "red]evil", Version: "v1", Health: fleet.Ready},
		model.FleetMember{Name: "delta", Version: "v1", Health: fleet.Ready},
	)

	ci.render(prev, curr)

	got := texts(ci)
	assert.Equal(t, "|[red::]●["+sect+"::] alpha  v1  ready", got[2])
	assert.Equal(t, "|[#00ff00::]●["+sect+"::] beta  v1  ready", got[3])
	assert.Equal(t, "|+2 more", got[4], "a color that is not one is ignored, whatever fits")

	_, curr = fleetMeta(
		model.FleetMember{Name: "gamma", Color: "red]evil", Version: "v1", Health: fleet.Ready},
		model.FleetMember{Name: "delta", Version: "v1", Health: fleet.Ready},
	)
	ci.render(prev, curr)
	got = texts(ci)
	assert.Equal(t, "|● gamma  v1  ready", got[2])
	assert.Equal(t, "|● delta  v1  ready", got[3])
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

func TestFleetHeaderFromSessions(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	a := e.app
	a.Config.K9s.SkipLatestRevCheck = true
	a.Config.SetFleetSelection(config.FleetSelection{
		Name: "prod", Contexts: []string{"alpha", "beta", "gamma"}, Primary: "alpha",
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
	assert.Equal(t, "alpha", alpha.Name, "the primary comes first")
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
