// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/flow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func footer(t *testing.T, kind string) string {
	t.Helper()
	s, cur := fixture(kind)
	c, _ := Render(&s, cur, 120, 40, testPalette())
	rr := rows(c)

	return rr[len(rr)-2]
}

// Every cluster is counted once, and the footer names the split.
func TestFooterNamesWhatTheSharesAreOver(t *testing.T) {
	assert.Contains(t, footer(t, "live"), "share of all 3 clusters")
	assert.Contains(t, footer(t, "partial"), "share of 1/3 clusters · 1 stale · 1 no data")
	assert.Contains(t, footer(t, "failed"), "share of 2/3 clusters · 1 failed")
	assert.Contains(t, footer(t, "down"), "share of 1/3 clusters · 2 down")
	assert.Contains(t, footer(t, "cpuproxy"), "share of 1/3 clusters · 2 other basis", "cpu is not on the basis shown")
	assert.NotContains(t, footer(t, "partial"), "partial")
}

// A stale lane has no share, and what flows from or into it says so.
func TestStaleLaneHasNoShareAndItsFlowsAreMarked(t *testing.T) {
	s, cur := fixture("partial")
	c, hits := Render(&s, cur, 120, 40, testPalette())
	rr := rows(c)
	eu := rr[laneRow(t, hits, 1)]
	assert.Contains(t, eu, "stale")
	assert.NotContains(t, eu, "░", "no share bar for a lane that is not read now")

	var marked, plain int
	for _, r := range rr {
		if strings.Contains(r, "→") && strings.Contains(r, "stale") {
			marked++
		} else if strings.Contains(r, "→") && strings.Contains(r, "east-west") {
			plain++
		}
	}
	assert.Positive(t, marked, "flows of the stale lane are marked:\n%s", strings.Join(rr, "\n"))
}

// A failed lane says so, with the reason, in the place of its numbers.
func TestFailedLaneSaysWhy(t *testing.T) {
	s, cur := fixture("failed")
	c, hits := Render(&s, cur, 120, 40, testPalette())
	row := rows(c)[laneRow(t, hits, 1)]
	assert.Regexp(t, `eu-west +failed · prometheus: forbidden`, row)
}

// A mesh ID several clusters claim is said, naming them, on every size.
func TestSharedMeshIDIsToldOnScreen(t *testing.T) {
	for _, sz := range sizes {
		s, cur := fixture("shared")
		c, _ := Render(&s, cur, sz.w, sz.h, testPalette())
		all := strings.Join(rows(c), "\n")
		assert.Contains(t, all, `mesh ID "Kubernetes" shared by eu-west, us-east`, "%dx%d", sz.w, sz.h)
		assert.NotContains(t, all, "east-west\n")
	}
}

// A mesh ID several clusters claim may be spelled like a member: it is shown
// as not being it, and is not counted with the member's traffic.
func TestAmbiguousSourceIsNotShownAsAMember(t *testing.T) {
	s, cur := fixture("live")
	s.Flows = []flow.Flow{
		{From: "us-east", To: "eu-west", Source: flow.SourceAmbiguous, RPS: 40, Weight: 0.4},
		{From: "us-east", To: "eu-west", Source: flow.SourceMember, RPS: 60, Weight: 0.6},
	}
	for _, sz := range sizes {
		c, _ := Render(&s, cur, sz.w, sz.h, testPalette())
		all := strings.Join(rows(c), "\n")
		assert.Contains(t, all, "us-east?", "%dx%d", sz.w, sz.h)
		assert.Contains(t, all, "60%", "%dx%d", sz.w, sz.h)
		assert.Contains(t, all, "40%", "%dx%d", sz.w, sz.h)
	}
}

// Spare rows are not needed to tell of a shared mesh ID: a fleet too big for
// the screen still says it, at the price of a lane.
func TestSharedMeshIDIsToldWhenTheLanesFillTheScreen(t *testing.T) {
	var mm []flow.Member
	for i := range 20 {
		n := fmt.Sprintf("c%02d", i)
		m := flow.Member{Ref: flow.ClusterRef{Name: n, MeshID: n}, Synced: true}
		if i < 2 {
			m.Ref.MeshID = "Kubernetes"
		}
		mm = append(mm, m)
	}
	s := flow.Assemble(svc, now, 5*time.Second, time.Minute, mm, nil, nil)

	c, _ := Render(&s, Cursor{Lane: 15, Pod: -1}, 80, 24, testPalette())

	all := strings.Join(rows(c), "\n")
	assert.Contains(t, all, `mesh ID "Kubernetes" shared by c00, c01`)
	assert.Contains(t, all, "c15", "the selected lane is still on screen")
}

// The matrix can't be scrolled: when its columns don't all fit, the flows are
// listed instead, where every weight can be read.
func TestFlowsAreListedWhenTheMatrixDoesNotFit(t *testing.T) {
	names := make([]string, 3)
	var mm []flow.Member
	samples := map[string]flow.Sample{}
	for i := range names {
		names[i] = strings.Repeat(string(rune('a'+i)), 70)
		mm = append(mm, flow.Member{Ref: flow.ClusterRef{Name: names[i], MeshID: names[i]}, Synced: true})
	}
	for i, n := range names {
		samples[n] = flow.Sample{
			Cluster: mm[i].Ref, Basis: flow.BasisRequests, State: flow.LaneLive, At: now,
			Inbound: map[string]float64{n: 60, names[(i+1)%3]: 40},
		}
	}
	s := flow.Assemble(svc, now, 5*time.Second, time.Minute, mm, samples, nil)
	require.Equal(t, Wide, LayoutFor(&s, 200, 60))

	c, _ := Render(&s, Cursor{Pod: -1}, 200, 60, testPalette())

	all := strings.Join(rows(c), "\n")
	assert.Contains(t, all, "src → dst")
	assert.NotContains(t, all, "from ")
	assert.Contains(t, all, "40%")
}

// A member can be called unknown: what it sends is not what the mesh did not
// label, in any layout.
func TestMemberCalledUnknownIsNotUnreportedTraffic(t *testing.T) {
	mm := []flow.Member{
		{Ref: flow.ClusterRef{Name: "east", MeshID: "east"}, Synced: true},
		{Ref: flow.ClusterRef{Name: "west", Display: "unknown", MeshID: "west"}, Synced: true},
	}
	samples := map[string]flow.Sample{
		"east": {Cluster: mm[0].Ref, Basis: flow.BasisRequests, State: flow.LaneLive, At: now, Inbound: map[string]float64{"west": 30, "": 10}},
		"west": {Cluster: mm[1].Ref, Basis: flow.BasisRequests, State: flow.LaneLive, At: now, Inbound: map[string]float64{"west": 20}},
	}
	s := flow.Assemble(svc, now, 5*time.Second, time.Minute, mm, samples, nil)

	for _, sz := range sizes[1:] {
		c, _ := Render(&s, Cursor{Pod: -1}, sz.w, sz.h, testPalette())
		all := strings.Join(rows(c), "\n")
		assert.Contains(t, all, "unknown?", "%dx%d: %s", sz.w, sz.h, all)
		assert.Contains(t, all, "unknown", "the member keeps its name at %dx%d", sz.w, sz.h)
	}

	c, _ := Render(&s, Cursor{Pod: -1}, 80, 24, testPalette())
	line := ""
	for _, r := range rows(c) {
		if strings.Contains(r, "flows:") {
			line = r
		}
	}
	assert.Contains(t, line, "?→ea 25%", "unreported traffic is ?: %s", line)
	assert.Contains(t, line, "un→ea 75%", "the member called unknown keeps its name: %s", line)
}

// The words of a lane are its alias: an unmapped ID that reads like one is
// marked, though it is spelled nothing like the context.
func TestSourceSpelledLikeAnAliasIsMarked(t *testing.T) {
	mm := []flow.Member{
		{Ref: flow.ClusterRef{Name: "alpha", Display: "west", MeshID: "alpha"}, Synced: true},
		{Ref: flow.ClusterRef{Name: "beta", MeshID: "beta"}, Synced: true},
	}
	samples := map[string]flow.Sample{
		"beta": {Cluster: mm[1].Ref, Basis: flow.BasisRequests, State: flow.LaneLive, At: now, Inbound: map[string]float64{"west": 30, "beta": 10}},
	}
	s := flow.Assemble(svc, now, 5*time.Second, time.Minute, mm, samples, nil)

	for _, sz := range sizes {
		c, _ := Render(&s, Cursor{Pod: -1}, sz.w, sz.h, testPalette())
		all := strings.Join(rows(c), "\n")
		want := "west?"
		if sz.w == 80 {
			want = "we?"
		}
		assert.Contains(t, all, want, "%dx%d", sz.w, sz.h)
	}
}

// Lanes are as wide as the names they show.
func TestLaneColumnFitsTheAliasesItShows(t *testing.T) {
	mm := []flow.Member{
		{Ref: flow.ClusterRef{Name: "ctx-a", Display: "production-eu", MeshID: "a"}, Synced: true},
		{Ref: flow.ClusterRef{Name: "ctx-b", Display: "production-us", MeshID: "b"}, Synced: true},
	}
	s := flow.Assemble(svc, now, 5*time.Second, time.Minute, mm, nil, nil)

	c, _ := Render(&s, Cursor{Pod: -1}, 120, 40, testPalette())

	all := strings.Join(rows(c), "\n")
	assert.Contains(t, all, "production-eu")
	assert.Contains(t, all, "production-us")
}

// A member whose ID is not known is named: nothing is attributed while it is.
func TestUnknownMeshIDIsToldOnScreen(t *testing.T) {
	s, cur := fixture("live")
	s.UnknownIDs = []string{"ap-south"}
	for _, sz := range sizes {
		c, _ := Render(&s, cur, sz.w, sz.h, testPalette())
		all := strings.Join(rows(c), "\n")
		assert.Contains(t, all, "mesh ID of ap-south not known", "%dx%d", sz.w, sz.h)
	}
}
