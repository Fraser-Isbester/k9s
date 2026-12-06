// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"strings"
	"testing"

	"github.com/derailed/k9s/internal/flow"
	"github.com/stretchr/testify/assert"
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
