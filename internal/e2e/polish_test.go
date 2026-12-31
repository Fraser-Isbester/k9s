// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	// logoArt is a line of the logo.
	logoArt = regexp.MustCompile(`____ {2}__ _{8}`)
	// cutHint is a key hint that ends in the ellipsis of a cut.
	cutHint = regexp.MustCompile(`<[^>\s]*…`)
)

// The key menu is never cut in the middle of a hint: the logo gives way first,
// then whole columns of hints.
func TestHeaderFitsTheScreen(t *testing.T) {
	t.Parallel()

	for _, sz := range []struct {
		name       string
		args       []string
		cols, rows int
		logo       bool
	}{
		{"fleet 80x24", []string{"--contexts", e2e.ContextList(3)}, 80, 24, false},
		{"fleet 100x30", []string{"--contexts", e2e.ContextList(3)}, 100, 30, false},
		{"fleet 120x35", []string{"--contexts", e2e.ContextList(3)}, 120, 35, true},
		{"single 80x24", []string{"--context", "alpha"}, 80, 24, false},
		{"single 120x35", []string{"--context", "alpha"}, 120, 35, true},
	} {
		t.Run(sz.name, func(t *testing.T) {
			h := e2e.Start(t, e2e.Options{Clusters: 3, Args: sz.args, Cols: sz.cols, Rows: sz.rows, Seed: seedWorkloads})
			h.WaitFor("web-alpha-2")
			s := h.WaitFor("<0>")

			hdr := headerOf(s)
			assert.NotRegexp(t, cutHint, hdr, "a hint is cut short:\n%s", hdr)
			assert.Equal(t, sz.logo, logoArt.MatchString(hdr), "the logo is shown where there is room for it:\n%s", hdr)
			assert.Contains(t, hdr, "<0> all")
		})
	}
}

// The mesh view tells first what tells if the mesh works.
func TestMeshColumnsFitSmallScreens(t *testing.T) {
	t.Parallel()

	for _, sz := range []struct {
		name       string
		cols, rows int
	}{{"mesh_80x24", 80, 24}, {"mesh_120x35", 120, 35}} {
		t.Run(sz.name, func(t *testing.T) {
			h := startFleet(t, e2e.Options{Seed: seedMesh, Cols: sz.cols, Rows: sz.rows})
			allReady(h)
			h.Type(":mesh\n")
			s := h.WaitFor("net-charlie")

			assert.Regexp(t, `CLUSTER\S* +HEALTH +EW +PEERS +NETWORK +ISTIO`, s)
			assert.Contains(t, s, "1.22.3 (default)", "the version is not cut")
			assert.Regexp(t, `charlie +live +ok +0 +net-charlie`, s)
			assert.NotContains(t, s, "MESH-ID", "the mesh ID is for wide screens")
			h.Golden(sz.name)
		})
	}
}

// The traffic view tells where traffic can go before what is flagged, so that
// a narrow screen cuts the flags and not the failover.
func TestTrafficColumnsFitSmallScreens(t *testing.T) {
	t.Parallel()

	for _, sz := range []struct {
		name       string
		cols, rows int
	}{{"traffic_80x24", 80, 24}, {"traffic_120x35", 120, 35}} {
		t.Run(sz.name, func(t *testing.T) {
			h := startFleet(t, e2e.Options{Seed: seedMesh, Cols: sz.cols, Rows: sz.rows})
			allReady(h)
			h.Type(":traffic shop\n")
			h.WaitFor("traffic(shop)[2/3]")
			// The title can be drawn a frame before the rows, so wait for a row too.
			s := h.WaitFor(regexp.MustCompile(`web +alpha`))

			assert.Regexp(t, `NAME +CLUSTERS +ENDPOINTS +FAILOVER +FLAGS`, s)
			assert.Regexp(t, `web +alpha\|bravo\|charlie +3/3\|2/3\|0/1 +locality\|locality\|none`, s)
			h.Golden(sz.name)
		})
	}
}

// The menu says what enter does where it opens the row, and what the space
// bar marks.
func TestMenuHintsOfFleetViews(t *testing.T) {
	t.Parallel()

	h := startFleet(t, e2e.Options{Seed: seedMesh})
	allReady(h)

	for _, v := range []struct{ cmd, wait, hint string }{
		{":drift default", "drift(default)", "<enter>"},
		{":traffic shop", "traffic(shop)", "<enter>"},
		{":ctx", "HEALTH", "<space>"},
	} {
		h.Type(v.cmd + "\n")
		s := h.WaitFor(v.wait)
		assert.Contains(t, headerOf(s), v.hint, v.cmd)
	}

	h.Type(":fleet save trio\n")
	h.WaitFlash("Fleet trio saved")
	h.Type(":fleet\n")
	s := h.WaitFor("trio(*)")
	assert.Regexp(t, `<enter> +Use`, headerOf(s))
	h.Type(":pods default\n")
	s = h.WaitFor("web-alpha-1")
	assert.NotContains(t, headerOf(s), "<enter>", "the views of resources are as they were")
}

// The traffic and the contexts views show a cluster in the color its fleet
// gives it, as the views of pods do, with nothing of the markup on the screen.
func TestClusterColorsInTrafficAndContexts(t *testing.T) {
	t.Parallel()

	h := e2e.Start(t, e2e.Options{
		Clusters: 3, Args: []string{"--fleet", "prod"}, Config: coloredFleet, Seed: seedMesh,
	})
	h.WaitFor("web-charlie-3")
	h.WaitFor("(3/3 ready)", time.Minute)

	// It opens on the pods, filled in as the clusters answer.
	var podsANSI string
	h.Eventually("the pods of every cluster", func() bool {
		podsANSI = h.ScreenANSI()
		for _, want := range []string{"web-alpha-1", "web-bravo-1", "web-charlie-1", "bee"} {
			if !strings.Contains(podsANSI, want) {
				return false
			}
		}

		return true
	})

	row := func(ansi string, markers ...string) string {
	lines:
		for l := range strings.SplitSeq(ansi, "\n") {
			for _, m := range markers {
				if !strings.Contains(l, m) {
					continue lines
				}
			}
			return l
		}
		require.Failf(t, "no such row", "%q in\n%s", markers, ansi)

		return ""
	}
	colored := func(line, name string) string {
		m := regexp.MustCompile(`((?:\x1b\[[0-9;]*m)+)` + regexp.QuoteMeta(name) + `\b`).FindStringSubmatch(line)
		require.NotNil(t, m, "%s is not colored in %q", name, line)

		return m[1]
	}
	want := map[string]string{
		"alpha":   colored(row(podsANSI, "web-alpha-1"), "alpha"),
		"bee":     colored(row(podsANSI, "web-bravo-1"), "bee"),
		"charlie": colored(row(podsANSI, "web-charlie-1"), "charlie"),
	}
	noMarkup := func(s, view string) {
		for _, tag := range []string{"[#", "[-", "[::", "::]", "\x1f"} {
			assert.NotContains(t, s, tag, "%s: markup leaked on the screen", view)
		}
	}

	h.Type(":traffic shop\n")
	s := h.WaitFor("traffic(shop)[2/3]")
	noMarkup(s, "traffic")
	line := row(h.ScreenANSI(), "locality|locality")
	assert.Regexp(t, `alpha\|bee\|charlie`, stripANSI(line))
	for _, c := range []string{"alpha", "bee", "charlie"} {
		assert.Equal(t, want[c], colored(line, c), "%s in the traffic view", c)
	}

	h.Type(":ctx\n")
	s = h.WaitFor("HEALTH")
	noMarkup(s, "ctx")
	ansi := h.ScreenANSI()
	// The row under the cursor is shown as selected, in its own colors.
	for ctx, c := range map[string]string{"bravo": "bee", "charlie": "charlie"} {
		assert.Equal(t, want[c], colored(row(ansi, ctx, "fake-user"), ctx), "%s in the contexts view", ctx)
	}
	assert.Contains(t, s, "alpha(*)", "the current context is still told")

	// Marking shows on the row, in the color of a mark and not that of the cluster.
	h.Press("Down", "Space", "Down")
	ansi = h.ScreenANSI()
	assert.NotEqual(t, want["bee"], colored(row(ansi, "bravo", "fake-user"), "bravo"), "a marked context shows it is marked")

	h.Type(":drift default\n")
	s = h.WaitFor("drift(default)")
	noMarkup(s, "drift")
	h.Type(":mesh\n")
	s = h.WaitFor("net-charlie")
	noMarkup(s, "mesh")
}

var ansiEscape = regexp.MustCompile(`\x1b\[[0-9;]*m`)

func stripANSI(s string) string { return ansiEscape.ReplaceAllString(s, "") }

// A single cluster with GPUs and no metrics source still lists them, from what
// its nodes and pods say, and the title says what is missing in what fits.
func TestGPUWithoutSourceListsAllocations(t *testing.T) {
	t.Parallel()

	for _, sz := range []struct{ cols, rows int }{{80, 24}, {120, 35}} {
		t.Run(fmt.Sprintf("%dx%d", sz.cols, sz.rows), func(t *testing.T) {
			h := e2e.Start(t, e2e.Options{
				Args: []string{"--context", "alpha"}, Cols: sz.cols, Rows: sz.rows,
				Seed: func(name string, c *fakecluster.Cluster) {
					seedWorkloads(name, c)
					c.Add(fakecluster.GPUNode("gpu-a1", 2),
						fakecluster.GPUPod("ml", "train-alpha", "gpu-a1", 2, time.Now().Add(-time.Hour)))
				},
			})
			h.WaitFor("web-alpha-2")
			h.Type(":gpu\n")
			s := h.WaitFor("train-alpha")

			assert.Regexp(t, `gpu-a1 +- +n/a`, s, "the node's GPUs are there, with what is not known as n/a")
			assert.Contains(t, s, "alloc 2/2")
			assert.Regexp(t, `┌─+ gpu\(all\)\[[^\]]*no (GPU )?metrics[^\]]*\] ─+┐`, s, "the title is whole and says what is missing")
		})
	}
}
