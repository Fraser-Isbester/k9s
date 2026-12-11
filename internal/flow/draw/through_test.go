// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"fmt"
	"image"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var throughKinds = []string{"live", "partial", "down", "failed", "cpuproxy"}

func TestThroughGoldens(t *testing.T) {
	p := testPalette()
	for _, sz := range sizes {
		for _, kind := range throughKinds {
			t.Run(fmt.Sprintf("%dx%d_%s", sz.w, sz.h, kind), func(t *testing.T) {
				s, cur := fixture(kind)
				c, _ := RenderThrough(&s, cur, sz.w, sz.h, p, SplitOptions{})

				checkGolden(t, fmt.Sprintf("through_%dx%d_%s.golden", sz.w, sz.h, kind), dump(c))
			})
		}
	}

	t.Run("120x40_live_perlane", func(t *testing.T) {
		s, cur := fixture("live")
		c, _ := RenderThrough(&s, cur, 120, 40, p, SplitOptions{PerLane: true})

		checkGolden(t, "through_120x40_live_perlane.golden", dump(c))
	})
}

func checkGolden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if os.Getenv("UPDATE_GOLDEN") != "" {
		require.NoError(t, os.WriteFile(path, []byte(got), 0o600))
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, string(want), got)
}

func TestThroughIsDeterministic(t *testing.T) {
	for _, kind := range fixtureNames {
		s, cur := fixture(kind)
		a, ha := RenderThrough(&s, cur, 120, 40, testPalette(), SplitOptions{})
		b, hb := RenderThrough(&s, cur, 120, 40, testPalette(), SplitOptions{})
		assert.Equal(t, a, b, kind)
		assert.Equal(t, ha, hb, kind)
	}
}

// What is painted outside the body is the frame and the bottom line: the
// chart paints in its rectangle and nothing else.
func TestThroughPaintsOnlyTheBody(t *testing.T) {
	p := testPalette()
	dims := []struct{ w, h int }{{20, 5}, {0, 0}, {1, 1}, {3, 3}, {10, 4}, {40, 8}, {79, 23}, {80, 24}, {120, 12}, {99, 40}, {200, 60}, {300, 9}}
	for _, kind := range fixtureNames {
		s, _ := fixture(kind)
		for _, d := range dims {
			for _, cur := range []Cursor{{0, -1}, {1, 3}, {2, 99}, {-4, -9}, {50, 2}} {
				c, hits := RenderThrough(&s, cur, d.w, d.h, p, SplitOptions{})
				require.Len(t, c.Cells, max(d.w, 0)*max(d.h, 0), "%s %dx%d", kind, d.w, d.h)
				if d.w < 3 || d.h < 3 {
					continue
				}
				ref, _ := RenderAs(&s, cur, d.w, d.h, p, Normal)
				body := image.Rect(2, 1, d.w-2, d.h-2)
				for y := range d.h {
					for x := range d.w {
						pt := image.Pt(x, y)
						if pt.In(body) {
							continue
						}
						// The frame is the one of the view; the pad around the body
						// is blank; the bottom line is its own, and is drawn by the
						// view, not the chart.
						if y == d.h-2 && x >= 2 && x < d.w-2 {
							continue
						}
						want := ref.At(x, y)
						if (x == 1 || x == d.w-2) && y > 0 && y < d.h-1 {
							want = Cell{R: ' ', S: p.baseStyle()}
						}
						require.Equal(t, want, c.At(x, y), "%s %dx%d cursor %v at %v", kind, d.w, d.h, cur, pt)
					}
				}
				for pt := range hits {
					require.True(t, pt.In(body), "%s %dx%d hit %v", kind, d.w, d.h, pt)
				}
			}
		}
	}
}

func TestThroughKeepsTheViewsFrameAndStatus(t *testing.T) {
	s, cur := fixture("live")
	c, _ := RenderThrough(&s, cur, 120, 40, testPalette(), SplitOptions{})
	ref, _ := RenderAs(&s, cur, 120, 40, testPalette(), Normal)

	got, want := rows(c), rows(ref)
	assert.Equal(t, want[0], got[0], "the title")
	assert.Contains(t, got[0], "flow(bookinfo/reviews)[3 clusters")
	assert.Equal(t, want[39], got[39])
	assert.Contains(t, got[38], "share of all 3 clusters", "the bottom line")
	assert.Contains(t, got[38], "▶ eu-west")
}

func TestThroughMarksTheSelectedLane(t *testing.T) {
	p := testPalette()
	s, _ := fixture("live")
	for lane, name := range laneNames {
		c, hits := RenderThrough(&s, Cursor{Lane: lane, Pod: 2}, 120, 40, p, SplitOptions{})

		var marked []int
		for y := 1; y < 38; y++ {
			if c.At(2, y).R == '▶' {
				marked = append(marked, y)
			}
		}
		require.Len(t, marked, 1, name)
		y := marked[0]
		assert.Equal(t, Hit{Lane: lane, Pod: -1}, hits[image.Pt(2, y)])

		// The label is on the same row, bold, in the color of the lane.
		label := strings.Fields(strings.Trim(rows(c)[y], "│"))[1]
		assert.Equal(t, name, label)
		for i := range len(name) {
			fg, _, attr := c.At(4+i, y).S.Decompose()
			assert.Equal(t, p.Lanes[name], fg, "the color of the lane, as the lanes have it")
			assert.NotZero(t, attr&tcell.AttrBold)
		}
		for other, on := range laneNames {
			if other == lane {
				continue
			}
			row := laneRowOf(t, c, on)
			_, _, attr := c.At(4, row).S.Decompose()
			assert.Zero(t, attr&tcell.AttrBold, on)
			assert.NotEqual(t, '▶', c.At(2, row).R)
		}
	}
}

// laneRowOf is the row a lane is labeled on.
func laneRowOf(t *testing.T, c *Canvas, name string) int {
	t.Helper()
	for y, row := range rows(c) {
		f := strings.Fields(strings.Trim(row, "│"))
		if len(f) > 0 && f[0] == name || len(f) > 1 && f[0] == "▶" && f[1] == name {
			return y
		}
	}
	require.FailNow(t, "no row for lane", name)

	return 0
}

func TestThroughLanesAreHitWithPodMinusOne(t *testing.T) {
	s, cur := fixture("down")
	_, hits := RenderThrough(&s, cur, 120, 40, testPalette(), SplitOptions{})

	seen := map[int]bool{}
	for _, h := range hits {
		assert.Equal(t, -1, h.Pod)
		seen[h.Lane] = true
	}
	assert.Equal(t, map[int]bool{0: true, 1: true, 2: true}, seen)
}

// A lane is hit where its label is, and the lanes do not overlap.
func TestThroughHitsFollowTheLabels(t *testing.T) {
	s, cur := fixture("live")
	c, hits := RenderThrough(&s, cur, 120, 40, testPalette(), SplitOptions{})

	for lane, name := range laneNames {
		y := laneRowOf(t, c, name)
		assert.Equal(t, Hit{Lane: lane, Pod: -1}, hits[image.Pt(4, y)], name)
		assert.Equal(t, Hit{Lane: lane, Pod: -1}, hits[image.Pt(60, y)], name)
	}
}

func TestThroughNamesWhyAClusterIsNotRead(t *testing.T) {
	for kind, want := range map[string][]string{
		"down":     {"down · unreachable: timeout", "eu-west", "ap-south"},
		"failed":   {"failed · prometheus: forbidden"},
		"partial":  {"stale · slow (>2s)", "no data · prometheus: matc"},
		"cpuproxy": {"other basis: cpu"},
	} {
		s, cur := fixture(kind)
		c, _ := RenderThrough(&s, cur, 200, 60, testPalette(), SplitOptions{})
		text := strings.Join(rows(c), "\n")
		for _, w := range want {
			assert.Contains(t, text, w, kind)
		}
	}
}

// A window that is filling is drawn from the right, one cell to a reading, and
// blank before them: not as a few readings that last the whole plot.
func TestThroughGrowsFromTheRight(t *testing.T) {
	s, cur := fixture("live")
	for i := range s.Lanes {
		s.Lanes[i].History = s.Lanes[i].History[len(s.Lanes[i].History)-6:]
	}
	s.HistoryCap = 60
	c, _ := RenderThrough(&s, cur, 120, 40, testPalette(), SplitOptions{})

	// The plot is about 90 cells, and six of sixty readings are 9 of them.
	for _, row := range rows(c)[2:12] {
		cells := []rune(row)
		for x, r := range cells[16:84] {
			assert.Equal(t, ' ', r, "%q at %d", row, 16+x)
		}
	}
	assert.Contains(t, strings.Join(rows(c)[2:12], ""), "█")
}

func TestThroughKeepsTheSelectedLaneWhenThereAreMoreThanRows(t *testing.T) {
	p := splitPalette()
	s := many()
	sp := splitOptionsFor(s, "apps-cluster-06")
	c := RenderSplit(s, 120, 12, p, sp)
	assert.Contains(t, strings.Join(rows(c), "\n"), "▶ apps-cluster-06")
}

func splitOptionsFor(_ *flow.Split, key string) SplitOptions { return SplitOptions{Selected: key} }
