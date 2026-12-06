// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"image"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/tcell/v2"
	"github.com/rivo/uniseg"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWidthCutsByCells(t *testing.T) {
	tests := []struct {
		in   string
		w    int
		want string
	}{
		{"東京リージョン", 7, "東京リ…"},
		{"東京リージョン", 9, "東京リー…"},
		{"東京", 4, "東京"},
		{"東京", 3, "東…"},
		{"東京", 1, "…"},
		{"us-east", 4, "us-…"},
		{"e\u0301a", 2, "e\u0301a"},
	}
	for _, tt := range tests {
		got := cut(tt.in, tt.w)
		assert.Equal(t, tt.want, got, "%q in %d", tt.in, tt.w)
		assert.LessOrEqual(t, width(got), tt.w)
	}
	assert.LessOrEqual(t, width(middle("ポッド-v1-6f8d9c7b54-x7k2p", 12)), 12)
}

// wholeRunes fails when a wide cluster is split, or a cell is left claimed by
// one that is not there.
func wholeRunes(t *testing.T, c *Canvas) {
	t.Helper()
	for y := range c.H {
		for x := range c.W {
			cell := c.At(x, y)
			r := cell.R
			if cell.wide() {
				require.Less(t, x+1, c.W, "wide rune at the edge, row %d", y)
				assert.Zero(t, c.At(x+1, y).R, "wide rune at %d,%d must cover the next cell", x, y)
			}
			if r == 0 && x > 0 {
				assert.True(t, c.At(x-1, y).wide(), "cell %d,%d is covered by nothing", x, y)
			}
		}
	}
}

// cjk is a fleet whose clusters have names that take two cells a character.
func cjk() flow.Snapshot {
	names := []string{"東京リージョン-本番", "us-east", "ソウル"}
	var mm []flow.Member
	samples := map[string]flow.Sample{}
	for i, n := range names {
		ref := flow.ClusterRef{Name: n, MeshID: n, Display: n}
		mm = append(mm, flow.Member{Ref: ref, Synced: true, Pods: []flow.PodInfo{{Name: "ポッド-" + n, Ready: true}, {Name: "web-x7k2p", Ready: true}}})
		samples[n] = flow.Sample{
			Cluster: ref, Basis: flow.BasisRequests, State: flow.LaneLive, Source: "prom", At: now,
			Inbound: map[string]float64{names[0]: 100, names[i]: 50}, Errors: map[string]float64{},
			PerPod: map[string]float64{"web-x7k2p": 10}, P50: flow.Some(12), P99: flow.Some(90),
		}
	}

	return flow.Assemble(svc, now, 5*time.Second, time.Minute, mm, samples, nil)
}

// A wide rune takes two cells: what is aligned to a column stays there, nothing
// is split and nothing leaves the frame.
func TestWideNamesKeepTheColumnsAligned(t *testing.T) {
	s := cjk()
	for _, sz := range []struct{ w, h int }{{80, 24}, {120, 40}} {
		for _, m := range []Mode{Compact, Normal, Wide} {
			c, hits := RenderAs(&s, Cursor{Lane: 1, Pod: -1}, sz.w, sz.h, testPalette(), m)
			wholeRunes(t, c)
			for y := 1; y < c.H-1; y++ {
				assert.Equal(t, '│', c.At(0, y).R, "left edge, %dx%d %s row %d", sz.w, sz.h, m, y)
				assert.Equal(t, '│', c.At(c.W-1, y).R, "right edge, %dx%d %s row %d", sz.w, sz.h, m, y)
			}
			if m == Compact {
				continue
			}
			// The RPS column ends where it does on every lane: by cells, not by runes.
			ends := map[int]bool{}
			for lane := range s.Lanes {
				row := laneRowAt(t, hits, lane)
				ends[lastDigitColumn(c, row)] = true
			}
			assert.Len(t, ends, 1, "numbers of %dx%d %s are ragged", sz.w, sz.h, m)
		}
	}
}

func laneRowAt(t *testing.T, hits map[image.Point]Hit, lane int) int {
	t.Helper()

	return laneRow(t, hits, lane)
}

// lastDigitColumn is the column of the right-most digit of the rate: the first
// run of digits and a dot on the row.
func lastDigitColumn(c *Canvas, y int) int {
	last := -1
	for x := range c.W {
		if r := c.At(x, y).R; r == '.' && x+1 < c.W && c.At(x+1, y).R >= '0' && c.At(x+1, y).R <= '9' {
			last = x + 1
			break
		}
	}

	return last
}

// A combining mark goes on the rune before it: it takes no cell, and is not
// lost.
func TestCombiningMarksStayWithTheirRune(t *testing.T) {
	p := newPen(8, 1, tcell.StyleDefault)

	p.text(0, 0, "é世́x", tcell.StyleDefault)

	assert.Equal(t, Cell{R: 'e', Comb: "́"}, p.c.At(0, 0))
	assert.Equal(t, Cell{R: '世', Comb: "́"}, p.c.At(1, 0))
	assert.Equal(t, rune(0), p.c.At(2, 0).R, "the second cell of the wide rune")
	assert.Equal(t, Cell{R: 'x'}, p.c.At(3, 0))

	p.put(0, 0, 'a', tcell.StyleDefault)
	assert.Equal(t, Cell{R: 'a'}, p.c.At(0, 0), "a rune painted over takes its marks with it")
}

// Text that runs past the clip keeps advancing: a mark after what was cut off
// has nothing to go on, and must not reach outside the canvas.
func TestCombiningMarkPastTheClipIsDropped(t *testing.T) {
	p := newPen(8, 1, tcell.StyleDefault)

	assert.NotPanics(t, func() { p.text(0, 0, "0123456789é", tcell.StyleDefault) })
	assert.Equal(t, Cell{R: '7'}, p.c.At(7, 0))
}

// A name is measured, cut and painted by the same unit, the grapheme cluster:
// what passes cut() fits the cells width() says, and nothing is painted past
// them.
func TestClustersAreMeasuredCutAndPaintedAlike(t *testing.T) {
	uu := map[string]string{
		"zwj emoji":          "a👩‍💻b",
		"flag":               "a🇫🇷b",
		"emoji and selector": "a❤️b",
		"decomposed accent":  "aéb",
		"cjk":                "a世b",
		"zwj emoji alone":    "👩‍💻",
		"several zwj emojis": "👩‍💻👨‍👩‍👧x",
	}
	for k, s := range uu {
		t.Run(k, func(t *testing.T) {
			var whole []string
			for g := uniseg.NewGraphemes(s); g.Next(); {
				whole = append(whole, g.Str())
			}

			p := newPen(width(s)+3, 1, tcell.StyleDefault)
			end := p.text(0, 0, s, tcell.StyleDefault)
			assert.Equal(t, width(s), end, "painted width is width()")
			for x := end; x < p.c.W; x++ {
				assert.Equal(t, Cell{R: ' '}, p.c.At(x, 0), "the column %d past the text is untouched", x)
			}

			for w := 1; w <= width(s); w++ {
				got := cut(s, w)
				assert.LessOrEqual(t, width(got), w, "cut to %d: %q", w, got)

				kept := strings.TrimSuffix(got, "…")
				if width(s) <= w {
					kept = got
				}
				var rebuilt string
				ok := kept == ""
				for _, g := range whole {
					if rebuilt == kept {
						ok = true
						break
					}
					rebuilt += g
				}
				ok = ok || rebuilt == kept
				assert.True(t, ok, "cut to %d split a cluster: %q", w, got)

				q := newPen(w+3, 1, tcell.StyleDefault)
				assert.LessOrEqual(t, q.text(0, 0, got, tcell.StyleDefault), w)
				for x := w; x < q.c.W; x++ {
					assert.Equal(t, Cell{R: ' '}, q.c.At(x, 0), "cut to %d spilled into column %d", w, x)
				}
			}
		})
	}
}
