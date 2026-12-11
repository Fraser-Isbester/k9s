// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"image"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var sizes = []struct{ w, h int }{{80, 24}, {120, 40}, {200, 60}}

// testPalette is a palette of distinct colors, so the style digests of the
// goldens tell what is painted in which role.
func testPalette() Palette {
	return Palette{
		Bg:        tcell.ColorBlack,
		Fg:        tcell.ColorWhite,
		Dim:       tcell.NewRGBColor(128, 128, 128),
		Header:    tcell.ColorAqua,
		Title:     tcell.ColorFuchsia,
		OK:        tcell.ColorPaleGreen,
		Warn:      tcell.ColorOrange,
		Err:       tcell.ColorOrangeRed,
		Pending:   tcell.ColorOrange,
		Highlight: tcell.ColorYellow,
		Heat: [4]tcell.Color{
			tcell.ColorPaleGreen, tcell.ColorYellowGreen, tcell.ColorGold, tcell.ColorOrangeRed,
		},
		Lanes: map[string]tcell.Color{
			"us-east": tcell.ColorDodgerBlue, "eu-west": tcell.ColorMediumPurple, "ap-south": tcell.ColorGold,
		},
	}
}

// rows is the canvas as it reads, one string per row.
func rows(c *Canvas) []string {
	out := make([]string, c.H)
	for y := range c.H {
		var sb strings.Builder
		for x := range c.W {
			if r := c.At(x, y).R; r != 0 {
				sb.WriteRune(r)
			}
		}
		out[y] = sb.String()
	}

	return out
}

// dump is the canvas as it reads, with a digest of how each row is painted.
func dump(c *Canvas) string {
	var sb strings.Builder
	for y, row := range rows(c) {
		style := sha256.New()
		for x := range c.W {
			fg, bg, attr := c.At(x, y).S.Decompose()
			fmt.Fprintf(style, "%d,%d,%d;", fg, bg, attr)
		}
		sb.WriteString(row + " |" + hex.EncodeToString(style.Sum(nil))[:8] + "\n")
	}

	return sb.String()
}

func TestRenderGoldens(t *testing.T) {
	p := testPalette()
	for _, sz := range sizes {
		for _, kind := range fixtureNames {
			t.Run(fmt.Sprintf("%dx%d_%s", sz.w, sz.h, kind), func(t *testing.T) {
				s, cur := fixture(kind)
				c, _ := Render(&s, cur, sz.w, sz.h, p)
				got := dump(c)

				path := filepath.Join("testdata", fmt.Sprintf("flow_%dx%d_%s.golden", sz.w, sz.h, kind))
				if os.Getenv("UPDATE_GOLDEN") != "" {
					require.NoError(t, os.WriteFile(path, []byte(got), 0o600))
				}
				want, err := os.ReadFile(path)
				require.NoError(t, err)
				assert.Equal(t, string(want), got)
			})
		}
	}
}

func TestRenderIsDeterministic(t *testing.T) {
	s, cur := fixture("partial")
	p := testPalette()
	a, ah := Render(&s, cur, 120, 40, p)
	b, bh := Render(&s, cur, 120, 40, p)
	assert.Equal(t, a, b)
	assert.Equal(t, ah, bh)
}

// laneRow finds the first row of a lane through the hit map.
func laneRow(t *testing.T, hits map[image.Point]Hit, lane int) int {
	t.Helper()
	y := -1
	for pt, h := range hits {
		if h.Lane == lane && (y < 0 || pt.Y < y) {
			y = pt.Y
		}
	}
	require.GreaterOrEqual(t, y, 0, "lane %d is not on screen", lane)

	return y
}

var bareZero = regexp.MustCompile(`(^|[^\w.])0(\.0+)?(%|ms|s)?($|[^\w.])`)

func TestLanesWithoutDataNeverShowZero(t *testing.T) {
	p := testPalette()
	for _, sz := range sizes {
		for _, kind := range []string{"partial", "down"} {
			t.Run(fmt.Sprintf("%dx%d_%s", sz.w, sz.h, kind), func(t *testing.T) {
				s, cur := fixture(kind)
				c, hits := Render(&s, cur, sz.w, sz.h, p)
				lines := rows(c)
				checked := 0
				for i, l := range s.Lanes {
					if l.State.HasData() {
						continue
					}
					checked++
					line := strings.Trim(lines[laneRow(t, hits, i)], "│ ")
					assert.Contains(t, line, l.Cluster.Name)
					assert.Contains(t, line, l.State.String())
					assert.False(t, bareZero.MatchString(line), "%q shows a zero for a lane without data", line)
				}
				assert.NotZero(t, checked)
			})
		}
	}
}

func TestEveryLaneNameIsVisibleWhenCompact(t *testing.T) {
	p := testPalette()
	for _, kind := range fixtureNames {
		s, cur := fixture(kind)
		c, _ := Render(&s, cur, 80, 24, p)
		text := strings.Join(rows(c), "\n")
		for _, n := range laneNames {
			assert.Contains(t, text, n, kind)
		}
		assert.Equal(t, Compact, LayoutFor(&s, 80, 24))
	}
}

func TestRenderStaysInsideTheCanvas(t *testing.T) {
	p := testPalette()
	//nolint:gosec // a fixed seed keeps the sizes deterministic
	rng := rand.New(rand.NewPCG(7, 11))
	dims := []struct{ w, h int }{{20, 5}, {0, 0}, {1, 1}, {3, 3}, {10, 4}, {79, 23}, {100, 12}, {99, 40}, {180, 50}, {300, 8}}
	for range 40 {
		dims = append(dims, struct{ w, h int }{20 + rng.IntN(220), 5 + rng.IntN(70)})
	}
	for _, kind := range fixtureNames {
		s, _ := fixture(kind)
		for _, d := range dims {
			for _, cur := range []Cursor{{0, -1}, {1, 3}, {2, 99}, {-4, -9}, {50, 2}} {
				c, hits := Render(&s, cur, d.w, d.h, p)
				require.Len(t, c.Cells, max(d.w, 0)*max(d.h, 0), "%s %dx%d", kind, d.w, d.h)
				assert.Equal(t, d.w, c.W)
				for pt := range hits {
					require.True(t, pt.In(image.Rect(0, 0, d.w, d.h)), "%s %dx%d hit %v", kind, d.w, d.h, pt)
				}
			}
		}
	}

	empty := flow.Snapshot{Service: svc}
	for _, sz := range sizes {
		c, _ := Render(&empty, Cursor{Pod: -1}, sz.w, sz.h, p)
		assert.Len(t, c.Cells, sz.w*sz.h)
	}
}

func TestHitMapPointsAtLanesAndPods(t *testing.T) {
	s, _ := fixture("live")
	c, hits := Render(&s, Cursor{Lane: 1, Pod: 2}, 120, 40, testPalette())

	for lane, name := range laneNames {
		y := laneRow(t, hits, lane)
		line := strings.Join(strings.Fields(rows(c)[y]), " ")
		assert.Contains(t, line, name)
		assert.Equal(t, Hit{Lane: lane, Pod: -1}, hits[image.Pt(4, y)], "the name selects the lane")
	}

	for lane := range s.Lanes {
		for pod := range s.Lanes[lane].Pods {
			var at []image.Point
			for pt, h := range hits {
				if h == (Hit{Lane: lane, Pod: pod}) {
					at = append(at, pt)
				}
			}
			require.Len(t, at, 1, "lane %d pod %d", lane, pod)
			assert.Contains(t, string(heatGlyphs[:])+"!"+string(gap), string(c.At(at[0].X, at[0].Y).R))
			// A pod cell sits below its own lane's row.
			assert.Greater(t, at[0].Y, laneRow(t, hits, lane))
			assert.Less(t, at[0].Y, laneRow(t, hits, lane)+3)
		}
	}

	// The cursor pod is the only reversed cell.
	reversed := 0
	for y := range c.H {
		for x := range c.W {
			if _, _, attr := c.At(x, y).S.Decompose(); attr&tcell.AttrReverse != 0 {
				reversed++
				assert.Equal(t, Hit{Lane: 1, Pod: 2}, hits[image.Pt(x, y)])
			}
		}
	}
	assert.Equal(t, 1, reversed)
}

func TestLayoutFor(t *testing.T) {
	three, _ := fixture("live")
	many := flow.Snapshot{Lanes: make([]flow.Lane, 20)}
	tests := []struct {
		s    *flow.Snapshot
		w, h int
		want Mode
	}{
		{&three, 80, 24, Compact},
		{&three, 99, 40, Compact},
		{&three, 100, 11, Compact},
		{&three, 100, 12, Normal},
		{&three, 120, 40, Normal},
		{&three, 179, 60, Normal},
		{&three, 200, 49, Normal},
		{&three, 180, 50, Wide},
		{&three, 200, 60, Wide},
		{&many, 120, 40, Compact},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, LayoutFor(tt.s, tt.w, tt.h), "%dx%d", tt.w, tt.h)
	}
}

func TestSparkCanBeInjected(t *testing.T) {
	s, cur := fixture("live")
	p := testPalette()
	calls := 0
	p.Spark = func(vals []float64, present []bool, _ float64) []rune {
		calls++
		out := make([]rune, len(vals))
		for i := range out {
			out[i] = '#'
		}
		assert.Len(t, present, len(vals))

		return out
	}
	c, _ := Render(&s, cur, 120, 40, p)
	assert.Equal(t, len(laneNames), calls)
	assert.Contains(t, strings.Join(rows(c), "\n"), "###")
}

func TestDefaultSpark(t *testing.T) {
	got := defaultSpark([]float64{0, 5, 10, 0, 3}, []bool{true, true, true, false, true}, 10)
	assert.Equal(t, "▁▅█·▃", string(got))
	assert.Equal(t, "▁▁", string(defaultSpark([]float64{0, 0}, []bool{true, true}, 0)), "an all-zero series does not divide by zero")
	assert.Equal(t, "··", string(defaultSpark([]float64{9, 9}, nil, 9)))
}

func TestFormats(t *testing.T) {
	assert.Equal(t, "412.3", rate(412.3))
	assert.Equal(t, "<0.1", rate(0.001))
	assert.Equal(t, "0.0", rate(0))
	assert.Equal(t, "1234", rate(1234))
	assert.Equal(t, "12.3k", rate(12345))
	assert.Equal(t, "cpu 320m", cores(320))
	assert.Equal(t, "cpu 1.8c", cores(1840))
	assert.Equal(t, "cpu 12c", cores(12000))
	assert.Equal(t, "58%", percent(0.58))
	assert.Equal(t, "<1%", percent(0.001))
	assert.Equal(t, "0.4%", errPercent(0.004))
	assert.Equal(t, "12%", errPercent(0.12))
	assert.Equal(t, "<0.1%", errPercent(0.00001))
	assert.Equal(t, "12ms", millis(12))
	assert.Equal(t, "1.40s", millis(1400))
	assert.Equal(t, "<1ms", millis(0.2))
	// What rounds up to the next unit or digit is written in it.
	for ms, want := range map[float64]string{
		999.4: "999ms", 999.9: "1.00s", 9994: "9.99s", 9999: "10.0s",
		99949: "99.9s", 99999: "100s", 9999400: "9999s", 1e9: ">9999",
	} {
		assert.Equal(t, want, millis(ms), "%v", ms)
		assert.LessOrEqual(t, len(millis(ms)), 5, "%v", ms)
	}
	assert.Equal(t, "1m", span(time.Minute))
	assert.Equal(t, "5s", span(5*time.Second))
	assert.Equal(t, "–", age(now, time.Time{}))
	assert.Equal(t, "3s", age(now, now.Add(-3*time.Second)))
	assert.Equal(t, "0s", age(now, now.Add(time.Second)), "an age never goes negative")
	assert.Equal(t, "us-~t-1", middle("us-east-1", 7))
}

func TestShortNames(t *testing.T) {
	uu := map[string]struct {
		in   []string
		want map[string]string
	}{
		"distinct": {
			in:   []string{"us-east", "eu-west", "unknown"},
			want: map[string]string{"us-east": "us", "eu-west": "eu", "unknown": "?"},
		},
		"shared start": {
			in:   []string{"us-east", "us-west", "eu-west"},
			want: map[string]string{"us-east": "us-e", "us-west": "us-w", "eu-west": "eu", "unknown": "?"},
		},
		"long common prefix": {
			in:   []string{"alpha", "altair"},
			want: map[string]string{"alpha": "alp", "altair": "alt", "unknown": "?"},
		},
		"one name begins another": {
			in:   []string{"prod", "prod2"},
			want: map[string]string{"prod": "prod", "prod2": "prod2", "unknown": "?"},
		},
		"short names": {
			in:   []string{"a", "b"},
			want: map[string]string{"a": "a", "b": "b", "unknown": "?"},
		},
		"a mark of doubt is kept": {
			in:   []string{"alpha?", "bravo"},
			want: map[string]string{"alpha?": "al?", "bravo": "br", "unknown": "?"},
		},
		"repeated": {
			in:   []string{"us-east", "us-east", "eu-west"},
			want: map[string]string{"us-east": "us", "eu-west": "eu", "unknown": "?"},
		},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			var in []label
			for _, n := range u.in {
				switch {
				case n == "unknown":
					in = append(in, label{flow.SourceUnknown, n})
				case strings.HasSuffix(n, "?"):
					in = append(in, label{flow.SourceAmbiguous, n})
				default:
					in = append(in, label{flow.SourceMember, n})
				}
			}
			got := map[string]string{}
			for l, v := range shortNames(in) {
				got[l.text] = v
			}
			if _, ok := u.want["unknown"]; ok {
				got["unknown"] = unknownAbbr
			}
			assert.Equal(t, u.want, got)
		})
	}
}

// A heat the snapshot should never hold still paints: there is a glyph for it.
func TestRenderSurvivesAHeatOutOfRange(t *testing.T) {
	s, cur := fixture(fixtureNames[0])
	for i := range s.Lanes {
		for j := range s.Lanes[i].Pods {
			s.Lanes[i].Pods[j].Heat = flow.Some([]float64{-1, math.NaN(), 7}[j%3])
		}
	}

	assert.NotPanics(t, func() { Render(&s, cur, 120, 40, testPalette()) })
}

func TestSelectedLaneTellsItsReasonInFull(t *testing.T) {
	const why = "no Prometheus reachable for this cluster (tried: discovery: list services forbidden; " +
		"forbidden: monitoring/prometheus-operated, monitoring/prometheus-k8s +3; 6 not found)"
	p := testPalette()
	for _, sz := range sizes {
		if sz.h < 30 {
			continue // compact: the lanes are one row each, and say less
		}
		t.Run(fmt.Sprintf("%dx%d", sz.w, sz.h), func(t *testing.T) {
			s, _ := fixture("down")
			s.Lanes[1].State, s.Lanes[1].Reason = flow.LaneFailed, why
			text := func(lane int) string {
				c, _ := Render(&s, Cursor{Lane: lane, Pod: -1}, sz.w, sz.h, p)
				return strings.Join(strings.Fields(strings.NewReplacer("│", " ").Replace(strings.Join(rows(c), " "))), " ")
			}
			// Its rows are shared with the trend: the words are all there, in order.
			sel := text(1)
			at := 0
			for _, word := range strings.Fields("failed · " + why) {
				k := strings.Index(sel[at:], word)
				require.GreaterOrEqual(t, k, 0, "selected, the reason is read whole: %q is missing", word)
				at += k + len(word)
			}
			assert.NotContains(t, text(0), "6 not found", "elsewhere it keeps to its row")
			assert.Contains(t, text(0), "failed · no Prometheus")
		})
	}
}

func TestSelectedLaneIsShownWhateverItsReasonTakes(t *testing.T) {
	s, _ := fixture("down")
	s.Lanes = s.Lanes[1:2]
	s.Lanes[0].State = flow.LaneFailed
	s.Lanes[0].Reason = "no Prometheus reachable for this cluster (tried: discovery: list services forbidden; " +
		"forbidden: monitoring/prometheus-operated, monitoring/prometheus-k8s +3; 6 not found)"
	for h := 4; h <= 12; h++ {
		for _, w := range []int{60, 70, 80, 90, 100, 110, 120} {
			c, _ := Render(&s, Cursor{Pod: -1}, w, h, testPalette())
			if LayoutFor(&s, w, h) == Compact || h < 5 {
				continue // one row a lane, or no room for one
			}
			assert.Contains(t, strings.Join(rows(c), "\n"), "failed · no Prometheus", "%dx%d", w, h)
		}
	}
}

func TestWrap(t *testing.T) {
	assert.Equal(t, []string{"one two", "three"}, wrap("one two three", 8, 4))
	assert.Equal(t, []string{"one two", "three f…"}, wrap("one two three four five", 8, 2))
	assert.Equal(t, []string{"short"}, wrap("short", 8, 4))
	assert.Equal(t, []string{"abcdefg…", "x"}, wrap("abcdefghijkl x", 8, 4))
}
