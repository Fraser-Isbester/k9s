// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"fmt"
	"image"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	splitCols = 150
	splitStep = 6 * time.Second
)

// reading is what a band reads at column i of splitCols, if it is read.
type reading func(i int) (float64, bool)

func band(key string, f reading) flow.Band {
	b := flow.Band{Key: key, Label: key, Values: make([]flow.Measure, splitCols)}
	for i := range b.Values {
		if v, ok := f(i); ok {
			b.Values[i] = flow.Some(v)
		}
	}

	return b
}

func splitOf(bands ...flow.Band) *flow.Split {
	return &flow.Split{Basis: flow.BasisRequests, End: now, Step: splitStep, Bands: bands}
}

func smooth(i, from, to int) float64 {
	t := min(max(float64(i-from)/float64(to-from), 0), 1)

	return t * t * (3 - 2*t)
}

// wobble is a repeatable ripple of a few percent, a different one for each phase.
func wobble(i int, phase float64) float64 {
	return 1 + 0.04*math.Sin(float64(i)*0.9+phase) + 0.02*math.Sin(float64(i)*0.23+2*phase)
}

func always(f func(i int) float64) reading {
	return func(i int) (float64, bool) { return f(i), true }
}

func except(f reading, gone func(i int) bool) reading {
	return func(i int) (float64, bool) {
		if gone(i) {
			return 0, false
		}

		return f(i)
	}
}

type splitCase struct {
	name string
	opt  SplitOptions
	s    *flow.Split
}

func steady(base, phase float64) reading {
	return always(func(i int) float64 { return base * wobble(i, phase) })
}

func inGap(i int) bool { return i >= 60 && i < 95 }

// splitCases are the situations the goldens capture.
func splitCases() []splitCase {
	// failover: east hands its load over, and the others take it.
	failover := func(opt SplitOptions) splitCase {
		return splitCase{"failover", opt, splitOf(
			band("apps-east-1", always(func(i int) float64 { return 700 * wobble(i, 1) * (1 - smooth(i, 55, 95)) })),
			band("apps-west-2", always(func(i int) float64 { return 500 * wobble(i, 2) * (1 + 0.6*smooth(i, 55, 95)) })),
			band("apps-south-1", always(func(i int) float64 { return 300 * wobble(i, 3) * (1 + 0.9*smooth(i, 55, 95)) })),
		)}
	}
	// A fourth cluster that is brought up: the caller says it was not there
	// by missing readings, or by zeros.
	spin := func(name string, before bool) splitCase {
		fourth := band("apps-north-1", func(i int) (float64, bool) {
			if i < 80 {
				return 0, before
			}

			return 400 * smooth(i, 80, 115) * wobble(i, 4), true
		})
		old := func(base, phase float64) reading {
			return always(func(i int) float64 { return base * wobble(i, phase) * (1 - 0.3*smooth(i, 80, 115)) })
		}

		return splitCase{name, SplitOptions{}, splitOf(
			band("apps-east-1", old(700, 1)), band("apps-west-2", old(500, 2)), band("apps-south-1", old(300, 3)), fourth)}
	}
	outage := band("apps-west-2", except(steady(500, 2), func(i int) bool { return i >= 85 }))
	outage.Unread = "prometheus: forbidden"
	drop := func(base, phase float64) reading {
		return always(func(i int) float64 { return base * wobble(i, phase) * (1 - 0.7*smooth(i, 70, 100)) })
	}

	return []splitCase{
		{"steady", SplitOptions{}, splitOf(
			band("apps-east-1", steady(700, 1)), band("apps-west-2", steady(500, 2)), band("apps-south-1", steady(300, 3)))},
		failover(SplitOptions{}),
		spin("spinup_missing", false),
		spin("spinup_zero", true),
		{"outage", SplitOptions{}, splitOf(
			band("apps-east-1", steady(700, 1)), outage, band("apps-south-1", steady(300, 3)))},
		{"gap", SplitOptions{}, splitOf(
			band("apps-east-1", except(steady(700, 1), inGap)),
			band("apps-west-2", except(steady(500, 2), inGap)),
			band("apps-south-1", except(steady(300, 3), inGap)))},
		{"drop", SplitOptions{}, splitOf(
			band("apps-east-1", drop(700, 1)), band("apps-west-2", drop(500, 2)), band("apps-south-1", drop(300, 3)))},
		{"many", SplitOptions{}, many()},
		func() splitCase { c := failover(SplitOptions{PerLane: true}); c.name = "failover_perlane"; return c }(),
	}
}

// many is twelve clusters: more than a small screen has rows for.
func many() *flow.Split {
	var bands []flow.Band
	for i := range 12 {
		base := float64(900 - i*70)
		f := steady(base, float64(i))
		switch i {
		case 3:
			f = always(func(j int) float64 { return base * wobble(j, 3) * (1 - smooth(j, 60, 110)) })
		case 8:
			f = always(func(j int) float64 { return 90 * smooth(j, 100, 130) * wobble(j, 8) })
		case 10:
			f = except(f, func(j int) bool { return j > 70 })
		}
		b := band(fmt.Sprintf("apps-cluster-%02d", i+1), f)
		if i == 10 {
			b.Unread = "no route to host"
		}
		bands = append(bands, b)
	}

	return splitOf(bands...)
}

func splitPalette() Palette {
	p := testPalette()
	p.Lanes = map[string]tcell.Color{
		"apps-east-1": tcell.NewHexColor(0x4e9bf0), "apps-west-2": tcell.NewHexColor(0xb07aa1), "apps-south-1": tcell.NewHexColor(0xe8b83c),
	}

	return p
}

var splitSizes = []struct{ w, h int }{{80, 12}, {120, 16}, {200, 24}}

func TestSplitGoldens(t *testing.T) {
	p := splitPalette()
	for _, sz := range splitSizes {
		for _, tc := range splitCases() {
			t.Run(fmt.Sprintf("%dx%d_%s", sz.w, sz.h, tc.name), func(t *testing.T) {
				got := dump(RenderSplit(tc.s, sz.w, sz.h, p, tc.opt))

				path := filepath.Join("testdata", fmt.Sprintf("split_%dx%d_%s.golden", sz.w, sz.h, tc.name))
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

// ansi is the canvas as a terminal shows it. SPLIT=name prints that case:
//
//	SPLIT=failover go test -run TestSplitPrint -v ./internal/flow/draw
func ansi(c *Canvas) string {
	var sb strings.Builder
	for y := range c.H {
		for x := range c.W {
			cell := c.At(x, y)
			if cell.R == 0 {
				continue
			}
			fg, bg, _ := cell.S.Decompose()
			fr, fgc, fb := fg.RGB()
			br, bgc, bb := bg.RGB()
			fmt.Fprintf(&sb, "\x1b[38;2;%d;%d;%d;48;2;%d;%d;%dm%c%s", fr, fgc, fb, br, bgc, bb, cell.R, cell.Comb)
		}
		sb.WriteString("\x1b[0m\n")
	}

	return sb.String()
}

func TestSplitPrint(t *testing.T) {
	name := os.Getenv("SPLIT")
	if name == "" {
		t.Skip("SPLIT names a case to print")
	}
	for _, tc := range splitCases() {
		if tc.name == name {
			c := RenderSplit(tc.s, 120, 16, splitPalette(), tc.opt)
			t.Log("\n" + strings.Join(rows(c), "\n"))
			if os.Getenv("ANSI") != "" {
				fmt.Print(ansi(c))
			}
		}
	}
}

func TestSplitIsDeterministic(t *testing.T) {
	for _, tc := range splitCases() {
		a := RenderSplit(tc.s, 120, 16, splitPalette(), tc.opt)
		b := RenderSplit(tc.s, 120, 16, splitPalette(), tc.opt)
		assert.Equal(t, a, b, tc.name)
	}
}

func caseNamed(t *testing.T, name string) splitCase {
	t.Helper()
	for _, c := range splitCases() {
		if c.name == name {
			return c
		}
	}
	require.FailNow(t, "no such case", name)

	return splitCase{}
}

// randomSplit is a split of n bands where each reading is missing, zero or a
// number as the dice say.
func randomSplit(rng *rand.Rand, n, cols int, missing float64) *flow.Split {
	s := &flow.Split{Basis: flow.BasisRequests, End: now, Step: time.Duration(1+rng.IntN(60)) * time.Second}
	for i := range n {
		b := flow.Band{Key: fmt.Sprintf("cluster-%d", i), Label: fmt.Sprintf("cluster-%d-%s", i, strings.Repeat("x", rng.IntN(20)))}
		if rng.Float64() < 0.2 {
			b.Unread = "no route to the metrics"
		}
		for range cols {
			switch r := rng.Float64(); {
			case r < missing:
				b.Values = append(b.Values, flow.Measure{})
			case r < missing+0.1:
				b.Values = append(b.Values, flow.Some(0))
			default:
				b.Values = append(b.Values, flow.Some(rng.Float64()*1000))
			}
		}
		s.Bands = append(s.Bands, b)
	}

	return s
}

func TestSplitStaysInItsRectangle(t *testing.T) {
	//nolint:gosec // a fixed seed keeps the splits deterministic
	rng := rand.New(rand.NewPCG(5, 6))
	p := splitPalette()
	for trial := range 150 {
		w, h := 10+rng.IntN(120), 3+rng.IntN(30)
		in := image.Rect(rng.IntN(w), rng.IntN(h), rng.IntN(w+1), rng.IntN(h+1))
		s := randomSplit(rng, rng.IntN(13), rng.IntN(100), 0.2)
		o := SplitOptions{PerLane: rng.IntN(2) == 0}

		blank := newPen(w, h, tcell.StyleDefault.Background(p.Bg))
		pn := newPen(w, h, tcell.StyleDefault.Background(p.Bg))
		pn.split(in, s, o, &p)
		for y := range h {
			for x := range w {
				if !(image.Point{X: x, Y: y}).In(in) {
					require.Equal(t, blank.c.At(x, y), pn.c.At(x, y), "trial %d: %v in %dx%d wrote at %d,%d", trial, in, w, h, x, y)
				}
			}
		}
		require.Equal(t, image.Rect(0, 0, w, h), pn.clip, "the clip is given back")
	}
}

func TestSplitSurvivesAnySize(t *testing.T) {
	p := splitPalette()
	//nolint:gosec // a fixed seed keeps the splits deterministic
	rng := rand.New(rand.NewPCG(7, 8))
	for _, n := range []int{0, 1, 2, 12} {
		for w := range 40 {
			for h := range 12 {
				s := randomSplit(rng, n, 30, 0.2)
				for _, o := range []SplitOptions{{}, {PerLane: true}} {
					assert.NotPanics(t, func() { RenderSplit(s, w, h, p, o) }, "%d bands in %dx%d", n, w, h)
				}
			}
		}
	}
	assert.NotPanics(t, func() { RenderSplit(nil, 80, 12, p, SplitOptions{}) })
	assert.NotPanics(t, func() { RenderSplit(&flow.Split{}, 80, 12, p, SplitOptions{}) })
	assert.NotPanics(t, func() { RenderSplit(randomSplit(rng, 12, 0, 0), 30, 5, p, SplitOptions{}) })
}

func TestSplitTooSmallPaintsNothing(t *testing.T) {
	p := splitPalette()
	//nolint:gosec // a fixed seed keeps the splits deterministic
	rng := rand.New(rand.NewPCG(9, 9))
	s := randomSplit(rng, 3, 30, 0)
	for _, sz := range []struct{ w, h int }{{0, 0}, {80, 3}, {80, 0}, {10, 12}, {5, 5}} {
		for _, r := range rows(RenderSplit(s, sz.w, sz.h, p, SplitOptions{})) {
			assert.Empty(t, strings.TrimSpace(r), "%dx%d", sz.w, sz.h)
		}
	}
}

// laneRows finds the rows of the lane that is called name: its first row, and
// how many it has.
func laneOf(t *testing.T, s *flow.Split, o SplitOptions, w, h int, name string) (c *Canvas, sv *splitView, l lane) {
	t.Helper()
	p := splitPalette()
	pn := newPen(w, h, tcell.StyleDefault.Background(p.Bg))
	sv, ok := pn.newSplitView(pn.clip, s, o, &p)
	require.True(t, ok)
	pn.split(pn.clip, s, o, &p)
	for _, l := range sv.lanes {
		if (l.band < 0 && name == "total") || (l.band >= 0 && s.Bands[l.band].Key == name) {
			return pn.c, sv, l
		}
	}
	require.FailNow(t, "no lane", name)

	return nil, nil, lane{}
}

// column is what a lane shows in column j of its plot, top to bottom.
func column(c *Canvas, sv *splitView, l lane, j int) string {
	var sb strings.Builder
	for r := range sv.k {
		sb.WriteRune(c.At(sv.g.plot.Min.X+j, l.y+r).R)
	}

	return sb.String()
}

func TestSplitMissingZeroAndTinyLookDifferent(t *testing.T) {
	for _, k := range []int{12, 16, 24} { // lanes of 1, 2 and more rows
		mk := func(mid float64, missing bool) *flow.Split {
			steadyBand := func(key string, v float64) flow.Band {
				b := flow.Band{Key: key, Label: key}
				for range 30 {
					b.Values = append(b.Values, flow.Some(v))
				}

				return b
			}
			a, b := steadyBand("a", 1000), steadyBand("b", 500)
			if missing {
				b.Values[15] = flow.Measure{}
			} else {
				b.Values[15] = flow.Some(mid)
			}

			return &flow.Split{Basis: flow.BasisRequests, End: now, Step: time.Second, Bands: []flow.Band{a, b}}
		}
		seen := map[string]string{}
		for name, s := range map[string]*flow.Split{"missing": mk(0, true), "zero": mk(0, false), "tiny": mk(1e-6, false), "full": mk(500, false)} {
			c, sv, l := laneOf(t, s, SplitOptions{}, 200, k, "b")
			// 30 readings in the plot's columns: the middle of the reading.
			j := 31 * sv.g.plot.Dx() / 60
			seen[name] = column(c, sv, l, j)
		}
		vals := map[string]bool{}
		for name, col := range seen {
			assert.False(t, vals[col], "height %d: %s looks like another reading: %q", k, name, col)
			vals[col] = true
		}
		assert.Contains(t, seen["missing"], "·")
		assert.Contains(t, seen["tiny"], "▁", "tiny but not zero is at least the lowest block")
		assert.Contains(t, seen["zero"], "_")
	}
}

func TestSplitLanesShareOneScale(t *testing.T) {
	s := splitOf(
		band("big", always(func(int) float64 { return 800 })),
		band("small", always(func(int) float64 { return 400 })),
	)
	for _, per := range []bool{false, true} {
		c, sv, big := laneOf(t, s, SplitOptions{PerLane: per}, 100, 14, "big")
		_, _, small := laneOf(t, s, SplitOptions{PerLane: per}, 100, 14, "small")
		assert.Equal(t, strings.Repeat("█", sv.k), column(c, sv, big, 5))
		want := strings.Repeat("█", sv.k/2) // half the height
		if per {
			want = strings.Repeat("█", sv.k) // its own max
		}
		got := column(c, sv, small, 5)
		assert.True(t, strings.HasSuffix(got, want) && !strings.Contains(got[len(got)-len(want):], " "), "per lane %v: %q", per, got)
	}
}

func TestSplitTotalHasNoSumWhereABandIsMissing(t *testing.T) {
	c, sv, l := laneOf(t, caseNamed(t, "outage").s, SplitOptions{}, 120, 16, "total")
	var dots, solid int
	for j := range sv.g.plot.Dx() {
		col := column(c, sv, l, j)
		switch {
		case strings.Contains(col, "·"):
			dots++
			assert.Equal(t, strings.Repeat(" ", sv.k-1)+"·", col)
		case strings.Contains(col, "█"), strings.Contains(col, "▇"):
			solid++
		}
	}
	assert.Positive(t, dots, "after the outage there is no total")
	assert.Positive(t, solid, "before it there is one")
}

func TestSplitWordsOfTheStatus(t *testing.T) {
	text := func(name string) string {
		tc := caseNamed(t, name)
		return strings.Join(rows(RenderSplit(tc.s, 120, 16, splitPalette(), tc.opt)), "\n")
	}
	assert.Contains(t, text("failover"), "drained")
	assert.Contains(t, text("spinup_missing"), "new")
	assert.Contains(t, text("spinup_zero"), "new")
	out := text("outage")
	assert.Contains(t, out, "prometheus: forbidden")
	assert.Contains(t, out, "SHARE of 2/3", "the shares say they are not over every band")
	assert.NotContains(t, text("steady"), "SHARE of")
}

func TestSplitUnreadBandShowsNoNumbers(t *testing.T) {
	c, sv, l := laneOf(t, caseNamed(t, "outage").s, SplitOptions{}, 120, 16, "apps-west-2")
	row := rows(c)[l.y+sv.k-1]
	assert.Contains(t, row, "prometheus: forbidden")
	assert.NotContains(t, row, "%")
	fg, _, _ := c.At(sv.g.value.Min.X, l.y+sv.k-1).S.Decompose()
	assert.Equal(t, splitPalette().Err, fg)
}

func TestSplitOverflowKeepsTheInterestingOnes(t *testing.T) {
	tc := caseNamed(t, "many")
	for _, h := range []int{8, 10, 12} {
		c := RenderSplit(tc.s, 120, h, splitPalette(), tc.opt)
		out := strings.Join(rows(c), "\n")
		assert.Contains(t, out, "more", "height %d", h)
		assert.Contains(t, out, "total")
		assert.Contains(t, out, "apps-cluster-04", "height %d: draining", h)
		assert.Contains(t, out, "apps-cluster-11", "height %d: unread", h)
	}
}

func TestBandColorsAreDistinct(t *testing.T) {
	p := Palette{Lanes: map[string]tcell.Color{"a": bandPalette[0]}}
	bands := make([]flow.Band, len(bandPalette))
	bands[0].Key = "a"
	for i := 1; i < len(bands); i++ {
		bands[i].Key = fmt.Sprintf("k%d", i)
	}
	got := p.bandColors(bands)
	seen := map[tcell.Color]bool{}
	for _, c := range got {
		assert.False(t, seen[c], "two bands share a color")
		seen[c] = true
	}
	assert.Equal(t, got, p.bandColors(bands))
}

func TestAgo(t *testing.T) {
	assert.Equal(t, "-30s", ago(30*time.Second))
	assert.Equal(t, "-15m", ago(15*time.Minute))
	assert.Equal(t, "-90m", ago(90*time.Minute))
	assert.Equal(t, "-2h", ago(2*time.Hour))
	assert.Equal(t, "-1d", ago(24*time.Hour))
}

func TestSplitTotalIsOfWholeReadingsOnly(t *testing.T) {
	// No reading has both bands: squeezed into fewer columns, their means
	// must not add up to a total that was never read.
	a := flow.Band{Key: "a", Label: "a"}
	b := flow.Band{Key: "b", Label: "b"}
	for i := range 200 {
		if i%2 == 0 {
			a.Values, b.Values = append(a.Values, flow.Some(10)), append(b.Values, flow.Measure{})
		} else {
			a.Values, b.Values = append(a.Values, flow.Measure{}), append(b.Values, flow.Some(20))
		}
	}
	s := &flow.Split{Basis: flow.BasisRequests, Step: 5 * time.Second, Bands: []flow.Band{a, b}}
	c, sv, l := laneOf(t, s, SplitOptions{}, 100, 14, "total")
	require.Less(t, sv.g.plot.Dx(), 200, "the columns hold several readings each")
	for j := range sv.g.plot.Dx() {
		assert.Equal(t, strings.Repeat(" ", sv.k-1)+"·", column(c, sv, l, j), "column %d", j)
	}
}

func TestSplitOverflowKeepsWhatIsMoving(t *testing.T) {
	bands := []flow.Band{band("falling", always(func(i int) float64 { return 400 - 150*min(max(float64(i-130)/19, 0), 1) }))}
	for k := range 8 {
		bands = append(bands, band(fmt.Sprintf("steady-%d", k), always(func(int) float64 { return 1000 })))
	}
	s := splitOf(bands...)
	require.Equal(t, flow.StatusDown, s.Bands[0].Status())
	out := strings.Join(rows(RenderSplit(s, 120, 8, splitPalette(), SplitOptions{})), "\n")
	assert.Contains(t, out, "more")
	assert.Contains(t, out, "falling", "the lane that is moving keeps its place over bigger steady ones")
}

func TestSplitTellsTheScaleOfTheTotal(t *testing.T) {
	s := splitOf(
		band("big", always(func(int) float64 { return 800 })),
		band("small", always(func(int) float64 { return 400 })),
	)
	head := rows(RenderSplit(s, 120, 14, splitPalette(), SplitOptions{}))[0]
	assert.Contains(t, head, "lanes 0 to 800")
	assert.Contains(t, head, "total 0 to 1200")
}

func TestBandColorsDoNotDependOnTheOrder(t *testing.T) {
	var p Palette
	var bands []flow.Band
	for i := range 2 * len(bandPalette) {
		bands = append(bands, flow.Band{Key: fmt.Sprintf("cluster-%d", i)})
	}
	bands = bands[:len(bandPalette)] // some of them point at the same color
	byKey := map[string]tcell.Color{}
	for i, c := range p.bandColors(bands) {
		byKey[bands[i].Key] = c
	}
	rev := slices.Clone(bands)
	slices.Reverse(rev)
	for i, c := range p.bandColors(rev) {
		assert.Equal(t, byKey[rev[i].Key], c, rev[i].Key)
	}
}
