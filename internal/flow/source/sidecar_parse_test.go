// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package source

import (
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type line struct {
	name   string
	labels map[string]string
	value  float64
}

func parseAll(t *testing.T, text string, names ...string) ([]line, error) {
	t.Helper()
	var out []line
	err := parseText(strings.NewReader(text), func(n string) bool {
		for _, w := range names {
			if n == w {
				return true
			}
		}

		return false
	}, func(name string, l map[string]string, v float64) {
		cp := make(map[string]string, len(l))
		for k, x := range l {
			cp[k] = x
		}
		out = append(out, line{name, cp, v})
	})

	return out, err
}

func TestParseTextReadsOnlyTheWantedFamilies(t *testing.T) {
	raw, err := os.ReadFile("testdata/envoy_stats.txt")
	require.NoError(t, err)

	got, err := parseAll(t, string(raw), "istio_requests_total")

	require.NoError(t, err)
	require.Len(t, got, 5)
	assert.Equal(t, "istio_requests_total", got[0].name)
	assert.InDelta(t, 1200, got[0].value, 0)
	assert.Equal(t, "alpha", got[0].labels["source_cluster"])
	assert.Equal(t, "spiffe://cluster.local/ns/shop/sa/web", got[0].labels["source_principal"])
	assert.Equal(t, "503", got[1].labels["response_code"])
}

func TestParseTextHistogramBounds(t *testing.T) {
	raw, err := os.ReadFile("testdata/envoy_stats.txt")
	require.NoError(t, err)

	got, err := parseAll(t, string(raw), "istio_request_duration_milliseconds_bucket")

	require.NoError(t, err)
	require.Len(t, got, 4)
	assert.Equal(t, "+Inf", got[3].labels["le"])
}

func TestParseTextUnescapesLabelValues(t *testing.T) {
	raw, err := os.ReadFile("testdata/envoy_stats.txt")
	require.NoError(t, err)

	got, err := parseAll(t, string(raw), "istio_tcp_connections_opened_total")

	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, `a "quoted" \ value`, got[0].labels["label"])
}

func TestParseTextAcceptsTimestampsAndBareSamples(t *testing.T) {
	got, err := parseAll(t, "up 1 1700000000000\nm{a=\"b\"} 2.5e3\n", "up", "m")

	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.InDelta(t, 1, got[0].value, 0)
	assert.InDelta(t, 2500, got[1].value, 0)
}

func TestParseTextRefusesWhatItDoesNotUnderstand(t *testing.T) {
	for name, text := range map[string]string{
		"no value":         "m{a=\"b\"}\n",
		"bad value":        "m{a=\"b\"} x\n",
		"unclosed label":   "m{a=\"b} 1\n",
		"unclosed braces":  "m{a=\"b\"\n",
		"label without =":  "m{a} 1\n",
		"too many fields":  "m 1 2 3\n",
		"unquoted label":   "m{a=b} 1\n",
		"dangling escape":  "m{a=\"b\\",
		"escape then end":  "m{a=\"b\\\"} 1\n",
		"empty name label": "m{=\"b\"} 1\n",
	} {
		_, err := parseAll(t, text, "m")
		assert.Error(t, err, name)
	}
}

func TestParseTextSkipsUnwantedLinesWithoutReadingThem(t *testing.T) {
	_, err := parseAll(t, "garbage{{{\nm 1\n", "m")

	require.NoError(t, err)
}

func TestParseTextRefusesAHugeLine(t *testing.T) {
	_, err := parseAll(t, "m{a=\""+strings.Repeat("x", maxLine)+"\"} 1\n", "m")

	require.Error(t, err)
}

func TestQuantile(t *testing.T) {
	inf := math.Inf(1)
	uu := []struct {
		name string
		q    float64
		b    map[float64]float64
		want float64
		ok   bool
	}{
		{"interpolates inside a bucket", 0.5, map[float64]float64{10: 0, 20: 100, inf: 100}, 15, true},
		{"first bucket starts at zero", 0.5, map[float64]float64{10: 100, inf: 100}, 5, true},
		{"median across buckets", 0.5, map[float64]float64{1: 0, 10: 600, 100: 1100, inf: 1200}, 10 * 600.0 / 600, true},
		{"the last bucket answers with the highest bound", 0.99, map[float64]float64{10: 50, inf: 100}, 10, true},
		{"no observations", 0.5, map[float64]float64{10: 0, inf: 0}, 0, false},
		{"no infinite bucket", 0.5, map[float64]float64{10: 5, 20: 10}, 0, false},
		{"one bucket", 0.5, map[float64]float64{inf: 5}, 0, false},
		{"empty", 0.5, nil, 0, false},
		{"bad quantile", 1.5, map[float64]float64{10: 5, inf: 5}, 0, false},
		{"torn counts are made to follow", 0.5, map[float64]float64{10: 10, 20: 4, inf: 20}, 10, true},
	}
	for _, u := range uu {
		t.Run(u.name, func(t *testing.T) {
			got, ok := quantile(u.q, u.b)

			assert.Equal(t, u.ok, ok)
			if ok {
				assert.InDelta(t, u.want, got, 0.01)
			}
		})
	}
}

func TestThinKeepsTheEndsOfAHistory(t *testing.T) {
	h := make([]int, 0, 33)
	for i := range 33 {
		h = append(h, i)
	}

	got := thin(h)

	assert.Len(t, got, 17)
	assert.Equal(t, 0, got[0], "the scrape the window is measured from")
	assert.Equal(t, 32, got[len(got)-1])
}

func TestQuantileOfWhatIsNoNumber(t *testing.T) {
	_, ok := quantile(0.5, map[float64]float64{1: math.NaN(), math.Inf(1): math.NaN()})
	assert.False(t, ok)
	_, ok = quantile(0.5, map[float64]float64{1: 1, math.Inf(1): math.Inf(1)})
	assert.False(t, ok)
}

func TestParseRefusesAValueThatIsNoNumber(t *testing.T) {
	for _, v := range []string{"NaN", "+Inf", "-Inf"} {
		err := parseText(strings.NewReader("istio_requests_total{a=\"b\"} "+v+"\n"), func(string) bool { return true }, func(string, map[string]string, float64) {})
		require.ErrorIs(t, err, errMalformed, v)
	}
}

// Past the cap, which series are watched depends on their order: they tell
// nothing of a restart, and the sums do.
func TestRateOfIgnoresSeriesThatWereNotAllWatched(t *testing.T) {
	at := time.Unix(100, 0)
	prev := &counters{at: at, total: map[string]float64{"a": 10}, errs: map[string]float64{}, buckets: map[float64]float64{}, series: map[uint64]float64{1: 10}, partial: true}
	cur := &counters{at: at.Add(10 * time.Second), total: map[string]float64{"a": 20}, errs: map[string]float64{}, buckets: map[float64]float64{}, series: map[uint64]float64{2: 20}, partial: true}

	r, ok := rateOf(prev, cur)

	require.True(t, ok, "another series was watched: that is no restart")
	assert.InDelta(t, 1, r.total["a"], 1e-9)

	prev.partial, cur.partial = false, false
	_, ok = rateOf(prev, cur)
	assert.False(t, ok, "all were watched, and one is gone")
}
