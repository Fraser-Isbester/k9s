// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package source_test

import (
	"errors"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/derailed/k9s/internal/flow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// one serves the single pod of the rig with n requests counted from alpha.
func (r *rig) one(n float64, le map[string]float64) {
	r.f.serve("reviews-000", stats{ok: map[string]float64{"alpha-mesh": n}, le: le})
}

// The rate is that of the window, not of the last interval: a burst between
// two scrapes does not make the figure jump, and goes when the window passes it.
func TestSidecarRateIsOverTheWindow(t *testing.T) {
	r := newRig()
	tg := sidecarTarget(pods(1))
	r.one(0, nil)
	r.sample(&tg)

	r.clk.advance(10 * time.Second)
	r.one(1000, nil)
	got := r.sample(&tg)
	assert.InDelta(t, 100, got.Inbound["alpha-mesh"], 1e-9, "from the second scrape on, the rate of what there is")

	r.clk.advance(10 * time.Second)
	r.one(1000, nil)
	got = r.sample(&tg)
	assert.InDelta(t, 50, got.Inbound["alpha-mesh"], 1e-9, "a quiet interval after the burst is not zero")

	for range 4 {
		r.clk.advance(10 * time.Second)
		r.one(1000, nil)
		got = r.sample(&tg)
	}
	assert.InDelta(t, 1000.0/60, got.Inbound["alpha-mesh"], 1e-9)

	// The burst is out of the window of a minute once 60 s have passed since the scrape before it.
	r.clk.advance(10 * time.Second)
	r.one(1000, nil)
	got = r.sample(&tg)
	assert.InDelta(t, 0, got.Inbound["alpha-mesh"], 1e-9, "the window moved past the burst")
}

func TestSidecarQuantilesAreOverTheWindowToo(t *testing.T) {
	r := newRig()
	tg := sidecarTarget(pods(1))
	r.one(0, map[string]float64{"10": 0, "100": 0, "+Inf": 0})
	r.sample(&tg)
	// Fast requests in the first interval, none in the second.
	r.clk.advance(10 * time.Second)
	r.one(100, map[string]float64{"10": 100, "100": 100, "+Inf": 100})
	r.sample(&tg)

	r.clk.advance(10 * time.Second)
	r.one(100, map[string]float64{"10": 100, "100": 100, "+Inf": 100})
	got := r.sample(&tg)

	p99, ok := got.P99.Get()
	require.True(t, ok, "the second interval alone has no observation: the window does")
	assert.Less(t, p99, 10.0)
}

func TestSidecarCounterResetKeepsWhatFollows(t *testing.T) {
	r := newRig()
	tg := sidecarTarget(pods(1))
	r.one(1000, nil)
	r.sample(&tg)
	r.clk.advance(5 * time.Second)
	r.one(1100, nil)
	got := r.sample(&tg)
	require.Equal(t, flow.LaneLive, got.State)

	r.clk.advance(5 * time.Second)
	r.one(5, nil)
	got = r.sample(&tg)
	assert.Equal(t, flow.LanePending, got.State, "nothing follows the reset yet")

	r.clk.advance(5 * time.Second)
	r.one(55, nil)
	got = r.sample(&tg)
	require.Equal(t, flow.LaneLive, got.State)
	assert.InDelta(t, 10, got.Inbound["alpha-mesh"], 1e-9, "the history before the reset is dropped, not the pod")
}

func TestSidecarFailedRoundServesTheLastGoodOneAsStale(t *testing.T) {
	r := newRig()
	tg := sidecarTarget(pods(1))
	tg.StaleAfter = 20 * time.Second
	r.one(0, nil)
	r.sample(&tg)
	r.clk.advance(5 * time.Second)
	r.one(50, nil)
	good := r.sample(&tg)
	require.Equal(t, flow.LaneLive, good.State)

	r.f.err["reviews-000"] = errors.New("connection refused")
	r.clk.advance(10 * time.Second)
	got := r.sample(&tg)

	assert.Equal(t, flow.LaneStale, got.State)
	assert.Equal(t, "sidecars: connection refused", got.Reason)
	assert.Equal(t, "sidecars stale", got.Source)
	assert.Equal(t, good.At, got.At, "as old as what it was read at")
	assert.Equal(t, good.Inbound, got.Inbound)
	assert.Equal(t, good.PerPod, got.PerPod)
	assert.Equal(t, tg.Cluster, got.Cluster)

	// Past the bound it has failed, and says why.
	r.clk.advance(20 * time.Second)
	got = r.sample(&tg)
	assert.Equal(t, flow.LaneFailed, got.State)
	assert.Equal(t, "sidecars: connection refused", got.Reason)
	assert.Nil(t, got.Inbound)

	// And recovers on its own, with the history it kept.
	delete(r.f.err, "reviews-000")
	r.clk.advance(5 * time.Second)
	r.one(400, nil)
	got = r.sample(&tg)
	assert.Equal(t, flow.LaneLive, got.State)
}

func TestSidecarStaleBoundDefaultsToWhatTheModelKeeps(t *testing.T) {
	r := newRig()
	tg := sidecarTarget(pods(1))
	r.one(0, nil)
	r.sample(&tg)
	r.clk.advance(4 * time.Second)
	r.one(40, nil)
	r.sample(&tg)
	r.f.err["reviews-000"] = errors.New("timeout")

	// Four intervals, as the model bounds a lane that says no more.
	r.clk.advance(15 * time.Second)
	assert.Equal(t, flow.LaneStale, r.sample(&tg).State)
	r.clk.advance(2 * time.Second)
	assert.Equal(t, flow.LaneFailed, r.sample(&tg).State)
}

func TestSidecarWithNothingGoodBeforeFailsAtOnce(t *testing.T) {
	r := newRig()
	tg := sidecarTarget(pods(1))
	r.f.err["reviews-000"] = errors.New("forbidden: needs get on pods/proxy")

	got := r.sample(&tg)

	assert.Equal(t, flow.LaneFailed, got.State)
	assert.Equal(t, "sidecars", got.Source)
}

// The source of a lane has 16 columns.
func TestSidecarSourceFitsItsColumn(t *testing.T) {
	for _, n := range []int{41, 212, 999, 1000, 1500, 15000, 99999, 123456} {
		r := newRig()
		pp := pods(n)
		tg := sidecarTarget(pp)
		r.steady(pp[:40], 100)
		r.sample(&tg)
		r.clk.advance(5 * time.Second)
		r.steady(pp[:40], 105)

		got := r.sample(&tg)

		require.Equal(t, flow.LaneLive, got.State)
		assert.LessOrEqual(t, utf8.RuneCountInString(got.Source), 16, got.Source)
		assert.Contains(t, got.Source, "sidecars ~40/")
	}
	r := newRig()
	pp := pods(1500)
	tg := sidecarTarget(pp)
	r.steady(pp[:40], 1)
	r.sample(&tg)
	r.clk.advance(5 * time.Second)
	r.steady(pp[:40], 6)
	assert.Equal(t, "sidecars ~40/1k", r.sample(&tg).Source)
}

// A restart is told by any one series going down: the errors counted since can
// make the sum of the pod go up all the same, and would read as a rate.
func TestSidecarCounterResetIsToldByOneSeries(t *testing.T) {
	r := newRig()
	tg := sidecarTarget(pods(1))
	serve := func(ok, bad float64) {
		r.f.serve("reviews-000", stats{ok: map[string]float64{"alpha-mesh": ok}, bad: map[string]float64{"alpha-mesh": bad}})
	}
	serve(100, 100)
	r.sample(&tg)
	r.clk.advance(10 * time.Second)
	serve(110, 100)
	require.Equal(t, flow.LaneLive, r.sample(&tg).State)

	r.clk.advance(10 * time.Second)
	serve(10, 200)
	got := r.sample(&tg)

	assert.Equal(t, flow.LanePending, got.State, "the sum went up, the 200s went down: the proxy started over")
}
