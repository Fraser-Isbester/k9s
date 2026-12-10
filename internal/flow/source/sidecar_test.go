// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package source_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/source"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// clock is a time that moves when told to.
type clock struct {
	mx sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time {
	c.mx.Lock()
	defer c.mx.Unlock()

	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mx.Lock()
	defer c.mx.Unlock()
	c.t = c.t.Add(d)
}

// stats is the counters of one pod of checkout, as its sidecar serves them.
type stats struct {
	// ok and bad are the requests answered 200 and 503, by source cluster.
	ok, bad map[string]float64
	// le is the cumulative latency buckets, by bound.
	le map[string]float64
}

func (s stats) text(mesh string) string {
	var b strings.Builder
	line := func(name, extra string, v float64) {
		fmt.Fprintf(&b, "%s{reporter=\"destination\",destination_service_name=\"reviews\",destination_service_namespace=\"bookinfo\",destination_cluster=%q%s} %g\n", name, mesh, extra, v)
	}
	for src, v := range s.ok {
		line("istio_requests_total", fmt.Sprintf(",source_cluster=%q,response_code=\"200\"", src), v)
	}
	for src, v := range s.bad {
		line("istio_requests_total", fmt.Sprintf(",source_cluster=%q,response_code=\"503\"", src), v)
	}
	for le, v := range s.le {
		line("istio_request_duration_milliseconds_bucket", fmt.Sprintf(",source_cluster=\"x\",response_code=\"200\",le=%q", le), v)
	}
	// What is not of the service, or not asked for.
	b.WriteString(`istio_requests_total{reporter="destination",destination_service_name="other",destination_service_namespace="bookinfo",source_cluster="x",response_code="200"} 999` + "\n")
	b.WriteString(`istio_requests_total{reporter="source",destination_service_name="reviews",destination_service_namespace="bookinfo",source_cluster="x",response_code="200"} 999` + "\n")
	b.WriteString("envoy_server_uptime 5\n")

	return b.String()
}

// fakeScraper serves what it is told for each pod, and notes what it is asked.
type fakeScraper struct {
	mx      sync.Mutex
	mesh    string
	body    map[string]string
	err     map[string]error
	calls   []string
	nss     map[string]bool
	filters map[string]bool
	flight  int
	peak    int
	hold    time.Duration
}

func newScraper() *fakeScraper {
	return &fakeScraper{mesh: "alpha-mesh", body: map[string]string{}, err: map[string]error{}, nss: map[string]bool{}, filters: map[string]bool{}}
}

func (f *fakeScraper) serve(pod string, s stats) { f.body[pod] = s.text(f.mesh) }

func (f *fakeScraper) Scrape(ctx context.Context, ns, pod string) (io.ReadCloser, error) {
	f.mx.Lock()
	f.calls = append(f.calls, pod)
	f.nss[ns] = true
	f.filters[source.ScrapeFilter(ctx)] = true
	f.flight++
	f.peak = max(f.peak, f.flight)
	hold, body, err := f.hold, f.body[pod], f.err[pod]
	f.mx.Unlock()
	defer func() {
		f.mx.Lock()
		f.flight--
		f.mx.Unlock()
	}()

	if hold > 0 {
		select {
		case <-time.After(hold):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if err != nil {
		return nil, err
	}

	return io.NopCloser(strings.NewReader(body)), nil
}

func (f *fakeScraper) called() []string {
	f.mx.Lock()
	defer f.mx.Unlock()
	out := append([]string(nil), f.calls...)
	f.calls = nil
	sort.Strings(out)

	return out
}

func pods(n int) []flow.PodInfo {
	out := make([]flow.PodInfo, n)
	for i := range out {
		out[i] = flow.PodInfo{Name: fmt.Sprintf("reviews-%03d", i), Ready: true, Sidecar: true}
	}

	return out
}

func sidecarTarget(pp []flow.PodInfo) source.Target {
	tg := target()
	tg.HasProm = false
	tg.Pods, tg.PodsKnown = pp, true

	return tg
}

type rig struct {
	sc  *source.Sidecar
	f   *fakeScraper
	clk *clock
}

func newRig() *rig {
	f, c := newScraper(), &clock{t: at}

	return &rig{sc: &source.Sidecar{Scraper: f, Spec: spec, Now: c.Now}, f: f, clk: c}
}

func (r *rig) sample(tg *source.Target) flow.Sample {
	return r.sc.Sample(context.Background(), *tg)
}

// steady serves every pod with the counters it has after n seconds of 10 rps
// from alpha, one of them an error, and a quarter of the requests slow.
func (r *rig) steady(pp []flow.PodInfo, secs float64) {
	for i := range pp {
		r.f.serve(pp[i].Name, stats{
			ok:  map[string]float64{"alpha-mesh": 9 * secs},
			bad: map[string]float64{"alpha-mesh": 1 * secs},
			le:  map[string]float64{"10": 5 * secs, "100": 10 * secs, "+Inf": 10 * secs},
		})
	}
}

func TestSidecarFirstSampleIsMeasuring(t *testing.T) {
	r := newRig()
	pp := pods(2)
	tg := sidecarTarget(pp)
	r.steady(pp, 100)

	got := r.sample(&tg)

	assert.Equal(t, flow.LanePending, got.State)
	assert.Equal(t, "measuring", got.Reason)
	assert.Equal(t, flow.BasisRequests, got.Basis)
	assert.Equal(t, "sidecars", got.Source)
	assert.Nil(t, got.Inbound)
}

func TestSidecarRatesAreTheChangeOverTime(t *testing.T) {
	r := newRig()
	pp := pods(2)
	tg := sidecarTarget(pp)
	r.steady(pp, 100)
	r.sample(&tg)

	r.clk.advance(10 * time.Second)
	r.steady(pp, 110)
	got := r.sample(&tg)

	require.Equal(t, flow.LaneLive, got.State)
	assert.Empty(t, got.Reason)
	assert.Equal(t, "sidecars", got.Source)
	assert.Equal(t, tg.Cluster, got.Cluster)
	// 10 rps on each of two pods, 1 of them an error, both from alpha-mesh.
	assert.Equal(t, map[string]float64{"alpha-mesh": 20}, got.Inbound)
	assert.Equal(t, map[string]float64{"alpha-mesh": 2}, got.Errors)
	assert.Equal(t, map[string]float64{"reviews-000": 10, "reviews-001": 10}, got.PerPod)
	assert.Equal(t, r.clk.Now(), got.At)
	// Half of the requests are under 10 ms, all of them are under 100 ms.
	p50, ok := got.P50.Get()
	require.True(t, ok)
	assert.InDelta(t, 10, p50, 0.01)
	p99, ok := got.P99.Get()
	require.True(t, ok)
	assert.InDelta(t, 98.2, p99, 0.1)
}

func TestSidecarScrapesThePodsOfTheServiceOnlyAndAsksForTheFamilies(t *testing.T) {
	r := newRig()
	pp := append(pods(3), flow.PodInfo{Name: "not-ready", Sidecar: true}, flow.PodInfo{Name: "no-sidecar", Ready: true})
	tg := sidecarTarget(pp)
	r.steady(pp, 1)

	r.sample(&tg)

	assert.Equal(t, []string{"reviews-000", "reviews-001", "reviews-002"}, r.f.called())
	assert.Equal(t, map[string]bool{"bookinfo": true}, r.f.nss)
	assert.Equal(t, map[string]bool{`istio_requests_total|istio_request_duration_milliseconds_bucket`: true}, r.f.filters)
}

func TestSidecarSeriesNamesComeFromTheSpec(t *testing.T) {
	r := newRig()
	r.sc.Spec.Metrics = prom.TrafficMetrics{Requests: "mesh_requests.total", Duration: "mesh_latency_bucket"}
	pp := pods(1)
	tg := sidecarTarget(pp)
	body := func(v float64) string {
		return fmt.Sprintf(`mesh_requests.total{reporter="destination",destination_service_name="reviews",destination_service_namespace="bookinfo",destination_cluster="alpha-mesh",source_cluster="a",response_code="200"} %g`+"\n"+
			`istio_requests_total{reporter="destination",destination_service_name="reviews",destination_service_namespace="bookinfo",destination_cluster="alpha-mesh",source_cluster="a",response_code="200"} 9999`+"\n", v)
	}
	r.f.body["reviews-000"] = body(10)
	r.sample(&tg)
	r.clk.advance(5 * time.Second)
	r.f.body["reviews-000"] = body(60)

	got := r.sample(&tg)

	assert.Equal(t, map[string]float64{"a": 10}, got.Inbound)
	assert.Equal(t, map[string]bool{`mesh_requests\.total|mesh_latency_bucket`: true}, r.f.filters)
}

func TestSidecarIgnoresOtherClustersOfTheSameService(t *testing.T) {
	r := newRig()
	r.f.mesh = "other-mesh"
	pp := pods(1)
	tg := sidecarTarget(pp)
	r.steady(pp, 100)
	r.sample(&tg)
	r.clk.advance(10 * time.Second)
	r.steady(pp, 200)

	got := r.sample(&tg)

	require.Equal(t, flow.LaneLive, got.State)
	assert.Equal(t, map[string]float64{}, got.Inbound, "the series of another cluster are not this lane's")
}

func TestSidecarWithoutAMeshIDTakesWhatTheSidecarReports(t *testing.T) {
	r := newRig()
	r.f.mesh = "whatever"
	pp := pods(1)
	tg := sidecarTarget(pp)
	tg.Cluster.MeshID = ""
	r.steady(pp, 100)
	r.sample(&tg)
	r.clk.advance(10 * time.Second)
	r.steady(pp, 110)

	got := r.sample(&tg)

	assert.Equal(t, map[string]float64{"alpha-mesh": 10}, got.Inbound)
}

func TestSidecarIdleServiceIsObservedNotMissing(t *testing.T) {
	r := newRig()
	pp := pods(1)
	tg := sidecarTarget(pp)
	r.f.serve("reviews-000", stats{})
	r.sample(&tg)

	r.clk.advance(5 * time.Second)
	got := r.sample(&tg)

	require.Equal(t, flow.LaneLive, got.State)
	require.NotNil(t, got.Inbound)
	assert.Empty(t, got.Inbound)
	require.NotNil(t, got.Errors, "none seen is not not asked")
	assert.Empty(t, got.Errors)
	assert.Equal(t, map[string]float64{"reviews-000": 0}, got.PerPod)
	assert.Equal(t, flow.Some(0), got.Load())
	_, has := got.P50.Get()
	assert.False(t, has, "no request is no latency")
}

func TestSidecarSeriesThatAppearAreRatesOfTheirOwn(t *testing.T) {
	r := newRig()
	pp := pods(1)
	tg := sidecarTarget(pp)
	r.f.serve("reviews-000", stats{})
	r.sample(&tg)
	r.clk.advance(5 * time.Second)
	r.f.serve("reviews-000", stats{ok: map[string]float64{"alpha-mesh": 50}})

	got := r.sample(&tg)

	assert.Equal(t, map[string]float64{"alpha-mesh": 10}, got.Inbound)
}

func TestSidecarCounterThatGoesDownIsNotARate(t *testing.T) {
	r := newRig()
	pp := pods(2)
	tg := sidecarTarget(pp)
	r.steady(pp, 100)
	r.sample(&tg)

	r.clk.advance(10 * time.Second)
	r.steady(pp, 110)
	r.f.serve("reviews-001", stats{ok: map[string]float64{"alpha-mesh": 3}, bad: map[string]float64{"alpha-mesh": 0}, le: map[string]float64{"10": 1, "+Inf": 3}})
	got := r.sample(&tg)

	require.Equal(t, flow.LaneLive, got.State)
	assert.Equal(t, "sidecars 1/2", got.Source, "the pod that restarted is not measured this round")
	assert.Equal(t, map[string]float64{"reviews-000": 10}, got.PerPod)
	for src, v := range got.Inbound {
		assert.GreaterOrEqual(t, v, 0.0, src)
	}
	// Scaled to both pods.
	assert.Equal(t, map[string]float64{"alpha-mesh": 20}, got.Inbound)

	// And it is measured again from its new counters.
	r.clk.advance(10 * time.Second)
	r.steady(pp, 120)
	r.f.serve("reviews-001", stats{ok: map[string]float64{"alpha-mesh": 93}, bad: map[string]float64{"alpha-mesh": 10}, le: map[string]float64{"10": 1, "+Inf": 103}})
	got = r.sample(&tg)
	assert.Equal(t, "sidecars", got.Source)
	assert.InDelta(t, 20, got.Inbound["alpha-mesh"], 1e-9, "no huge rate")
}

func TestSidecarForgetsPodsThatGoAndDoesNotRateAcrossTheGap(t *testing.T) {
	r := newRig()
	pp := pods(2)
	tg := sidecarTarget(pp)
	r.steady(pp, 100)
	r.sample(&tg)

	// reviews-001 is gone for a round.
	r.clk.advance(5 * time.Second)
	gone := sidecarTarget(pp[:1])
	r.steady(pp, 105)
	got := r.sample(&gone)
	require.Equal(t, flow.LaneLive, got.State)
	assert.Equal(t, "sidecars", got.Source)

	// And back, with counters far ahead: measuring, not a rate over the gap.
	r.clk.advance(5 * time.Second)
	r.steady(pp[:1], 110)
	r.steady(pp[1:], 100000)
	got = r.sample(&tg)

	assert.Equal(t, "sidecars 1/2", got.Source)
	assert.Equal(t, map[string]float64{"reviews-000": 10}, got.PerPod)
}

func TestSidecarLongGapStartsOver(t *testing.T) {
	r := newRig()
	pp := pods(1)
	tg := sidecarTarget(pp)
	r.steady(pp, 100)
	r.sample(&tg)

	r.clk.advance(time.Hour)
	r.steady(pp, 100000)
	got := r.sample(&tg)

	assert.Equal(t, flow.LanePending, got.State)
	assert.Equal(t, "measuring", got.Reason)
}

func TestSidecarReadsAStableSubsetAndScalesIt(t *testing.T) {
	r := newRig()
	pp := pods(50)
	tg := sidecarTarget(pp)
	r.steady(pp, 100)
	r.sample(&tg)
	first := r.f.called()
	require.Len(t, first, 40)
	assert.Equal(t, "reviews-000", first[0])
	assert.Equal(t, "reviews-039", first[39])

	r.clk.advance(10 * time.Second)
	r.steady(pp, 110)
	got := r.sample(&tg)

	assert.Equal(t, first, r.f.called(), "the same pods are read, or there is no change to tell")
	assert.Equal(t, "sidecars ~40/50", got.Source)
	assert.InDelta(t, 500, got.Inbound["alpha-mesh"], 1e-9, "10 rps on each of the 40, scaled to 50")
	assert.InDelta(t, 50, got.Errors["alpha-mesh"], 1e-9)
	assert.Len(t, got.PerPod, 40, "a pod's own figure is not scaled, and not made up")
	assert.InDelta(t, 10, got.PerPod["reviews-000"], 1e-9)
}

func TestSidecarSubsetDoesNotDependOnTheOrderOfThePods(t *testing.T) {
	r := newRig()
	pp := pods(45)
	for i, j := 0, len(pp)-1; i < j; i, j = i+1, j-1 {
		pp[i], pp[j] = pp[j], pp[i]
	}
	tg := sidecarTarget(pp)
	r.steady(pp, 1)

	r.sample(&tg)

	got := r.f.called()
	require.Len(t, got, 40)
	assert.Equal(t, "reviews-039", got[39])
}

func TestSidecarPodsThatFailAreScaledForAndNamed(t *testing.T) {
	r := newRig()
	pp := pods(4)
	tg := sidecarTarget(pp)
	r.steady(pp, 100)
	r.sample(&tg)

	r.clk.advance(10 * time.Second)
	r.steady(pp, 110)
	r.f.err["reviews-003"] = errors.New("connection refused")
	got := r.sample(&tg)

	require.Equal(t, flow.LaneLive, got.State)
	assert.Equal(t, "sidecars 3/4", got.Source)
	assert.InDelta(t, 40, got.Inbound["alpha-mesh"], 1e-9, "10 rps on each of three, scaled to four")
	assert.Len(t, got.PerPod, 3)
}

func TestSidecarFailsWithTheMostCommonCauseWhenNoPodAnswers(t *testing.T) {
	r := newRig()
	pp := pods(5)
	tg := sidecarTarget(pp)
	for i := range pp {
		r.f.err[pp[i].Name] = errors.New("forbidden: needs get on pods/proxy")
	}
	r.f.err["reviews-004"] = errors.New("connection refused")

	got := r.sample(&tg)

	assert.Equal(t, flow.LaneFailed, got.State)
	assert.Equal(t, "sidecars: forbidden: needs get on pods/proxy", got.Reason)
	assert.Equal(t, "sidecars", got.Source)
	assert.Equal(t, flow.BasisRequests, got.Basis)
	assert.Nil(t, got.Inbound, "a lane that could not read is not a lane of zeros")
	assert.Nil(t, got.PerPod)
}

func TestSidecarTimeoutIsNamed(t *testing.T) {
	r := newRig()
	r.f.hold = time.Minute
	pp := pods(2)
	tg := sidecarTarget(pp)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	got := r.sc.Sample(ctx, tg)

	assert.Equal(t, flow.LaneFailed, got.State)
	assert.Equal(t, "sidecars: timeout", got.Reason)
}

func TestSidecarScrapesAFewPodsAtOnce(t *testing.T) {
	r := newRig()
	r.f.hold = 5 * time.Millisecond
	pp := pods(30)
	tg := sidecarTarget(pp)
	r.steady(pp, 1)

	r.sample(&tg)

	assert.LessOrEqual(t, r.f.peak, 8)
	assert.Greater(t, r.f.peak, 1)
}

// endless is a body that never ends.
type endless struct{ n int }

func (e *endless) Read(p []byte) (int, error) {
	line := "# an endless comment line, longer than nothing\n"
	n := copy(p, strings.Repeat(line, len(p)/len(line)+1))
	e.n += n

	return n, nil
}

type bigScraper struct{}

func (*bigScraper) Scrape(context.Context, string, string) (io.ReadCloser, error) {
	return io.NopCloser(&endless{}), nil
}

func TestSidecarBoundsWhatItReads(t *testing.T) {
	c := &clock{t: at}
	sc := &source.Sidecar{Scraper: &bigScraper{}, Spec: spec, Now: c.Now}
	tg := sidecarTarget(pods(1))

	got := sc.Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneFailed, got.State)
	assert.Equal(t, "sidecars: stats over 16 MiB: not read", got.Reason)
}

func TestSidecarMalformedStatsFailTheLane(t *testing.T) {
	r := newRig()
	pp := pods(1)
	tg := sidecarTarget(pp)
	r.f.body["reviews-000"] = "istio_requests_total{reporter=\"destination\" nonsense\n"

	got := r.sample(&tg)

	assert.Equal(t, flow.LaneFailed, got.State)
	assert.Contains(t, got.Reason, "sidecars: ")
}

func TestSidecarStateIsPerClusterAndService(t *testing.T) {
	r := newRig()
	pp := pods(1)
	a := sidecarTarget(pp)
	b := sidecarTarget(pp)
	b.Cluster.Name = "bravo"
	r.steady(pp, 100)
	r.sample(&a)

	got := r.sample(&b)

	assert.Equal(t, flow.LanePending, got.State, "what was read for one cluster is no previous reading of another")
	assert.Equal(t, "bravo", got.Cluster.Name)
}

func TestSidecarProbe(t *testing.T) {
	r := newRig()
	uu := map[string]struct {
		sc    *source.Sidecar
		tg    func() source.Target
		ok    bool
		why   string
		err   error
		pends bool
	}{
		"ready sidecars": {sc: r.sc, tg: func() source.Target { return sidecarTarget(pods(2)) }, ok: true},
		"no scraper":     {sc: &source.Sidecar{Spec: spec}, tg: func() source.Target { return sidecarTarget(pods(2)) }, why: "no sidecars"},
		"no pods":        {sc: r.sc, tg: func() source.Target { return sidecarTarget(nil) }, why: "no sidecars"},
		"ambient pods": {sc: r.sc, tg: func() source.Target {
			return sidecarTarget([]flow.PodInfo{{Name: "a", Ready: true}})
		}, why: "no sidecars"},
		"sidecars not ready": {sc: r.sc, tg: func() source.Target {
			return sidecarTarget([]flow.PodInfo{{Name: "a", Sidecar: true}})
		}, why: "no sidecars"},
		"pods not known": {sc: r.sc, tg: func() source.Target {
			tg := sidecarTarget(nil)
			tg.PodsKnown = false

			return tg
		}, pends: true},
		"bad spec": {sc: &source.Sidecar{Scraper: newScraper(), Spec: client.TrafficSpec{Err: errors.New("bad")}}, tg: func() source.Target { return sidecarTarget(pods(1)) }, err: errors.New("bad")},
	}
	for name, u := range uu {
		t.Run(name, func(t *testing.T) {
			tg := u.tg()
			ok, why, err := u.sc.Probe(context.Background(), tg)

			assert.Equal(t, u.ok, ok)
			assert.Equal(t, u.why, why)
			switch {
			case u.pends:
				var pe *source.PendingError
				require.ErrorAs(t, err, &pe)
			case u.err != nil:
				require.EqualError(t, err, u.err.Error())
			default:
				require.NoError(t, err)
			}
		})
	}
	assert.Empty(t, r.f.called(), "a probe asks no pod")
}

func TestSidecarSampleBeforeThePodsAreKnownIsPending(t *testing.T) {
	r := newRig()
	tg := sidecarTarget(nil)
	tg.PodsKnown = false

	got := r.sample(&tg)

	assert.Equal(t, flow.LanePending, got.State)
	assert.Equal(t, "pods not known yet", got.Reason)
}

func TestSidecarNoSidecarsIsNoData(t *testing.T) {
	r := newRig()
	tg := sidecarTarget([]flow.PodInfo{{Name: "a", Ready: true}})

	got := r.sample(&tg)

	assert.Equal(t, flow.LaneNoData, got.State)
	assert.Equal(t, "no sidecars", got.Reason)
	assert.Empty(t, r.f.called())
}

func TestSidecarTrackedServicesAreBounded(t *testing.T) {
	r := newRig()
	pp := pods(2)
	r.steady(pp, 100)
	for i := range 100 {
		tg := sidecarTarget(pp)
		tg.Cluster.Name = fmt.Sprintf("c%d", i)
		r.sample(&tg)
		r.clk.advance(time.Millisecond)
	}

	r.clk.advance(5 * time.Second)
	r.steady(pp, 150)
	last, first := sidecarTarget(pp), sidecarTarget(pp)
	last.Cluster.Name, first.Cluster.Name = "c99", "c0"

	assert.Equal(t, flow.LaneLive, r.sample(&last).State, "the newest is still measured against its own reading")
	assert.Equal(t, flow.LanePending, r.sample(&first).State, "the oldest was let go")
}

func TestSidecarSamplesAreSafeToRace(*testing.T) {
	r := newRig()
	pp := pods(10)
	r.steady(pp, 100)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tg := sidecarTarget(pp)
			for range 20 {
				r.clk.advance(time.Second)
				r.sample(&tg)
			}
		}()
	}
	wg.Wait()
}

// The tiers of a flow lane: Prometheus first, the sidecars when it can not speak.

func tiers(q source.Querier, sc *source.Sidecar) *source.Strategy {
	return &source.Strategy{Tiers: []source.Source{&source.Istio{Q: q, Spec: spec, Status: status(promStatus)}, sc}}
}

func TestStrategyReadsTheSidecarsWithoutPrometheus(t *testing.T) {
	r := newRig()
	pp := pods(1)
	tg := sidecarTarget(pp)
	q := newQuerier()
	s := tiers(q, r.sc)
	r.steady(pp, 100)

	first := s.Sample(context.Background(), tg)
	r.clk.advance(10 * time.Second)
	r.steady(pp, 110)
	second := s.Sample(context.Background(), tg)

	assert.Equal(t, flow.LanePending, first.State)
	assert.Equal(t, "measuring", first.Reason)
	require.Equal(t, flow.LaneLive, second.State)
	assert.Equal(t, "sidecars", second.Source)
	assert.Zero(t, q.count(), "a cluster without Prometheus is not queried")
}

func TestStrategyReadsTheSidecarsWhenPrometheusHasNoSeries(t *testing.T) {
	r := newRig()
	pp := pods(1)
	tg := sidecarTarget(pp)
	tg.HasProm = true
	q := newQuerier().on(prom.TrafficPresent(spec.Metrics, sel(&tg), spec.Lookback), reply{vec: prom.Vector{}})
	s := tiers(q, r.sc)
	r.steady(pp, 100)
	s.Sample(context.Background(), tg)
	r.clk.advance(10 * time.Second)
	r.steady(pp, 110)

	got := s.Sample(context.Background(), tg)

	require.Equal(t, flow.LaneLive, got.State)
	assert.Equal(t, "sidecars", got.Source)
}

func TestStrategyPrefersPrometheusThatSpeaks(t *testing.T) {
	r := newRig()
	pp := pods(1)
	tg := sidecarTarget(pp)
	tg.HasProm = true
	q := meshed(&tg)
	s := tiers(q, r.sc)

	got := s.Sample(context.Background(), tg)

	assert.Equal(t, "prom", got.Source)
	assert.Empty(t, r.f.called(), "no sidecar is read when Prometheus has the service")
}

func TestStrategyReadsSidecarsWhenPrometheusFails(t *testing.T) {
	r := newRig()
	pp := pods(1)
	tg := sidecarTarget(pp)
	tg.HasProm = true
	q := newQuerier().on(prom.TrafficPresent(spec.Metrics, sel(&tg), spec.Lookback), reply{err: errors.New("connection refused")})
	s := tiers(q, r.sc)

	got := s.Sample(context.Background(), tg)

	assert.NotEqual(t, flow.LaneFailed, got.State, "the sidecars measure the same, and answer")
	assert.NotEmpty(t, r.f.called())
	assert.Equal(t, flow.BasisRequests, got.Basis)
}

func TestStrategyFailsWhenPrometheusFailsAndThereAreNoSidecars(t *testing.T) {
	r := newRig()
	tg := sidecarTarget([]flow.PodInfo{{Name: "a", Ready: true}})
	tg.HasProm = true
	q := newQuerier().on(prom.TrafficPresent(spec.Metrics, sel(&tg), spec.Lookback), reply{err: errors.New("connection refused")})
	s := tiers(q, r.sc)

	got := s.Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneFailed, got.State, "a Prometheus that is down is not a service with no data")
	assert.Empty(t, r.f.called())
}

func TestStrategyForgetsANoOnceASidecarIsReady(t *testing.T) {
	r := newRig()
	tg := sidecarTarget([]flow.PodInfo{{Name: "a", Ready: true}})
	s := tiers(newQuerier(), r.sc)

	require.Equal(t, flow.LaneNoData, s.Sample(context.Background(), tg).State)

	tg = sidecarTarget(pods(1))
	got := s.Sample(context.Background(), tg)

	assert.NotEqual(t, flow.LaneNoData, got.State, "the no was of a service without sidecars")
	assert.NotEmpty(t, r.f.called())
}

func TestStrategyNoSidecarsAndNoPrometheusSaysBoth(t *testing.T) {
	r := newRig()
	tg := sidecarTarget([]flow.PodInfo{{Name: "a", Ready: true}})
	s := tiers(newQuerier(), r.sc)

	got := s.Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneNoData, got.State)
	assert.Equal(t, "no prometheus source; no sidecars", got.Reason)
}

func TestStrategyPodsNotKnownYetIsPendingNotNoData(t *testing.T) {
	r := newRig()
	tg := sidecarTarget(nil)
	tg.PodsKnown = false
	s := tiers(newQuerier(), r.sc)

	got := s.Sample(context.Background(), tg)

	assert.Equal(t, flow.LanePending, got.State)
	assert.Equal(t, "pods not known yet", got.Reason)
	got = s.Sample(context.Background(), tg)
	assert.Equal(t, flow.LanePending, got.State, "not remembered as a no")
}
