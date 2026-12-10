// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package source

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"maps"
	"math"
	"regexp"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/flow"
)

const (
	// maxSidecarPods is how many pods of a service are scraped. A service with
	// more is read on a stable subset and scaled up, and says so.
	maxSidecarPods = 40
	// scrapeParallel is how many pods are scraped at once.
	scrapeParallel = 8
	// maxScrapeBody bounds what is read of the stats of one pod.
	maxScrapeBody = 16 << 20
	// maxSources and maxBounds bound what is kept of one pod: the source
	// clusters of its requests, and the buckets of its latency.
	maxSources = 256
	maxBounds  = 128
	// maxSeries bounds the series of one pod that are each watched for a
	// restart. Past it only their sums are.
	maxSeries = 16384
	// maxTracked bounds the services whose last readings are kept, and
	// trackedFor how long unused ones are.
	maxTracked = 64
	// maxHistory bounds the scrapes kept of a pod.
	maxHistory = 32
	trackedFor = 10 * time.Minute

	sidecarSource = "sidecars"
	measuring     = "measuring"
	// noSidecars is why a service has nothing to read.
	noSidecars = "no sidecars"
	// sidecarPort is where the proxy serves its stats.
	sidecarPort = 15090
	statsPath   = "/stats/prometheus"
)

// SidecarPort and StatsPath are where a pod's sidecar serves its stats, for
// the Scraper that reads them.
const (
	SidecarPort = sidecarPort
	StatsPath   = statsPath
)

// Scraper reads the stats a pod's sidecar serves, in Prometheus text format.
// It reaches that pod, in that namespace, of one cluster, and nothing else:
// the path is the stats path and the verb is a GET.
type Scraper interface {
	Scrape(ctx context.Context, namespace, pod string) (io.ReadCloser, error)
}

type filterKey struct{}

// ScrapeFilter is the regular expression of the families a scrape is about, if
// the context of the Scrape carries one. A Scraper may pass it to the sidecar,
// which serves less then; it must not rely on the sidecar to honor it.
func ScrapeFilter(ctx context.Context) string {
	f, _ := ctx.Value(filterKey{}).(string)

	return f
}

var errTooManySeries = errors.New("too many series")

// Sidecar reads the traffic of a service from the sidecars of its pods, which
// serve the counters they keep on every request. It needs no configuration,
// only the right to read the pods' stats: rates are made here, from two
// readings of the counters.
type Sidecar struct {
	// Scraper reads one pod of the cluster. It may be nil: there is nothing to read.
	Scraper Scraper
	// Spec says which series to read, see client.TrafficSpec.
	Spec client.TrafficSpec
	// Now is the clock, time.Now if nil.
	Now func() time.Time

	mx   sync.Mutex
	seen map[svcKey]*svcState
}

type svcKey struct {
	cluster string
	svc     flow.ServiceRef
}

// svcState is what is kept of the pods of one service between samples.
type svcState struct {
	// pods holds the scrapes of each pod within the window, the oldest first.
	pods map[string][]*counters
	used time.Time
	// good is the last live sample, which is served as stale for a while when
	// a round of scrapes fails.
	good *flow.Sample
}

// counters is what one scrape of a pod found of the service.
type counters struct {
	at          time.Time
	total, errs map[string]float64 // by source cluster
	buckets     map[float64]float64
	// series is every series that was summed, by what names it. It is only
	// there to tell a restart: a sum can go up while one of its parts went
	// down.
	series map[uint64]float64
	// partial is set when the pod has more series than are watched: which
	// ones were is then a matter of their order, and tells nothing.
	partial bool
}

// rates is what a pod did between two scrapes, per second.
type rates struct {
	at          time.Time
	total, errs map[string]float64
	buckets     map[float64]float64
}

// Basis implements Source.
func (*Sidecar) Basis() flow.Basis { return flow.BasisRequests }

func (s *Sidecar) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}

	return time.Now()
}

// sidecarPods names the ready pods that run a sidecar, sorted.
func sidecarPods(pods []flow.PodInfo) []string {
	var out []string
	for i := range pods {
		if pods[i].Ready && pods[i].Sidecar {
			out = append(out, pods[i].Name)
		}
	}
	sort.Strings(out)

	return out
}

// Probe implements Source. It is cheap: the pods are known, no pod is asked.
// A service without ready sidecars is a definite no, which is how a mesh in
// ambient mode reads.
func (s *Sidecar) Probe(_ context.Context, t Target) (ok bool, why string, err error) { //nolint:gocritic // a value is what the interface passes, and nothing changes it.
	switch {
	case s.Spec.Err != nil:
		return false, "", s.Spec.Err
	case s.Scraper == nil:
		return false, noSidecars, nil
	case !t.PodsKnown:
		return false, "", &PendingError{Why: "pods not known yet"}
	case len(sidecarPods(t.Pods)) == 0:
		return false, noSidecars, nil
	}

	return true, "", nil
}

// CanSpeakNow tells, at no cost, that the tier could speak for the target as
// it is now. What it says of a service changes with its pods: a no that was
// remembered does not hold once a sidecar is ready, see Strategy.
func (s *Sidecar) CanSpeakNow(t *Target) bool {
	return s.Spec.Err == nil && s.Scraper != nil && t.PodsKnown && len(sidecarPods(t.Pods)) > 0
}

// scraped is the outcome of reading one pod.
type scraped struct {
	pod string
	cur *counters
	err error
}

// Sample implements Source. Every sample scrapes the pods again, and the rates
// are the change of the counters since the sample before: the first one of a
// service has none to tell, and is pending.
func (s *Sidecar) Sample(ctx context.Context, t Target) flow.Sample { //nolint:gocritic // a value is what the interface passes, and nothing changes it.
	switch {
	case s.Scraper == nil:
		return noData(&t, flow.BasisRequests, "", noSidecars)
	case !t.PodsKnown:
		return pending(&t, flow.BasisRequests, sidecarSource, "pods not known yet")
	}
	ready := sidecarPods(t.Pods)
	if len(ready) == 0 {
		return noData(&t, flow.BasisRequests, "", noSidecars)
	}

	// A stable subset: the same pods are read next time, so that there is a
	// change of their counters to tell.
	subset, capped := ready, false
	if len(ready) > maxSidecarPods {
		subset, capped = ready[:maxSidecarPods], true
	}

	spec := s.Spec.Normalized()
	got := s.scrapeAll(ctx, &t, &spec, subset)
	measured, answered, cause := s.measure(&t, subset, got)

	if answered == 0 {
		return s.unanswered(&t, &spec, cause)
	}
	if len(measured) == 0 {
		return flow.Sample{
			Cluster: t.Cluster, Basis: flow.BasisRequests, State: flow.LanePending, Source: sidecarSource,
			Reason: measuring,
		}
	}

	smp := assemble(&t, len(ready), capped, measured)
	s.keep(&t, &smp)

	return smp
}

// keep remembers the last live sample of the service.
func (s *Sidecar) keep(t *Target, smp *flow.Sample) {
	s.mx.Lock()
	defer s.mx.Unlock()

	g := *smp
	g.Inbound, g.Errors, g.PerPod = maps.Clone(smp.Inbound), maps.Clone(smp.Errors), maps.Clone(smp.PerPod)
	s.stateLocked(t, s.now()).good = &g
}

// unanswered is the sample of a round in which no pod could be read: the last
// live one, as stale, while it is younger than what the lane keeps a reading
// for, else a failure that says why.
func (s *Sidecar) unanswered(t *Target, spec *client.TrafficSpec, cause string) flow.Sample {
	reason := sidecarSource + ": " + cause

	s.mx.Lock()
	defer s.mx.Unlock()

	now := s.now()
	st := s.stateLocked(t, now)
	// The bound the model keeps its last good sample for, when the target does
	// not say, so that the two never disagree.
	bound := t.StaleAfter
	if bound <= 0 {
		bound = 4 * spec.Interval
	}
	if g := st.good; g != nil && now.Sub(g.At) < bound {
		out := *g
		out.Inbound, out.Errors, out.PerPod = maps.Clone(g.Inbound), maps.Clone(g.Errors), maps.Clone(g.PerPod)
		out.Cluster, out.State, out.Reason, out.Source = t.Cluster, flow.LaneStale, reason, sidecarSource+" stale"

		return out
	}
	st.good = nil

	return flow.Sample{Cluster: t.Cluster, Basis: flow.BasisRequests, State: flow.LaneFailed, Source: sidecarSource, Reason: reason}
}

// scrapeAll reads the pods, a few at a time, within ctx.
func (s *Sidecar) scrapeAll(ctx context.Context, t *Target, spec *client.TrafficSpec, pods []string) []scraped {
	out := make([]scraped, len(pods))
	ctx = context.WithValue(ctx, filterKey{}, filterOf(spec))
	sem := make(chan struct{}, scrapeParallel)
	var wg sync.WaitGroup
	for i, pod := range pods {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			out[i] = scraped{pod: pod}
			out[i].cur, out[i].err = s.scrape(ctx, t, spec, pod)
		}()
	}
	wg.Wait()

	return out
}

// filterOf is the regular expression that picks the families out of the stats
// of a sidecar.
func filterOf(spec *client.TrafficSpec) string {
	m := spec.Metrics

	return regexp.QuoteMeta(m.Requests) + "|" + regexp.QuoteMeta(m.Duration)
}

func (s *Sidecar) scrape(ctx context.Context, t *Target, spec *client.TrafficSpec, pod string) (*counters, error) {
	rc, err := s.Scraper.Scrape(ctx, t.Service.Namespace, pod)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()

	at := s.now()
	lr := &io.LimitedReader{R: rc, N: maxScrapeBody + 1}
	cur, err := readCounters(lr, spec, t)
	if err != nil {
		return nil, err
	}
	if lr.N <= 0 {
		// Cut short: what is missing may be the series, and no rate of it is
		// better than one of a part.
		return nil, fmt.Errorf("stats over %d MiB: not read", maxScrapeBody>>20)
	}
	cur.at = at

	return cur, nil
}

// readCounters sums the requests and latency of the service out of the stats.
func readCounters(r io.Reader, spec *client.TrafficSpec, t *Target) (*counters, error) {
	m := spec.Metrics
	c := &counters{total: map[string]float64{}, errs: map[string]float64{}, buckets: map[float64]float64{}, series: map[uint64]float64{}}
	var overflow bool

	err := parseText(r, func(n string) bool { return n == m.Requests || n == m.Duration }, func(name string, l map[string]string, v float64) {
		if !(l["reporter"] == "destination" &&
			l["destination_service_namespace"] == t.Service.Namespace &&
			l["destination_service_name"] == t.Service.Name &&
			(t.Cluster.MeshID == "" || l["destination_cluster"] == t.Cluster.MeshID)) {
			return
		}
		if k := seriesKey(name, l); len(c.series) < maxSeries || hasKey(c.series, k) {
			c.series[k] += v
		} else {
			c.partial = true
		}
		if name == m.Duration {
			le, ok := parseBound(l["le"])
			if !ok {
				return
			}
			if _, has := c.buckets[le]; !has && len(c.buckets) >= maxBounds {
				overflow = true
				return
			}
			c.buckets[le] += v

			return
		}
		src := l["source_cluster"]
		if _, has := c.total[src]; !has && len(c.total) >= maxSources {
			overflow = true
			return
		}
		c.total[src] += v
		if code := l["response_code"]; len(code) == 3 && code[0] == '5' {
			c.errs[src] += v
		}
	})
	switch {
	case err != nil:
		return nil, err
	case overflow:
		return nil, errTooManySeries
	}

	return c, nil
}

// seriesKey names a series by its metric and labels, whatever their order.
func seriesKey(name string, l map[string]string) uint64 {
	keys := make([]string, 0, len(l))
	for k := range l {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := fnv.New64a()
	_, _ = io.WriteString(h, name)
	for _, k := range keys {
		_, _ = h.Write([]byte{0})
		_, _ = io.WriteString(h, k)
		_, _ = h.Write([]byte{0})
		_, _ = io.WriteString(h, l[k])
	}

	return h.Sum64()
}

func hasKey(m map[uint64]float64, k uint64) bool {
	_, ok := m[k]

	return ok
}

// measure keeps what the pods said and works out what they did since the last
// time. measured holds the pods that have a rate: a pod seen for the first time,
// or whose counters went down (the proxy restarted) has none this round. answered
// is how many pods answered at all, and cause why the others did not, the most
// common one.
func (s *Sidecar) measure(t *Target, subset []string, got []scraped) (measured map[string]*rates, answered int, cause string) {
	spec := s.Spec.Normalized()
	maxGap := 3 * spec.Window

	s.mx.Lock()
	defer s.mx.Unlock()

	now := s.now()
	st := s.stateLocked(t, now)
	// Pods that are not of the service any more are forgotten.
	keep := make(map[string]bool, len(subset))
	for _, p := range subset {
		keep[p] = true
	}
	for p := range st.pods {
		if !keep[p] {
			delete(st.pods, p)
		}
	}

	causes := map[string]int{}
	measured = make(map[string]*rates, len(got))
	for i := range got {
		g := &got[i]
		if g.err != nil {
			causes[flow.Reason(g.err)]++

			continue
		}
		answered++
		h := push(st.pods[g.pod], g.cur, spec.Window, maxGap)
		st.pods[g.pod] = h
		if len(h) < 2 {
			continue
		}
		if r, ok := rateOf(h[0], g.cur); ok {
			measured[g.pod] = r
		}
	}

	return measured, answered, commonest(causes)
}

// push adds a scrape to the history of a pod, and drops what is older than the
// window. A history that the new scrape does not follow, because a counter went
// down (the proxy restarted) or the last scrape is too old to tell anything of
// now, is dropped: what follows is all that is known.
func push(h []*counters, cur *counters, window, maxGap time.Duration) []*counters {
	if n := len(h); n > 0 {
		last := h[n-1]
		dt := cur.at.Sub(last.at)
		switch {
		case dt <= 0:
			// Not newer than what is kept: the history stands.
			return h
		case dt > maxGap:
			h = nil
		default:
			if _, ok := rateOf(last, cur); !ok {
				h = nil
			}
		}
	}
	h = append(h, cur)

	// The oldest scrape of the window is the first that is within it, or the
	// one before the newest if there is no other.
	cutoff := cur.at.Add(-window)
	i := 0
	for i < len(h) && h[i].at.Before(cutoff) {
		i++
	}
	if i == len(h)-1 && i > 0 {
		i--
	}
	h = h[i:]
	if len(h) > maxHistory {
		h = thin(h)
	}

	return h
}

// thin halves a history that is full: it keeps the oldest scrape, which is
// what the window is measured from, the newest, and every other one between.
// The window keeps its length, at half the detail, which only a reset needs.
func thin[T any](h []T) []T {
	out := h[:0:0]
	last := len(h) - 1
	for i := range h {
		if i == 0 || i == last || i%2 == 0 {
			out = append(out, h[i])
		}
	}

	return out
}

// stateLocked is what is kept of the service, and drops what has not been
// used for long, or in excess.
func (s *Sidecar) stateLocked(t *Target, now time.Time) *svcState {
	if s.seen == nil {
		s.seen = make(map[svcKey]*svcState)
	}
	for k, v := range s.seen {
		if now.Sub(v.used) > trackedFor {
			delete(s.seen, k)
		}
	}

	k := svcKey{t.Cluster.Name, t.Service}
	st := s.seen[k]
	if st == nil {
		for len(s.seen) >= maxTracked {
			var oldest svcKey
			var at time.Time
			for kk, v := range s.seen {
				if at.IsZero() || v.used.Before(at) {
					oldest, at = kk, v.used
				}
			}
			delete(s.seen, oldest)
		}
		st = &svcState{pods: map[string][]*counters{}}
		s.seen[k] = st
	}
	st.used = now

	return st
}

// commonest is the most common of the causes, the first in order if they tie.
func commonest(causes map[string]int) string {
	best, n := "", 0
	for c, k := range causes {
		if k > n || (k == n && c < best) {
			best, n = c, k
		}
	}

	return best
}

// rateOf is what a pod did per second between two scrapes of its counters. A
// counter that went down is a proxy that restarted: it is not a rate, and
// nothing of the pod is told this round.
func rateOf(prev, cur *counters) (*rates, bool) {
	dt := cur.at.Sub(prev.at).Seconds()
	if dt <= 0 {
		return nil, false
	}
	// Each series first: requests answered one way can make up, in the sum,
	// for those answered another that started over.
	if !prev.partial && !cur.partial {
		for k, before := range prev.series {
			if after, ok := cur.series[k]; !ok || after < before {
				return nil, false
			}
		}
	}
	r := &rates{at: cur.at, total: map[string]float64{}, errs: map[string]float64{}, buckets: map[float64]float64{}}

	delta := func(dst map[string]float64, before, after map[string]float64) bool {
		for k, v := range after {
			d := v - before[k]
			if d < 0 {
				return false
			}
			dst[k] = d / dt
		}
		// A series that is gone is a counter that went down to nothing.
		for k := range before {
			if _, ok := after[k]; !ok {
				return false
			}
		}

		return true
	}
	if !delta(r.total, prev.total, cur.total) || !delta(r.errs, prev.errs, cur.errs) {
		return nil, false
	}
	for le, v := range cur.buckets {
		d := v - prev.buckets[le]
		if d < 0 {
			return nil, false
		}
		r.buckets[le] = d / dt
	}
	for le := range prev.buckets {
		if _, ok := cur.buckets[le]; !ok {
			return nil, false
		}
	}

	return r, true
}

// assemble sums the pods that were measured into the sample of the lane, and
// scales it to the pods that were not, which are told by its source.
func assemble(t *Target, ready int, capped bool, measured map[string]*rates) flow.Sample {
	s := flow.Sample{
		Cluster: t.Cluster,
		Basis:   flow.BasisRequests,
		State:   flow.LaneLive,
		Source:  sidecarSource,
		Inbound: map[string]float64{},
		Errors:  map[string]float64{},
		PerPod:  make(map[string]float64, len(measured)),
	}
	// The sample is as old as the oldest of the pods it is made of.
	for _, r := range measured {
		if s.At.IsZero() || r.at.Before(s.At) {
			s.At = r.at
		}
	}
	if n := len(measured); n < ready {
		sep := " "
		if capped {
			sep = " ~"
		}
		s.Source = fmt.Sprintf("%s%s%d/%s", sidecarSource, sep, n, compact(ready))
	}
	scale := float64(ready) / float64(len(measured))

	hist := map[float64]float64{}
	for pod, r := range measured {
		var sum float64
		for src, v := range r.total {
			s.Inbound[src] += v * scale
			sum += v
		}
		for src, v := range r.errs {
			s.Errors[src] += v * scale
		}
		for le, v := range r.buckets {
			hist[le] += v
		}
		s.PerPod[pod] = sum
	}
	if v, ok := quantile(0.5, hist); ok {
		s.P50 = flow.Some(v)
	}
	if v, ok := quantile(0.99, hist); ok {
		s.P99 = flow.Some(v)
	}

	return s
}

// compact writes a count in three characters at most, so that the source of a
// lane fits its column: 212, 4k, 12k, and 99k for anything over.
func compact(n int) string {
	switch {
	case n < 1000:
		return strconv.Itoa(n)
	case n < 99000:
		return strconv.Itoa(n/1000) + "k"
	}

	return "99k"
}

// parseBound reads the le label of a bucket.
func parseBound(s string) (float64, bool) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) {
		return 0, false
	}

	return f, true
}
