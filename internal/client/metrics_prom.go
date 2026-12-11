// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
	"golang.org/x/sync/singleflight"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/cache"
	mv1beta1 "k8s.io/metrics/pkg/apis/metrics/v1beta1"
)

const (
	promCacheSize = 256
	// failedPrefix keys the recent failure of a query in the cache.
	failedPrefix = "!"
)

// clustersQuery counts the clusters a Prometheus holds series of.
const clustersQuery = `count(count by (cluster) (up))`

var errMatchersRequired = errors.New("matchers required: series from several clusters")

type cacheEntry struct {
	vec prom.Vector
	err error
	at  time.Time
}

// promQuerier runs queries through a cache and joins identical ones in flight.
type promQuerier struct {
	client *prom.Client
	spec   *MetricsSpec
	cache  *cache.LRUExpireCache
	flight singleflight.Group
}

func newPromQuerier(d prom.Doer, spec *MetricsSpec) *promQuerier {
	return &promQuerier{
		client: prom.New(d, spec.Timeout),
		spec:   spec,
		cache:  cache.NewLRUExpireCache(promCacheSize),
	}
}

// query returns the answer to q. An answer fresher than maxAge (the TTL when
// maxAge is not positive) is returned as is. Otherwise the query runs, and a
// caller waits for it no longer than spec.Wait (or half the time left on ctx):
// past that, the last good answer is returned with the reason it is not a
// fresh one in Stale, or when there is none the error is ErrMetricsPending.
// The query goes on to fill the cache.
func (p *promQuerier) query(ctx context.Context, q string, maxAge time.Duration) (Answer, error) {
	if maxAge <= 0 {
		maxAge = p.spec.TTL
	}

	var (
		last, failed *cacheEntry
		err          error
	)
	// The cache keeps an entry from the moment the response came in, which is
	// later than the moment it is stamped with: its age is checked here.
	if v, ok := p.cache.Get(q); ok && time.Since(v.(*cacheEntry).at) < p.spec.StaleAfter {
		last = v.(*cacheEntry)
	}
	// A failure is forgotten on the next success, so one that is remembered is
	// newer than the answer: the answer is not fresh, however young it is.
	if v, ok := p.cache.Get(failedPrefix + q); ok {
		failed = v.(*cacheEntry)
	}
	if last != nil && failed == nil && time.Since(last.at) < maxAge {
		return Answer{Vec: last.vec, At: last.at}, nil
	}

	// A failure is retried once the caller's max age has passed, or a fast
	// poller would not see the source recover.
	if failed != nil && time.Since(failed.at) < maxAge {
		err = failed.err
	} else {
		var e *cacheEntry
		if e, err = p.wait(ctx, q); err == nil {
			// A response that took longer than answers are kept for is not
			// one to serve, as the newest or as the last good one.
			if time.Since(e.at) < p.spec.StaleAfter {
				return Answer{Vec: e.vec, At: e.at}, nil
			}
			last, err = nil, errSlowAnswer
		}
	}
	if last != nil && !errors.Is(err, errMatchersRequired) {
		return Answer{Vec: last.vec, At: last.at, Stale: err}, nil
	}

	return Answer{}, err
}

// wait joins or starts the query and waits for it within the wait budget.
func (p *promQuerier) wait(ctx context.Context, q string) (*cacheEntry, error) {
	ch := p.flight.DoChan(q, func() (any, error) {
		qctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.spec.Timeout)
		defer cancel()

		// The answer is as old as the request: a slow response is not a fresh one.
		asked := time.Now()
		vec, _, err := p.client.Instant(qctx, q, time.Time{})
		if err != nil {
			p.cache.Add(failedPrefix+q, &cacheEntry{err: err, at: time.Now()}, p.spec.StaleAfter)
			return nil, err
		}
		p.cache.Remove(failedPrefix + q)
		e := &cacheEntry{vec: vec, at: asked}
		p.cache.Add(q, e, p.spec.StaleAfter)

		return e, nil
	})

	budget := p.spec.Wait
	if dl, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(dl)/2)
	}
	t := time.NewTimer(budget)
	defer t.Stop()

	select {
	case r := <-ch:
		if r.Err != nil {
			return nil, r.Err
		}
		return r.Val.(*cacheEntry), nil
	case <-t.C:
		return nil, ErrMetricsPending
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// promBackend serves metrics out of a Prometheus compatible API.
type promBackend struct {
	conn     Connection
	spec     *MetricsSpec
	q        *promQuerier
	disc     *discoverer
	fallback MetricsBackend
	status   *statusTracker
	err      error
}

// checkClusters refuses series of several clusters, unless matchers pick one.
// It is the batch that asks for it, not the cache: the same answer is fine for
// a query that tells clusters apart itself.
func (b *promBackend) checkClusters(vec prom.Vector) error {
	if b.spec.Matchers != "" {
		return nil
	}
	var seen string
	for i := range vec {
		c := vec[i].Labels["cluster"]
		if c == "" {
			continue
		}
		if seen != "" && c != seen {
			return errMatchersRequired
		}
		seen = c
	}

	return nil
}

func newPromBackend(c Connection, spec *MetricsSpec, fallback MetricsBackend, st *statusTracker) *promBackend {
	b := &promBackend{conn: c, spec: spec.normalized(), status: st, err: spec.Err}
	if b.spec.Fallback {
		b.fallback = fallback
	}

	var d prom.Doer
	if b.err == nil {
		d, b.err = b.doer()
	}
	if b.err != nil {
		d = failedDoer{b.err}
	}
	b.q = newPromQuerier(d, b.spec)

	return b
}

// doer validates the spec and returns the transport it asks for.
func (b *promBackend) doer() (prom.Doer, error) {
	s := b.spec
	if s.Kind != PrometheusKind {
		return nil, fmt.Errorf("unsupported metrics source type %q", s.Kind)
	}
	if err := prom.ValidMatchers(s.Matchers); err != nil {
		return nil, err
	}

	switch {
	case s.Discover && (s.URL != "" || s.Service != nil):
		return nil, errors.New("discover can't be combined with a url or a service")
	case s.Discover:
		b.disc = &discoverer{conn: b.conn, prefix: s.PathPrefix}
		return &discoverDoer{d: b.disc}, nil
	case s.URL != "" && s.Service != nil:
		return nil, errors.New("set either a url or a service, not both")
	case s.URL != "":
		return newURLDoer(s)
	case s.Service != nil:
		if s.Service.Namespace == "" || s.Service.Name == "" {
			return nil, errors.New("a service needs a namespace and a name")
		}
		return &serviceDoer{conn: b.conn, ref: *s.Service, prefix: s.PathPrefix}, nil
	default:
		return nil, errors.New("set a url or a service")
	}
}

// failedDoer fails every request with a misconfiguration.
type failedDoer struct{ err error }

func (d failedDoer) Get(context.Context, string, url.Values) ([]byte, error) { return nil, d.err }

// Kind implements MetricsBackend.
func (*promBackend) Kind() MetricsKind { return PrometheusKind }

// Describe implements MetricsBackend.
func (b *promBackend) Describe() string {
	switch {
	case b.disc != nil:
		if ref := b.disc.found(); ref != nil {
			return "prometheus (discovered " + ref.String() + ")"
		}
		return "prometheus (discovering)"
	case b.spec.Service != nil:
		return "prometheus " + b.spec.Service.String()
	case b.spec.URL != "":
		return "prometheus " + redactedURL(b.spec.URL)
	default:
		return string(PrometheusKind)
	}
}

// Available implements MetricsBackend. A misconfigured source is available:
// it is there to fail visibly.
func (*promBackend) Available() bool { return true }

// CanReadNodes implements MetricsBackend. Queries aren't bound to the user's access to nodes.
func (*promBackend) CanReadNodes() bool { return true }

// Query implements QueryBackend.
func (b *promBackend) Query(ctx context.Context, q string) (prom.Vector, error) {
	// Guarded: a caller that tells clusters apart itself says so with a batch.
	aa, err := b.batch(ctx, Batch{}, q)
	if err != nil {
		return nil, err
	}

	return aa[0].Vec, nil
}

// queryRange runs a range query through the backend's transport.
func (b *promBackend) queryRange(ctx context.Context, q string, start, end time.Time, step time.Duration) (prom.Matrix, []string, error) {
	if b.err != nil {
		return nil, nil, b.wrap(b.err)
	}
	// As an instant query is: a source of several clusters with no matchers
	// to tell them apart would answer for all of them under the name of one.
	if b.spec.Matchers == "" {
		if _, _, err := b.run(ctx, 0, true); err != nil {
			return nil, nil, b.wrap(err)
		}
	}
	m, warns, err := b.q.client.Range(ctx, q, start, end, step)
	if err != nil {
		return nil, nil, b.wrap(err)
	}

	return m, warns, nil
}

// batch runs the queries together and settles the status once for all of
// them: queries that each settled it would leave it to the last to finish, and
// a fresh answer could hide a stale or failed one. It never falls back to
// metrics-server, which has no answer to a query.
func (b *promBackend) batch(ctx context.Context, o Batch, qq ...string) ([]Answer, error) {
	if b.err != nil {
		err := b.wrap(b.err)
		b.status.set(MetricsFailed, err)
		return nil, err
	}

	aa, stale, err := b.run(ctx, o.MaxAge, !o.MixedClusters, qq...)
	switch {
	case err == nil && stale == nil:
		b.status.set(MetricsOK, nil)
	case err == nil:
		b.status.set(MetricsStale, b.wrap(stale))
		for i := range aa {
			if aa[i].Stale != nil {
				aa[i].Stale = b.wrap(aa[i].Stale)
			}
		}
	case errors.Is(err, ErrMetricsPending):
		// Nothing to hand out yet. The status stays what it was, unless one of
		// the queries is already known to be served stale.
		if stale != nil {
			b.status.set(MetricsStale, b.wrap(stale))
		}
		return nil, b.wrap(err)
	default:
		err = b.wrap(err)
		b.status.set(MetricsFailed, err)
		return nil, err
	}

	return aa, nil
}

func (b *promBackend) wrap(err error) error {
	n := b.spec.Name
	if n == "" {
		n = "prometheus"
	}
	msg := "metrics source " + n
	if c := activeContext(b.conn); c != "" {
		msg += " on " + fmt.Sprintf("%q", c)
	}

	return fmt.Errorf("%s: %w", msg, err)
}

func activeContext(c Connection) string {
	if c == nil {
		return ""
	}
	if a, ok := c.(*APIClient); ok && (a.config == nil || a.config.Flags() == nil) {
		return ""
	}

	return c.ActiveContext()
}

// FetchNodesMetrics implements MetricsBackend.
func (b *promBackend) FetchNodesMetrics(ctx context.Context) (*mv1beta1.NodeMetricsList, error) {
	out := new(mv1beta1.NodeMetricsList)
	err := b.serve(func() (stale, err error) {
		aa, stale, err := b.run(ctx, 0, true,
			b.spec.Queries.BuildNodeCPU(b.spec.Matchers, b.spec.RateWindow),
			b.spec.Queries.BuildNodeMEM(b.spec.Matchers))
		if err == nil {
			out = b.nodesList(aa[0].Vec, aa[1].Vec)
		}

		return stale, err
	}, func() (err error) {
		out, err = b.fallback.FetchNodesMetrics(ctx)
		return err
	})

	return out, err
}

// FetchPodsMetrics implements MetricsBackend.
func (b *promBackend) FetchPodsMetrics(ctx context.Context, ns string) (*mv1beta1.PodMetricsList, error) {
	if ns == NamespaceAll {
		ns = BlankNamespace
	}

	out := new(mv1beta1.PodMetricsList)
	err := b.serve(func() (stale, err error) {
		aa, stale, err := b.run(ctx, 0, true,
			b.spec.Queries.BuildPodCPU(ns, b.spec.Matchers, b.spec.RateWindow),
			b.spec.Queries.BuildPodMEM(ns, b.spec.Matchers))
		if err == nil {
			out = b.podsList(aa[0].Vec, aa[1].Vec)
		}

		return stale, err
	}, func() (err error) {
		out, err = b.fallback.FetchPodsMetrics(ctx, ns)
		return err
	})

	return out, err
}

// run runs the queries concurrently, so a refresh waits for the slowest one
// only. Unless matchers scope the source to a cluster, it also checks that the
// source doesn't mix several. stale is the reason the answer isn't a fresh one.
func (b *promBackend) run(ctx context.Context, maxAge time.Duration, guard bool, qq ...string) (aa []Answer, stale, err error) {
	n := len(qq)
	if guard && b.spec.Matchers == "" {
		qq = append(qq[:n:n], clustersQuery)
	}
	var (
		wg      sync.WaitGroup
		answers = make([]Answer, len(qq))
		stales  = make([]error, len(qq))
		failure = make([]error, len(qq))
	)
	for i := range qq {
		wg.Go(func() {
			answers[i], failure[i] = b.q.query(ctx, qq[i], maxAge)
			stales[i] = answers[i].Stale
		})
	}
	wg.Wait()
	// Ages are settled once the slowest query is in: an answer that was young
	// enough when it was picked may have aged past what was asked for while
	// the others were waited on, and a slow response is born that old.
	if maxAge <= 0 {
		maxAge = b.spec.TTL
	}
	for i := range answers {
		if failure[i] == nil && stales[i] == nil && time.Since(answers[i].At) >= maxAge {
			answers[i].Stale = errSlowAnswer
			stales[i] = errSlowAnswer
		}
	}
	if err := worstErr(failure...); err != nil {
		// What is known of the answers that did come goes with a pending
		// batch: the status must not stay healthy over a refresh that failed.
		if errors.Is(err, ErrMetricsPending) {
			return nil, firstErr(stales...), err
		}
		return nil, nil, err
	}
	if n < len(qq) && len(answers[n].Vec) > 0 && answers[n].Vec[0].Value > 1 {
		return nil, nil, errMatchersRequired
	}
	if n < len(qq) && stales[n] != nil {
		// The guard is what was last known of the source, not what it holds
		// now: the answers it vouches for are no fresher than it is, and no
		// younger.
		for i := range answers[:n] {
			if answers[i].Stale == nil {
				answers[i].Stale = stales[n]
			}
			if answers[n].At.Before(answers[i].At) {
				answers[i].At = answers[n].At
			}
		}
	}
	if guard {
		for i := range answers[:n] {
			if err := b.checkClusters(answers[i].Vec); err != nil {
				return nil, nil, err
			}
		}
	}

	return answers[:n], firstErr(stales...), nil
}

// serve runs fetch and settles the status. A source that fails is replaced by
// the fallback, when there is one that can serve.
func (b *promBackend) serve(fetch func() (stale, err error), fb func() error) error {
	if b.err != nil {
		err := b.wrap(b.err)
		b.status.set(MetricsFailed, err)
		return err
	}

	stale, err := fetch()
	switch {
	case err == nil && stale == nil:
		b.status.set(MetricsOK, nil)
		return nil
	case err == nil:
		b.status.set(MetricsStale, b.wrap(stale))
		return nil
	case errors.Is(err, ErrMetricsPending):
		return err
	}

	cause := b.wrap(err)
	// A source that needs configuring isn't hidden behind metrics-server.
	if errors.Is(err, errMatchersRequired) || b.fallback == nil || !b.fallback.Available() {
		b.status.set(MetricsFailed, cause)
		return cause
	}
	if ferr := fb(); ferr != nil {
		cause = fmt.Errorf("%w; metrics-server: %w", cause, ferr)
		b.status.set(MetricsFailed, cause)
		return cause
	}
	b.status.set(MetricsFallback, cause)

	return nil
}

// worstErr returns the first failure, and a query that is only pending when
// none failed: what is known to be broken is not hidden by what is not known yet.
func worstErr(ee ...error) error {
	var pending error
	for _, e := range ee {
		switch {
		case e == nil:
		case errors.Is(e, ErrMetricsPending):
			pending = cmp.Or(pending, e)
		default:
			return e
		}
	}

	return pending
}

func firstErr(ee ...error) error {
	for _, e := range ee {
		if e != nil {
			return e
		}
	}

	return nil
}

type containerKey struct{ ns, pod string }

type containerUsage struct {
	cpu, mem   float64
	hasC, hasM bool
	at         time.Time
}

func (b *promBackend) podsList(cpu, mem prom.Vector) *mv1beta1.PodMetricsList {
	l := b.spec.Labels
	pods := map[containerKey]map[string]*containerUsage{}
	add := func(vec prom.Vector, set func(u *containerUsage, v float64)) {
		for i := range vec {
			s := &vec[i]
			ns, pod, c := s.Labels[l.Namespace], s.Labels[l.Pod], s.Labels[l.Container]
			if ns == "" || pod == "" || c == "" {
				continue
			}
			k := containerKey{ns, pod}
			if pods[k] == nil {
				pods[k] = map[string]*containerUsage{}
			}
			u := pods[k][c]
			if u == nil {
				u = &containerUsage{}
				pods[k][c] = u
			}
			set(u, s.Value)
			if s.At.After(u.at) {
				u.at = s.At
			}
		}
	}
	add(cpu, func(u *containerUsage, v float64) { u.cpu, u.hasC = v, true })
	add(mem, func(u *containerUsage, v float64) { u.mem, u.hasM = v, true })

	keys := make([]containerKey, 0, len(pods))
	for k := range pods {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b containerKey) int {
		return strings.Compare(a.ns+"/"+a.pod, b.ns+"/"+b.pod)
	})

	list := &mv1beta1.PodMetricsList{Items: make([]mv1beta1.PodMetrics, 0, len(keys))}
	for _, k := range keys {
		names := make([]string, 0, len(pods[k]))
		for n := range pods[k] {
			names = append(names, n)
		}
		slices.Sort(names)

		pm := mv1beta1.PodMetrics{
			ObjectMeta: metav1.ObjectMeta{Namespace: k.ns, Name: k.pod},
			Window:     metav1.Duration{Duration: b.spec.RateWindow},
		}
		complete := true
		for _, n := range names {
			u := pods[k][n]
			if !u.hasC || !u.hasM {
				complete = false
				break
			}
			pm.Containers = append(pm.Containers, mv1beta1.ContainerMetrics{Name: n, Usage: usage(u.cpu, u.mem)})
			if u.at.After(pm.Timestamp.Time) {
				pm.Timestamp = metav1.NewTime(u.at)
			}
		}
		// Partial data is never shown as a low number.
		if complete {
			list.Items = append(list.Items, pm)
		}
	}

	return list
}

func (b *promBackend) nodesList(cpu, mem prom.Vector) *mv1beta1.NodeMetricsList {
	type nodeUsage struct {
		cpu, mem   float64
		hasC, hasM bool
		at         time.Time
	}
	nodes := map[string]*nodeUsage{}
	add := func(vec prom.Vector, set func(u *nodeUsage, v float64)) {
		for i := range vec {
			n := vec[i].Labels[b.spec.Labels.Node]
			if n == "" {
				continue
			}
			if nodes[n] == nil {
				nodes[n] = &nodeUsage{}
			}
			set(nodes[n], vec[i].Value)
			if vec[i].At.After(nodes[n].at) {
				nodes[n].at = vec[i].At
			}
		}
	}
	add(cpu, func(u *nodeUsage, v float64) { u.cpu, u.hasC = v, true })
	add(mem, func(u *nodeUsage, v float64) { u.mem, u.hasM = v, true })

	names := make([]string, 0, len(nodes))
	for n := range nodes {
		names = append(names, n)
	}
	slices.Sort(names)

	list := &mv1beta1.NodeMetricsList{Items: make([]mv1beta1.NodeMetrics, 0, len(names))}
	for _, n := range names {
		u := nodes[n]
		if !u.hasC || !u.hasM {
			continue
		}
		list.Items = append(list.Items, mv1beta1.NodeMetrics{
			ObjectMeta: metav1.ObjectMeta{Name: n},
			Timestamp:  metav1.NewTime(u.at),
			Window:     metav1.Duration{Duration: b.spec.RateWindow},
			Usage:      usage(u.cpu, u.mem),
		})
	}

	return list
}

// usage converts cores and bytes to quantities.
func usage(cores, bytes float64) v1.ResourceList {
	return v1.ResourceList{
		v1.ResourceCPU:    *resource.NewMilliQuantity(int64(math.Round(cores*1000)), resource.DecimalSI),
		v1.ResourceMemory: *resource.NewQuantity(int64(math.Round(bytes)), resource.BinarySI),
	}
}

// redactedURL hides the password of a URL that carries user info.
func redactedURL(s string) string {
	u, err := url.Parse(s)
	if err != nil {
		return s
	}

	return u.Redacted()
}
