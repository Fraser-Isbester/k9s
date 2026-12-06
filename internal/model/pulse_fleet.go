// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/slogs"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

const (
	// pulseFetchers is the number of clusters a pulse reads at once.
	pulseFetchers = 8
	// pulseMetricsRate is how often the load of the fleet is sampled. The
	// sparklines read one sample per minute.
	pulseMetricsRate = time.Minute
	// pulseRetry is how soon a fleet that is still connecting is read again.
	pulseRetry = 2 * time.Second
	// pulseResample is the least time between two samples of the load when a
	// cluster that joins the sums brings the next one forward: a cluster that
	// flaps does not make the fleet sample its load every few seconds.
	pulseResample = 15 * time.Second
	// pulseLoadRetries is how many times in a row a sample of the load is
	// taken again because a cluster was late for it.
	pulseLoadRetries = 3
	// pulseHistory is how much of the load series is shown again when the view
	// comes back.
	pulseHistory = time.Hour
)

// The tags of a point of the load of a fleet tell how many of the clusters in
// the pulse report it.
const (
	TagReport  = "reported"
	TagCovered = "covered"
)

// ClustersChan carries how the clusters of a fleet contributed to a pulse.
type ClustersChan chan []ClusterStatus

// LoadFn reads the load of a cluster: the usage over the allocatable of its
// nodes, or of the pods of a namespace. It fails for a cluster that has no
// metrics.
type LoadFn func(ctx context.Context, s *fleet.Session, ns string) (client.ClusterMetrics, error)

// pulseKey tells what a load series is about.
type pulseKey struct{ pin, ns string }

// pulseFleet gathers the pulse of a fleet, or of one of its members.
type pulseFleet struct {
	fl      *fleet.Fleet
	pin     string
	timeout time.Duration
	load    LoadFn

	mx      sync.Mutex
	key     pulseKey
	history []dao.Point
}

// sessions returns the sessions to read, and the clusters that never got a
// session: they are part of the fleet, though they can't be read.
func (f *pulseFleet) sessions() (ss []*fleet.Session, skipped []ClusterStatus) {
	all := f.fl.Sessions()
	if f.pin != "" {
		for _, s := range all {
			if string(s.Name()) == f.pin {
				return []*fleet.Session{s}, nil
			}
		}

		return nil, []ClusterStatus{{
			Cluster: f.pin,
			State:   ClusterFailed,
			Err:     fmt.Errorf("unknown cluster %q", f.pin),
		}}
	}

	sk := f.fl.Skipped()
	names := make([]string, 0, len(sk))
	for n := range sk {
		names = append(names, n)
	}
	slices.Sort(names)
	for _, n := range names {
		skipped = append(skipped, ClusterStatus{Cluster: n, State: ClusterFailed, Err: errors.New(sk[n])})
	}

	return all, skipped
}

// clusterPulse is what a cluster contributes to a pulse.
type clusterPulse struct {
	points []HealthPoint
	load   *client.ClusterMetrics
	// loadPending is true if the load did not come in time: it is on its way,
	// which is not the same as a cluster that has none to tell.
	loadPending bool
	err         error
}

// gather reads the health of every pulse resource on a cluster, within the
// deadline. A cluster that fails on any of them contributes nothing: a sum with
// a cluster half in is of no use. The load is read after, and may be missing
// without the cluster being left out.
func (f *pulseFleet) gather(ctx context.Context, s *fleet.Session, ns string, withLoad bool) clusterPulse {
	factory := s.Factory()
	if s.Health() != fleet.Ready || factory == nil {
		err := s.Err()
		if err == nil {
			err = errNotReady
		}

		return clusterPulse{err: err}
	}

	cctx, cancel := context.WithTimeout(ctx, f.timeout)
	defer cancel()
	cctx = context.WithValue(cctx, internal.KeyFactory, factory)
	cctx = context.WithValue(cctx, internal.KeyWithMetrics, false)

	type loaded struct {
		mx  client.ClusterMetrics
		err error
	}
	health, load := make(chan clusterPulse, 1), make(chan loaded, 1)
	go func() {
		pts, err := checkAll(cctx, factory, ns)
		health <- clusterPulse{points: pts, err: err}
		if err != nil || !withLoad {
			load <- loaded{err: errors.New("not read")}
			return
		}
		mx, err := f.load(cctx, s, ns)
		load <- loaded{mx: mx, err: err}
	}()

	var out clusterPulse
	select {
	case out = <-health:
	case <-cctx.Done():
		return clusterPulse{err: fmt.Errorf("pulse timed out: %w", cctx.Err())}
	}
	if out.err != nil || !withLoad {
		return out
	}
	select {
	case l := <-load:
		if l.err == nil {
			out.load = &l.mx
		}
		out.loadPending = errors.Is(l.err, client.ErrMetricsPending) || errors.Is(l.err, context.DeadlineExceeded)
	case <-cctx.Done():
		out.loadPending = ctx.Err() == nil
	}

	return out
}

// checkAll counts every pulse resource of a cluster. A resource the cluster
// does not serve counts for nothing.
func checkAll(ctx context.Context, f dao.Factory, ns string) ([]HealthPoint, error) {
	pts := make([]HealthPoint, 0, len(PulseGVRs))
	for _, gvr := range PulseGVRs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		pt, err := checkResource(ctx, f, ns, gvr)
		switch {
		case err == nil:
		case apierrors.IsNotFound(err):
			pt = HealthPoint{GVR: gvr}
		default:
			return nil, fmt.Errorf("%s: %w", gvr.R(), err)
		}
		pts = append(pts, pt)
	}

	return pts, nil
}

// sums is what a round of a pulse adds up to.
type sums struct {
	points   []HealthPoint
	statuses []ClusterStatus
	// load is nil if no cluster reports one.
	load *client.ClusterMetrics
	// reported is the number of clusters in load, out of the covered ones.
	reported, covered int
	// connecting is true if a cluster is still being dialed.
	connecting bool
	// loadPending is true if the load of a cluster was asked for and did not
	// come in time: the sum is short of it.
	loadPending bool
}

// cycle reads the clusters at once, a few at a time, and sums what they
// report. The clusters are told apart by their status: only the ones that are
// OK are in the sums.
func (f *pulseFleet) cycle(ctx context.Context, ns string, withLoad bool) *sums {
	ss, skipped := f.sessions()
	results := make([]clusterPulse, len(ss))
	sem := make(chan struct{}, pulseFetchers)
	var wg sync.WaitGroup
	for i, s := range ss {
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				results[i] = clusterPulse{err: ctx.Err()}
				return
			}
			results[i] = f.gather(ctx, s, ns, withLoad)
		}()
	}
	wg.Wait()

	now := time.Now()
	out := &sums{
		points:   make([]HealthPoint, len(PulseGVRs)),
		statuses: make([]ClusterStatus, 0, len(ss)+len(skipped)),
	}
	for i, gvr := range PulseGVRs {
		out.points[i].GVR = gvr
	}
	var total client.ClusterMetrics
	for i, s := range ss {
		r := &results[i]
		st := ClusterStatus{Cluster: string(s.Name()), Err: r.err}
		if r.err != nil {
			st.State = ClusterFailed
			out.connecting = out.connecting || s.Health() == fleet.Connecting
			slog.Debug("Pulse of cluster failed", slogs.Cluster, st.Cluster, slogs.Error, r.err)
			out.statuses = append(out.statuses, st)
			continue
		}
		st.State, st.FetchedAt = ClusterOK, now
		out.statuses = append(out.statuses, st)
		out.covered++
		for j := range r.points {
			out.points[j].Total += r.points[j].Total
			out.points[j].Faults += r.points[j].Faults
		}
		out.loadPending = out.loadPending || r.loadPending
		if r.load != nil {
			total.Add(r.load)
			out.reported++
		}
	}
	out.statuses = append(out.statuses, skipped...)
	if out.reported > 0 {
		out.load = &total
	}

	return out
}

// loadPoint turns the load of a fleet into a point of the series: CPU in
// millicores and memory in megabytes, as the recorder of a cluster does.
func loadPoint(at time.Time, r *sums) dao.Point {
	mx := r.load

	return dao.Point{
		Time: at,
		Tags: map[string]string{
			"type":     "fleet",
			TagReport:  strconv.Itoa(r.reported),
			TagCovered: strconv.Itoa(r.covered),
		},
		Value: client.NodeMetrics{
			CurrentMetrics: client.CurrentMetrics{
				CurrentCPU: mx.UsedCPU,
				CurrentMEM: client.ToMB(mx.UsedMEM),
			},
			AllocatableCPU: mx.AllocCPU,
			AllocatableMEM: client.ToMB(mx.AllocMEM),
		},
	}
}

func (f *pulseFleet) snapshot() (pulseKey, []dao.Point) {
	f.mx.Lock()
	defer f.mx.Unlock()

	return f.key, slices.Clone(f.history)
}

// remember keeps a point of the load series, and returns the series to show
// again. A series that is about something else than the previous one starts over.
func (f *pulseFleet) remember(ns string, pt *dao.Point) []dao.Point {
	f.mx.Lock()
	defer f.mx.Unlock()

	if key := (pulseKey{pin: f.pin, ns: ns}); key != f.key {
		f.key, f.history = key, nil
	}
	if pt != nil {
		f.history = append(f.history, *pt)
	}
	cutoff := time.Now().Add(-pulseHistory)
	f.history = slices.DeleteFunc(f.history, func(p dao.Point) bool { return p.Time.Before(cutoff) })

	return slices.Clone(f.history)
}

// watch gathers the pulse every pulseRate until the context is done.
func (f *pulseFleet) watch(ctx context.Context, ns string) (HealthChan, dao.MetricsChan, ClustersChan) {
	hc, mc, cc := make(HealthChan, len(PulseGVRs)), make(dao.MetricsChan, 2), make(ClustersChan, 1)

	go func() {
		defer close(hc)
		defer close(mc)
		defer close(cc)

		if past := f.remember(ns, nil); len(past) > 0 {
			select {
			case mc <- past:
			case <-ctx.Done():
				return
			}
		}
		var (
			prev    []ClusterStatus
			sampled time.Time
			// short counts the samples in a row that a cluster was late for.
			short int
			// measured holds the clusters the last sample of the load read.
			measured map[string]struct{}
			// early is set when the next sample was brought forward.
			early bool
		)
		for {
			withLoad := time.Since(sampled) >= pulseMetricsRate
			r := f.cycle(ctx, ns, withLoad)
			if ctx.Err() != nil {
				return
			}
			// A sample that is short of a cluster whose load is on its way is
			// taken again soon, or the pulse would show the fleet without it
			// until the next sample. A source that stays late is left to the
			// usual rate.
			again := withLoad && r.loadPending && short < pulseLoadRetries
			at := time.Now()
			switch {
			case again:
				short++
			case withLoad:
				sampled, short, measured, early = at, 0, okClusters(r.statuses), false
			case !early && joined(measured, r.statuses):
				// A cluster that was out when the load was sampled is back:
				// the sample is of a fleet without it, and the next one is
				// not waited for. Once brought forward it stays where it is:
				// sampled no longer tells when the last sample was.
				// Not before pulseResample after the last one.
				next := sampled.Add(pulseResample)
				if next.Before(at) {
					next = at
				}
				sampled, early = next.Add(-pulseMetricsRate), true
			}

			if !sameStatuses(prev, r.statuses) {
				prev = r.statuses
				select {
				case cc <- r.statuses:
				case <-ctx.Done():
					return
				}
			}
			for _, pt := range r.points {
				select {
				case hc <- pt:
				case <-ctx.Done():
					return
				}
			}
			// A sample that is taken again is not shown: the series has a
			// point per sample, and one that is short would be a point of its
			// own, seconds before the whole one.
			if r.load != nil && !again {
				pt := loadPoint(at, r)
				f.remember(ns, &pt)
				select {
				case mc <- dao.TimeSeries{pt}:
				case <-ctx.Done():
					return
				}
			}

			wait := pulseRate
			if r.connecting || again || early {
				wait = pulseRetry
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
		}
	}()

	return hc, mc, cc
}

// okClusters returns the clusters that are in the sums.
func okClusters(ss []ClusterStatus) map[string]struct{} {
	out := make(map[string]struct{}, len(ss))
	for i := range ss {
		if ss[i].State == ClusterOK {
			out[ss[i].Cluster] = struct{}{}
		}
	}

	return out
}

// joined tells if a cluster is in the sums that is not one of had.
func joined(had map[string]struct{}, ss []ClusterStatus) bool {
	for i := range ss {
		if _, ok := had[ss[i].Cluster]; !ok && ss[i].State == ClusterOK {
			return true
		}
	}

	return false
}

func sameStatuses(a, b []ClusterStatus) bool {
	return slices.EqualFunc(a, b, func(x, y ClusterStatus) bool { return x.same(&y) })
}

// defaultLoad reads the load of a cluster with its own connection.
func defaultLoad(ctx context.Context, s *fleet.Session, ns string) (client.ClusterMetrics, error) {
	var mx client.ClusterMetrics
	conn, f := s.Conn(), s.Factory()
	if conn == nil || f == nil || !conn.HasMetrics() {
		return mx, errors.New("no metrics-server detected on cluster")
	}
	if client.IsAllNamespaces(ns) || ns == client.BlankNamespace {
		err := NewCluster(f).Metrics(ctx, &mx)

		return mx, err
	}

	pmx, err := client.DialMetrics(conn).FetchPodsMetrics(ctx, ns)
	if err != nil {
		return mx, err
	}
	for i := range pmx.Items {
		for _, c := range pmx.Items[i].Containers {
			mx.UsedCPU += c.Usage.Cpu().MilliValue()
			mx.UsedMEM += c.Usage.Memory().Value()
		}
	}
	// The pods of a namespace have no capacity of their own: as in a single
	// cluster, the series is scaled to its own usage.
	mx.AllocCPU, mx.AllocMEM = mx.UsedCPU, mx.UsedMEM

	return mx, nil
}
