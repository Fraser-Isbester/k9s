// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package source

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/flow"
)

// discovery starts what a discovery that found nothing says.
const discovery = "discovery: "

const (
	// noSource is what was tried on a cluster whose metrics come from
	// metrics-server: the mesh's series live in Prometheus, and none is bound.
	noSource = "k9s.metrics: none bound, discovery off"
)

// Istio reads the requests the mesh counted, as the sidecars of the service
// report them to Prometheus, with the destination's report: a request is
// counted once, and by the pod that served it.
type Istio struct {
	// Q is the metrics source of the cluster the source reads.
	Q Querier
	// Spec says what to read and for how long, see client.TrafficSpec.
	Spec client.TrafficSpec
	// Status tells how the metrics source of the cluster is doing. It may be nil.
	Status func() client.MetricsStatus
	// Own is set for a source that is the cluster's own, not the one its
	// k9s.metrics binding says: what the target tells of that binding (whether
	// it has one, its matchers) is not about it, and Matchers are used instead.
	Own bool
	// Matchers are the label matchers of an Own source, without braces.
	Matchers string
	// FreshFor is how long an answer is as good as a new one, for a source
	// whose series change less often than the view samples: it is not asked
	// again before. Zero is half the interval between samples.
	FreshFor time.Duration
}

// Basis implements Source.
func (*Istio) Basis() flow.Basis { return flow.BasisRequests }

func (i *Istio) sel(t *Target) prom.TrafficSel {
	return prom.TrafficSel{
		Namespace: t.Service.Namespace,
		Service:   t.Service.Name,
		MeshID:    t.Cluster.MeshID,
		Matchers:  i.matchers(t),
	}
}

func (i *Istio) matchers(t *Target) string {
	if i.Own {
		return i.Matchers
	}

	return t.Matchers
}

// hasQ is true if the source can run queries.
func (i *Istio) hasQ(t *Target) bool {
	return i.Q != nil && (i.Own || t.HasProm)
}

// gmpUnreachable tells if err says that GMP is not there to be asked.
func gmpUnreachable(err error) (*Unreachable, bool) {
	var ge *client.GMPError
	if !errors.As(err, &ge) {
		return nil, false
	}
	switch ge.Kind {
	case client.GMPNotGKE:
		return &Unreachable{Tried: ge.Phrase}, true
	case client.GMPNoCredentials:
		return &Unreachable{Tried: ge.Phrase, Err: ge}, true
	}

	return nil, false
}

// errSeveralDestinations is the refusal of readings that no selector scoped to
// the cluster, from a source that holds the service on several.
var errSeveralDestinations = errors.New("matchers required: the source holds this service on several clusters, and the mesh ID of this one is not known")

// tellsClustersApart is true when the selector alone picks the cluster out of
// a Prometheus that holds several. A mesh ID that another cluster reports too
// does not: a source of several clusters is then refused unless matchers do.
func tellsClustersApart(t *Target) bool {
	return t.Cluster.MeshID != "" && t.MeshIDUnique
}

func (i *Istio) source() string {
	if i.Status == nil {
		return "prom"
	}

	return i.Status().Short()
}

// reading is what an answer of the metrics source is worth.
type reading int

const (
	// observed is an answer fetched now: what it holds, and does not hold, is
	// what the source saw.
	observed reading = iota
	// staleFigures is the last answer that had figures, served as the source is
	// failing: they are what was seen, and old.
	staleFigures
	// staleEmpty is a cached answer with nothing in it, served as the source is
	// failing. It is nothing that was seen: not an absence, not a zero.
	staleEmpty
)

// readingOf classifies an answer. Every use of one goes through it.
func readingOf(a *client.Answer) reading {
	switch {
	case a.Stale == nil:
		return observed
	case len(a.Vec) > 0:
		return staleFigures
	}

	return staleEmpty
}

// Probe implements Source. A cluster without a Prometheus is a definite no;
// one that can't be asked, or whose Prometheus holds the series of several
// clusters that can't be told apart, is an error: it must not look like a
// service the mesh does not carry.
func (i *Istio) Probe(ctx context.Context, t Target) (ok bool, why string, err error) { //nolint:gocritic // a value is what the interface passes, and nothing changes it.
	if i.Spec.Err != nil {
		return false, "", i.Spec.Err
	}
	if !i.hasQ(&t) {
		return false, "", &Unreachable{Tried: noSource}
	}
	spec := i.Spec.Normalized()
	o := client.Batch{MixedClusters: tellsClustersApart(&t)}
	aa, err := i.Q.QueryBatch(ctx, o, prom.TrafficPresent(spec.Metrics, i.sel(&t), spec.Lookback))
	var de *client.DiscoveryError
	switch {
	case errors.Is(err, client.ErrNoQuerySource):
		return false, "", &Unreachable{Tried: noSource}
	case errors.As(err, &de):
		return false, "", &Unreachable{Tried: discovery + de.Error(), Err: de}
	case err != nil:
		if un, ok := gmpUnreachable(err); ok {
			return false, "", un
		}

		return false, "", err
	case len(aa) == 1 && readingOf(&aa[0]) == staleEmpty:
		// The source is failing: that it holds nothing is not an answer.
		return false, "", aa[0].Stale
	case len(aa) != 1 || len(aa[0].Vec) == 0:
		return false, "no " + spec.Metrics.Requests + " for this service", nil
	}

	return true, "", nil
}

// Sample implements Source. The four readings are one batch, so that the
// status of the source is settled once for all of them.
func (i *Istio) Sample(ctx context.Context, t Target) flow.Sample { //nolint:gocritic // a value is what the interface passes, and nothing changes it.
	// The cluster may have lost its Prometheus since this tier was chosen.
	if !i.hasQ(&t) {
		return noData(&t, flow.BasisRequests, "", unreachableReason([]string{noSource}))
	}
	spec := i.Spec.Normalized()
	sel := i.sel(&t)
	o := client.Batch{MaxAge: max(spec.Interval/2, i.FreshFor), MixedClusters: tellsClustersApart(&t)}

	qq := []string{
		prom.TrafficInbound(spec.Metrics, sel, spec.Window),
		prom.TrafficErrors(spec.Metrics, sel, spec.Window),
		prom.TrafficPods(spec.Metrics, sel, spec.Window),
		prom.TrafficLatency(spec.Metrics, sel, spec.Window),
	}
	// A selector that names no cluster reads every cluster the source holds
	// the service of: it is asked how many these are, with the readings.
	unscoped := sel.MeshID == "" && strings.TrimSpace(sel.Matchers) == ""
	if unscoped {
		qq = append(qq, prom.TrafficDestinations(spec.Metrics, sel, spec.Window))
	}
	aa, err := i.Q.QueryBatch(ctx, o, qq...)
	src := i.source()
	var de *client.DiscoveryError
	switch {
	case errors.Is(err, client.ErrMetricsPending):
		// Not an answer yet: the caller may still hold a good one.
		return pending(&t, flow.BasisRequests, src)
	case errors.As(err, &de):
		return flow.Sample{Cluster: t.Cluster, Basis: flow.BasisRequests, State: flow.LaneFailed, Source: src,
			Reason: unreachableReason([]string{discovery + de.Error()})}
	case isNotGKE(err):
		return noData(&t, flow.BasisRequests, "", unreachableReason([]string{err.Error()}))
	case err != nil:
		return failed(&t, flow.BasisRequests, src, err)
	case len(aa) != len(qq):
		return failed(&t, flow.BasisRequests, src, errors.New("incomplete answer"))
	case unscoped && len(aa[4].Vec) > 0 && aa[4].Vec[0].Value > 1:
		// Not the traffic of this cluster: the total of all of them.
		return failed(&t, flow.BasisRequests, src, errSeveralDestinations)
	}

	// What a failing source served from its cache, and empty, is no reading:
	// the lane fails with why, instead of reporting absence or zero.
	if readingOf(&aa[0]) == staleEmpty {
		return failed(&t, flow.BasisRequests, src, aa[0].Stale)
	}
	// No series at all is not a rate of zero: an idle service that is scraped
	// has samples of value zero, and one that is not has none to tell.
	if len(aa[0].Vec) == 0 {
		smp := noData(&t, flow.BasisRequests, src, "no "+spec.Metrics.Requests+" in the window")
		// The source answered, and holds none: the service carries nothing.
		smp.NoSeries = true

		return smp
	}

	s := flow.Sample{
		Cluster: t.Cluster,
		Basis:   flow.BasisRequests,
		State:   flow.LaneLive,
		Source:  src,
		Window:  spec.Window,
		At:      aa[0].At,
		Inbound: bySource(aa[0].Vec),
	}
	// The readings that were not made are not known, which is not zero.
	if readingOf(&aa[1]) != staleEmpty {
		s.Errors = bySource(aa[1].Vec)
	}
	if readingOf(&aa[2]) != staleEmpty {
		s.PerPod = i.byPod(&spec, aa[2].Vec)
	}
	if readingOf(&aa[3]) != staleEmpty {
		s.P50, s.P99 = latencies(aa[3].Vec)
	}
	// The readings are as old as the oldest of them, and as fresh as the
	// stalest: any one of them that is served late makes the sample stale.
	for k := range aa {
		if aa[k].At.Before(s.At) {
			s.At = aa[k].At
		}
		if aa[k].Stale != nil && s.State != flow.LaneStale {
			s.State, s.Reason = flow.LaneStale, reasonOf(aa[k].Stale)
		}
	}

	return s
}

// bySource sums a rate by the cluster the requests came from. The mesh does
// not label a request that came from outside of it: that source stays blank,
// for assembly to name, so that it can't be mistaken for a cluster by its name.
func bySource(vec prom.Vector) map[string]float64 {
	out := make(map[string]float64, len(vec))
	for i := range vec {
		src := vec[i].Labels["source_cluster"]
		out[src] += vec[i].Value
	}

	return out
}

func (*Istio) byPod(spec *client.TrafficSpec, vec prom.Vector) map[string]float64 {
	out := make(map[string]float64, len(vec))
	for j := range vec {
		if pod := spec.Metrics.PodOf(vec[j].Labels); pod != "" {
			out[pod] += vec[j].Value
		}
	}

	return out
}

// latencies picks the median and the 99th percentile out of a vector told
// apart by q. A quantile that is not there is not known.
func latencies(vec prom.Vector) (p50, p99 flow.Measure) {
	for i := range vec {
		switch vec[i].Labels["q"] {
		case "p50":
			p50 = flow.Some(vec[i].Value)
		case "p99":
			p99 = flow.Some(vec[i].Value)
		}
	}

	return p50, p99
}

// isNotGKE is true if err says that the cluster has no GMP to ask.
func isNotGKE(err error) bool {
	var ge *client.GMPError

	return errors.As(err, &ge) && ge.Kind == client.GMPNotGKE
}
