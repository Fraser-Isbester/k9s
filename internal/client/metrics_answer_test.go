// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client_test

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const answerQ = `sum(rate(x[1m]))`

func oneSample(string) (code int, body string) {
	return 200, vec(fakecluster.PromSample{Value: "7"})
}

func TestQueryAnswerFresh(t *testing.T) {
	e := newPromEnv(t, false, nil)
	e.cluster.SetPrometheus(promNS, promSvc, oneSample)

	before := time.Now()
	a, err := e.mx.QueryAnswer(context.Background(), answerQ, 0)
	require.NoError(t, err)
	require.Len(t, a.Vec, 1)
	assert.InDelta(t, 7.0, a.Vec[0].Value, 0.001)
	require.NoError(t, a.Stale)
	assert.False(t, a.At.Before(before))
	assert.Equal(t, client.MetricsOK, e.mx.Status().State)

	again, err := e.mx.QueryAnswer(context.Background(), answerQ, 0)
	require.NoError(t, err)
	assert.Equal(t, a.At, again.At, "a fresh answer is served from the cache")
	assert.Equal(t, 1, e.proxyRequests())
}

func TestQueryAnswerMaxAgeOverridesTTL(t *testing.T) {
	e := newPromEnv(t, false, nil) // The TTL is 15s.
	e.cluster.SetPrometheus(promNS, promSvc, oneSample)
	ctx := context.Background()

	_, err := e.mx.QueryAnswer(ctx, answerQ, 50*time.Millisecond)
	require.NoError(t, err)
	_, err = e.mx.QueryAnswer(ctx, answerQ, 50*time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, 1, e.proxyRequests(), "younger than maxAge")

	time.Sleep(80 * time.Millisecond)
	_, err = e.mx.QueryAnswer(ctx, answerQ, 50*time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, 2, e.proxyRequests(), "older than maxAge")

	_, err = e.mx.QueryAnswer(ctx, answerQ, 0)
	require.NoError(t, err)
	assert.Equal(t, 2, e.proxyRequests(), "no maxAge is the TTL")
}

func TestQueryAnswerStaleThenFailed(t *testing.T) {
	e := newPromEnv(t, true, func(s *client.MetricsSpec) {
		s.TTL, s.StaleAfter = 80*time.Millisecond, 500*time.Millisecond
	})
	var failing atomic.Bool
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		if failing.Load() {
			return 422, fakecluster.PromError("execution", "query timed out in expression evaluation")
		}
		return oneSample(q)
	})
	ctx := context.Background()

	good, err := e.mx.QueryAnswer(ctx, answerQ, 0)
	require.NoError(t, err)
	failing.Store(true)
	time.Sleep(120 * time.Millisecond)

	a, err := e.mx.QueryAnswer(ctx, answerQ, 0)
	require.NoError(t, err, "the last good answer is served")
	require.Len(t, a.Vec, 1)
	assert.Equal(t, good.At, a.At, "it tells when it is from")
	require.Error(t, a.Stale)
	assert.Contains(t, a.Stale.Error(), "query timed out")
	st := e.mx.Status()
	assert.Equal(t, client.MetricsStale, st.State)
	assert.Equal(t, "prom stale", st.Short())

	time.Sleep(600 * time.Millisecond)
	_, err = e.mx.QueryAnswer(ctx, answerQ, 0)
	require.Error(t, err, "nothing is served past StaleAfter, nor taken from metrics-server")
	assert.Contains(t, err.Error(), "query timed out")
	assert.Equal(t, client.MetricsFailed, e.mx.Status().State)

	failing.Store(false)
	time.Sleep(120 * time.Millisecond)
	a, err = e.mx.QueryAnswer(ctx, answerQ, 0)
	require.NoError(t, err)
	assert.NoError(t, a.Stale)
	assert.Equal(t, client.MetricsOK, e.mx.Status().State)
}

func TestQueryAnswerPendingKeepsTheStatus(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) { s.Wait = 30 * time.Millisecond })
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		time.Sleep(300 * time.Millisecond)
		return oneSample(q)
	})

	_, err := e.mx.QueryAnswer(context.Background(), answerQ, 0)
	require.ErrorIs(t, err, client.ErrMetricsPending)
	assert.Equal(t, client.MetricsOK, e.mx.Status().State)
}

func TestQueryAnswerMisconfiguredFailsVisibly(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) { s.Err = assert.AnError })

	_, err := e.mx.QueryAnswer(context.Background(), answerQ, 0)
	require.ErrorIs(t, err, assert.AnError)
	assert.Equal(t, client.MetricsFailed, e.mx.Status().State)
}

func TestQueryAnswerNeedsAQuerySource(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "c1"})
	conn, err := client.NewConnection(fakecluster.Config(t, fakecluster.Kubeconfig(t, c), "c1"), slog.Default())
	require.NoError(t, err)

	_, err = client.DialMetrics(conn).QueryAnswer(context.Background(), answerQ, 0)
	require.ErrorIs(t, err, client.ErrNoQuerySource)
}

// A stale answer to Query is not presented as a fresh one any more.
func TestQuerySettlesTheStatus(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.TTL, s.StaleAfter = 80*time.Millisecond, 500*time.Millisecond
	})
	var failing atomic.Bool
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		if failing.Load() {
			return 500, "boom"
		}
		return oneSample(q)
	})
	ctx := context.Background()

	_, err := e.mx.Query(ctx, answerQ)
	require.NoError(t, err)
	assert.Equal(t, client.MetricsOK, e.mx.Status().State)

	failing.Store(true)
	time.Sleep(120 * time.Millisecond)
	vec, err := e.mx.Query(ctx, answerQ)
	require.NoError(t, err)
	assert.Len(t, vec, 1)
	assert.Equal(t, client.MetricsStale, e.mx.Status().State)

	time.Sleep(600 * time.Millisecond)
	_, err = e.mx.Query(ctx, answerQ)
	require.Error(t, err)
	assert.Equal(t, client.MetricsFailed, e.mx.Status().State)
}

func TestQueryBatchGuardsMixedClusters(t *testing.T) {
	clusters := func(n string) func(string) (int, string) {
		return func(q string) (int, string) {
			if strings.HasPrefix(q, "count(count by (cluster)") {
				return 200, vec(fakecluster.PromSample{Value: n})
			}
			return oneSample(q)
		}
	}
	uu := map[string]struct {
		matchers string
		mixed    bool
		fn       func(string) (int, string)
		err      string
		requests int
	}{
		"matchers":         {matchers: `cluster="c1"`, fn: clusters("5"), requests: 1},
		"one cluster":      {fn: clusters("1"), requests: 2},
		"several":          {fn: clusters("2"), err: "matchers required: series from several clusters", requests: 2},
		"several, told so": {mixed: true, fn: clusters("2"), requests: 1},
		"the source fails": {fn: func(string) (int, string) { return 500, "boom" }, err: "boom", requests: 2},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			e := newPromEnv(t, false, func(s *client.MetricsSpec) { s.Matchers = u.matchers })
			e.cluster.SetPrometheus(promNS, promSvc, u.fn)

			aa, err := e.mx.QueryBatch(context.Background(), client.Batch{MixedClusters: u.mixed}, answerQ)
			if u.err == "" {
				require.NoError(t, err)
				require.Len(t, aa, 1)
				assert.Equal(t, client.MetricsOK, e.mx.Status().State)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), u.err)
				assert.Equal(t, client.MetricsFailed, e.mx.Status().State)
			}
			assert.Equal(t, u.requests, e.proxyRequests())
		})
	}
}

// Queries that settled the status each would leave it to the last to finish.
func TestQueryBatchSettlesTheStatusOnce(t *testing.T) {
	const slowQ, deadQ = `sum(slow)`, `sum(dead)`
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.Matchers = `cluster="c1"`
		s.TTL, s.StaleAfter = 300*time.Millisecond, time.Minute
	})
	var dead atomic.Bool
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		switch {
		case strings.Contains(q, "dead") && dead.Load():
			return 500, "boom"
		case strings.Contains(q, "slow") && dead.Load():
			// The fresh answer comes last, and within the age asked for.
			time.Sleep(100 * time.Millisecond)
		}
		return oneSample(q)
	})
	ctx := context.Background()

	_, err := e.mx.QueryBatch(ctx, client.Batch{}, slowQ, deadQ)
	require.NoError(t, err)
	require.Equal(t, client.MetricsOK, e.mx.Status().State)

	dead.Store(true)
	time.Sleep(350 * time.Millisecond)
	aa, err := e.mx.QueryBatch(ctx, client.Batch{}, slowQ, deadQ)
	require.NoError(t, err)
	require.NoError(t, aa[0].Stale)
	require.Error(t, aa[1].Stale)
	assert.Equal(t, client.MetricsStale, e.mx.Status().State, "the fresh answer does not hide the stale one")
}

// A refresh that failed is not forgotten by a caller that accepts older answers.
func TestQueryAnswerRemembersAFailedRefresh(t *testing.T) {
	e := newPromEnv(t, false, nil) // The TTL is 15s.
	var failing atomic.Bool
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		if failing.Load() {
			return 500, "boom"
		}
		return oneSample(q)
	})
	ctx := context.Background()

	_, err := e.mx.QueryAnswer(ctx, answerQ, 0)
	require.NoError(t, err)

	failing.Store(true)
	time.Sleep(60 * time.Millisecond)
	a, err := e.mx.QueryAnswer(ctx, answerQ, 50*time.Millisecond)
	require.NoError(t, err)
	require.Error(t, a.Stale)

	a, err = e.mx.QueryAnswer(ctx, answerQ, 0)
	require.NoError(t, err)
	require.Error(t, a.Stale, "young enough for the TTL, but its refresh failed")
	assert.Equal(t, client.MetricsStale, e.mx.Status().State)
}

func TestQueryBatchNeedsAQuerySource(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "c1"})
	conn, err := client.NewConnection(fakecluster.Config(t, fakecluster.Kubeconfig(t, c), "c1"), slog.Default())
	require.NoError(t, err)

	_, err = client.DialMetrics(conn).QueryBatch(context.Background(), client.Batch{}, answerQ)
	require.ErrorIs(t, err, client.ErrNoQuerySource)
}

func TestTrafficSpecNormalized(t *testing.T) {
	var zero client.TrafficSpec
	n := zero.Normalized()
	assert.Equal(t, 5*time.Second, n.Interval)
	assert.Equal(t, time.Minute, n.Window)
	assert.Equal(t, 4*time.Second, n.Timeout)
	assert.Equal(t, time.Hour, n.Lookback)
	assert.Equal(t, 120, n.History)
	assert.Equal(t, "istio_requests_total", n.Metrics.Requests)
	assert.Equal(t, "istio_request_duration_milliseconds_bucket", n.Metrics.Duration)
	assert.Equal(t, []string{"pod", "kubernetes_pod_name", "pod_name"}, n.Metrics.PodLabels)

	s := client.TrafficSpec{Interval: time.Second, History: 3}
	s.Metrics.PodLabels = []string{"p"}
	n = s.Normalized()
	assert.Equal(t, time.Second, n.Interval)
	assert.Equal(t, 3, n.History)
	assert.Equal(t, []string{"p"}, n.Metrics.PodLabels)
	assert.Equal(t, time.Minute, n.Window)
}

func TestGPUDevicesStaleIsReported(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.TTL, s.StaleAfter = 80*time.Millisecond, 500*time.Millisecond
	})
	var failing atomic.Bool
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		if failing.Load() {
			return 500, "boom"
		}
		return dcgmProm(q)
	})
	ctx := context.Background()

	dd, err := e.mx.GPUDevices(ctx)
	require.NoError(t, err)
	require.Len(t, dd, 2)
	assert.Equal(t, client.MetricsOK, e.mx.Status().State)

	failing.Store(true)
	time.Sleep(120 * time.Millisecond)
	dd, err = e.mx.GPUDevices(ctx)
	require.NoError(t, err, "the last good devices are served")
	assert.Len(t, dd, 2)
	st := e.mx.Status()
	assert.Equal(t, client.MetricsStale, st.State)
	assert.Equal(t, "prom stale", st.Short())
}

func TestQueryAnswerSeesTheSourceRecoverWithinMaxAge(t *testing.T) {
	e := newPromEnv(t, false, nil) // The TTL is 15s.
	var down atomic.Bool
	down.Store(true)
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		if down.Load() {
			return 503, "down"
		}
		return oneSample(q)
	})
	ctx := context.Background()

	_, err := e.mx.QueryAnswer(ctx, answerQ, 50*time.Millisecond)
	require.Error(t, err)

	down.Store(false)
	time.Sleep(80 * time.Millisecond)
	a, err := e.mx.QueryAnswer(ctx, answerQ, 50*time.Millisecond)
	require.NoError(t, err, "the failure is not remembered past maxAge")
	require.NoError(t, a.Stale)
	assert.Equal(t, client.MetricsOK, e.mx.Status().State)
}

// MixedClusters is for queries that tell clusters apart themselves: their
// answers may well carry several.
func TestQueryBatchMixedClustersTakesSeriesOfSeveral(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) { s.Matchers = "" })
	e.cluster.SetPrometheus(promNS, promSvc, func(string) (int, string) {
		return 200, vec(
			fakecluster.PromSample{Labels: map[string]string{"cluster": "a"}, Value: "1"},
			fakecluster.PromSample{Labels: map[string]string{"cluster": "b"}, Value: "2"},
		)
	})
	ctx := context.Background()

	aa, err := e.mx.QueryBatch(ctx, client.Batch{MixedClusters: true}, answerQ)
	require.NoError(t, err)
	assert.Len(t, aa[0].Vec, 2)

	// The same cached answer is still refused to a batch that needs one cluster.
	_, err = e.mx.QueryBatch(ctx, client.Batch{}, answerQ)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "matchers required")
}

// What is known to be broken is not hidden by a query that is only slow.
func TestQueryBatchFailureOutranksPending(t *testing.T) {
	const slowQ, deadQ = `sum(slow)`, `sum(dead)`
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.Matchers = `cluster="c1"`
		s.Wait = 30 * time.Millisecond
	})
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		if strings.Contains(q, "dead") {
			return 500, "boom"
		}
		time.Sleep(300 * time.Millisecond)
		return oneSample(q)
	})

	_, err := e.mx.QueryBatch(context.Background(), client.Batch{}, slowQ, deadQ)
	require.Error(t, err)
	require.NotErrorIs(t, err, client.ErrMetricsPending)
	assert.Equal(t, client.MetricsFailed, e.mx.Status().State)
}

// An answer is as old as its request, however long the response took.
func TestQueryAnswerIsStampedWhenAsked(t *testing.T) {
	e := newPromEnv(t, false, nil)
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		time.Sleep(150 * time.Millisecond)
		return oneSample(q)
	})

	before := time.Now()
	a, err := e.mx.QueryAnswer(context.Background(), answerQ, 0)
	require.NoError(t, err)
	assert.Less(t, a.At.Sub(before), 100*time.Millisecond)
}

func TestQueryAnswerSlowerThanMaxAgeIsStale(t *testing.T) {
	e := newPromEnv(t, false, nil)
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		time.Sleep(120 * time.Millisecond)
		return oneSample(q)
	})

	a, err := e.mx.QueryAnswer(context.Background(), answerQ, 50*time.Millisecond)
	require.NoError(t, err)
	require.Len(t, a.Vec, 1)
	require.Error(t, a.Stale, "the answer is already older than the age asked for")
	assert.Equal(t, client.MetricsStale, e.mx.Status().State)
}

func TestQueryAnswerLastGoodExpiresByItsStamp(t *testing.T) {
	var calls atomic.Int32
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.TTL, s.StaleAfter = 100*time.Millisecond, 600*time.Millisecond
	})
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		if calls.Add(1) > 1 {
			return 500, "boom"
		}
		// The cache holds the entry from the response on: 400ms after its stamp.
		time.Sleep(400 * time.Millisecond)
		return oneSample(q)
	})
	ctx := context.Background()

	_, err := e.mx.QueryAnswer(ctx, answerQ, time.Second)
	require.NoError(t, err)

	time.Sleep(300 * time.Millisecond) // Stamped 700ms ago, cached 300ms ago.
	_, err = e.mx.QueryAnswer(ctx, answerQ, time.Millisecond)
	require.Error(t, err, "an answer older than StaleAfter is not served")
}

// A response slower than answers are kept for is no answer at all.
func TestQueryAnswerSlowerThanStaleAfterFails(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.TTL, s.StaleAfter, s.Wait = 50*time.Millisecond, 150*time.Millisecond, 2*time.Second
	})
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		time.Sleep(300 * time.Millisecond)
		return oneSample(q)
	})

	_, err := e.mx.QueryAnswer(context.Background(), answerQ, 0)
	require.Error(t, err)
	assert.Equal(t, client.MetricsFailed, e.mx.Status().State)
}

// An answer that was young enough when picked has aged by the time the
// slowest query of its batch is in.
func TestQueryBatchSettlesAgesWhenItReturns(t *testing.T) {
	const fastQ, slowQ = `sum(fast)`, `sum(slow)`
	e := newPromEnv(t, false, func(s *client.MetricsSpec) { s.StaleAfter = time.Minute })
	var slow atomic.Bool
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		if slow.Load() && strings.Contains(q, "slow") {
			time.Sleep(300 * time.Millisecond)
		}
		return oneSample(q)
	})
	ctx := context.Background()
	b := client.Batch{MaxAge: 400 * time.Millisecond}

	_, err := e.mx.QueryBatch(ctx, b, fastQ)
	require.NoError(t, err)

	slow.Store(true)
	time.Sleep(200 * time.Millisecond) // fastQ is 200ms old: young enough, for now.
	aa, err := e.mx.QueryBatch(ctx, b, fastQ, slowQ)
	require.NoError(t, err)
	require.Error(t, aa[0].Stale, "500ms old when handed over")
	require.NoError(t, aa[1].Stale)
	assert.Equal(t, client.MetricsStale, e.mx.Status().State)
}

// A batch that is still waiting on one query does not leave the status
// healthy over another whose refresh is known to have failed.
func TestQueryBatchPendingKeepsWhatIsKnownStale(t *testing.T) {
	const deadQ, slowQ = `sum(dead)`, `sum(slow)`
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.TTL, s.StaleAfter, s.Wait = 50*time.Millisecond, time.Minute, 100*time.Millisecond
	})
	var dead atomic.Bool
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		switch {
		case strings.Contains(q, "dead") && dead.Load():
			return 500, "boom"
		case strings.Contains(q, "slow"):
			time.Sleep(500 * time.Millisecond)
		}
		return oneSample(q)
	})
	ctx := context.Background()

	_, err := e.mx.QueryBatch(ctx, client.Batch{}, deadQ)
	require.NoError(t, err)
	require.Equal(t, client.MetricsOK, e.mx.Status().State)

	dead.Store(true)
	time.Sleep(80 * time.Millisecond)
	_, err = e.mx.QueryBatch(ctx, client.Batch{}, deadQ, slowQ)
	require.ErrorIs(t, err, client.ErrMetricsPending)
	assert.Equal(t, client.MetricsStale, e.mx.Status().State)
}

// A guard that is served from the cache as the source fails for it vouches for
// what the source held, not for what it holds: the answers are stale with it.
func TestQueryBatchStaleGuardMakesTheAnswersStale(t *testing.T) {
	var guardFails atomic.Bool
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.Matchers, s.TTL, s.StaleAfter = "", 50*time.Millisecond, time.Minute
	})
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		if !strings.HasPrefix(q, "count(count by (cluster)") {
			return oneSample(q)
		}
		if guardFails.Load() {
			return 500, "boom"
		}

		return 200, vec(fakecluster.PromSample{Value: "1"})
	})

	aa, err := e.mx.QueryBatch(context.Background(), client.Batch{}, answerQ)
	require.NoError(t, err)
	require.Len(t, aa, 1)
	require.NoError(t, aa[0].Stale)
	guarded := aa[0].At

	guardFails.Store(true)
	time.Sleep(60 * time.Millisecond)
	aa, err = e.mx.QueryBatch(context.Background(), client.Batch{}, answerQ)
	require.NoError(t, err)
	require.Len(t, aa, 1)
	require.Error(t, aa[0].Stale, "fresh itself, and no fresher than its guard")
	assert.False(t, aa[0].At.After(guarded.Add(40*time.Millisecond)), "nor younger: it ages out with the guard")
	assert.Equal(t, client.MetricsStale, e.mx.Status().State)
}

// An access check that got no answer is not a no: asked again it still says it
// got none, and it is answered once the cluster is.
func TestCanIDoesNotTakeAFailedCheckForADenial(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "c1"})
	conn, err := client.NewConnection(fakecluster.Config(t, fakecluster.Kubeconfig(t, c), "c1"), slog.Default())
	require.NoError(t, err)

	c.SetReachable(false)
	ok, err := conn.CanI("default", client.PodGVR, "", client.ListAccess)
	require.Error(t, err)
	require.NotErrorIs(t, err, client.ErrAccessDenied)
	assert.False(t, ok)

	c.SetReachable(true)
	ok, err = conn.CanI("default", client.PodGVR, "", client.ListAccess)
	require.Error(t, err, "not asked again right away, and not a no either")
	require.NotErrorIs(t, err, client.ErrAccessDenied)
	assert.False(t, ok)

	c.Deny("list", "pods")
	_, err = conn.CanI("default", client.SvcGVR, "", client.ListAccess)
	require.NoError(t, err)
	_, err = conn.CanI("kube-system", client.PodGVR, "", client.ListAccess)
	require.ErrorIs(t, err, client.ErrAccessDenied)
}
