// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// readyPod returns a pod that is up and running.
func readyPod(name string) *unstructured.Unstructured {
	p := pod(name)
	p.Object["spec"] = map[string]any{"containers": []any{map[string]any{"name": "c", "image": "i"}}}
	p.Object["status"] = map[string]any{
		"phase":             "Running",
		"conditions":        []any{map[string]any{"type": "Ready", "status": "True"}},
		"containerStatuses": []any{map[string]any{"name": "c", "ready": true, "state": map[string]any{"running": map[string]any{}}}},
	}

	return p
}

func deployment(name string) *unstructured.Unstructured {
	return fakecluster.NewObject("apps/v1", "Deployment", "default", name)
}

// newPulseEnv dials a fleet of three clusters of different health.
//
//	prod:  3 pods up, 1 down, 2 deployments
//	stage: 2 pods up, 2 down, 1 deployment
//	dev:   1 pod up, no deployment
func newPulseEnv(t *testing.T) *fanEnv {
	t.Helper()

	e := newFanEnv(t, "prod", "stage", "dev")
	e.cc["prod"].Add(readyPod("a"), readyPod("b"), readyPod("c"), pod("sick"), deployment("web"), deployment("api"))
	e.cc["stage"].Add(readyPod("a"), readyPod("b"), pod("sick1"), pod("sick2"), deployment("web"))
	e.cc["dev"].Add(readyPod("a"))

	return e
}

// round is what one round of a pulse reported.
type round struct {
	points   map[*client.GVR]model.HealthPoint
	statuses []model.ClusterStatus
	series   dao.TimeSeries
}

func (r *round) pods() model.HealthPoint { return r.points[client.PodGVR] }

func (r *round) status(t *testing.T, name string) model.ClusterStatus {
	t.Helper()

	for _, s := range r.statuses {
		if s.Cluster == name {
			return s
		}
	}
	require.FailNow(t, "no status", name)

	return model.ClusterStatus{}
}

// watchPulse reads the first round of a pulse and stops it.
func watchPulse(ctx context.Context, t *testing.T, p *model.Pulse, wantSeries bool) round {
	t.Helper()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	hc, mc, cc, err := p.Watch(ctx)
	require.NoError(t, err)
	require.NotNil(t, cc)

	r := round{points: make(map[*client.GVR]model.HealthPoint)}
	timeout := time.After(10 * time.Second)
	for len(r.points) < len(model.PulseGVRs) || r.statuses == nil || (wantSeries && r.series == nil) {
		select {
		case pt := <-hc:
			r.points[pt.GVR] = pt
		case st := <-cc:
			r.statuses = st
		case s := <-mc:
			r.series = s
		case <-timeout:
			require.FailNow(t, "pulse did not report in time")
		}
	}

	return r
}

// awaitPulse reads rounds of a pulse until one satisfies the condition: the
// informers behind a cluster take a moment to know what it holds.
func awaitPulse(ctx context.Context, t *testing.T, p *model.Pulse, wantSeries bool, ok func(*round) bool) round {
	t.Helper()

	var r round
	require.Eventually(t, func() bool {
		r = watchPulse(ctx, t, p, wantSeries)
		return ok(&r)
	}, 10*time.Second, 50*time.Millisecond)

	return r
}

// drainPulse reads what a test does not look at: a pulse waits for its
// readers, and one that is not read does not get to its next round.
func drainPulse(hc model.HealthChan, cc model.ClustersChan) {
	go func() {
		for range hc {
		}
	}()
	go func() {
		for range cc {
		}
	}()
}

func podTotal(n int) func(*round) bool {
	return func(r *round) bool { return r.pods().Total == n }
}

func pulseCtx(e *fanEnv) context.Context {
	return context.WithValue(context.Background(), internal.KeyFleet, e.fl)
}

func newPulse() *model.Pulse {
	p := model.NewPulse(client.PuGVR)
	p.SetNamespace(client.NamespaceAll)

	return p
}

func TestPulseFleetSumsClusters(t *testing.T) {
	e := newPulseEnv(t)

	// Each resource has its own informer per cluster: wait for the last of them.
	r := awaitPulse(pulseCtx(e), t, newPulse(), false, func(r *round) bool {
		return r.pods().Total == 9 && r.points[client.DpGVR].Total == 3
	})

	assert.Equal(t, model.HealthPoint{GVR: client.PodGVR, Total: 4 + 4 + 1, Faults: 1 + 2}, r.pods())
	assert.Equal(t, model.HealthPoint{GVR: client.DpGVR, Total: 3}, r.points[client.DpGVR])
	assert.Equal(t, model.HealthPoint{GVR: client.SvcGVR}, r.points[client.SvcGVR], "a resource a cluster lacks counts for nothing")

	require.Len(t, r.statuses, 3)
	for _, s := range r.statuses {
		assert.Equal(t, model.ClusterOK, s.State, s.Cluster)
	}
	assert.Equal(t, "prod", r.statuses[0].Cluster, "fleet order")
	assert.Equal(t, "stage", r.statuses[1].Cluster)
	assert.Equal(t, "dev", r.statuses[2].Cluster)
}

func TestPulseFleetSumsOneNamespace(t *testing.T) {
	e := newPulseEnv(t)
	e.cc["prod"].Add(fakecluster.Pod("other", "elsewhere"))
	p := model.NewPulse(client.PuGVR)
	p.SetNamespace("default")

	r := awaitPulse(pulseCtx(e), t, p, false, podTotal(9))

	assert.Equal(t, 9, r.pods().Total)
}

func TestPulseFleetLeavesOutUnreachableCluster(t *testing.T) {
	e := newPulseEnv(t)
	e.cc["stage"].SetReachable(false)

	r := awaitPulse(pulseCtx(e), t, newPulse(), false, func(r *round) bool {
		return r.pods().Total == 5 && r.points[client.DpGVR].Total == 2
	})

	assert.Equal(t, model.HealthPoint{GVR: client.PodGVR, Total: 5, Faults: 1}, r.pods(), "stage is in no sum")
	assert.Equal(t, 2, r.points[client.DpGVR].Total)
	st := r.status(t, "stage")
	assert.Equal(t, model.ClusterFailed, st.State)
	require.Error(t, st.Err)
	assert.Equal(t, model.ClusterOK, r.status(t, "prod").State)
	assert.Equal(t, model.ClusterOK, r.status(t, "dev").State)
}

func TestPulseFleetLeavesOutClusterThatIsNotReady(t *testing.T) {
	e := newPulseEnv(t)
	e.cc["dev"].SetReachable(false)
	dev := e.fl.Sessions()[2]
	for range 10 {
		dev.Check()
	}
	require.NotEqual(t, fleet.Ready, dev.Health())

	r := awaitPulse(pulseCtx(e), t, newPulse(), false, podTotal(8))

	assert.Equal(t, 8, r.pods().Total)
	st := r.status(t, "dev")
	assert.Equal(t, model.ClusterFailed, st.State)
	require.Error(t, st.Err)
}

func TestPulseFleetSlowClusterDoesNotStallThePulse(t *testing.T) {
	e := newPulseEnv(t)
	e.cc["dev"].SetLatency(2 * time.Second)
	p := newPulse()
	p.SetFleetTimings(300*time.Millisecond, nil)

	start := time.Now()
	r := awaitPulse(pulseCtx(e), t, p, false, podTotal(8))

	assert.Less(t, time.Since(start), 1900*time.Millisecond, "bounded by the deadline, not by the latency")
	assert.Equal(t, 8, r.pods().Total)
	st := r.status(t, "dev")
	assert.Equal(t, model.ClusterFailed, st.State)
	require.Error(t, st.Err)
	assert.Contains(t, st.Err.Error(), "timed out")
	assert.Equal(t, model.ClusterOK, r.status(t, "prod").State)
}

func TestPulseFleetPinnedToAMember(t *testing.T) {
	e := newPulseEnv(t)

	ctx := context.WithValue(pulseCtx(e), internal.KeyClusterPin, "stage")
	r := awaitPulse(ctx, t, newPulse(), false, podTotal(4))

	assert.Equal(t, model.HealthPoint{GVR: client.PodGVR, Total: 4, Faults: 2}, r.pods())
	require.Len(t, r.statuses, 1)
	assert.Equal(t, "stage", r.statuses[0].Cluster)
	assert.Equal(t, model.ClusterOK, r.statuses[0].State)
}

func TestPulseFleetPinnedToAnUnknownCluster(t *testing.T) {
	e := newPulseEnv(t)

	ctx := context.WithValue(pulseCtx(e), internal.KeyClusterPin, "nowhere")
	_, _, _, err := newPulse().Watch(ctx)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "nowhere")
}

func TestPulseFleetLoadIsTotalOverTotal(t *testing.T) {
	e := newPulseEnv(t)
	const gi = 1024 * client.MegaByte
	load := func(_ context.Context, s *fleet.Session, _ string) (client.ClusterMetrics, error) {
		switch s.Name() {
		case "prod":
			return client.ClusterMetrics{UsedCPU: 6000, AllocCPU: 8000, UsedMEM: 4 * gi, AllocMEM: 16 * gi}, nil
		case "stage":
			return client.ClusterMetrics{UsedCPU: 1000, AllocCPU: 2000, UsedMEM: gi, AllocMEM: 2 * gi}, nil
		}

		return client.ClusterMetrics{}, errors.New("no metrics-server detected on cluster")
	}
	p := newPulse()
	p.SetFleetTimings(0, load)

	r := awaitPulse(pulseCtx(e), t, p, true, func(*round) bool { return true })

	require.Len(t, r.series, 1)
	v := r.series[0].Value
	assert.Equal(t, int64(7000), v.CurrentCPU, "dev has no metrics: it is on neither side")
	assert.Equal(t, int64(10000), v.AllocatableCPU)
	assert.Equal(t, int64(5*1024), v.CurrentMEM)
	assert.Equal(t, int64(18*1024), v.AllocatableMEM)
	assert.Equal(t, 70, client.ToPercentage(v.CurrentCPU, v.AllocatableCPU), "not the mean of 75% and 50%")
	assert.Equal(t, "2", r.series[0].Tags[model.TagReport])
	assert.Equal(t, "3", r.series[0].Tags[model.TagCovered], "the pulse is of three clusters")
}

// A cluster whose load is still on its way when the fleet is sampled is asked
// again soon: the pulse does not show the fleet without it for a minute.
func TestPulseFleetLoadAsksALateClusterAgain(t *testing.T) {
	e := newPulseEnv(t)
	var late atomic.Int32
	load := func(_ context.Context, s *fleet.Session, _ string) (client.ClusterMetrics, error) {
		if s.Name() == "stage" && late.Add(1) == 1 {
			return client.ClusterMetrics{}, fmt.Errorf("metrics of stage: %w", client.ErrMetricsPending)
		}

		return client.ClusterMetrics{UsedCPU: 1000, AllocCPU: 4000}, nil
	}
	p := newPulse()
	p.SetFleetTimings(0, load)
	ctx, cancel := context.WithCancel(pulseCtx(e))
	defer cancel()
	hc, mc, cc, err := p.Watch(ctx)
	require.NoError(t, err)
	drainPulse(hc, cc)

	deadline := time.After(8 * time.Second)
	for {
		select {
		case s := <-mc:
			require.Len(t, s, 1)
			assert.Equal(t, "3", s[0].Tags[model.TagReport], "the short sample is not a point of the series")
			assert.Equal(t, int64(3000), s[0].Value.CurrentCPU)

			return
		case <-deadline:
			require.FailNow(t, "the late cluster was not asked again before the next sample, a minute later")
		}
	}
}

// A cluster that was out when the load was sampled is measured as soon as it
// is back, not a minute later.
func TestPulseFleetLoadIsSampledAgainWhenAClusterIsBack(t *testing.T) {
	e := newPulseEnv(t)
	e.cc["stage"].SetReachable(false)
	stage := e.fl.Sessions()[1]
	for range 10 {
		stage.Check()
	}
	require.NotEqual(t, fleet.Ready, stage.Health())
	load := func(context.Context, *fleet.Session, string) (client.ClusterMetrics, error) {
		return client.ClusterMetrics{UsedCPU: 1000, AllocCPU: 4000}, nil
	}
	p := newPulse()
	p.SetFleetTimings(0, load)
	ctx, cancel := context.WithCancel(pulseCtx(e))
	defer cancel()
	hc, mc, cc, err := p.Watch(ctx)
	require.NoError(t, err)
	drainPulse(hc, cc)

	first := <-mc
	require.Len(t, first, 1)
	require.Equal(t, int64(2000), first[0].Value.CurrentCPU, "the fleet without stage")
	e.cc["stage"].SetReachable(true)
	eventually(t, func() bool { return stage.Check() == fleet.Ready }, "stage is back")

	select {
	case s := <-mc:
		require.Len(t, s, 1)
		assert.Equal(t, int64(3000), s[0].Value.CurrentCPU)
	case <-time.After(30 * time.Second):
		require.FailNow(t, "the cluster that came back is not measured before the next sample, a minute later")
	}
}

// A cluster that stays late is not waited for: after a few tries the sample is
// shown without it, and it is left to the next sample.
func TestPulseFleetLoadGivesUpOnAClusterThatStaysLate(t *testing.T) {
	e := newPulseEnv(t)
	var asked atomic.Int32
	load := func(_ context.Context, s *fleet.Session, _ string) (client.ClusterMetrics, error) {
		if s.Name() == "stage" {
			asked.Add(1)
			return client.ClusterMetrics{}, client.ErrMetricsPending
		}

		return client.ClusterMetrics{UsedCPU: 1000, AllocCPU: 4000}, nil
	}
	p := newPulse()
	p.SetFleetTimings(0, load)
	ctx, cancel := context.WithCancel(pulseCtx(e))
	defer cancel()
	hc, mc, cc, err := p.Watch(ctx)
	require.NoError(t, err)
	drainPulse(hc, cc)

	select {
	case s := <-mc:
		require.Len(t, s, 1)
		assert.Equal(t, "2", s[0].Tags[model.TagReport], "the sample is shown without the late cluster")
		assert.Equal(t, int64(2000), s[0].Value.CurrentCPU)
		assert.Equal(t, int32(4), asked.Load(), "asked once, and three times again")
	case <-time.After(20 * time.Second):
		require.FailNow(t, "a cluster that stays late held the sample back")
	}
}

func TestPulseFleetLoadIgnoresClustersThatAreOut(t *testing.T) {
	e := newPulseEnv(t)
	e.cc["stage"].SetReachable(false)
	load := func(context.Context, *fleet.Session, string) (client.ClusterMetrics, error) {
		return client.ClusterMetrics{UsedCPU: 1000, AllocCPU: 4000, UsedMEM: client.MegaByte, AllocMEM: 4 * client.MegaByte}, nil
	}
	p := newPulse()
	p.SetFleetTimings(0, load)

	r := awaitPulse(pulseCtx(e), t, p, true, func(*round) bool { return true })

	require.Len(t, r.series, 1)
	assert.Equal(t, int64(2000), r.series[0].Value.CurrentCPU, "prod and dev only")
	assert.Equal(t, int64(8000), r.series[0].Value.AllocatableCPU)
	assert.Equal(t, "2", r.series[0].Tags[model.TagReport])
	assert.Equal(t, "2", r.series[0].Tags[model.TagCovered])
}

func TestPulseFleetShowsTheLoadAgainWhenWatchedAgain(t *testing.T) {
	e := newPulseEnv(t)
	load := func(context.Context, *fleet.Session, string) (client.ClusterMetrics, error) {
		return client.ClusterMetrics{UsedCPU: 1000, AllocCPU: 4000, UsedMEM: client.MegaByte, AllocMEM: 4 * client.MegaByte}, nil
	}
	p := newPulse()
	p.SetFleetTimings(0, load)
	first := watchPulse(pulseCtx(e), t, p, true)
	require.Len(t, first.series, 1)

	ctx, cancel := context.WithCancel(pulseCtx(e))
	defer cancel()
	_, mc, _, err := p.Watch(ctx)
	require.NoError(t, err)

	select {
	case past := <-mc:
		require.NotEmpty(t, past)
		assert.Equal(t, first.series[0].Time, past[0].Time, "what was sampled before comes first")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "no series")
	}
}

func TestPulseFleetStartsOverWhenTheScopeChanges(t *testing.T) {
	e := newPulseEnv(t)
	load := func(context.Context, *fleet.Session, string) (client.ClusterMetrics, error) {
		return client.ClusterMetrics{UsedCPU: 1000, AllocCPU: 4000}, nil
	}
	p := newPulse()
	p.SetFleetTimings(0, load)
	first := watchPulse(pulseCtx(e), t, p, true)
	require.Len(t, first.series, 1)

	pinned := context.WithValue(pulseCtx(e), internal.KeyClusterPin, "dev")
	second := watchPulse(pinned, t, p, true)

	require.Len(t, second.series, 1, "the fleet's series is not the member's")
	assert.Equal(t, int64(1000), second.series[0].Value.CurrentCPU)
}

func TestPulseFleetNoSeriesWithoutMetrics(t *testing.T) {
	e := newPulseEnv(t)
	load := func(context.Context, *fleet.Session, string) (client.ClusterMetrics, error) {
		return client.ClusterMetrics{}, errors.New("no metrics-server detected on cluster")
	}
	p := newPulse()
	p.SetFleetTimings(0, load)

	ctx, cancel := context.WithCancel(pulseCtx(e))
	defer cancel()
	hc, mc, _, err := p.Watch(ctx)
	require.NoError(t, err)

	for range model.PulseGVRs {
		<-hc
	}
	select {
	case s := <-mc:
		require.Failf(t, "unexpected series", "%v", s)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestPulseFleetStopsWithItsContext(t *testing.T) {
	e := newPulseEnv(t)

	ctx, cancel := context.WithCancel(pulseCtx(e))
	hc, mc, cc, err := newPulse().Watch(ctx)
	require.NoError(t, err)
	cancel()

	require.Eventually(t, func() bool {
		for {
			select {
			case _, ok := <-hc:
				if !ok {
					return true
				}
			case <-cc:
			case <-mc:
			case <-time.After(50 * time.Millisecond):
				return false
			}
		}
	}, 5*time.Second, 10*time.Millisecond)
}
