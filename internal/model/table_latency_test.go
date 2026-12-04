// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// latencyRefresh is far longer than the bound: changes must not wait for it.
	latencyRefresh = 10 * time.Second
	latencyBound   = 150 * time.Millisecond
	restartsCol    = 6
	latencySamples = 8
)

// snapListener keeps the last table the model published.
type snapListener struct {
	last atomic.Pointer[model1.TableData]
	wake chan struct{}
}

func newSnapListener() *snapListener {
	return &snapListener{wake: make(chan struct{}, 1)}
}

func (l *snapListener) publish(d *model1.TableData) {
	l.last.Store(d)
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

func (l *snapListener) TableNoData(d *model1.TableData)      { l.publish(d) }
func (l *snapListener) TableDataChanged(d *model1.TableData) { l.publish(d) }
func (*snapListener) TableLoadFailed(error)                  {}

func (l *snapListener) restarts(id string) (string, bool) {
	d := l.last.Load()
	if d == nil {
		return "", false
	}
	re, ok := d.FindRow(id)
	if !ok || len(re.Row.Fields) <= restartsCol {
		return "", false
	}

	return re.Row.Fields[restartsCol], true
}

func percentile(dd []time.Duration, p float64) time.Duration {
	s := slices.Clone(dd)
	slices.Sort(s)

	return s[min(len(s)-1, int(float64(len(s))*p))]
}

// TestTableChangeLatency measures how long a pod update takes to reach the
// listeners of a table of thousands of pods.
func TestTableChangeLatency(t *testing.T) {
	n := 10_000
	if raceEnabled {
		n = 2_000
	}
	e := newBenchEnv(t, "solo")
	pods := fakecluster.GenPods(n, 20, 1)
	e.cc[0].Add(pods...)

	ta := model.NewTable(client.PodGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetRefreshRate(latencyRefresh)
	l := newSnapListener()
	ta.AddListener(l)
	ctx, cancel := context.WithCancel(e.ctx())
	defer cancel()
	waitRows(ctx, t, ta, n)
	require.NoError(t, ta.Watch(ctx))
	// Subscribing to informers that hold the pods makes the table refresh once.
	time.Sleep(500 * time.Millisecond)

	lat := make([]time.Duration, 0, latencySamples)
	for i := range latencySamples {
		time.Sleep(time.Duration(i)*17*time.Millisecond + 37*time.Millisecond)

		p := pods[(i*7919)%n]
		id := p.GetNamespace() + "/" + p.GetName()
		cur, ok := l.restarts(id)
		require.True(t, ok)
		was, err := strconv.Atoi(cur)
		require.NoError(t, err)
		want := strconv.Itoa(was + 1)

		upd, ok := e.cc[0].Get(podRes, p.GetNamespace(), p.GetName())
		require.True(t, ok)
		fakecluster.MutatePod(upd, i)
		start := time.Now()
		e.cc[0].Update(upd)

		require.Eventually(t, func() bool {
			got, ok := l.restarts(id)
			return ok && got == want
		}, 30*time.Second, time.Millisecond, "pod %s never showed %s restarts", id, want)
		lat = append(lat, time.Since(start))
	}

	p50, p95 := percentile(lat, 0.5), percentile(lat, 0.95)
	t.Logf("change to snapshot latency over %d pods: p50=%s p95=%s all=%v", n, p50, p95, lat)
	bound := latencyBound
	if raceEnabled {
		bound *= 5
	}
	assert.LessOrEqual(t, p95, bound)
}
