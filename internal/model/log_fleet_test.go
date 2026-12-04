// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"net/url"
	"strings"
	"sync"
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

const (
	cAlpha = "alpha"
	cBeta  = "beta"
)

// logPod is a pod with the one container c.
func logPod(name string) *unstructured.Unstructured {
	p := fakecluster.Pod("default", name)
	p.Object["spec"] = map[string]any{"containers": []any{map[string]any{"name": "c", "image": "img"}}}
	p.Object["status"] = map[string]any{"phase": "Running"}

	return p
}

// syncView is a log listener that is safe to share with the model goroutines.
type syncView struct {
	mx    sync.Mutex
	lines []string
	fails int
}

func (*syncView) LogCanceled() {}
func (*syncView) LogStop()     {}
func (*syncView) LogResume()   {}
func (*syncView) LogCleared()  {}

func (v *syncView) LogFailed(error) {
	v.mx.Lock()
	defer v.mx.Unlock()

	v.fails++
}

func (v *syncView) LogChanged(ll [][]byte) {
	v.mx.Lock()
	defer v.mx.Unlock()

	for _, l := range ll {
		v.lines = append(v.lines, string(l))
	}
}

func (v *syncView) all() []string {
	v.mx.Lock()
	defer v.mx.Unlock()

	return append([]string(nil), v.lines...)
}

// count returns how many lines hold s.
func (v *syncView) count(s string) int {
	var n int
	for _, l := range v.all() {
		if strings.Contains(l, s) {
			n++
		}
	}

	return n
}

func (v *syncView) has(s string) func() bool {
	return func() bool { return v.count(s) > 0 }
}

// logEnv is two clusters, each with the pod default/web.
type logEnv struct {
	*fanEnv
	t0 time.Time
}

func newLogEnv(t *testing.T, podOnBeta bool) *logEnv {
	t.Helper()

	e := &logEnv{fanEnv: newFanEnv(t, cAlpha, cBeta), t0: time.Now().UTC().Truncate(time.Second).Add(-time.Hour)}
	e.cc[cAlpha].Add(logPod("web"))
	if podOnBeta {
		e.cc[cBeta].Add(logPod("web"))
	}

	return e
}

func (e *logEnv) source(cluster string, since int64) model.LogSource {
	return model.LogSource{
		Factory: e.session(cluster).Factory(),
		Opts: &dao.LogOptions{
			Path:         "default/web",
			Cluster:      cluster,
			Lines:        100,
			SinceSeconds: since,
		},
	}
}

func (e *logEnv) start(t *testing.T, since int64, clusters ...string) (*model.Log, *syncView) {
	t.Helper()

	m := model.NewLog(client.PodGVR, e.source(clusters[0], since).Opts, 5*time.Millisecond)
	ss := make([]model.LogSource, len(clusters))
	for i, c := range clusters {
		ss[i] = e.source(c, since)
	}
	m.SetSources(ss)
	v := new(syncView)
	m.AddListener(v)
	ctx := context.WithValue(t.Context(), internal.KeyFleet, e.fl)
	m.Start(ctx)
	t.Cleanup(m.Stop)

	return m, v
}

// stopped returns once the model is stopped, or fails the test.
func stopped(t *testing.T, m *model.Log) {
	t.Helper()

	done := make(chan struct{})
	go func() {
		m.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "stop did not return: streams are still running")
	}
}

func (e *logEnv) logRequests(c string) []string {
	var qq []string
	for _, r := range e.cc[c].Requests() {
		if strings.HasSuffix(r.Path, "/pods/web/log") {
			qq = append(qq, r.RawQuery)
		}
	}

	return qq
}

func TestLogTailsSeveralClusters(t *testing.T) {
	e := newLogEnv(t, true)
	e.cc[cAlpha].AppendLog("default", "web", e.t0, "from-alpha")
	e.cc[cBeta].AppendLog("default", "web", e.t0, "from-beta")

	m, v := e.start(t, -1, cAlpha, cBeta)
	eventually(t, func() bool { return v.count("from-alpha") == 1 && v.count("from-beta") == 1 }, "a line of each cluster")

	var alpha, beta string
	for _, l := range v.all() {
		switch {
		case strings.Contains(l, "from-alpha"):
			alpha = l
		case strings.Contains(l, "from-beta"):
			beta = l
		}
	}
	assert.Contains(t, alpha, cAlpha)
	assert.NotContains(t, alpha, cBeta)
	assert.Contains(t, beta, cBeta)
	assert.NotContains(t, beta, cAlpha)
	assert.Zero(t, v.fails)

	// Live lines of both clusters land in the same buffer.
	e.cc[cAlpha].AppendLog("default", "web", e.t0.Add(time.Second), "live-alpha")
	e.cc[cBeta].AppendLog("default", "web", e.t0.Add(time.Second), "live-beta")
	eventually(t, func() bool { return v.count("live-alpha") == 1 && v.count("live-beta") == 1 }, "live lines")
	assert.Len(t, v.all(), 4)
	assert.Len(t, m.Sources(), 2)

	stopped(t, m)
}

func TestLogSourceThatFailsDoesNotHoldUpOthers(t *testing.T) {
	// The pod is not on beta.
	e := newLogEnv(t, false)
	e.cc[cAlpha].AppendLog("default", "web", e.t0, "from-alpha")

	m, v := e.start(t, -1, cBeta, cAlpha)
	eventually(t, v.has("from-alpha"), "alpha lines")
	eventually(t, v.has(cBeta), "the failure of beta")

	// It is told once, however long it takes to try again.
	time.Sleep(900 * time.Millisecond)
	e.cc[cAlpha].AppendLog("default", "web", e.t0.Add(time.Second), "more-alpha")
	eventually(t, v.has("more-alpha"), "alpha goes on")

	var failures []string
	for _, l := range v.all() {
		if strings.Contains(l, cBeta) {
			failures = append(failures, l)
		}
	}
	require.Len(t, failures, 1)
	assert.Contains(t, failures[0], "not found")
	assert.Equal(t, 1, v.count("from-alpha"))

	stopped(t, m)
}

func TestLogSourceOfClusterThatIsDown(t *testing.T) {
	e := newLogEnv(t, true)
	e.cc[cAlpha].AppendLog("default", "web", e.t0, "from-alpha")
	e.cc[cBeta].AppendLog("default", "web", e.t0, "from-beta")
	e.cc[cBeta].SetReachable(false)

	m, v := e.start(t, -1, cAlpha, cBeta)
	eventually(t, v.has("from-alpha"), "alpha lines")
	assert.Zero(t, v.count("from-beta"))

	stopped(t, m)
}

func TestLogNoteSource(t *testing.T) {
	e := newLogEnv(t, true)
	e.cc[cAlpha].AppendLog("default", "web", e.t0, "from-alpha")

	m := model.NewLog(client.PodGVR, e.source(cAlpha, -1).Opts, 5*time.Millisecond)
	note := model.LogSource{
		Opts: &dao.LogOptions{Path: "default/web", Cluster: cBeta},
		Note: dao.NewInfoLogItem("beta: skipped"),
	}
	m.SetSources([]model.LogSource{note, e.source(cAlpha, -1)})
	assert.Equal(t, cAlpha, m.LogOptions().Cluster, "a note does not speak for the model")
	v := new(syncView)
	m.AddListener(v)
	m.Start(t.Context())

	eventually(t, func() bool { return v.count("skipped") == 1 && v.count("from-alpha") == 1 }, "note and logs")
	stopped(t, m)
}

// dropAndResume reads lines of two clusters whose clocks are ten minutes
// apart, drops the stream of alpha and checks it picks up after its own last
// line, while beta is left alone.
func TestLogStreamResumesFromItsOwnLastLine(t *testing.T) {
	e := newLogEnv(t, true)
	// Several lines in a same second, to see that none is lost or repeated.
	alphaAt := func(ms int) time.Time { return e.t0.Add(time.Duration(ms) * time.Millisecond) }
	betaAt := func(ms int) time.Time { return e.t0.Add(10*time.Minute + time.Duration(ms)*time.Millisecond) }
	e.cc[cAlpha].AppendLog("default", "web", alphaAt(100), "a1")
	e.cc[cAlpha].AppendLog("default", "web", alphaAt(300), "a2")
	e.cc[cBeta].AppendLog("default", "web", betaAt(100), "b1")
	e.cc[cBeta].AppendLog("default", "web", betaAt(300), "b2")

	m, v := e.start(t, -1, cAlpha, cBeta)
	eventually(t, func() bool { return v.count("a2") == 1 && v.count("b2") == 1 }, "first lines")

	e.cc[cAlpha].DropLogStreams()
	e.cc[cAlpha].AppendLog("default", "web", alphaAt(400), "a3")
	e.cc[cBeta].AppendLog("default", "web", betaAt(400), "b3")
	e.cc[cAlpha].AppendLog("default", "web", alphaAt(2500), "a4")
	eventually(t, func() bool { return v.count("a4") == 1 && v.count("b3") == 1 }, "lines after the drop")

	for _, s := range []string{"a1", "a2", "a3", "a4", "b1", "b2", "b3"} {
		assert.Equal(t, 1, v.count(s), "line %s", s)
	}

	// Alpha asked again from its own last line, not from beta's.
	aa := e.logRequests(cAlpha)
	require.Len(t, aa, 2)
	q, err := url.ParseQuery(aa[1])
	require.NoError(t, err)
	assert.Equal(t, alphaAt(300).Truncate(time.Second).Format(time.RFC3339), q.Get("sinceTime"))
	assert.Len(t, e.logRequests(cBeta), 1, "beta was left alone")

	stopped(t, m)
}

func TestLogRestartResumesEachStream(t *testing.T) {
	e := newLogEnv(t, true)
	alphaAt := func(ms int) time.Time { return e.t0.Add(time.Duration(ms) * time.Millisecond) }
	betaAt := func(ms int) time.Time { return e.t0.Add(10*time.Minute + time.Duration(ms)*time.Millisecond) }
	e.cc[cAlpha].AppendLog("default", "web", alphaAt(100), "a1")
	e.cc[cBeta].AppendLog("default", "web", betaAt(100), "b1")

	// Since seconds are blank, which is when a stream resumes.
	m, v := e.start(t, 0, cAlpha, cBeta)
	eventually(t, func() bool { return v.count("a1") == 1 && v.count("b1") == 1 }, "first lines")

	m.Stop()
	e.cc[cAlpha].AppendLog("default", "web", alphaAt(200), "a2")
	e.cc[cBeta].AppendLog("default", "web", betaAt(200), "b2")
	m.Start(context.WithValue(t.Context(), internal.KeyFleet, e.fl))
	eventually(t, func() bool { return v.count("a2") == 1 && v.count("b2") == 1 }, "lines after the restart")
	for _, s := range []string{"a1", "a2", "b1", "b2"} {
		assert.Equal(t, 1, v.count(s), "line %s", s)
	}

	// What one since time shared by all streams would have done: alpha asked
	// from beta's line, ten minutes ahead of its own, and misses a2.
	shared := dao.LogOptions{SinceTime: betaAt(200).Format(time.RFC3339Nano)}
	assert.True(t, shared.ToPodLogOptions().SinceTime.After(alphaAt(200)))

	stopped(t, m)
}

// TestSharedSinceTimeLosesLines shows the failure the per stream state fixes.
func TestSharedSinceTimeLosesLines(t *testing.T) {
	e := newLogEnv(t, true)
	e.cc[cAlpha].AppendLog("default", "web", e.t0, "a1")
	e.cc[cBeta].AppendLog("default", "web", e.t0.Add(10*time.Minute), "b1")

	var po dao.Pod
	f := e.session(cAlpha).Factory()
	po.Init(f, client.PodGVR)
	ctx := context.WithValue(t.Context(), internal.KeyFactory, dao.Factory(f))

	read := func(opts *dao.LogOptions, wait time.Duration) []string {
		cc, err := po.TailLogs(ctx, opts)
		require.NoError(t, err)
		require.Len(t, cc, 1)
		var got []string
		timeout := time.After(wait)
		for {
			select {
			case it, ok := <-cc[0]:
				if !ok {
					return got
				}
				got = append(got, string(it.Bytes))
			case <-timeout:
				return got
			}
		}
	}

	// A line of alpha, as ahead as beta's last one: with a since time shared
	// by the streams it is never seen.
	e.cc[cAlpha].AppendLog("default", "web", e.t0.Add(time.Minute), "a2")
	shared := &dao.LogOptions{Path: "default/web", Cluster: cAlpha, Container: "c", Lines: 100, SinceTime: e.t0.Add(10 * time.Minute).Format(time.RFC3339Nano)}
	shared.SinceSeconds = 0
	got := read(shared, 300*time.Millisecond)
	for _, l := range got {
		assert.NotContains(t, l, "a2", "a line before the shared since time is skipped")
	}

	own := dao.NewResume()
	own.Set(dao.StreamID{Cluster: cAlpha, Container: "c"}, e.t0.Format(time.RFC3339Nano))
	perStream := &dao.LogOptions{Path: "default/web", Cluster: cAlpha, Container: "c", Lines: 100, Resume: own}
	got = read(perStream, 300*time.Millisecond)
	require.NotEmpty(t, got)
	assert.Contains(t, got[0], "a2")
	assert.Len(t, got, 1, "a1 is not read again")
}

func (e *logEnv) session(cluster string) *fleet.Session {
	s, ok := e.fl.Get(fleet.ClusterName(cluster))
	if !ok {
		panic("no session " + cluster)
	}

	return s
}
