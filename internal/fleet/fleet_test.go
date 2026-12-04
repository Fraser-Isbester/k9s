// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fleet_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/tools/clientcmd"
)

// setup starts one fake cluster per name, each holding a pod named after it,
// and returns a fleet reading the generated kubeconfig.
func setup(t *testing.T, opts fleet.Options, names ...string) (f *fleet.Fleet, clusters map[string]*fakecluster.Cluster) {
	t.Helper()

	cc := make([]*fakecluster.Cluster, len(names))
	clusters = make(map[string]*fakecluster.Cluster, len(names))
	for i, n := range names {
		cc[i] = fakecluster.New(t, fakecluster.Options{Name: n})
		cc[i].Add(fakecluster.Pod("default", "pod-"+n))
		clusters[n] = cc[i]
	}
	kc := fakecluster.Kubeconfig(t, cc...)
	f = fleet.New(fakecluster.Config(t, kc, names[0]), opts)
	t.Cleanup(f.Close)

	return f, clusters
}

func podNames(t *testing.T, f *watch.Factory) []string {
	t.Helper()

	oo, err := f.List(client.PodGVR, client.BlankNamespace, true, labels.Everything())
	require.NoError(t, err)
	names := make([]string, 0, len(oo))
	for _, o := range oo {
		names = append(names, o.(interface{ GetName() string }).GetName())
	}

	return names
}

func sessionNames(ss []*fleet.Session) []fleet.ClusterName {
	names := make([]fleet.ClusterName, len(ss))
	for i, s := range ss {
		names[i] = s.Name()
	}

	return names
}

func TestDial(t *testing.T) {
	f, _ := setup(t, fleet.Options{}, "east", "west", "north")
	require.NoError(t, f.Dial(context.Background(), "east", "west", "north"))

	ss := f.Sessions()
	assert.Equal(t, []fleet.ClusterName{"east", "west", "north"}, sessionNames(ss))
	assert.Equal(t, sessionNames(ss), sessionNames(f.Ready()))
	assert.Equal(t, fleet.ClusterName("east"), f.Primary().Name())

	for i, s := range ss {
		assert.Equal(t, fleet.Ready, s.Health())
		assert.Equal(t, string(s.Name()), s.Context())
		require.NoError(t, s.Err())
		require.NotNil(t, s.Conn())
		require.NotNil(t, s.Factory())
		assert.Equal(t, string(s.Name()), s.Conn().ActiveContext())
		assert.Same(t, s.Conn(), s.Factory().Client())
		for _, o := range ss[i+1:] {
			assert.NotSame(t, s.Conn(), o.Conn())
			assert.NotSame(t, s.Factory(), o.Factory())
			assert.NotSame(t, s.Meta(), o.Meta())
		}

		s.Factory().Start(client.BlankNamespace)
		assert.Equal(t, []string{"pod-" + string(s.Name())}, podNames(t, s.Factory()), "only this cluster's objects")
	}

	got, ok := f.Get("west")
	require.True(t, ok)
	assert.Same(t, ss[1], got)
	_, ok = f.Get("nope")
	assert.False(t, ok)
}

func TestDialIsIdempotent(t *testing.T) {
	f, cc := setup(t, fleet.Options{}, "east")
	require.NoError(t, f.Dial(context.Background(), "east"))
	s := f.Primary()
	n := cc["east"].RequestCount("/")

	require.NoError(t, f.Dial(context.Background(), "east", "east"))
	assert.Equal(t, n, cc["east"].RequestCount("/"), "no second dial")
	assert.Same(t, s, f.Primary())
	assert.Len(t, f.Sessions(), 1)
}

func TestDialUnreachableClusterIsKept(t *testing.T) {
	f, cc := setup(t, fleet.Options{}, "east", "west", "north")
	cc["west"].SetReachable(false)
	require.NoError(t, f.Dial(context.Background(), "east", "west", "north"))

	assert.Equal(t, []fleet.ClusterName{"east", "west", "north"}, sessionNames(f.Sessions()))
	assert.Equal(t, []fleet.ClusterName{"east", "north"}, sessionNames(f.Ready()))
	w, _ := f.Get("west")
	assert.Equal(t, fleet.Failed, w.Health())
	require.Error(t, w.Err())
	assert.Nil(t, w.Conn())
	assert.Nil(t, w.Factory())
	assert.NotNil(t, w.Meta(), "static metadata is still there")

	// Still down: redial reports it and the session stays failed.
	require.Error(t, f.Redial(context.Background(), "west"))
	assert.Equal(t, fleet.Failed, w.Health())

	cc["west"].SetReachable(true)
	require.NoError(t, f.Redial(context.Background(), "west"))
	assert.Equal(t, fleet.Ready, w.Health())
	require.NoError(t, w.Err())
	require.NotNil(t, w.Conn())
	require.NotNil(t, w.Factory())
	assert.Len(t, f.Ready(), 3)
	assert.Equal(t, []fleet.ClusterName{"east", "west", "north"}, sessionNames(f.Sessions()), "order is stable")

	require.Error(t, f.Redial(context.Background(), "nope"))
}

func TestDialUnknownContext(t *testing.T) {
	f, cc := setup(t, fleet.Options{}, "east", "west")
	err := f.Dial(context.Background(), "east", "nope", "nada")
	require.Error(t, err)
	assert.Contains(t, err.Error(), `"nope"`)
	assert.Contains(t, err.Error(), `"nada"`)
	assert.Empty(t, f.Sessions())
	assert.Nil(t, f.Primary())
	assert.Zero(t, cc["east"].RequestCount("/"), "nothing is dialed on a typo")
}

func TestDialConcurrencyIsBounded(t *testing.T) {
	var cur, peak atomic.Int32
	dial := func(_ context.Context, cfg *client.Config) (client.Connection, error) {
		n := cur.Add(1)
		defer cur.Add(-1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		c, err := client.NewConnection(cfg, slog.Default())
		if err != nil {
			return nil, err
		}

		return c, nil
	}
	names := []string{"c1", "c2", "c3", "c4", "c5", "c6"}
	f, _ := setup(t, fleet.Options{Dialer: dial, Concurrency: 2}, names...)

	require.NoError(t, f.Dial(context.Background(), names...))
	assert.Len(t, f.Ready(), len(names))
	assert.Equal(t, int32(2), peak.Load())
}

func TestDialAbandonsHangingDialer(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	dial := func(_ context.Context, cfg *client.Config) (client.Connection, error) {
		if ct, _ := cfg.CurrentContextName(); ct == "west" {
			<-release // Ignores its context on purpose.
			return nil, errors.New("released")
		}
		c, err := client.NewConnection(cfg, slog.Default())
		if err != nil {
			return nil, err
		}

		return c, nil
	}
	f, _ := setup(t, fleet.Options{Dialer: dial, DialTimeout: 150 * time.Millisecond}, "east", "west", "north")

	start := time.Now()
	require.NoError(t, f.Dial(context.Background(), "east", "west", "north"))
	assert.Less(t, time.Since(start), 3*time.Second)

	assert.Equal(t, []fleet.ClusterName{"east", "north"}, sessionNames(f.Ready()))
	w, _ := f.Get("west")
	assert.Equal(t, fleet.Failed, w.Health())
	require.Error(t, w.Err())
	assert.Contains(t, w.Err().Error(), "timed out")
}

func TestRemoveCancelsDialInFlight(t *testing.T) {
	entered := make(chan struct{})
	ended := make(chan error, 1)
	dial := func(ctx context.Context, cfg *client.Config) (client.Connection, error) {
		if ct, _ := cfg.CurrentContextName(); ct == "west" {
			close(entered)
			<-ctx.Done()
			ended <- ctx.Err()
			return nil, ctx.Err()
		}
		c, err := client.NewConnection(cfg, slog.Default())
		if err != nil {
			return nil, err
		}

		return c, nil
	}
	f, _ := setup(t, fleet.Options{Dialer: dial, DialTimeout: time.Minute}, "east", "west")

	dialed := make(chan error, 1)
	go func() { dialed <- f.Dial(context.Background(), "east", "west") }()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("west was never dialed")
	}

	f.Remove("west")

	select {
	case err := <-ended:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("the dial of the removed session was not canceled")
	}
	select {
	case err := <-dialed:
		require.NoError(t, err, "the caller's context is not what ended it")
	case <-time.After(10 * time.Second):
		t.Fatal("Dial did not return")
	}
	assert.Equal(t, []fleet.ClusterName{"east"}, sessionNames(f.Sessions()))
}

func TestDialContextCanceled(t *testing.T) {
	f, _ := setup(t, fleet.Options{}, "east", "west")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, f.Dial(ctx, "east", "west"), context.Canceled)
	assert.Empty(t, f.Ready())
	assert.Len(t, f.Sessions(), 2, "sessions are kept so they can be redialed")
	require.NoError(t, f.Redial(context.Background(), "east"))
	assert.Len(t, f.Ready(), 1)
}

func TestDialProxyFor(t *testing.T) {
	var asked sync.Map
	opts := fleet.Options{ProxyFor: func(ctx string) (fleet.ProxyFunc, error) {
		asked.Store(ctx, true)
		if ctx == "west" {
			return nil, errors.New("bad proxy")
		}

		return nil, nil
	}}
	f, _ := setup(t, opts, "east", "west")
	require.NoError(t, f.Dial(context.Background(), "east", "west"))

	_, ok := asked.Load("east")
	assert.True(t, ok)
	assert.Equal(t, []fleet.ClusterName{"east"}, sessionNames(f.Ready()))
	w, _ := f.Get("west")
	require.ErrorContains(t, w.Err(), "bad proxy")
}

func TestDialMetricsFor(t *testing.T) {
	spec := &client.MetricsSpec{Name: "thanos", Kind: client.PrometheusKind, URL: "https://prom.example.com"}
	opts := fleet.Options{MetricsFor: func(ctx string) *client.MetricsSpec {
		if ctx == "west" {
			return spec
		}

		return nil
	}}
	f, _ := setup(t, opts, "east", "west", "north")
	require.NoError(t, f.Dial(context.Background(), "east", "west", "north"))

	for n, want := range map[fleet.ClusterName]*client.MetricsSpec{"east": nil, "west": spec, "north": nil} {
		s, ok := f.Get(n)
		require.True(t, ok, n)
		assert.Same(t, want, s.Conn().Config().MetricsSpec(), n)
	}
	w, _ := f.Get("west")
	assert.False(t, client.DialMetrics(w.Conn()).Status().Default)
	e, _ := f.Get("east")
	assert.True(t, client.DialMetrics(e.Conn()).Status().Default)
}

func TestDialSkipsDuplicateServer(t *testing.T) {
	east := fakecluster.New(t, fakecluster.Options{Name: "east"})
	west := fakecluster.New(t, fakecluster.Options{Name: "west"})
	kc := fakecluster.Kubeconfig(t, east, west)
	raw, err := clientcmd.LoadFromFile(kc)
	require.NoError(t, err)
	alias := raw.Contexts["east"].DeepCopy()
	raw.Contexts["east-alias"] = alias
	require.NoError(t, clientcmd.WriteToFile(*raw, kc))

	f := fleet.New(fakecluster.Config(t, kc, "east"), fleet.Options{})
	t.Cleanup(f.Close)
	require.NoError(t, f.Dial(context.Background(), "east", "east-alias", "west"))

	assert.Equal(t, []fleet.ClusterName{"east", "west"}, sessionNames(f.Sessions()))
	sk := f.Skipped()
	require.Contains(t, sk, "east-alias")
	assert.Contains(t, sk["east-alias"], "east")
	assert.NotContains(t, sk, "west")

	// The reservation outlives a later dial of the alias.
	require.NoError(t, f.Dial(context.Background(), "east-alias"))
	assert.Len(t, f.Sessions(), 2)
}

type stubForwarder struct {
	watch.Forwarder
	id      string
	stopped atomic.Bool
}

func (s *stubForwarder) ID() string { return s.id }
func (s *stubForwarder) Stop()      { s.stopped.Store(true) }

func TestAdopt(t *testing.T) {
	f, cc := setup(t, fleet.Options{}, "east", "west")
	conn, err := client.NewConnection(fakecluster.Config(t, fakecluster.Kubeconfig(t, cc["east"]), "east"), slog.Default())
	require.NoError(t, err)
	fac := watch.NewFactory(conn)

	s, err := f.Adopt(conn, fac)
	require.NoError(t, err)
	assert.Equal(t, fleet.ClusterName("east"), s.Name())
	assert.Same(t, conn, s.Conn())
	assert.Same(t, fac, s.Factory())
	assert.Equal(t, fleet.Ready, s.Health())
	assert.Same(t, s, f.Primary())

	_, err = f.Adopt(conn, fac)
	require.Error(t, err, "already adopted")

	// The adopted session is not dialed again.
	n := cc["east"].RequestCount("/")
	require.NoError(t, f.Dial(context.Background(), "east", "west"))
	assert.Equal(t, n, cc["east"].RequestCount("/"))
	assert.Equal(t, []fleet.ClusterName{"east", "west"}, sessionNames(f.Sessions()))
	assert.Same(t, conn, s.Conn())
}

func TestPrimary(t *testing.T) {
	f, _ := setup(t, fleet.Options{}, "east", "west")
	assert.Nil(t, f.Primary())
	require.NoError(t, f.Dial(context.Background(), "east", "west"))
	assert.Equal(t, fleet.ClusterName("east"), f.Primary().Name())

	require.NoError(t, f.SetPrimary("west"))
	assert.Equal(t, fleet.ClusterName("west"), f.Primary().Name())
	require.Error(t, f.SetPrimary("nope"))
	assert.Equal(t, fleet.ClusterName("west"), f.Primary().Name())

	f.Remove("west")
	assert.Equal(t, fleet.ClusterName("east"), f.Primary().Name(), "falls back to the first session")
}

func TestRemoveAndClose(t *testing.T) {
	f, _ := setup(t, fleet.Options{}, "east", "west")
	require.NoError(t, f.Dial(context.Background(), "east", "west"))
	e, _ := f.Get("east")
	w, _ := f.Get("west")

	fe, fw := e.Factory(), w.Factory()
	pe, pw := &stubForwarder{id: "e"}, &stubForwarder{id: "w"}
	fe.AddForwarder(pe)
	fw.AddForwarder(pw)
	me := e.Meta()
	assert.Same(t, me, dao.MetaFor(fe))

	f.Remove("east")
	assert.True(t, pe.stopped.Load(), "factory is terminated")
	assert.False(t, pw.stopped.Load())
	assert.Empty(t, fe.Forwarders())
	assert.Nil(t, e.Factory())
	assert.Nil(t, e.Conn())
	assert.NotSame(t, me, dao.MetaFor(fe), "metadata is released")
	dao.ReleaseMeta(fe)
	_, ok := f.Get("east")
	assert.False(t, ok)
	assert.Equal(t, []fleet.ClusterName{"west"}, sessionNames(f.Sessions()))

	// A removed context can be dialed again.
	require.NoError(t, f.Dial(context.Background(), "east"))
	assert.Equal(t, []fleet.ClusterName{"west", "east"}, sessionNames(f.Sessions()))

	f.Close()
	assert.True(t, pw.stopped.Load())
	assert.Empty(t, f.Sessions())
	assert.Nil(t, w.Factory())
	require.Error(t, f.Dial(context.Background(), "east"))
	f.Close()
	e.Close()
}

func TestSessionCheck(t *testing.T) {
	f, cc := setup(t, fleet.Options{FailAfter: 2}, "east")
	require.NoError(t, f.Dial(context.Background(), "east"))
	s := f.Primary()
	assert.Equal(t, fleet.Ready, s.Check())

	cc["east"].SetReachable(false)
	assert.Equal(t, fleet.Degraded, s.Check())
	require.Error(t, s.Err())
	assert.Equal(t, fleet.Failed, s.Check())
	assert.Empty(t, f.Ready())

	cc["east"].SetReachable(true)
	assert.Equal(t, fleet.Ready, s.Check())
	assert.NoError(t, s.Err())
}

func TestConcurrentAccessWhileDialing(t *testing.T) {
	names := []string{"c1", "c2", "c3", "c4"}
	f, cc := setup(t, fleet.Options{Concurrency: 2}, names...)
	for _, c := range cc {
		c.SetLatency(10 * time.Millisecond)
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				for _, s := range f.Sessions() {
					_ = s.Health()
					_ = s.Err()
					_ = s.Meta()
					_ = s.Conn()
					if got, ok := f.Get(s.Name()); ok {
						got.Check()
					}
				}
				_ = f.Ready()
				_ = f.Primary()
			}
		}()
	}

	require.NoError(t, f.Dial(context.Background(), names...))
	require.NoError(t, f.Redial(context.Background(), "c1"))
	close(done)
	wg.Wait()
	assert.Len(t, f.Ready(), len(names))
}

func TestHeterogeneousDiscovery(t *testing.T) {
	f, cc := setup(t, fleet.Options{}, "east", "west")
	cc["east"].AddCRD("example.com", "v1", "widgets", "Widget", true)
	require.NoError(t, f.Dial(context.Background(), "east", "west"))

	metas := make(map[fleet.ClusterName]*dao.Meta)
	for _, s := range f.Sessions() {
		s.Factory().Start(client.BlankNamespace)
		require.NoError(t, s.Meta().LoadResources(s.Factory()))
		metas[s.Name()] = s.Meta()
	}

	assert.NotEqual(t, client.NoGVR, metas["east"].Lookup("widgets"))
	assert.Equal(t, client.NoGVR, metas["west"].Lookup("widgets"))
	assert.Equal(t, client.NoGVR, metas["west"].Lookup("Widget"))
	assert.Len(t, metas["east"].AllGVRs(), len(metas["west"].AllGVRs())+1, "widgets only exists on east")
	assert.NotEqual(t, client.NoGVR, metas["west"].Lookup("pods"))
}
