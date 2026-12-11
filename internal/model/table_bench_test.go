// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/informers"
)

// memFactory is a dao.Factory that serves prebuilt objects.
type memFactory struct {
	objs []runtime.Object
}

var _ dao.Factory = (*memFactory)(nil)

func (*memFactory) Client() client.Connection { return client.NewTestAPIClient() }

func (f *memFactory) Get(*client.GVR, string, bool, labels.Selector) (runtime.Object, error) {
	if len(f.objs) == 0 {
		return nil, nil
	}

	return f.objs[0], nil
}

func (f *memFactory) List(*client.GVR, string, bool, labels.Selector) ([]runtime.Object, error) {
	return f.objs, nil
}

func (*memFactory) ForResource(string, *client.GVR) (informers.GenericInformer, error) {
	return nil, nil
}

func (*memFactory) CanForResource(string, *client.GVR, []string) (informers.GenericInformer, error) {
	return nil, nil
}
func (*memFactory) WaitForCacheSync()            {}
func (*memFactory) DeleteForwarder(string) error { return nil }
func (*memFactory) Forwarders() watch.Forwarders {
	return nil
}

// nopListener swallows what the model publishes.
type nopListener struct{}

func (nopListener) TableNoData(*model1.TableData)      {}
func (nopListener) TableDataChanged(*model1.TableData) {}
func (nopListener) TableLoadFailed(error)              {}

func benchCtx(f dao.Factory) context.Context {
	ctx := context.WithValue(context.Background(), internal.KeyFactory, f)
	ctx = context.WithValue(ctx, internal.KeyFields, "")

	return context.WithValue(ctx, internal.KeyWithMetrics, false)
}

func BenchmarkTableRefresh(b *testing.B) {
	for _, sz := range []struct {
		name string
		n    int
	}{{"10k", 10_000}, {"30k", 30_000}} {
		pods := fakecluster.GenPods(sz.n, 20, 1)
		f := &memFactory{objs: make([]runtime.Object, len(pods))}
		for i, p := range pods {
			f.objs[i] = p
		}
		ta := model.NewTable(client.PodGVR)
		ta.SetNamespace(client.NamespaceAll)
		ta.AddListener(nopListener{})
		ctx := benchCtx(f)
		require.NoError(b, ta.Refresh(ctx))

		b.Run("pods/"+sz.name+"/nochange", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				if err := ta.Refresh(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("pods/"+sz.name+"/1change", func(b *testing.B) {
			b.ReportAllocs()
			for i := range b.N {
				b.StopTimer()
				p := pods[(i*7919)%len(pods)].DeepCopy()
				fakecluster.MutatePod(p, i)
				pods[(i*7919)%len(pods)], f.objs[(i*7919)%len(pods)] = p, p
				b.StartTimer()
				if err := ta.Refresh(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// benchEnv is a fleet of fake clusters with informers synced on demand.
type benchEnv struct {
	fl *fleet.Fleet
	cc []*fakecluster.Cluster
}

func newBenchEnv(tb testing.TB, names ...string) *benchEnv {
	tb.Helper()

	e := &benchEnv{cc: make([]*fakecluster.Cluster, len(names))}
	for i, n := range names {
		e.cc[i] = fakecluster.New(tb, fakecluster.Options{Name: n})
		e.cc[i].AddCRD("example.com", "v1", "widgets", "Widget", true)
	}
	kc := fakecluster.Kubeconfig(tb, e.cc...)
	e.fl = fleet.New(fakecluster.ConfigWithTimeout(tb, kc, names[0], time.Minute), fleet.Options{})
	tb.Cleanup(e.fl.Close)
	require.NoError(tb, e.fl.Dial(context.Background(), names...))
	for _, s := range e.fl.Sessions() {
		s.Factory().Start(client.BlankNamespace)
		require.NoError(tb, s.Meta().LoadResources(s.Factory()))
	}

	return e
}

func (e *benchEnv) ctx() context.Context {
	ctx := context.WithValue(context.Background(), internal.KeyFleet, e.fl)
	ctx = context.WithValue(ctx, internal.KeyFactory, e.fl.DefaultSession().Factory())
	ctx = context.WithValue(ctx, internal.KeyFields, "")

	return context.WithValue(ctx, internal.KeyWithMetrics, false)
}

// waitRows refreshes the table until it shows n rows, so informers are synced
// before anything is timed.
func waitRows(ctx context.Context, tb testing.TB, ta *model.Table, n int) {
	tb.Helper()

	require.Eventually(tb, func() bool {
		return ta.Refresh(ctx) == nil && ta.RowCount() == n
	}, 2*time.Minute, 100*time.Millisecond, "table shows %d rows", n)
}

func BenchmarkTableRefreshGeneric(b *testing.B) {
	e := newBenchEnv(b, "solo")
	e.cc[0].Add(fakecluster.GenWidgets(10_000)...)
	ta := model.NewTable(client.NewGVR("example.com/v1/widgets"))
	ta.SetNamespace(client.NamespaceAll)
	ta.AddListener(nopListener{})
	ctx := e.ctx()
	waitRows(ctx, b, ta, 10_000)

	b.Run("widgets/10k", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if err := ta.Refresh(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkFleetRefresh(b *testing.B) {
	names := []string{"east", "west", "north"}
	e := newBenchEnv(b, names...)
	for i, c := range e.cc {
		pods := fakecluster.GenPods(10_000, 20, int64(i+1))
		for _, p := range pods {
			p.SetName(fmt.Sprintf("%s-%s", names[i], p.GetName()))
		}
		c.Add(pods...)
	}
	ta := model.NewTable(client.PodGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetFanoutTimings(time.Minute, time.Minute)
	ta.AddListener(nopListener{})
	ctx := e.ctx()
	waitRows(ctx, b, ta, 30_000)

	b.Run("3x10k", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if err := ta.Refresh(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})
}
