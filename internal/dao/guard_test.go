// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/port"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/portforward"
)

var (
	cmRes   = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	podRes  = schema.GroupVersionResource{Version: "v1", Resource: "pods"}
	nodeRes = schema.GroupVersionResource{Version: "v1", Resource: "nodes"}
	dpRes   = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	stsRes  = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "statefulsets"}
	dsRes   = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "daemonsets"}
	cjRes   = schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "cronjobs"}
	jobRes  = schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"}
)

// ctxConn is a connection bound to a named cluster.
type ctxConn struct {
	*conn
	name string
}

func (c ctxConn) ActiveContext() string { return c.name }

// boundFactory is a factory whose connection is bound to a named cluster.
type boundFactory struct {
	dao.Factory
	conn client.Connection
}

func (f boundFactory) Client() client.Connection { return f.conn }

func TestLocalPath(t *testing.T) {
	bound := func(name string) dao.Factory {
		return boundFactory{conn: ctxConn{conn: makeConn(), name: name}}
	}
	weird := "prod/eu:1"

	uu := map[string]struct {
		f    dao.Factory
		path string
		want string
		err  bool
	}{
		"unqualified":              {f: bound("east"), path: "default/web", want: "default/web"},
		"unqualified-cluster-wide": {f: bound("east"), path: "web", want: "web"},
		"empty":                    {f: bound("east"), path: "", want: ""},
		"qualified-same":           {f: bound("east"), path: client.ClusterFQN("east", "default/web"), want: "default/web"},
		"qualified-other":          {f: bound("east"), path: client.ClusterFQN("west", "default/web"), err: true},
		"qualified-other-prefix":   {f: bound("east"), path: client.ClusterFQN("eas", "default/web"), err: true},
		"qualified-other-suffix":   {f: bound("east"), path: client.ClusterFQN("easts", "default/web"), err: true},
		"slash-colon-same":         {f: bound(weird), path: client.ClusterFQN(weird, "default/web"), want: "default/web"},
		"slash-colon-other":        {f: bound(weird), path: client.ClusterFQN("prod/eu:2", "default/web"), err: true},
		"slash-colon-unqualified":  {f: bound(weird), path: "default/web", want: "default/web"},
		"nil-factory":              {f: nil, path: "default/web", want: "default/web"},
		"nil-factory-qualified":    {f: nil, path: client.ClusterFQN("east", "default/web"), err: true},
		"nil-conn":                 {f: boundFactory{}, path: "default/web", want: "default/web"},
		"nil-conn-qualified":       {f: boundFactory{}, path: client.ClusterFQN("east", "default/web"), err: true},
		"test-factory-qualified":   {f: makeFactory(), path: client.ClusterFQN("east", "default/web"), err: true},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			got, err := dao.LocalPath(u.f, u.path)
			if u.err {
				require.ErrorIs(t, err, dao.ErrWrongCluster)
				require.ErrorIs(t, err, client.ErrWrongCluster)
				assert.Contains(t, err.Error(), "default/web")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, u.want, got)
		})
	}
}

func TestLocalPathErrorNamesBothClusters(t *testing.T) {
	f := boundFactory{conn: ctxConn{conn: makeConn(), name: "east"}}
	_, err := dao.LocalPath(f, client.ClusterFQN("west", "default/web"))
	require.ErrorIs(t, err, dao.ErrWrongCluster)
	assert.Contains(t, err.Error(), `"west"`)
	assert.Contains(t, err.Error(), `"east"`)
	assert.Contains(t, err.Error(), "default/web")
}

func TestLocalPathUnqualifiedDoesNotAllocate(t *testing.T) {
	var f dao.Factory = boundFactory{conn: ctxConn{conn: makeConn(), name: "east"}}
	allocs := testing.AllocsPerRun(100, func() {
		_, _ = dao.LocalPath(f, "default/web")
	})
	assert.Zero(t, allocs)
}

// ----------------------------------------------------------------------------
// Two fake clusters holding the very same objects.

type twin struct {
	t  *testing.T
	fl *fleet.Fleet
	cc map[string]*fakecluster.Cluster
}

func newTwin(t *testing.T) *twin {
	t.Helper()

	e := &twin{t: t, cc: map[string]*fakecluster.Cluster{}}
	var cc []*fakecluster.Cluster
	for _, n := range []string{"east", "west"} {
		c := fakecluster.New(t, fakecluster.Options{Name: n})
		seed(c)
		e.cc[n] = c
		cc = append(cc, c)
	}
	kc := fakecluster.Kubeconfig(t, cc...)
	e.fl = fleet.New(fakecluster.Config(t, kc, "east"), fleet.Options{})
	t.Cleanup(e.fl.Close)
	require.NoError(t, e.fl.Dial(context.Background(), "east", "west"))
	for _, s := range e.fl.Sessions() {
		s.Factory().Start(client.BlankNamespace)
	}

	return e
}

func (e *twin) east() *watch.Factory {
	s, ok := e.fl.Get("east")
	require.True(e.t, ok)

	return s.Factory()
}

// reqs counts the requests each cluster got so far.
func (e *twin) reqs() map[string]int {
	m := make(map[string]int, len(e.cc))
	for n, c := range e.cc {
		m[n] = len(c.Requests())
	}

	return m
}

func withSpec(o *unstructured.Unstructured, spec map[string]any) *unstructured.Unstructured {
	o.Object["spec"] = spec

	return o
}

func template() map[string]any {
	return map[string]any{
		"metadata": map[string]any{"labels": map[string]any{"app": "web"}},
		"spec": map[string]any{
			"containers": []any{map[string]any{"name": "web", "image": "nginx"}},
		},
	}
}

func workloadSpec() map[string]any {
	return map[string]any{
		"replicas": int64(1),
		"selector": map[string]any{"matchLabels": map[string]any{"app": "web"}},
		"template": template(),
	}
}

func seed(c *fakecluster.Cluster) {
	c.AddResource(metav1.APIResource{Name: "cronjobs", Kind: "CronJob", Namespaced: true}, schema.GroupVersion{Group: "batch", Version: "v1"})
	c.AddResource(metav1.APIResource{Name: "jobs", Kind: "Job", Namespaced: true}, schema.GroupVersion{Group: "batch", Version: "v1"})

	po := withSpec(fakecluster.Pod("default", "web"), template()["spec"].(map[string]any))
	po.Object["status"] = map[string]any{"phase": "Running"}

	cj := withSpec(fakecluster.NewObject("batch/v1", "CronJob", "default", "web"), map[string]any{
		"schedule": "* * * * *",
		"suspend":  false,
		"jobTemplate": map[string]any{"spec": map[string]any{"template": map[string]any{
			"spec": map[string]any{
				"restartPolicy": "OnFailure",
				"containers":    []any{map[string]any{"name": "web", "image": "nginx"}},
			},
		}}},
	})

	c.Add(
		fakecluster.NewObject("v1", "ConfigMap", "default", "web"),
		po,
		fakecluster.NewObject("v1", "Node", "", "n1"),
		withSpec(fakecluster.NewObject("apps/v1", "Deployment", "default", "web"), workloadSpec()),
		withSpec(fakecluster.NewObject("apps/v1", "StatefulSet", "default", "web"), workloadSpec()),
		withSpec(fakecluster.NewObject("apps/v1", "DaemonSet", "default", "web"), map[string]any{
			"selector": map[string]any{"matchLabels": map[string]any{"app": "web"}},
			"template": template(),
		}),
		cj,
	)
}

func replicas(c *fakecluster.Cluster, gvr schema.GroupVersionResource) func() any {
	return func() any {
		o, ok := c.Get(gvr, "default", "web")
		if !ok {
			return "gone"
		}
		n, _, _ := unstructured.NestedInt64(o.Object, "spec", "replicas")

		return n
	}
}

func restarted(c *fakecluster.Cluster, gvr schema.GroupVersionResource) func() any {
	return func() any {
		o, ok := c.Get(gvr, "default", "web")
		if !ok {
			return "gone"
		}
		s, _, _ := unstructured.NestedString(o.Object, "spec", "template", "metadata", "annotations", "kubectl.kubernetes.io/restartedAt")

		return s != ""
	}
}

func exists(c *fakecluster.Cluster, gvr schema.GroupVersionResource, ns, name string) func() any {
	return func() any {
		_, ok := c.Get(gvr, ns, name)

		return ok
	}
}

func unschedulable(c *fakecluster.Cluster) func() any {
	return func() any {
		o, _ := c.Get(nodeRes, "", "n1")
		b, _, _ := unstructured.NestedBool(o.Object, "spec", "unschedulable")

		return b
	}
}

type mutation struct {
	// path is the object's path on its own cluster.
	path string
	run  func(ctx context.Context, f *watch.Factory, path string) error
	// effect reads what the operation changes on a cluster.
	effect func(c *fakecluster.Cluster) func() any
}

func mutations() map[string]mutation {
	nop := func(f *watch.Factory, gvr *client.GVR, a dao.Accessor) dao.Accessor {
		a.Init(f, gvr)

		return a
	}

	return map[string]mutation{
		"generic-delete": {
			path: "default/web",
			run: func(ctx context.Context, f *watch.Factory, p string) error {
				return nop(f, client.CmGVR, new(dao.Generic)).(dao.Nuker).Delete(ctx, p, nil, dao.DefaultGrace)
			},
			effect: func(c *fakecluster.Cluster) func() any { return exists(c, cmRes, "default", "web") },
		},
		"pod-delete": {
			path: "default/web",
			run: func(ctx context.Context, f *watch.Factory, p string) error {
				return nop(f, client.PodGVR, new(dao.Pod)).(dao.Nuker).Delete(ctx, p, nil, dao.DefaultGrace)
			},
			effect: func(c *fakecluster.Cluster) func() any { return exists(c, podRes, "default", "web") },
		},
		"deployment-scale": {
			path: "default/web",
			run: func(ctx context.Context, f *watch.Factory, p string) error {
				return nop(f, client.DpGVR, new(dao.Deployment)).(dao.Scalable).Scale(ctx, p, 5)
			},
			effect: func(c *fakecluster.Cluster) func() any { return replicas(c, dpRes) },
		},
		"deployment-restart": {
			path: "default/web",
			run: func(ctx context.Context, f *watch.Factory, p string) error {
				return nop(f, client.DpGVR, new(dao.Deployment)).(dao.Restartable).Restart(ctx, p, &metav1.PatchOptions{})
			},
			effect: func(c *fakecluster.Cluster) func() any { return restarted(c, dpRes) },
		},
		"statefulset-scale": {
			path: "default/web",
			run: func(ctx context.Context, f *watch.Factory, p string) error {
				return nop(f, client.StsGVR, new(dao.StatefulSet)).(dao.Scalable).Scale(ctx, p, 3)
			},
			effect: func(c *fakecluster.Cluster) func() any { return replicas(c, stsRes) },
		},
		"statefulset-restart": {
			path: "default/web",
			run: func(ctx context.Context, f *watch.Factory, p string) error {
				return nop(f, client.StsGVR, new(dao.StatefulSet)).(dao.Restartable).Restart(ctx, p, &metav1.PatchOptions{})
			},
			effect: func(c *fakecluster.Cluster) func() any { return restarted(c, stsRes) },
		},
		"daemonset-restart": {
			path: "default/web",
			run: func(ctx context.Context, f *watch.Factory, p string) error {
				return nop(f, client.DsGVR, new(dao.DaemonSet)).(dao.Restartable).Restart(ctx, p, &metav1.PatchOptions{})
			},
			effect: func(c *fakecluster.Cluster) func() any { return restarted(c, dsRes) },
		},
		"node-cordon": {
			path: "n1",
			run: func(_ context.Context, f *watch.Factory, p string) error {
				return nop(f, client.NodeGVR, new(dao.Node)).(dao.NodeMaintainer).ToggleCordon(p, true)
			},
			effect: unschedulable,
		},
		"node-drain": {
			path: "n1",
			run: func(_ context.Context, f *watch.Factory, p string) error {
				return nop(f, client.NodeGVR, new(dao.Node)).(dao.NodeMaintainer).Drain(p, dao.DrainOptions{Timeout: 5 * time.Second}, io.Discard)
			},
			effect: unschedulable,
		},
		"cronjob-run": {
			path: "default/web",
			run: func(_ context.Context, f *watch.Factory, p string) error {
				return nop(f, client.CjGVR, new(dao.CronJob)).(dao.Runnable).Run(p)
			},
			effect: func(c *fakecluster.Cluster) func() any {
				return func() any { return len(c.List(jobRes, "default")) }
			},
		},
		"cronjob-suspend": {
			path: "default/web",
			run: func(ctx context.Context, f *watch.Factory, p string) error {
				return nop(f, client.CjGVR, new(dao.CronJob)).(*dao.CronJob).ToggleSuspend(ctx, p)
			},
			effect: func(c *fakecluster.Cluster) func() any {
				return func() any {
					o, _ := c.Get(cjRes, "default", "web")
					b, _, _ := unstructured.NestedBool(o.Object, "spec", "suspend")

					return b
				}
			},
		},
	}
}

func TestMutationsRefuseForeignPaths(t *testing.T) {
	for name, m := range mutations() {
		t.Run(name, func(t *testing.T) {
			e := newTwin(t)
			before := e.reqs()
			baseline := map[string]any{}
			for n, c := range e.cc {
				baseline[n] = m.effect(c)()
			}

			err := m.run(context.Background(), e.east(), client.ClusterFQN("west", m.path))

			require.ErrorIs(t, err, dao.ErrWrongCluster)
			assert.Equal(t, before, e.reqs(), "no request may reach any api server")
			for n, c := range e.cc {
				assert.Equal(t, baseline[n], m.effect(c)(), n)
			}
		})
	}
}

// What a row of several clusters is the ID of is not an object of the cluster a
// factory is bound to: no mutation reads it as one.
func TestMutationsRefuseGroupRows(t *testing.T) {
	for name, m := range mutations() {
		t.Run(name, func(t *testing.T) {
			e := newTwin(t)
			before := e.reqs()
			baseline := map[string]any{}
			for n, c := range e.cc {
				baseline[n] = m.effect(c)()
			}

			err := m.run(context.Background(), e.east(), client.GroupFQN(m.path))

			require.ErrorIs(t, err, client.ErrGroupRow)
			assert.Equal(t, before, e.reqs(), "no request may reach any api server")
			for n, c := range e.cc {
				assert.Equal(t, baseline[n], m.effect(c)(), n)
			}
		})
	}
}

func TestMutationsAcceptOwnPaths(t *testing.T) {
	for name, m := range mutations() {
		t.Run(name, func(t *testing.T) {
			plain, qualified := newTwin(t), newTwin(t)
			baseline := m.effect(plain.cc["east"])()

			require.NoError(t, m.run(context.Background(), plain.east(), m.path))
			require.NoError(t, m.run(context.Background(), qualified.east(), client.ClusterFQN("east", m.path)))

			got := m.effect(plain.cc["east"])()
			assert.NotEqual(t, baseline, got, "the operation must change something")
			assert.Equal(t, got, m.effect(qualified.cc["east"])())
			assert.Equal(t, baseline, m.effect(qualified.cc["west"])(), "the other cluster is untouched")
		})
	}
}

func TestScalerRefusesForeignPaths(t *testing.T) {
	e := newTwin(t)
	var s dao.Scaler
	s.Init(e.east(), client.DpGVR)
	before := e.reqs()

	err := s.Scale(context.Background(), client.ClusterFQN("west", "default/web"), 9)
	require.ErrorIs(t, err, dao.ErrWrongCluster)
	_, err = s.Replicas(context.Background(), client.ClusterFQN("west", "default/web"))
	require.ErrorIs(t, err, dao.ErrWrongCluster)

	assert.Equal(t, before, e.reqs())
}

func TestScalerRefusesGroupRows(t *testing.T) {
	e := newTwin(t)
	var s dao.Scaler
	s.Init(e.east(), client.DpGVR)
	before := e.reqs()
	id := client.GroupFQN("default/web")

	require.ErrorIs(t, s.Scale(context.Background(), id, 9), client.ErrGroupRow)
	_, err := s.Replicas(context.Background(), id)
	require.ErrorIs(t, err, client.ErrGroupRow)

	assert.Equal(t, before, e.reqs())
	assert.EqualValues(t, 1, replicas(e.cc["east"], dpRes)())
}

func TestLocalPathRefusesGroupRows(t *testing.T) {
	id := client.GroupFQN("default/web")
	for name, f := range map[string]dao.Factory{"bound": boundFactory{conn: ctxConn{conn: makeConn(), name: "east"}}, "none": nil} {
		_, err := dao.LocalPath(f, id)
		require.ErrorIs(t, err, client.ErrGroupRow, name)
	}
	_, err := client.LocalPath(nil, id)
	require.ErrorIs(t, err, client.ErrGroupRow)
}

// ----------------------------------------------------------------------------
// Everything else that takes a path.

func TestOtherPathsRefuseForeignPaths(t *testing.T) {
	testOtherPaths(t, func(p string) string { return client.ClusterFQN("west", p) }, dao.ErrWrongCluster)
}

// A row that stands for several clusters is on none of them: what takes a path
// refuses its ID, and never reads it as the path of the cluster it is bound to.
func TestOtherPathsRefuseGroupRows(t *testing.T) {
	testOtherPaths(t, client.GroupFQN, client.ErrGroupRow)
}

func testOtherPaths(t *testing.T, foreign func(string) string, want error) {
	t.Helper()

	ctxWith := func(f dao.Factory, kv ...any) context.Context {
		ctx := context.WithValue(context.Background(), internal.KeyFactory, f)
		for i := 0; i+1 < len(kv); i += 2 {
			ctx = context.WithValue(ctx, kv[i], kv[i+1])
		}

		return ctx
	}
	init := func(a dao.Accessor, f dao.Factory, gvr *client.GVR) dao.Accessor {
		a.Init(f, gvr)

		return a
	}

	uu := map[string]func(f *watch.Factory) error{
		"generic-get": func(f *watch.Factory) error {
			_, err := init(new(dao.Generic), f, client.CmGVR).Get(context.Background(), foreign("default/web"))
			return err
		},
		"generic-describe": func(f *watch.Factory) error {
			_, err := init(new(dao.Generic), f, client.CmGVR).(dao.Describer).Describe(foreign("default/web"))
			return err
		},
		"generic-yaml": func(f *watch.Factory) error {
			_, err := init(new(dao.Generic), f, client.CmGVR).(dao.Describer).ToYAML(foreign("default/web"), false)
			return err
		},
		"resource-get": func(f *watch.Factory) error {
			_, err := init(new(dao.Resource), f, client.CmGVR).Get(context.Background(), foreign("default/web"))
			return err
		},
		"resource-yaml": func(f *watch.Factory) error {
			_, err := init(new(dao.Resource), f, client.CmGVR).(dao.Describer).ToYAML(foreign("default/web"), false)
			return err
		},
		"table-get": func(f *watch.Factory) error {
			_, err := init(new(dao.Table), f, client.CmGVR).Get(context.Background(), foreign("default/web"))
			return err
		},
		"dynamic-get": func(f *watch.Factory) error {
			_, err := init(new(dao.Dynamic), f, client.CmGVR).Get(context.Background(), foreign("default/web"))
			return err
		},
		"pod-get": func(f *watch.Factory) error {
			_, err := init(new(dao.Pod), f, client.PodGVR).Get(context.Background(), foreign("default/web"))
			return err
		},
		"pod-logs": func(f *watch.Factory) error {
			var p dao.Pod
			p.Init(f, client.PodGVR)
			_, err := p.Logs(foreign("default/web"), nil)
			return err
		},
		"pod-controller": func(f *watch.Factory) error {
			var p dao.Pod
			p.Init(f, client.PodGVR)
			_, err := p.Pod(foreign("default/web"))
			return err
		},
		"pod-instance": func(f *watch.Factory) error {
			var p dao.Pod
			p.Init(f, client.PodGVR)
			_, err := p.GetInstance(foreign("default/web"))
			return err
		},
		"pod-podspec": func(f *watch.Factory) error {
			var p dao.Pod
			p.Init(f, client.PodGVR)
			_, err := p.GetPodSpec(foreign("default/web"))
			return err
		},
		"pod-setimages": func(f *watch.Factory) error {
			var p dao.Pod
			p.Init(f, client.PodGVR)
			return p.SetImages(context.Background(), foreign("default/web"), dao.ImageSpecs{})
		},
		"pod-taillogs": func(f *watch.Factory) error {
			var p dao.Pod
			p.Init(f, client.PodGVR)
			_, err := p.TailLogs(ctxWith(f), &dao.LogOptions{Path: foreign("default/web"), Container: "web"})
			return err
		},
		"pod-taillogs-context-factory-differs": func(f *watch.Factory) error {
			// The DAO is bound to the right cluster, the context to the wrong one.
			var p dao.Pod
			p.Init(f, client.PodGVR)
			_, err := p.TailLogs(ctxWith(f), &dao.LogOptions{Path: client.ClusterFQN("north", "default/web"), Container: "web"})
			return err
		},
		"deployment-taillogs": func(f *watch.Factory) error {
			var d dao.Deployment
			d.Init(f, client.DpGVR)
			_, err := d.TailLogs(ctxWith(f), &dao.LogOptions{Path: foreign("default/web")})
			return err
		},
		"deployment-pod": func(f *watch.Factory) error {
			var d dao.Deployment
			d.Init(f, client.DpGVR)
			_, err := d.Pod(foreign("default/web"))
			return err
		},
		"deployment-podspec": func(f *watch.Factory) error {
			var d dao.Deployment
			d.Init(f, client.DpGVR)
			_, err := d.GetPodSpec(foreign("default/web"))
			return err
		},
		"deployment-images": func(f *watch.Factory) error {
			var d dao.Deployment
			d.Init(f, client.DpGVR)
			_, err := d.ListImages(context.Background(), foreign("default/web"))
			return err
		},
		"deployment-setimages": func(f *watch.Factory) error {
			var d dao.Deployment
			d.Init(f, client.DpGVR)
			return d.SetImages(context.Background(), foreign("default/web"), dao.ImageSpecs{})
		},
		"statefulset-setimages": func(f *watch.Factory) error {
			var s dao.StatefulSet
			s.Init(f, client.StsGVR)
			return s.SetImages(context.Background(), foreign("default/web"), dao.ImageSpecs{})
		},
		"statefulset-taillogs": func(f *watch.Factory) error {
			var s dao.StatefulSet
			s.Init(f, client.StsGVR)
			_, err := s.TailLogs(ctxWith(f), &dao.LogOptions{Path: foreign("default/web")})
			return err
		},
		"daemonset-setimages": func(f *watch.Factory) error {
			var d dao.DaemonSet
			d.Init(f, client.DsGVR)
			return d.SetImages(context.Background(), foreign("default/web"), dao.ImageSpecs{})
		},
		"daemonset-taillogs": func(f *watch.Factory) error {
			var d dao.DaemonSet
			d.Init(f, client.DsGVR)
			_, err := d.TailLogs(ctxWith(f), &dao.LogOptions{Path: foreign("default/web")})
			return err
		},
		"replicaset-rollback": func(f *watch.Factory) error {
			var r dao.ReplicaSet
			r.Init(f, client.RsGVR)
			return r.Rollback(foreign("default/web"))
		},
		"node-get": func(f *watch.Factory) error {
			_, err := init(new(dao.Node), f, client.NodeGVR).Get(context.Background(), foreign("n1"))
			return err
		},
		"fetch-node": func(f *watch.Factory) error {
			_, err := dao.FetchNode(context.Background(), f, foreign("n1"))
			return err
		},
		"secret-describe": func(f *watch.Factory) error {
			_, err := init(new(dao.Secret), f, client.SecGVR).(dao.Describer).Describe(foreign("default/web"))
			return err
		},
		"cronjob-images": func(f *watch.Factory) error {
			var c dao.CronJob
			c.Init(f, client.CjGVR)
			_, err := c.ListImages(context.Background(), foreign("default/web"))
			return err
		},
		"workload-delete": func(f *watch.Factory) error {
			var w dao.Workload
			w.Init(f, client.WkGVR)
			ctx := context.WithValue(context.Background(), internal.KeyGVR, client.PodGVR)
			return w.Delete(ctx, foreign("default/web"), nil, dao.DefaultGrace)
		},
		"helm-get": func(f *watch.Factory) error {
			_, err := init(new(dao.HelmChart), f, client.HmGVR).Get(context.Background(), foreign("default/rel"))
			return err
		},
		"helm-values": func(f *watch.Factory) error {
			_, err := init(new(dao.HelmChart), f, client.HmGVR).(dao.Valuer).GetValues(foreign("default/rel"), true)
			return err
		},
		"helm-describe": func(f *watch.Factory) error {
			_, err := init(new(dao.HelmChart), f, client.HmGVR).(dao.Describer).Describe(foreign("default/rel"))
			return err
		},
		"helm-yaml": func(f *watch.Factory) error {
			_, err := init(new(dao.HelmChart), f, client.HmGVR).(dao.Describer).ToYAML(foreign("default/rel"), false)
			return err
		},
		"helm-delete": func(f *watch.Factory) error {
			return init(new(dao.HelmChart), f, client.HmGVR).(dao.Nuker).Delete(context.Background(), foreign("default/rel"), nil, dao.DefaultGrace)
		},
		"helm-uninstall": func(f *watch.Factory) error {
			return init(new(dao.HelmChart), f, client.HmGVR).(*dao.HelmChart).Uninstall(foreign("default/rel"), true)
		},
		"helm-history-get": func(f *watch.Factory) error {
			_, err := init(new(dao.HelmHistory), f, client.HmhGVR).Get(context.Background(), foreign("default/rel")+":1")
			return err
		},
		"helm-history-describe": func(f *watch.Factory) error {
			_, err := init(new(dao.HelmHistory), f, client.HmhGVR).(dao.Describer).Describe(foreign("default/rel") + ":1")
			return err
		},
		"helm-history-rollback": func(f *watch.Factory) error {
			return init(new(dao.HelmHistory), f, client.HmhGVR).(*dao.HelmHistory).Rollback(context.Background(), foreign("default/rel"), "1")
		},
		"helm-history-delete": func(f *watch.Factory) error {
			return init(new(dao.HelmHistory), f, client.HmhGVR).(dao.Nuker).Delete(context.Background(), foreign("default/rel"), nil, dao.DefaultGrace)
		},
		"helm-history-list": func(f *watch.Factory) error {
			_, err := init(new(dao.HelmHistory), f, client.HmhGVR).List(ctxWith(f, internal.KeyFQN, foreign("default/rel")), "")
			return err
		},
		"container-list": func(f *watch.Factory) error {
			_, err := init(new(dao.Container), f, client.CoGVR).List(ctxWith(f, internal.KeyPath, foreign("default/web")), "")
			return err
		},
		"image-scan-list": func(f *watch.Factory) error {
			_, err := init(new(dao.ImageScan), f, client.ScnGVR).List(ctxWith(f, internal.KeyPath, foreign("default/web"), internal.KeyGVR, client.PodGVR), "")
			return err
		},
		"rbac-list": func(f *watch.Factory) error {
			_, err := init(new(dao.Rbac), f, client.RoGVR).List(ctxWith(f, internal.KeyPath, foreign("default/role"), internal.KeyGVR, client.RoGVR), "")
			return err
		},
		"job-list": func(f *watch.Factory) error {
			_, err := init(new(dao.Job), f, client.JobGVR).List(ctxWith(f, internal.KeyPath, foreign("default/web")), "default")
			return err
		},
		"port-forward-list": func(f *watch.Factory) error {
			_, err := init(new(dao.PortForward), f, client.PfGVR).List(ctxWith(f, internal.KeyBenchCfg, "x", internal.KeyPath, foreign("default/web")), "")
			return err
		},
		"scan-for-refs": func(f *watch.Factory) error {
			_, err := dao.ScanForRefs(ctxWith(f, internal.KeyGVR, client.CmGVR, internal.KeyPath, foreign("default/web"), internal.KeyWait, true), f)
			return err
		},
		"scan-for-sa-refs": func(f *watch.Factory) error {
			_, err := dao.ScanForSARefs(ctxWith(f, internal.KeyPath, foreign("default/web"), internal.KeyWait, true), f)
			return err
		},
		"policy-list": func(f *watch.Factory) error {
			_, err := init(new(dao.Policy), f, client.PolGVR).List(ctxWith(f, internal.KeySubjectKind, "User", internal.KeySubjectName, foreign("default/bob")), "")
			return err
		},
		"port-forwarder-start": func(f *watch.Factory) error {
			_, err := dao.NewPortForwarder(f).Start(foreign("default/web"), port.PortTunnel{Container: "web", Address: "localhost", LocalPort: "8080", ContainerPort: "80"})
			return err
		},
		"port-forward-delete": func(f *watch.Factory) error {
			return init(new(dao.PortForward), f, client.PfGVR).(dao.Nuker).Delete(context.Background(), foreign("default/web"), nil, dao.DefaultGrace)
		},
	}

	for name, run := range uu {
		if errors.Is(want, client.ErrGroupRow) && name == "pod-taillogs-context-factory-differs" {
			continue // It names a cluster of its own.
		}
		t.Run(name, func(t *testing.T) {
			e := newTwin(t)
			before := e.reqs()

			err := run(e.east())

			require.ErrorIs(t, err, want)
			assert.Equal(t, before, e.reqs(), "no request may reach any api server")
		})
	}
}

func TestFactoryGetGuard(t *testing.T) {
	e := newTwin(t)
	east := e.east()
	before := e.reqs()

	_, err := east.Get(client.PodGVR, client.ClusterFQN("west", "default/web"), true, nil)
	require.ErrorIs(t, err, dao.ErrWrongCluster)
	_, err = east.CanForInstance(client.ClusterFQN("west", "default/web"), client.PodGVR, client.GetAccess)
	require.ErrorIs(t, err, dao.ErrWrongCluster)
	assert.Equal(t, before, e.reqs())

	for _, p := range []string{"default/web", client.ClusterFQN("east", "default/web")} {
		o, err := east.Get(client.PodGVR, p, true, nil)
		require.NoError(t, err, p)
		assert.Equal(t, "web", o.(*unstructured.Unstructured).GetName())
	}
	assert.Zero(t, e.cc["west"].RequestCount("/api/v1/namespaces/default/pods"), "west was never asked")
}

// ----------------------------------------------------------------------------
// Logs.

func TestPodLogsOwnQualifiedPath(t *testing.T) {
	e := newTwin(t)
	var p dao.Pod
	p.Init(e.east(), client.PodGVR)

	for _, path := range []string{"default/web", client.ClusterFQN("east", "default/web")} {
		req, err := p.Logs(path, &v1.PodLogOptions{})
		require.NoError(t, err)
		raw, err := req.DoRaw(context.Background())
		require.NoError(t, err)
		assert.Equal(t, "a log line\n", string(raw))
	}
}

func TestTailLogsOwnQualifiedPath(t *testing.T) {
	e := newTwin(t)
	f := e.east()
	var p dao.Pod
	p.Init(f, client.PodGVR)

	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), internal.KeyFactory, f))
	defer cancel()
	cc, err := p.TailLogs(ctx, &dao.LogOptions{Path: client.ClusterFQN("east", "default/web"), Container: "web"})
	require.NoError(t, err)
	require.Len(t, cc, 1)

	select {
	case item := <-cc[0]:
		require.NotNil(t, item)
		assert.Contains(t, string(item.Bytes), "a log line")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "no log line")
	}
}

// ----------------------------------------------------------------------------
// Port forwards.

type fwd struct {
	id      string
	stopped bool
}

func (*fwd) Start(string, port.PortTunnel) (*portforward.PortForwarder, error) { return nil, nil }
func (f *fwd) Stop()                                                           { f.stopped = true }
func (f *fwd) ID() string                                                      { return f.id }
func (*fwd) Container() string                                                 { return "web" }
func (*fwd) Port() string                                                      { return "8080:80" }
func (*fwd) Address() string                                                   { return "localhost" }
func (f *fwd) FQN() string                                                     { return f.id }
func (*fwd) Active() bool                                                      { return true }
func (*fwd) SetActive(bool)                                                    {}
func (*fwd) Age() time.Time                                                    { return time.Now() }
func (*fwd) HasPortMapping(string) bool                                        { return true }

func TestDeleteForwarderGuard(t *testing.T) {
	e := newTwin(t)
	f := e.east()
	pf := &fwd{id: dao.PortForwardID("default/web", "web", "8080:80")}
	f.AddForwarder(pf)

	require.ErrorIs(t, f.DeleteForwarder(client.ClusterFQN("west", "default/web")), dao.ErrWrongCluster)
	assert.False(t, pf.stopped, "a forward of another cluster's pod must survive")
	assert.Len(t, f.Forwarders(), 1)
	_, ok := f.ForwarderFor(client.ClusterFQN("west", pf.id))
	assert.False(t, ok)

	var d dao.PortForward
	d.Init(f, client.PfGVR)
	require.ErrorIs(t, d.Delete(context.Background(), client.ClusterFQN("west", "default/web"), nil, dao.DefaultGrace), dao.ErrWrongCluster)
	assert.False(t, pf.stopped)
	assert.Len(t, f.Forwarders(), 1)

	require.NoError(t, f.DeleteForwarder(client.ClusterFQN("east", "default/web")))
	assert.True(t, pf.stopped)
	assert.Empty(t, f.Forwarders())
}

func TestPortForwarderStart(t *testing.T) {
	e := newTwin(t)
	tt := port.PortTunnel{Container: "web", Address: "localhost", LocalPort: "8080", ContainerPort: "80"}
	before := e.reqs()

	_, err := dao.NewPortForwarder(e.east()).Start(client.ClusterFQN("west", "default/web"), tt)
	require.ErrorIs(t, err, dao.ErrWrongCluster)
	assert.Equal(t, before, e.reqs())

	// An own qualified path creates the very same forward as the plain one.
	plain := dao.NewPortForwarder(e.east())
	_, err = plain.Start("default/web", tt)
	require.NoError(t, err)
	own := dao.NewPortForwarder(e.east())
	_, err = own.Start(client.ClusterFQN("east", "default/web"), tt)
	require.NoError(t, err)
	assert.Equal(t, plain.ID(), own.ID(), "the forward is keyed by the plain path")
	assert.Equal(t, "default/web:web", own.FQN())
	assert.Zero(t, e.cc["west"].RequestCount("/api/v1/namespaces/default/pods"))
}
