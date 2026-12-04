// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

var podRes = schema.GroupVersionResource{Version: "v1", Resource: "pods"}

func connect(t *testing.T, kubeconfig, name string) *client.APIClient {
	t.Helper()

	conn, err := client.NewConnection(fakecluster.Config(t, kubeconfig, name), slog.Default())
	require.NoError(t, err)

	return conn
}

func eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()

	require.Eventually(t, cond, 5*time.Second, 10*time.Millisecond, msg)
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

func TestConnects(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "east"})
	kc := fakecluster.Kubeconfig(t, c)

	conn := connect(t, kc, "east")
	assert.Equal(t, "east", conn.ActiveContext())
	assert.True(t, conn.ConnectionOK())
	assert.True(t, conn.CheckConnectivity())
	v, err := conn.ServerVersion()
	require.NoError(t, err)
	assert.Equal(t, "v1.30.0", v.GitVersion)
	assert.Positive(t, c.RequestCount("/version"))
	assert.Positive(t, c.RequestCount("/api"))
}

func TestInformerListAndWatch(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "east"})
	c.Add(fakecluster.Pod("default", "p1"), fakecluster.Pod("kube-system", "p2"))
	conn := connect(t, fakecluster.Kubeconfig(t, c), "east")

	f := watch.NewFactory(conn)
	f.Start(client.BlankNamespace)
	t.Cleanup(f.Terminate)

	assert.ElementsMatch(t, []string{"p1", "p2"}, podNames(t, f))

	c.Add(fakecluster.Pod("default", "p3"))
	eventually(t, func() bool { return len(podNames(t, f)) == 3 }, "added pod must show up")

	upd := fakecluster.Pod("default", "p3")
	upd.SetLabels(map[string]string{"app": "x"})
	c.Update(upd)
	eventually(t, func() bool {
		oo, err := f.List(client.PodGVR, "default", false, labels.SelectorFromSet(labels.Set{"app": "x"}))
		return err == nil && len(oo) == 1
	}, "modified pod must show up")

	c.Delete(podRes, "default", "p1")
	eventually(t, func() bool { return len(podNames(t, f)) == 2 }, "deleted pod must go away")
}

// A cache that is still filling must not report an object as missing.
func TestGetBeforeTheCacheHasSynced(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "east"})
	c.Add(fakecluster.Pod("default", "p1"))
	conn := connect(t, fakecluster.Kubeconfig(t, c), "east")
	c.SetLatency(300 * time.Millisecond)

	f := watch.NewFactory(conn)
	f.Start(client.BlankNamespace)
	t.Cleanup(f.Terminate)

	o, err := f.Get(client.PodGVR, "default/p1", false, labels.Everything())
	require.NoError(t, err)
	require.NotNil(t, o)

	_, err = f.Get(client.PodGVR, "default/ghost", false, labels.Everything())
	assert.True(t, apierrors.IsNotFound(err), "%v", err)
}

func TestTable(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "east"})
	c.Add(fakecluster.Pod("default", "p1"), fakecluster.Pod("default", "p2"), fakecluster.Pod("other", "p3"))
	conn := connect(t, fakecluster.Kubeconfig(t, c), "east")
	f := watch.NewFactory(conn)
	t.Cleanup(f.Terminate)

	var tbl dao.Table
	tbl.Init(f, client.PodGVR)
	oo, err := tbl.List(context.Background(), "default")
	require.NoError(t, err)
	require.Len(t, oo, 1)
	table := oo[0].(*metav1.Table)
	require.Len(t, table.Rows, 2)
	var cols []string
	for _, cd := range table.ColumnDefinitions {
		cols = append(cols, cd.Name)
	}
	assert.Equal(t, []string{"Namespace", "Name", "Age"}, cols)
	assert.Equal(t, "default", table.Rows[0].Cells[0])
	assert.Equal(t, "p1", table.Rows[0].Cells[1])

	oo, err = tbl.List(context.Background(), client.BlankNamespace)
	require.NoError(t, err)
	assert.Len(t, oo[0].(*metav1.Table).Rows, 3)

	c.SetColumns(podRes, "Name", "Ready", "Age")
	oo, err = tbl.List(context.Background(), "default")
	require.NoError(t, err)
	cols = nil
	for _, cd := range oo[0].(*metav1.Table).ColumnDefinitions {
		cols = append(cols, cd.Name)
	}
	assert.Equal(t, []string{"Namespace", "Name", "Ready", "Age"}, cols)
}

func TestReachability(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "east"})
	kc := fakecluster.Kubeconfig(t, c)
	conn := connect(t, kc, "east")
	assert.True(t, conn.CheckConnectivity())

	c.SetReachable(false)
	assert.False(t, conn.CheckConnectivity())
	_, err := client.NewConnection(fakecluster.Config(t, kc, "east"), slog.Default())
	require.Error(t, err)

	c.SetReachable(true)
	assert.True(t, conn.CheckConnectivity())
	_ = connect(t, kc, "east")
}

func TestLatency(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "slow"})
	conn := connect(t, fakecluster.Kubeconfig(t, c), "slow")

	c.SetLatency(100 * time.Millisecond)
	start := time.Now()
	assert.True(t, conn.CheckConnectivity())
	assert.GreaterOrEqual(t, time.Since(start), 100*time.Millisecond)
}

func TestWrites(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "east"})
	c.Add(fakecluster.Pod("default", "p1"), fakecluster.Pod("default", "p2"))
	conn := connect(t, fakecluster.Kubeconfig(t, c), "east")
	dyn, err := conn.DynDial()
	require.NoError(t, err)
	pods := dyn.Resource(podRes).Namespace("default")
	ctx := context.Background()

	_, err = pods.Patch(ctx, "p1", types.MergePatchType, []byte(`{"metadata":{"labels":{"a":"b"}}}`), metav1.PatchOptions{})
	require.NoError(t, err)
	o, ok := c.Get(podRes, "default", "p1")
	require.True(t, ok)
	assert.Equal(t, map[string]string{"a": "b"}, o.GetLabels())

	o.SetAnnotations(map[string]string{"x": "y"})
	_, err = pods.Update(ctx, o, metav1.UpdateOptions{})
	require.NoError(t, err)
	o, _ = c.Get(podRes, "default", "p1")
	assert.Equal(t, map[string]string{"x": "y"}, o.GetAnnotations())

	require.NoError(t, pods.Delete(ctx, "p2", metav1.DeleteOptions{}))
	_, ok = c.Get(podRes, "default", "p2")
	assert.False(t, ok)
	require.Error(t, pods.Delete(ctx, "p2", metav1.DeleteOptions{}))

	_, err = pods.Create(ctx, fakecluster.Pod("default", "p4"), metav1.CreateOptions{})
	require.NoError(t, err)
	assert.Len(t, c.List(podRes, "default"), 2)
	_, err = pods.Create(ctx, fakecluster.Pod("default", "p4"), metav1.CreateOptions{})
	require.Error(t, err)
}

func TestDeny(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "east"})
	conn := connect(t, fakecluster.Kubeconfig(t, c), "east")

	ok, err := conn.CanI("default", client.PodGVR, "", []string{client.ListVerb})
	require.NoError(t, err)
	assert.True(t, ok)

	c.Deny("list", "pods")
	// The answer is cached by the connection: ask a fresh one.
	conn = connect(t, fakecluster.Kubeconfig(t, c), "east")
	ok, err = conn.CanI("default", client.PodGVR, "", []string{client.ListVerb})
	require.Error(t, err)
	assert.False(t, ok)
	ok, err = conn.CanI("default", client.SvcGVR, "", []string{client.ListVerb})
	require.NoError(t, err)
	assert.True(t, ok)
}

func TestIsolation(t *testing.T) {
	east := fakecluster.New(t, fakecluster.Options{Name: "east"})
	west := fakecluster.New(t, fakecluster.Options{Name: "west"})
	east.Add(fakecluster.Pod("default", "e1"))
	west.Add(fakecluster.Pod("default", "w1"), fakecluster.Pod("default", "w2"))
	kc := fakecluster.Kubeconfig(t, east, west)

	ce, cw := connect(t, kc, "east"), connect(t, kc, "west")
	assert.Equal(t, "east", ce.ActiveContext())
	assert.Equal(t, "west", cw.ActiveContext())
	fe, fw := watch.NewFactory(ce), watch.NewFactory(cw)
	fe.Start(client.BlankNamespace)
	fw.Start(client.BlankNamespace)
	t.Cleanup(fe.Terminate)
	t.Cleanup(fw.Terminate)
	assert.ElementsMatch(t, []string{"e1"}, podNames(t, fe))
	assert.ElementsMatch(t, []string{"w1", "w2"}, podNames(t, fw))

	east.Add(fakecluster.Pod("default", "e2"))
	eventually(t, func() bool { return len(podNames(t, fe)) == 2 }, "east sees its pod")
	assert.ElementsMatch(t, []string{"w1", "w2"}, podNames(t, fw))

	west.SetReachable(false)
	assert.False(t, cw.CheckConnectivity())
	assert.True(t, ce.CheckConnectivity())
	assert.Empty(t, east.List(schema.GroupVersionResource{Version: "v1", Resource: "nodes"}, ""))
}
