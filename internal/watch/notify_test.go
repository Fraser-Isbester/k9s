// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package watch

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/fake"
)

// keys collects the keys a subscription is told of.
type keys struct {
	mx sync.Mutex
	kk []string
}

func (k *keys) add(key string) {
	k.mx.Lock()
	k.kk = append(k.kk, key)
	k.mx.Unlock()
}

func (k *keys) get() []string {
	k.mx.Lock()
	defer k.mx.Unlock()

	return append([]string(nil), k.kk...)
}

func replicaSet(ns, name, rv string) *unstructured.Unstructured {
	rs := &unstructured.Unstructured{}
	rs.SetAPIVersion("apps/v1")
	rs.SetKind("ReplicaSet")
	rs.SetNamespace(ns)
	rs.SetName(name)
	rs.SetResourceVersion(rv)

	return rs
}

func newRsFactory(t *testing.T, objs ...runtime.Object) (*Factory, dynamic.ResourceInterface) {
	t.Helper()

	dial := fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{client.RsGVR.GVR(): "ReplicaSetList"},
		objs...,
	)
	f := NewFactory(dynConn{dial: dial})
	f.Start("ns1")
	t.Cleanup(f.Terminate)

	return f, dial.Resource(client.RsGVR.GVR()).Namespace("ns1")
}

func TestSubscribeAddUpdateDelete(t *testing.T) {
	f, rs := newRsFactory(t)
	var got keys
	cancel, err := f.Subscribe(client.RsGVR, "ns1", got.add)
	require.NoError(t, err)
	defer cancel()
	assert.Equal(t, 1, f.Subscriptions())

	ctx := context.Background()
	_, err = rs.Create(ctx, replicaSet("ns1", "a", "1"), metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(got.get()) == 1 }, 5*time.Second, 5*time.Millisecond)

	_, err = rs.Update(ctx, replicaSet("ns1", "a", "2"), metav1.UpdateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(got.get()) == 2 }, 5*time.Second, 5*time.Millisecond)

	require.NoError(t, rs.Delete(ctx, "a", metav1.DeleteOptions{}))
	require.Eventually(t, func() bool { return len(got.get()) == 3 }, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, []string{"ns1/a", "ns1/a", "ns1/a"}, got.get())
}

func TestSubscribeReportsWhatTheInformerHolds(t *testing.T) {
	f, _ := newRsFactory(t, replicaSet("ns1", "a", "1"), replicaSet("ns1", "b", "1"))
	_, err := f.List(client.RsGVR, "ns1", true, labels.Everything())
	require.NoError(t, err)

	var got keys
	cancel, err := f.Subscribe(client.RsGVR, "ns1", got.add)
	require.NoError(t, err)
	defer cancel()
	require.Eventually(t, func() bool { return len(got.get()) == 2 }, 5*time.Second, 5*time.Millisecond)
}

func TestSubscribeCancelRemovesHandler(t *testing.T) {
	f, rs := newRsFactory(t)
	var got keys
	cancel, err := f.Subscribe(client.RsGVR, "ns1", got.add)
	require.NoError(t, err)
	assert.Equal(t, 1, f.Subscriptions())

	cancel()
	cancel()
	assert.Zero(t, f.Subscriptions())

	_, err = rs.Create(context.Background(), replicaSet("ns1", "a", "1"), metav1.CreateOptions{})
	require.NoError(t, err)
	// The informer sees it, the subscription does not.
	require.Eventually(t, func() bool {
		oo, err := f.List(client.RsGVR, "ns1", false, labels.Everything())
		return err == nil && len(oo) == 1
	}, 5*time.Second, 5*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, got.get())
}

func TestSubscribeRefusedWithoutAccess(t *testing.T) {
	f := NewFactory(noAccess{dynConn{dial: fake.NewSimpleDynamicClient(runtime.NewScheme())}})
	defer f.Terminate()

	_, err := f.Subscribe(client.RsGVR, "ns1", func(string) {})
	require.Error(t, err)
	assert.Zero(t, f.Subscriptions())
}

type noAccess struct{ dynConn }

func (noAccess) CanI(string, *client.GVR, string, []string) (bool, error) { return false, nil }

func TestTerminateChangesGeneration(t *testing.T) {
	f := NewFactory(dynConn{dial: fake.NewSimpleDynamicClient(runtime.NewScheme())})
	gen := f.Generation()
	f.Terminate()
	assert.NotEqual(t, gen, f.Generation())
}

func TestSameVersion(t *testing.T) {
	uu := map[string]struct {
		a, b any
		want bool
	}{
		"same":      {replicaSet("n", "a", "7"), replicaSet("n", "a", "7"), true},
		"differs":   {replicaSet("n", "a", "7"), replicaSet("n", "a", "8"), false},
		"unversion": {replicaSet("n", "a", ""), replicaSet("n", "a", ""), false},
		"not meta":  {"a", "a", false},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, sameVersion(u.a, u.b))
		})
	}
}

func TestSubscribeEventsToClusterScopedObjects(t *testing.T) {
	dial := fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{client.NodeGVR.GVR(): "NodeList"},
	)
	f := NewFactory(dynConn{dial: dial})
	f.Start(client.BlankNamespace)
	t.Cleanup(f.Terminate)

	var got eventCollector
	cancel, err := f.SubscribeEvents(client.NodeGVR, client.ClusterScope, got.add)
	require.NoError(t, err)
	defer cancel()

	node := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata":   map[string]any{"name": "n1", "resourceVersion": "1"},
	}}
	_, err = dial.Resource(client.NodeGVR.GVR()).Create(context.Background(), node, metav1.CreateOptions{})
	require.NoError(t, err)

	// The scope of a node is not a namespace its events are told apart by.
	require.Eventually(t, func() bool { return len(got.get()) == 1 }, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, "n1", got.get()[0].Key)
}
