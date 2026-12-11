// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package watch

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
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
	"k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

type eventCollector struct {
	mx     sync.Mutex
	events []ObjectEvent
}

func (c *eventCollector) add(ev ObjectEvent) {
	c.mx.Lock()
	c.events = append(c.events, ev)
	c.mx.Unlock()
}

func (c *eventCollector) get() []ObjectEvent {
	c.mx.Lock()
	defer c.mx.Unlock()
	return append([]ObjectEvent(nil), c.events...)
}

func TestSubscribeEventsAddUpdateDelete(t *testing.T) {
	f, rs := newRsFactory(t)
	var got eventCollector
	cancel, err := f.SubscribeEvents(client.RsGVR, "ns1", got.add)
	require.NoError(t, err)
	defer cancel()

	ctx := context.Background()
	_, err = rs.Create(ctx, replicaSet("ns1", "a", "1"), metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(got.get()) == 1 }, 5*time.Second, 5*time.Millisecond)

	_, err = rs.Update(ctx, replicaSet("ns1", "a", "2"), metav1.UpdateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(got.get()) == 2 }, 5*time.Second, 5*time.Millisecond)

	require.NoError(t, rs.Delete(ctx, "a", metav1.DeleteOptions{}))
	require.Eventually(t, func() bool { return len(got.get()) == 3 }, 5*time.Second, 5*time.Millisecond)

	evs := got.get()
	assert.Equal(t, EventAdd, evs[0].Type)
	assert.Equal(t, "ns1/a", evs[0].Key)
	require.NotNil(t, evs[0].Object)
	assert.Equal(t, "1", evs[0].Object.(*unstructured.Unstructured).GetResourceVersion())

	assert.Equal(t, EventUpdate, evs[1].Type)
	assert.Equal(t, "ns1/a", evs[1].Key)
	require.NotNil(t, evs[1].Object)
	assert.Equal(t, "2", evs[1].Object.(*unstructured.Unstructured).GetResourceVersion())

	assert.Equal(t, EventDelete, evs[2].Type)
	assert.Equal(t, "ns1/a", evs[2].Key)
	require.NotNil(t, evs[2].Object)
}

func TestExtractObjectEventTombstone(t *testing.T) {
	rs := replicaSet("ns1", "gone", "9")
	tomb := cache.DeletedFinalStateUnknown{Key: "ns1/gone", Obj: rs}

	key, obj, ok := extractObjectEvent(tomb, "ns1")
	require.True(t, ok)
	assert.Equal(t, "ns1/gone", key)
	assert.Equal(t, rs, obj)

	_, _, ok = extractObjectEvent(tomb, "ns2")
	assert.False(t, ok)
}

func TestSubscribeEventsClusterWideInMemoryNSFilter(t *testing.T) {
	dial := fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{client.RsGVR.GVR(): "ReplicaSetList"},
	)
	f := NewFactory(dynConn{dial: dial})
	f.Start("ns1")
	t.Cleanup(f.Terminate)

	var gotNS1 eventCollector
	cancel, err := f.SubscribeEvents(client.RsGVR, "ns1", gotNS1.add)
	require.NoError(t, err)
	defer cancel()

	// Should have promoted to a single cluster-wide factory.
	f.mx.RLock()
	assert.Len(t, f.factories, 1)
	_, hasClusterWide := f.factories[client.BlankNamespace]
	f.mx.RUnlock()
	assert.True(t, hasClusterWide)

	ctx := context.Background()
	_, err = dial.Resource(client.RsGVR.GVR()).Namespace("ns2").Create(ctx, replicaSet("ns2", "other", "1"), metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = dial.Resource(client.RsGVR.GVR()).Namespace("ns1").Create(ctx, replicaSet("ns1", "mine", "1"), metav1.CreateOptions{})
	require.NoError(t, err)

	require.Eventually(t, func() bool { return len(gotNS1.get()) == 1 }, 5*time.Second, 5*time.Millisecond)
	evs := gotNS1.get()
	assert.Equal(t, "ns1/mine", evs[0].Key)
	assert.Equal(t, EventAdd, evs[0].Type)
}

type countingConn struct {
	dynConn
	calls atomic.Int64
}

func (c *countingConn) CanI(_ string, _ *client.GVR, _ string, _ []string) (bool, error) {
	c.calls.Add(1)
	return true, nil
}

func TestRBACCacheTTL(t *testing.T) {
	dial := fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{client.RsGVR.GVR(): "ReplicaSetList"},
	)
	conn := &countingConn{dynConn: dynConn{dial: dial}}
	f := NewFactory(conn)
	now := time.Now()
	f.rbac.now = func() time.Time { return now }
	f.rbac.ttl = 10 * time.Second
	f.Start("ns1")
	t.Cleanup(f.Terminate)

	// First List checks CanI("ns1", ...) and CanI("", ...) for cluster-wide promotion.
	_, err := f.List(client.RsGVR, "ns1", false, labels.Everything())
	require.NoError(t, err)
	initialCalls := conn.calls.Load()
	assert.GreaterOrEqual(t, initialCalls, int64(1))

	// Repeated List, HasSynced, SubscribeEvents should hit the TTL cache (0 new CanI calls).
	for range 10 {
		_, err = f.List(client.RsGVR, "ns1", false, labels.Everything())
		require.NoError(t, err)
		_, err = f.HasSynced(client.RsGVR, "ns1")
		require.NoError(t, err)
	}
	assert.Equal(t, initialCalls, conn.calls.Load())

	// Advance past TTL -> next call refreshes CanI.
	now = now.Add(11 * time.Second)
	_, err = f.HasSynced(client.RsGVR, "ns1")
	require.NoError(t, err)
	assert.Greater(t, conn.calls.Load(), initialCalls)
}

func TestWaitForCacheSyncContextDoesNotHoldLock(t *testing.T) {
	dial := fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{client.RsGVR.GVR(): "ReplicaSetList"},
	)
	dial.PrependReactor("list", "replicasets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("slow list")
	})
	f := NewFactory(dynConn{dial: dial})
	f.Start("ns1")
	t.Cleanup(f.Terminate)

	_, err := f.ForResource("ns1", client.RsGVR)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	waitDone := make(chan bool, 1)
	go func() {
		waitDone <- f.WaitForCacheSyncContext(ctx, "ns1")
	}()

	// Must be able to acquire write lock immediately while WaitForCacheSyncContext is waiting.
	lockAcquired := make(chan struct{})
	go func() {
		func() {
			f.mx.Lock()
			defer f.mx.Unlock()
		}()
		close(lockAcquired)
	}()

	select {
	case <-lockAcquired:
	case <-time.After(50 * time.Millisecond):
		t.Fatal("WaitForCacheSyncContext held f.mx.RLock while waiting")
	}

	assert.False(t, <-waitDone)
}

type nsOnlyConn struct {
	dynConn
}

func (nsOnlyConn) CanI(ns string, _ *client.GVR, _ string, _ []string) (bool, error) {
	return ns != client.BlankNamespace, nil
}

func TestNamespaceInformerLRU(t *testing.T) {
	dial := fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{client.RsGVR.GVR(): "ReplicaSetList"},
	)
	f := NewFactory(nsOnlyConn{dynConn: dynConn{dial: dial}})
	f.maxNS = 2
	f.Start("ns1")
	t.Cleanup(f.Terminate)

	_, err := f.ForResource("ns1", client.RsGVR)
	require.NoError(t, err)
	_, err = f.ForResource("ns2", client.RsGVR)
	require.NoError(t, err)

	f.mx.RLock()
	ns1Stop := f.nsStops["ns1"]
	f.mx.RUnlock()
	require.NotNil(t, ns1Stop)

	// Adding ns3 should evict ns1 and close its stop channel.
	_, err = f.ForResource("ns3", client.RsGVR)
	require.NoError(t, err)

	select {
	case <-ns1Stop:
	default:
		t.Fatal("expected evicted ns1 stop channel to be closed")
	}

	assert.Nil(t, f.FactoryFor("ns1"))
	assert.NotNil(t, f.FactoryFor("ns2"))
	assert.NotNil(t, f.FactoryFor("ns3"))
}

// scopedConn lets everything be listed in a namespace, and only some
// resources be listed cluster-wide.
type scopedConn struct {
	dynConn
	wide map[*client.GVR]bool
}

func (c *scopedConn) CanI(ns string, gvr *client.GVR, _ string, _ []string) (bool, error) {
	return ns != client.BlankNamespace || c.wide[gvr], nil
}

func TestClusterWideIsDecidedPerResource(t *testing.T) {
	dial := fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			client.RsGVR.GVR():  "ReplicaSetList",
			client.SecGVR.GVR(): "SecretList",
		},
	)
	f := NewFactory(&scopedConn{dynConn: dynConn{dial: dial}, wide: map[*client.GVR]bool{client.RsGVR: true}})
	f.Start("ns1")
	t.Cleanup(f.Terminate)

	// Replica sets may be listed everywhere: they share the cluster-wide informer.
	_, err := f.List(client.RsGVR, "ns1", false, labels.Everything())
	require.NoError(t, err)
	// Secrets may not: that a cluster-wide factory exists does not move them
	// to an informer whose list would be refused.
	_, err = f.List(client.SecGVR, "ns1", false, labels.Everything())
	require.NoError(t, err)

	f.mx.RLock()
	defer f.mx.RUnlock()
	assert.Contains(t, f.factories, client.BlankNamespace)
	assert.Contains(t, f.factories, "ns1")
}
