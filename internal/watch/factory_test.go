// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package watch

import (
	"errors"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	di "k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

type dynConn struct {
	client.Connection
	dial dynamic.Interface
}

func (c dynConn) DynDial() (dynamic.Interface, error)                    { return c.dial, nil }
func (dynConn) CanI(string, *client.GVR, string, []string) (bool, error) { return true, nil }

func TestFactoryGetColdCache(t *testing.T) {
	rs := &unstructured.Unstructured{}
	rs.SetAPIVersion("apps/v1")
	rs.SetKind("ReplicaSet")
	rs.SetNamespace("ns1")
	rs.SetName("rs1")

	dial := fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{client.RsGVR.GVR(): "ReplicaSetList"},
		rs,
	)
	// Informer LIST never succeeds, so the cache stays cold.
	dial.PrependReactor("list", "replicasets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("slow list")
	})

	f := NewFactory(dynConn{dial: dial})
	f.Start("ns1")
	defer f.Terminate()

	o, err := f.Get(client.RsGVR, "ns1/rs1", true, nil)
	require.NoError(t, err)
	assert.Equal(t, "rs1", o.(*unstructured.Unstructured).GetName())
}

// slowDialConn terminates its factory while it dials.
type slowDialConn struct {
	dynConn
	during func()
}

func (c slowDialConn) DynDial() (dynamic.Interface, error) {
	c.during()

	return c.dial, nil
}

func TestTerminateDuringDialLeavesNoInformers(t *testing.T) {
	var f *Factory
	conn := slowDialConn{
		dynConn: dynConn{dial: fake.NewSimpleDynamicClient(runtime.NewScheme())},
		during:  func() { f.Terminate() },
	}
	f = NewFactory(conn)

	_, err := f.ForResource("ns1", client.RsGVR)
	require.ErrorIs(t, err, errTerminated)
	f.mx.RLock()
	defer f.mx.RUnlock()
	assert.Empty(t, f.factories, "no factory was installed behind the termination")
}

func TestReadSyncedIsOfWhatWasListed(t *testing.T) {
	dial := fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{client.RsGVR.GVR(): "ReplicaSetList"},
	)
	f := NewFactory(dynConn{dial: dial})
	t.Cleanup(f.Terminate)

	assert.True(t, readSynced(f, "ns1"), "a resource that was never listed has no cache to wait for")
	f.mx.RLock()
	assert.Empty(t, f.factories, "asking creates no informer")
	f.mx.RUnlock()

	_, err := f.List(client.RsGVR, "ns1", false, labels.Everything())
	require.NoError(t, err)
	require.Eventually(t, func() bool { return readSynced(f, "ns1") }, 5*time.Second, 5*time.Millisecond)

	f.Terminate()
	assert.True(t, readSynced(f, "ns1"), "what a terminated factory read is forgotten")
}

func TestReadSyncedAsksOnlyTheListedNamespace(t *testing.T) {
	dial := fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{client.RsGVR.GVR(): "ReplicaSetList"},
	)
	f := NewFactory(dynConn{dial: dial})
	t.Cleanup(f.Terminate)

	// Never started: it does not sync.
	stuck := di.NewDynamicSharedInformerFactory(dial, 0).ForResource(client.RsGVR.GVR())
	require.True(t, f.noteRead(client.RsGVR, "ns1", stuck, f.gen.Load()))

	assert.False(t, readSynced(f, "ns1"))
	assert.True(t, readSynced(f, "ns2"), "a namespace that cannot fill holds no other back")
	assert.True(t, readSynced(f, client.NamespaceAll))
}

func TestStoppedInformerIsNotNotedAsRead(t *testing.T) {
	dial := fake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{client.RsGVR.GVR(): "ReplicaSetList"},
	)
	f := NewFactory(dynConn{dial: dial})
	t.Cleanup(f.Terminate)

	gen := f.gen.Load()
	inf, err := f.ForResource("ns1", client.RsGVR)
	require.NoError(t, err)
	// Overtaken by a termination between the making and the noting.
	f.Terminate()

	assert.False(t, f.noteRead(client.RsGVR, "ns1", inf, gen))
	assert.True(t, readSynced(f, "ns1"), "an informer that will never sync holds no listing back")

	// The read is taken again, and notes an informer that lives.
	_, err = f.List(client.RsGVR, "ns1", false, labels.Everything())
	require.NoError(t, err)
	require.Eventually(t, func() bool { return readSynced(f, "ns1") }, 5*time.Second, 5*time.Millisecond)
}

// readSynced tells if nothing read of the resource in ns is still filling.
func readSynced(f *Factory, ns string) bool {
	cache, synced := f.ReadState(client.RsGVR, ns)

	return cache == nil || synced
}
