// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fleet_test

import (
	"context"
	"errors"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type stubConn struct {
	client.Connection
	ctxName string
	ok      bool
}

func (s *stubConn) ActiveContext() string { return s.ctxName }
func (s *stubConn) ConnectionOK() bool    { return s.ok }
func (s *stubConn) Config() *client.Config {
	return nil
}

func TestAnyLiveAndEvictionOfInitialCluster(t *testing.T) {
	f, _ := setup(t, fleet.Options{
		Dialer: func(_ context.Context, cfg *client.Config) (client.Connection, error) {
			name, _ := cfg.CurrentContextName()
			return &stubConn{ctxName: name, ok: true}, nil
		},
	}, "east", "west", "north")

	assert.Nil(t, f.AnyLive())
	assert.Nil(t, f.DefaultSession())

	require.NoError(t, f.Dial(context.Background(), "east", "west", "north"))
	require.NotNil(t, f.AnyLive())
	assert.Equal(t, fleet.ClusterName("east"), f.AnyLive().Name())

	// Taking the initial cluster offline causes AnyLive/DefaultSession/Primary to
	// dynamically pick another Live cluster rather than staying pinned to "east".
	east, ok := f.Get("east")
	require.True(t, ok)
	east.MarkOffline(errors.New("down"))
	require.NotNil(t, f.AnyLive())
	assert.Equal(t, fleet.ClusterName("west"), f.AnyLive().Name())
	assert.Equal(t, fleet.ClusterName("west"), f.DefaultSession().Name())
	assert.Equal(t, fleet.ClusterName("west"), f.Primary().Name())

	// Evicting "east" and "west" leaves "north" as the live session.
	f.Evict("east")
	f.Evict("west")
	require.NotNil(t, f.AnyLive())
	assert.Equal(t, fleet.ClusterName("north"), f.AnyLive().Name())

	// Taking the last cluster offline leaves 0 live clusters cleanly.
	north, ok := f.Get("north")
	require.True(t, ok)
	north.MarkOffline(errors.New("down"))
	assert.Nil(t, f.AnyLive())
	require.NotNil(t, f.DefaultSession())
	assert.Equal(t, fleet.ClusterName("north"), f.DefaultSession().Name())
}

func TestFleetMetaLazyUnionAcrossLiveClusters(t *testing.T) {
	f, _ := setup(t, fleet.Options{
		Dialer: func(_ context.Context, cfg *client.Config) (client.Connection, error) {
			name, _ := cfg.CurrentContextName()
			return &stubConn{ctxName: name, ok: true}, nil
		},
	}, "alpha", "bravo")

	require.NoError(t, f.Dial(context.Background(), "alpha", "bravo"))

	alpha, ok := f.Get("alpha")
	require.True(t, ok)
	bravo, ok := f.Get("bravo")
	require.True(t, ok)

	// Register standard pods on both, plus distinct CRDs on each cluster.
	podRes := &metav1.APIResource{Name: "pods", SingularName: "pod", Kind: "Pod", ShortNames: []string{"po"}, Version: "v1"}
	crdAlpha := &metav1.APIResource{Name: "widgets", SingularName: "widget", Kind: "Widget", Group: "example.io", Version: "v1"}
	crdBravo := &metav1.APIResource{Name: "gadgets", SingularName: "gadget", Kind: "Gadget", Group: "example.io", Version: "v1"}

	alpha.Meta().RegisterMeta("v1/pods", podRes)
	alpha.Meta().RegisterMeta("example.io/v1/widgets", crdAlpha)
	bravo.Meta().RegisterMeta("v1/pods", podRes)
	bravo.Meta().RegisterMeta("example.io/v1/gadgets", crdBravo)

	// Union contains resources from both live clusters.
	meta := f.Meta()
	assert.Equal(t, "v1/pods", meta.Lookup("pods").String())
	assert.Equal(t, "example.io/v1/widgets", meta.Lookup("widgets").String())
	assert.Equal(t, "example.io/v1/gadgets", meta.Lookup("gadgets").String())

	// Evict the initial cluster "alpha": pods and bravo's CRD remain discoverable,
	// while alpha's exclusive CRD is no longer in the live union.
	f.Evict("alpha")
	meta = f.Meta()
	assert.Equal(t, "v1/pods", meta.Lookup("pods").String())
	assert.Equal(t, "example.io/v1/gadgets", meta.Lookup("gadgets").String())
	assert.Equal(t, client.NoGVR, meta.Lookup("widgets"))

	// Mark bravo offline: 0 live clusters degrades gracefully to static entries.
	bravo.MarkOffline(errors.New("unreachable"))
	meta = f.Meta()
	assert.NotNil(t, meta)
	assert.Equal(t, client.NoGVR, meta.Lookup("gadgets"))
}
