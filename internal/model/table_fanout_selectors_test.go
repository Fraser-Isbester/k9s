// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func podOf(name, app string) *unstructured.Unstructured {
	p := pod(name)
	p.SetLabels(map[string]string{"app": app})

	return p
}

func selecting(ctx context.Context, sels internal.ClusterSelectors) context.Context {
	return context.WithValue(ctx, internal.KeyClusterSelectors, sels)
}

func sel(kv ...string) internal.ClusterSelector {
	return func() (labels.Selector, error) { return labels.SelectorFromSet(labels.Set{kv[0]: kv[1]}), nil }
}

// A table is narrowed to the clusters of a group, each listed by the selector of
// its own object.
func TestFleetGroupSelectors(t *testing.T) {
	newEnv := func(t *testing.T) (*fanEnv, *model.Table) {
		t.Helper()

		e := newFanEnv(t, "east", "west", "north")
		for _, c := range []string{"east", "west", "north"} {
			e.cc[c].Add(podOf("web", "web"), podOf("db", "db"))
		}

		ta := e.table(client.PodGVR)

		return e, ta
	}

	t.Run("each by its own", func(t *testing.T) {
		e, ta := newEnv(t)
		ctx := selecting(e.ctx(), internal.ClusterSelectors{"east": sel("app", "web"), "west": sel("app", "db")})

		assert.True(t, ta.FansOut(ctx))
		eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == 2 }, "a row of each")

		assert.ElementsMatch(t, []string{client.ClusterFQN("east", "default/web"), client.ClusterFQN("west", "default/db")}, ids(ta.Peek()))
		assert.Equal(t, []string{"east", "west"}, clusterNames(ta), "north is not of the group: it is not listed")
		assert.Zero(t, e.cc["north"].RequestCount("/api/v1/pods")+e.cc["north"].RequestCount("/api/v1/namespaces/default/pods"))
	})

	t.Run("what the user filters by has the last word", func(t *testing.T) {
		e, ta := newEnv(t)
		ctx := selecting(e.ctx(), internal.ClusterSelectors{"east": sel("app", "web"), "west": sel("app", "web")})
		ta.SetLabelSelector(labels.SelectorFromSet(labels.Set{"app": "db"}))

		eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == 2 }, "a row of each")

		assert.ElementsMatch(t, []string{client.ClusterFQN("east", "default/db"), client.ClusterFQN("west", "default/db")}, ids(ta.Peek()))
	})

	t.Run("a cluster that can't tell fails", func(t *testing.T) {
		e, ta := newEnv(t)
		ctx := selecting(e.ctx(), internal.ClusterSelectors{
			"east": sel("app", "web"),
			"west": func() (labels.Selector, error) { return nil, errors.New("object not read") },
		})

		eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == 1 }, "east's row")

		assert.Equal(t, []string{client.ClusterFQN("east", "default/web")}, ids(ta.Peek()), "nothing of west, least of all east's")
		require.Len(t, ta.ClusterStatuses(), 2)
		assert.Equal(t, model.ClusterOK, status(t, ta, "east").State)
		assert.Equal(t, model.ClusterFailed, status(t, ta, "west").State)
		require.ErrorContains(t, status(t, ta, "west").Err, "object not read")
		assert.Zero(t, e.cc["west"].RequestCount("/api/v1/pods")+e.cc["west"].RequestCount("/api/v1/namespaces/default/pods"),
			"west was not asked with another's selector")
	})

	t.Run("a cluster whose object may not be read is denied", func(t *testing.T) {
		e, ta := newEnv(t)
		ctx := selecting(e.ctx(), internal.ClusterSelectors{
			"east": sel("app", "web"),
			"west": func() (labels.Selector, error) {
				return nil, apierrors.NewForbidden(schema.GroupResource{Group: "apps", Resource: "deployments"}, "web", errors.New("no"))
			},
		})

		eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == 1 }, "east's row")

		assert.Equal(t, model.ClusterDenied, status(t, ta, "west").State)
	})

	t.Run("a cluster that could not tell is asked again, and listed once it can", func(t *testing.T) {
		e, ta := newEnv(t)
		var can atomic.Bool
		ctx := selecting(e.ctx(), internal.ClusterSelectors{
			"east": sel("app", "web"),
			"west": func() (labels.Selector, error) {
				if !can.Load() {
					return nil, errors.New("object not read")
				}

				return labels.SelectorFromSet(labels.Set{"app": "db"}), nil
			},
		})

		eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == 1 }, "east's row")
		assert.Equal(t, model.ClusterFailed, status(t, ta, "west").State)

		can.Store(true)
		eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == 2 }, "west's row too")
		assert.ElementsMatch(t, []string{client.ClusterFQN("east", "default/web"), client.ClusterFQN("west", "default/db")}, ids(ta.Peek()))
		assert.Equal(t, model.ClusterOK, status(t, ta, "west").State)
	})

	t.Run("a pin narrows it to one", func(t *testing.T) {
		e, ta := newEnv(t)
		ctx := pinned(selecting(e.ctx(), internal.ClusterSelectors{"east": sel("app", "web"), "west": sel("app", "db")}), "west")

		eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == 1 }, "west's row")
		assert.Equal(t, []string{"west"}, clusterNames(ta))
		assert.Equal(t, []string{client.ClusterFQN("west", "default/db")}, ids(ta.Peek()))
	})
}

// A fleet that shrank to one cluster lists it alone: the selector of the
// group's object there still narrows it, and a cluster of no member is refused.
func TestGroupSelectorsOfAFleetOfOne(t *testing.T) {
	newEnv := func(t *testing.T) (*fanEnv, *model.Table) {
		t.Helper()

		e := newFanEnv(t, "east")
		e.cc["east"].Add(podOf("web", "web"), podOf("db", "db"))

		ta := e.table(client.PodGVR)

		return e, ta
	}

	t.Run("the one left is still narrowed", func(t *testing.T) {
		e, ta := newEnv(t)
		ctx := selecting(e.ctx(), internal.ClusterSelectors{"east": sel("app", "web"), "west": sel("app", "web")})

		require.False(t, ta.FansOut(ctx))
		eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == 1 }, "only what the object selects")
		assert.Equal(t, []string{"default/web"}, ids(ta.Peek()))
	})

	t.Run("a selector that changed is followed at once", func(t *testing.T) {
		e, ta := newEnv(t)
		var app atomic.Value
		app.Store("web")
		ctx := selecting(e.ctx(), internal.ClusterSelectors{"east": func() (labels.Selector, error) {
			return labels.SelectorFromSet(labels.Set{"app": app.Load().(string)}), nil
		}})
		// Watched, so that a listing is kept while nothing is told to change.
		wctx, cancel := context.WithCancel(ctx)
		defer cancel()
		require.NoError(t, ta.Watch(wctx))
		eventually(t, func() bool { return ta.RowCount() == 1 }, "what the object selects")
		require.Equal(t, []string{"default/web"}, ids(ta.Peek()))
		// Refreshed until the listing is one that is kept.
		for range 5 {
			require.NoError(t, ta.Refresh(ctx))
			time.Sleep(100 * time.Millisecond)
		}

		app.Store("db")
		require.NoError(t, ta.Refresh(ctx))

		assert.Equal(t, []string{"default/db"}, ids(ta.Peek()), "a listing kept is not of what is selected now")
	})

	t.Run("a cluster of no member is not listed whole", func(t *testing.T) {
		e, ta := newEnv(t)
		ctx := selecting(e.ctx(), internal.ClusterSelectors{"west": sel("app", "web")})

		require.Error(t, ta.Refresh(ctx))
		assert.Zero(t, ta.RowCount())
	})
}
