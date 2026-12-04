// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"errors"
	"regexp"
	"testing"

	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestTally(t *testing.T) {
	st := func(ss ...model.ClusterState) []model.ClusterStatus {
		out := make([]model.ClusterStatus, len(ss))
		for i, s := range ss {
			out[i] = model.ClusterStatus{Cluster: string(rune('a' + i)), State: s}
		}

		return out
	}

	uu := map[string]struct {
		in                     []model.ClusterStatus
		ok, total, na, pending int
	}{
		"healthy":             {in: st(model.ClusterOK, model.ClusterOK, model.ClusterOK), ok: 3, total: 3},
		"degraded":            {in: st(model.ClusterOK, model.ClusterFailed, model.ClusterStale), ok: 1, total: 3},
		"denied":              {in: st(model.ClusterOK, model.ClusterDenied), ok: 1, total: 2},
		"only-on-east":        {in: st(model.ClusterOK, model.ClusterSkipped, model.ClusterSkipped), ok: 1, total: 1, na: 2},
		"missing-and-down":    {in: st(model.ClusterOK, model.ClusterSkipped, model.ClusterFailed), ok: 1, total: 2, na: 1},
		"nowhere":             {in: st(model.ClusterSkipped), ok: 0, total: 0, na: 1},
		"first-answers":       {in: st(model.ClusterOK, model.ClusterPending, model.ClusterPending), ok: 1, total: 1, pending: 2},
		"pending-is-no-fault": {in: st(model.ClusterOK, model.ClusterPending, model.ClusterSkipped, model.ClusterFailed), ok: 1, total: 2, na: 1, pending: 1},
		"none":                {},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			ok, total, na, pending := tally(u.in)
			assert.Equal(t, u.ok, ok)
			assert.Equal(t, u.total, total)
			assert.Equal(t, u.na, na)
			assert.Equal(t, u.pending, pending)
		})
	}
}

var tagRX = regexp.MustCompile(`\[[#a-zA-Z0-9:\-]*\]`)

// plainTitle returns a view title as it reads, without its color tags.
func plainTitle(b *Browser) string {
	return tagRX.ReplaceAllString(b.GetTitle(), "")
}

func TestTitleTallySeparatesMissingFromUnhealthy(t *testing.T) {
	e := newRouteEnv(t)
	b := NewBrowser(widgetGVR).(*Browser)
	require.NoError(t, b.Init(e.ctx()))

	statuses := func(ss ...model.ClusterState) []model.ClusterStatus {
		out := make([]model.ClusterStatus, len(ss))
		for i, s := range ss {
			out[i] = model.ClusterStatus{Cluster: "c", State: s}
		}

		return out
	}

	// :widgets exists on east only.
	b.TableClustersChanged(statuses(model.ClusterOK, model.ClusterSkipped, model.ClusterSkipped))
	b.UpdateTitle()
	assert.Contains(t, plainTitle(b), "⎈1/1 +2n/a")
	assert.NotContains(t, plainTitle(b), "⎈1/3")

	// One of the clusters that has it is down: now the tally warns.
	b.TableClustersChanged(statuses(model.ClusterOK, model.ClusterFailed, model.ClusterSkipped))
	b.UpdateTitle()
	assert.Contains(t, plainTitle(b), "⎈1/2 +1n/a")

	// Clusters not listed yet are neither healthy nor unhealthy.
	b.TableClustersChanged(statuses(model.ClusterOK, model.ClusterPending, model.ClusterPending))
	b.UpdateTitle()
	assert.Contains(t, plainTitle(b), "⎈1/1 +2…")
	assert.NotContains(t, b.GetTitle(), "::b]⎈", "pending clusters do not warn")
}

func TestTableFaultsAreOnlyWhatTheHealthCheckerCannotKnow(t *testing.T) {
	e := newRouteEnv(t)
	a := e.app
	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("nope"))
	internal := apierrors.NewInternalError(errors.New("etcd is sulking"))

	uu := map[string]struct {
		st   model.ClusterStatus
		want string
	}{
		"denied": {
			st:   model.ClusterStatus{Cluster: cB, State: model.ClusterDenied, Err: forbidden},
			want: cB + ": not allowed to list pods",
		},
		"unexpected-error-on-a-ready-cluster": {
			st:   model.ClusterStatus{Cluster: cB, State: model.ClusterFailed, Err: internal},
			want: cB + ": unable to list pods: " + internal.Error(),
		},
		"skipped-is-no-fault": {
			st: model.ClusterStatus{Cluster: cB, State: model.ClusterSkipped, Err: errors.New("no resource")},
		},
		"stale-is-the-checkers": {
			st: model.ClusterStatus{Cluster: cB, State: model.ClusterStale, Err: errors.New("boom")},
		},
		"unreachable-is-the-checkers": {
			st: model.ClusterStatus{Cluster: cB, State: model.ClusterFailed, Err: apierrors.NewServiceUnavailable("down")},
		},
		"connectivity-is-the-checkers": {
			st: model.ClusterStatus{Cluster: cB, State: model.ClusterFailed, Err: errors.New("dial tcp: refused")},
		},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			a.faults = nil
			ff := a.newFaults("pods", []model.ClusterStatus{u.st})
			if u.want == "" {
				assert.Empty(t, ff)
				return
			}
			require.Len(t, ff, 1)
			assert.Equal(t, u.want, a.faultMsg("pods", &ff[0]))
		})
	}

	t.Run("once-until-healthy-again", func(t *testing.T) {
		a.faults = nil
		bad := model.ClusterStatus{Cluster: cB, State: model.ClusterDenied, Err: forbidden}
		ok := model.ClusterStatus{Cluster: cB, State: model.ClusterOK}

		assert.Len(t, a.newFaults("pods", []model.ClusterStatus{bad}), 1)
		assert.Empty(t, a.newFaults("pods", []model.ClusterStatus{bad}))
		assert.Len(t, a.newFaults("deployments", []model.ClusterStatus{bad}), 1, "per resource")
		assert.Empty(t, a.newFaults("pods", []model.ClusterStatus{ok}))
		assert.Len(t, a.newFaults("pods", []model.ClusterStatus{bad}), 1)
	})

	t.Run("a-cluster-that-is-down-is-not-the-tables-to-tell", func(t *testing.T) {
		a.faults = nil
		s, found := a.fleet.Get(cB)
		require.True(t, found)
		e.b.SetReachable(false)
		eventually(t, "beta down", func() bool { s.Check(); return !a.isReady(cB) })

		st := model.ClusterStatus{Cluster: cB, State: model.ClusterFailed, Err: internal}
		assert.Empty(t, a.newFaults("pods", []model.ClusterStatus{st}))
	})

	t.Run("alias", func(t *testing.T) {
		sel := a.Config.FleetSelection()
		sel.Aliases = map[string]string{cB: "bee"}
		a.Config.SetFleetSelection(sel)
		st := model.ClusterStatus{Cluster: cB, State: model.ClusterDenied}
		assert.Equal(t, "bee: not allowed to list pods", a.faultMsg("pods", &st))
	})
}
