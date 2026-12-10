// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"helm.sh/helm/v3/pkg/chart"
	"helm.sh/helm/v3/pkg/release"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// helmSecret is the secret the helm secrets driver keeps a release in.
func helmSecret(t *testing.T, ns, name string, rev int) *unstructured.Unstructured {
	t.Helper()

	rel := &release.Release{
		Name:      name,
		Namespace: ns,
		Version:   rev,
		Info:      &release.Info{Status: release.StatusDeployed},
		Chart:     &chart.Chart{Metadata: &chart.Metadata{Name: "web", Version: "1.2.3", AppVersion: "4.5.6"}},
		Config:    map[string]any{"from": name},
	}
	raw, err := json.Marshal(rel)
	require.NoError(t, err)
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, err = zw.Write(raw)
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	payload := base64.StdEncoding.EncodeToString(gz.Bytes())

	sec := fakecluster.NewObject("v1", "Secret", ns, "sh.helm.release.v1."+name+".v"+string(rune('0'+rev)))
	sec.SetLabels(map[string]string{"owner": "helm", "name": name, "status": "deployed", "version": string(rune('0' + rev))})
	require.NoError(t, unstructured.SetNestedField(sec.Object, "helm.sh/release.v1", "type"))
	require.NoError(t, unstructured.SetNestedField(sec.Object, map[string]any{
		"release": base64.StdEncoding.EncodeToString([]byte(payload)),
	}, "data"))

	return sec
}

var secGVR = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}

func helmEnv(t *testing.T) *routeEnv {
	t.Helper()

	return newRouteEnv(t, func(name string, c *fakecluster.Cluster) {
		c.Add(helmSecret(t, "default", "rel-"+name, 1))
	})
}

func helmView(t *testing.T, e *routeEnv) (ResourceViewer, *Browser) {
	t.Helper()

	v := NewHelmChart(client.HmGVR)
	require.NoError(t, v.Init(e.ctx()))
	b := browserOf(t, v)
	loadRows(t, b, 2)

	return v, b
}

func TestHelmListsEveryCluster(t *testing.T) {
	e := helmEnv(t)
	_, b := helmView(t, e)

	assert.ElementsMatch(t, []string{pathOf(cA, "default/rel-alpha"), pathOf(cB, "default/rel-beta")}, rowIDs(b))
	hdr := b.GetModel().Peek().Header()
	assert.Positive(t, hdr.ClusterColIndex(), "the cluster is not what a row starts with")
	assert.True(t, hdr.IsClusterHeader())
	b.UpdateTitle()
	assert.NotContains(t, b.GetTitle(), "@", "it is not about one cluster")
}

func TestHelmValuesAreThoseOfTheRowCluster(t *testing.T) {
	e := helmEnv(t)
	hv, b := helmView(t, e)
	v := hv.(*HelmChart).ResourceViewer.(*ValueExtender)

	for _, c := range []string{cA, cB} {
		r, err := e.app.ref(pathOf(c, "default/rel-"+c))
		require.NoError(t, err)
		var hc dao.HelmChart
		hc.Init(r.Factory, client.HmGVR)
		vals, err := hc.GetValues(r.Path, false)
		require.NoError(t, err)
		assert.Contains(t, string(vals), "rel-"+c)
	}
	// A release that only the other cluster has is not there.
	r, err := e.app.ref(pathOf(cA, "default/rel-beta"))
	require.NoError(t, err)
	var hc dao.HelmChart
	hc.Init(r.Factory, client.HmGVR)
	_, err = hc.GetValues(r.Path, false)
	require.Error(t, err)

	// And the key that shows them reads the cluster of the selected row.
	selectPath(t, b, pathOf(cB, "default/rel-beta"))
	beforeA, beforeB := count(e.a, http.MethodGet, "/secrets"), count(e.b, http.MethodGet, "/secrets")
	assert.Nil(t, v.valuesCmd(nil))
	_, ok := e.app.Content.Top().(*LiveView)
	require.True(t, ok)
	assert.Equal(t, beforeA, count(e.a, http.MethodGet, "/secrets"))
	assert.Greater(t, count(e.b, http.MethodGet, "/secrets"), beforeB)
}

func TestHelmHistoryIsPinnedToTheRowCluster(t *testing.T) {
	e := helmEnv(t)
	v, b := helmView(t, e)
	selectPath(t, b, pathOf(cB, "default/rel-beta"))
	beforeA := count(e.a, http.MethodGet, "/secrets")

	v.(*HelmChart).viewReleases(e.app, nil, nil, b.GetSelectedItem())
	hv, ok := e.app.Content.Top().(*History)
	require.True(t, ok)
	hb := browserOf(t, hv)
	loadRows(t, hb, 1)
	assert.Equal(t, cB, hb.Pin())
	assert.Equal(t, []string{pathOf(cB, "default/rel-beta:1")}, rowIDs(hb))
	assert.Equal(t, beforeA, count(e.a, http.MethodGet, "/secrets"), "alpha was not asked for the history")
}

func TestHelmDeleteActsOnRowCluster(t *testing.T) {
	e := helmEnv(t)
	_, b := helmView(t, e)

	errs := b.deleteRows([]string{pathOf(cB, "default/rel-beta")}, nil, dao.DefaultGrace)
	require.Empty(t, errs)
	assert.Positive(t, count(e.b, http.MethodDelete, "/secrets/sh.helm.release.v1.rel-beta.v1"))
	assert.Zero(t, count(e.a, http.MethodDelete, "/secrets"), "alpha's releases are untouched")
	_, ok := e.b.Get(secGVR, "default", "sh.helm.release.v1.rel-beta.v1")
	assert.False(t, ok)
	_, ok = e.a.Get(secGVR, "default", "sh.helm.release.v1.rel-alpha.v1")
	assert.True(t, ok)
}

func TestHelmWritesFollowTheContextReadOnly(t *testing.T) {
	e := helmEnv(t)
	e.setContextRO(t, cB, true)
	_, b := helmView(t, e)

	errs := b.deleteRows([]string{pathOf(cB, "default/rel-beta")}, nil, dao.DefaultGrace)
	require.Len(t, errs, 1)
	assert.Contains(t, errs[0].Error(), "read-only")
	assert.Zero(t, count(e.b, http.MethodDelete, "/secrets"))

	errs = b.deleteRows([]string{pathOf(cA, "default/rel-alpha")}, nil, dao.DefaultGrace)
	require.Empty(t, errs, "the other context is writable")
	assert.Positive(t, count(e.a, http.MethodDelete, "/secrets/sh.helm.release.v1.rel-alpha.v1"))
}

func TestHelmRollbackIsRefusedOnReadOnlyAndDownClusters(t *testing.T) {
	e := helmEnv(t)
	e.setContextRO(t, cB, true)
	hv := NewHistory(client.HmhGVR)
	hv.SetContextFn(pinned(cB, func(ctx context.Context) context.Context { return helmPathCtx(ctx, pathOf(cB, "default/rel-beta")) }))
	require.NoError(t, hv.Init(e.ctx()))
	hb := browserOf(t, hv)
	loadRows(t, hb, 1)
	selectPath(t, hb, pathOf(cB, "default/rel-beta:1"))
	evt := tcell.NewEventKey(tcell.KeyRune, 'r', tcell.ModNone)

	assert.Nil(t, hv.(*History).rollbackCmd(evt))
	eventually(t, "read-only refusal", func() bool { return e.flashed(`rollback refused: context "beta" is read-only`) })

	e.setContextRO(t, cB, false)
	e.failCluster(t, e.b)
	assert.Nil(t, hv.(*History).rollbackCmd(evt))
	eventually(t, "unreachable refusal", func() bool { return e.flashed(`cluster "beta" is unreachable`) })
}

func TestHelmViewInSingleClusterIsUnchanged(t *testing.T) {
	s := newFleetApp(t, false, "solo")
	v := NewHelmChart(client.HmGVR)
	require.NoError(t, v.Init(context.WithValue(context.Background(), internal.KeyApp, s.app)))
	b := browserOf(t, v)
	b.UpdateTitle()
	assert.NotContains(t, b.GetTitle(), "@")
	assert.False(t, s.app.isFleet())
}
