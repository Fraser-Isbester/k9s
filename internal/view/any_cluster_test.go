// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"log/slog"
	"net/http"
	"testing"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/vul"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// withScanner gives the test an image scanner that has scanned nothing.
func withScanner(t *testing.T) {
	t.Helper()

	old := vul.ImgScanner
	vul.ImgScanner = vul.NewImageScanner(config.ImageScans{}, slog.Default())
	t.Cleanup(func() { vul.ImgScanner = old })
}

// onlyOn adds a pod of a cluster that the others have not got.
func onlyOn(cluster string) func(string, *fakecluster.Cluster) {
	return func(name string, c *fakecluster.Cluster) {
		if name == cluster {
			c.Add(fullPod("default", "only-"+cluster, nil))
		}
	}
}

func TestImageScanRoutesToRowCluster(t *testing.T) {
	withScanner(t)
	e := newRouteEnv(t, onlyOn(cB))
	e.app.Config.K9s.ImageScans.Enable = true

	pods := NewPod(client.PodGVR)
	require.NoError(t, pods.Init(e.ctx()))
	b := browserOf(t, pods)
	loadRows(t, b, 3)
	selectPath(t, b, pathOf(cB, "default/only-beta"))
	beforeA := len(e.a.Requests())

	v := &VulnerabilityExtender{ResourceViewer: pods}
	assert.Nil(t, v.showVulCmd(tcell.NewEventKey(tcell.KeyRune, 'v', tcell.ModNone)))
	top, ok := e.app.Content.Top().(*ImageScan)
	require.True(t, ok, "the scans view opened")
	sb := browserOf(t, top)

	// Its images are those of the pod of beta: alpha has no such pod to list.
	ctx := sb.prepareContext()
	assert.Equal(t, cB, sb.Pin())
	assert.Equal(t, "default/only-beta", ctx.Value(internal.KeyPath))
	require.NoError(t, sb.GetModel().Refresh(ctx))
	assert.Len(t, e.a.Requests(), beforeA, "alpha was not asked")

	selectPath(t, b, pathOf(cA, "default/web"))
	assert.Nil(t, v.showVulCmd(nil))
	sa := browserOf(t, e.app.Content.Top().(*ImageScan))
	sa.prepareContext()
	assert.Equal(t, cA, sa.Pin())
}

func TestImageScanRefusedOnUnreachableCluster(t *testing.T) {
	withScanner(t)
	e := newRouteEnv(t)
	e.app.Config.K9s.ImageScans.Enable = true
	pods := NewPod(client.PodGVR)
	require.NoError(t, pods.Init(e.ctx()))
	b := browserOf(t, pods)
	loadRows(t, b, 2)
	selectPath(t, b, pathOf(cB, "default/web"))
	e.failCluster(t, e.b)
	depth := len(e.app.Content.Stack.Flatten())

	v := &VulnerabilityExtender{ResourceViewer: pods}
	assert.Nil(t, v.showVulCmd(nil))
	eventually(t, "refusal", func() bool { return e.flashed(`cluster "beta" is unreachable`) })
	assert.Len(t, e.app.Content.Stack.Flatten(), depth, "no view opened")
}

func TestServiceAccountPolicyRoutesToRowCluster(t *testing.T) {
	e := newRouteEnv(t, func(name string, c *fakecluster.Cluster) {
		c.AddResource(metav1.APIResource{Name: "serviceaccounts", Kind: "ServiceAccount", Namespaced: true, ShortNames: []string{"sa"}}, schema.GroupVersion{Version: "v1"})
		c.Add(fakecluster.NewObject("v1", "ServiceAccount", "default", "robot-"+name))
	})

	sav := NewServiceAccount(client.SaGVR)
	require.NoError(t, sav.Init(e.ctx()))
	b := browserOf(t, sav)
	loadRows(t, b, 2)
	selectPath(t, b, pathOf(cB, "default/robot-beta"))

	assert.Nil(t, sav.(*ServiceAccount).policyCmd(nil))
	pol, ok := e.app.Content.Top().(*Policy)
	require.True(t, ok)
	pb := browserOf(t, pol)
	ctx := pb.prepareContext()
	assert.Equal(t, cB, pb.Pin())
	assert.Equal(t, "ServiceAccount:default/robot-beta", ctx.Value(internal.KeyPath))
	sb, _ := e.app.fleet.Get(cB)
	assert.Same(t, sb.Factory(), ctx.Value(internal.KeyFactory))
	assert.Equal(t, cB, ctx.Value(internal.KeyClusterPin))

	e.failCluster(t, e.b)
	depth := len(e.app.Content.Stack.Flatten())
	assert.Nil(t, sav.(*ServiceAccount).policyCmd(nil))
	eventually(t, "refusal", func() bool { return e.flashed(`cluster "beta" is unreachable`) })
	assert.Len(t, e.app.Content.Stack.Flatten(), depth)
}

func svcObject(name string) *unstructured.Unstructured {
	svc := fakecluster.NewObject("v1", "Service", "default", name)
	svc.Object["spec"] = map[string]any{
		"type":  "NodePort",
		"ports": []any{map[string]any{"port": int64(80), "nodePort": int64(30080), "protocol": "TCP"}},
	}

	return svc
}

func TestServiceBenchmarkRoutesToRowCluster(t *testing.T) {
	e := newRouteEnv(t, func(name string, c *fakecluster.Cluster) {
		if name == cB {
			c.Add(svcObject("only-beta"))
		}
	})
	bs, err := e.app.benchFor(pathOf(cB, "default/only-beta"))
	require.NoError(t, err)
	assert.Equal(t, cB, bs.Context)

	// Alpha has no such service: a bench that wrongly went to alpha could not
	// find it. Beta's own benchmark file says nothing of it either.
	svv := NewService(client.SvcGVR)
	require.NoError(t, svv.Init(e.ctx()))
	b := browserOf(t, svv)
	loadRows(t, b, 1)
	selectPath(t, b, pathOf(cB, "default/only-beta"))
	assert.Nil(t, svv.(*Service).toggleBenchCmd(tcell.NewEventKey(tcell.KeyRune, 'b', tcell.ModNone)))
	eventually(t, "no bench config", func() bool {
		return len(e.flashes.matching("No bench config found for service default/only-beta@beta")) == 1
	})
	assert.Zero(t, count(e.a, http.MethodGet, "/services/only-beta"))

	e.failCluster(t, e.b)
	assert.Nil(t, svv.(*Service).toggleBenchCmd(nil))
	eventually(t, "refusal", func() bool { return e.flashed(`cluster "beta" is unreachable`) })
}

func TestSanitizeRefusals(t *testing.T) {
	e := newRouteEnv(t)
	e.setContextRO(t, cB, true)
	pods := NewPod(client.PodGVR)
	require.NoError(t, pods.Init(e.ctx()))
	b := browserOf(t, pods)
	loadRows(t, b, 2)
	p := pods.(*Pod)
	before := len(e.b.Requests())

	selectPath(t, b, pathOf(cB, "default/web"))
	assert.Nil(t, p.sanitizeCmd(nil))
	eventually(t, "read-only refusal", func() bool { return e.flashed(`sanitize refused: context "beta" is read-only`) })
	assert.Len(t, e.b.Requests(), before, "beta is not asked")

	e.setContextRO(t, cB, false)
	e.failCluster(t, e.b)
	assert.Nil(t, p.sanitizeCmd(nil))
	eventually(t, "unreachable refusal", func() bool { return e.flashed(`cluster "beta" is unreachable`) })
}
