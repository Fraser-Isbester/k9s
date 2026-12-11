// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"testing"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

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
