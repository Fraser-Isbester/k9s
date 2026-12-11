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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestShowNodeRoutesToRowCluster(t *testing.T) {
	e := newRouteEnv(t)
	po := fullPod("default", "bpod", nil)
	require.NoError(t, unstructured.SetNestedField(po.Object, "node-b-1", "spec", "nodeName"))
	e.b.Add(po, fakecluster.NewObject("v1", "Node", "", "node-b-1"))

	no, err := nodeViewOf(e.app, pathOf(cB, "default/bpod"))
	require.NoError(t, err)
	require.NoError(t, no.Init(e.ctx()))
	b := no.(*Node).ResourceViewer.(*Browser)
	assert.Equal(t, cB, b.Pin())

	ctx := b.prepareContext()
	sb, _ := e.app.fleet.Get(cB)
	assert.Same(t, sb.Factory(), ctx.Value(internal.KeyFactory))
	err = b.GetModel().Watch(ctx)
	require.NoError(t, err)
	defer b.Stop()
	eventually(t, "node row", func() bool { return b.GetModel().Peek().RowCount() == 1 })
	assert.Equal(t, pathOf(cB, "node-b-1"), b.qualify("node-b-1"))
	assert.Empty(t, e.flashes.matching("Watcher failed"))
}

func TestRulesViewIsPinnedToRoleCluster(t *testing.T) {
	e := newRouteEnv(t)

	v := rbacViewFor(client.CrGVR, pathOf(cB, "-/reader"))
	require.NoError(t, v.Init(e.ctx()))
	v.Start()
	defer v.Stop()

	ctx := v.GetTable().GetContext()
	assert.Equal(t, cB, ctx.Value(internal.KeyClusterPin))
	assert.Equal(t, "-/reader", ctx.Value(internal.KeyPath))
	assert.Equal(t, client.CrGVR, ctx.Value(internal.KeyGVR))
	sb, _ := e.app.fleet.Get(cB)
	assert.Same(t, sb.Factory(), ctx.Value(internal.KeyFactory))

	// A role of the current context stays on the current context.
	v = rbacViewFor(client.CrGVR, "-/reader")
	require.NoError(t, v.Init(e.ctx()))
	v.Start()
	defer v.Stop()
	assert.Nil(t, v.GetTable().GetContext().Value(internal.KeyClusterPin))
}
