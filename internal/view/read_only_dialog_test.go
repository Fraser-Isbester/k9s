// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"net/http"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// An action on a row of a read-only context is refused before any dialog is
// offered, and sends nothing, for every action that asks for a confirmation.
func TestReadOnlyContextRefusesBeforeAnyDialog(t *testing.T) {
	asK8sMeta(t, client.NodeGVR, client.CjGVR, client.RsGVR)
	e := newRouteEnv(t, func(name string, c *fakecluster.Cluster) {
		c.AddResource(metav1.APIResource{Name: "cronjobs", Kind: "CronJob", Namespaced: true}, schema.GroupVersion{Group: "batch", Version: "v1"})
		rs := fakecluster.NewObject("apps/v1", "ReplicaSet", "default", "rs-"+name)
		require.NoError(t, unstructured.SetNestedField(rs.Object, int64(1), "spec", "replicas"))
		c.Add(
			fakecluster.NewObject("v1", "Node", "", "node-"+name),
			fakecluster.NewObject("batch/v1", "CronJob", "default", "cron-"+name),
			rs,
		)
	})
	e.setContextRO(t, cB, true)

	uu := map[string]struct {
		gvr    *client.GVR
		view   func(*client.GVR) ResourceViewer
		row    string
		key    tcell.Key
		action string
	}{
		"pod-delete":          {client.PodGVR, NewPod, "default/web", tcell.KeyCtrlD, "delete"},
		"pod-kill":            {client.PodGVR, NewPod, "default/web", tcell.KeyCtrlK, "kill"},
		"deployment-delete":   {client.DpGVR, NewDeploy, "default/api", tcell.KeyCtrlD, "delete"},
		"deployment-scale":    {client.DpGVR, NewDeploy, "default/api", ui.KeyS, "scale"},
		"deployment-restart":  {client.DpGVR, NewDeploy, "default/api", ui.KeyR, "restart"},
		"replicaset-rollback": {client.RsGVR, NewReplicaSet, "default/rs-beta", tcell.KeyCtrlL, "rollback"},
		"cronjob-trigger":     {client.CjGVR, NewCronJob, "default/cron-beta", ui.KeyT, "trigger"},
		"cronjob-suspend":     {client.CjGVR, NewCronJob, "default/cron-beta", ui.KeyS, "suspend"},
		"node-cordon":         {client.NodeGVR, NewNode, "node-beta", ui.KeyC, "cordon"},
		"node-uncordon":       {client.NodeGVR, NewNode, "node-beta", ui.KeyU, "uncordon"},
		"node-drain":          {client.NodeGVR, NewNode, "node-beta", ui.KeyR, "drain"},
	}
	for name, u := range uu {
		t.Run(name, func(t *testing.T) {
			v := u.view(u.gvr)
			require.NoError(t, v.Init(e.ctx()))
			b := browserOf(t, v)
			loadRows(t, b, 2)
			selectPath(t, b, pathOf(cB, u.row))
			handle := b.deleteCmd
			if u.key != tcell.KeyCtrlD {
				act, ok := v.Actions().Get(u.key)
				require.True(t, ok, "no action on %v", u.key)
				handle = act.Action
			}

			pages := e.app.Content.GetPageCount()
			before := writesTo(e.b)
			assert.Nil(t, handle(tcell.NewEventKey(u.key, 0, tcell.ModNone)))

			want := u.action + ` refused: context "beta" is read-only`
			eventually(t, "the refusal", func() bool { return e.flashed(want) })
			assert.Equal(t, pages, e.app.Content.GetPageCount(), "no dialog is shown")
			assert.False(t, e.app.Content.IsTopDialog())
			assert.Equal(t, before, writesTo(e.b), "nothing is written to beta")
		})
	}
}

// writesTo counts what changed the cluster: informers read in the background
// whatever the test does.
func writesTo(c *fakecluster.Cluster) int {
	var n int
	for _, r := range c.Requests() {
		if r.Method != http.MethodGet {
			n++
		}
	}

	return n
}
