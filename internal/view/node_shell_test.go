// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setNodeShell stores the node shell feature gate of a context's configuration.
func (r *routeEnv) setNodeShell(t *testing.T, ctxName string, on bool) {
	t.Helper()

	if ctxName == r.app.Config.K9s.ActiveContextName() {
		active, err := r.app.Config.K9s.ActiveContext()
		require.NoError(t, err)
		active.FeatureGates.NodeShell = on

		return
	}
	cl := r.app.Conn().Config()
	ct, err := cl.GetContext(ctxName)
	require.NoError(t, err)
	cfg := data.NewConfig(ct)
	cfg.Context.FeatureGates.NodeShell = on
	if ro := r.app.Config.K9s.IsReadOnlyFor(ctxName); ro {
		cfg.Context.ReadOnly = &ro
	}
	path := filepath.Join(config.AppContextsDir, data.SanitizeContextSubpath(ct.Cluster, ctxName), data.MainConfigFile)
	require.NoError(t, data.NewDir(config.AppContextsDir).Save(path, cfg))
}

// shellPodDeletes counts the deletions of the shell pod a cluster received.
func shellPodDeletes(c *fakecluster.Cluster) int {
	return count(c, http.MethodDelete, "/pods/"+k9sShellPodName())
}

func TestNodeShellGateIsPerContext(t *testing.T) {
	e := newRouteEnv(t)
	e.setNodeShell(t, cA, true)
	e.setNodeShell(t, cB, false)
	a := e.app

	ra, err := a.ref(pathOf(cA, "node-1"))
	require.NoError(t, err)
	rb, err := a.ref(pathOf(cB, "node-1"))
	require.NoError(t, err)

	require.NoError(t, a.nodeShellErr(&ra))
	err = a.nodeShellErr(&rb)
	require.ErrorContains(t, err, `context "beta"`)
	assert.True(t, a.nodeShellAvailable(), "one context opting in binds the key")

	e.setNodeShell(t, cA, false)
	assert.False(t, a.nodeShellAvailable())
	e.setNodeShell(t, cB, true)
	require.NoError(t, a.nodeShellErr(&rb))
	assert.True(t, a.nodeShellAvailable())

	a.Config.K9s.ShellPod = nil
	require.ErrorContains(t, a.nodeShellErr(&rb), "no node shell")
	assert.False(t, a.nodeShellAvailable())
}

func TestNodeShellRunsOnTheRowCluster(t *testing.T) {
	e := newRouteEnv(t)
	e.setNodeShell(t, cA, true)
	e.setNodeShell(t, cB, true)
	rb, err := e.app.ref(pathOf(cB, "node-1"))
	require.NoError(t, err)

	// The pod is created on beta, and nowhere else. It never runs on the fake,
	// so the launch gives up when its deadline passes.
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	err = launchShellPod(ctx, e.app, &rb, "node-1")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, 1, count(e.b, http.MethodPost, "/namespaces/default/pods"))
	assert.Zero(t, count(e.a, http.MethodPost, "/pods"), "alpha was never asked for a shell pod")
	_, ok := e.b.Get(podGVR, "default", k9sShellPodName())
	assert.True(t, ok)
	_, ok = e.a.Get(podGVR, "default", k9sShellPodName())
	assert.False(t, ok)

	// Cleaning up is for the cluster of the row too.
	require.NoError(t, nukeShellPod(e.app, &rb))
	assert.Equal(t, 1, shellPodDeletes(e.b))
	assert.Zero(t, shellPodDeletes(e.a))
	_, ok = e.b.Get(podGVR, "default", k9sShellPodName())
	assert.False(t, ok)

	// At exit every cluster is cleaned.
	require.NoError(t, nukeK9sShell(e.app))
	assert.Equal(t, 2, shellPodDeletes(e.b))
	assert.Equal(t, 1, shellPodDeletes(e.a))
}

func TestNodeShellNukeSkipsContextsWithoutNodeShell(t *testing.T) {
	e := newRouteEnv(t)
	e.setNodeShell(t, cA, true)
	e.setNodeShell(t, cB, false)

	require.NoError(t, nukeK9sShell(e.app))
	assert.Equal(t, 1, shellPodDeletes(e.a))
	assert.Zero(t, shellPodDeletes(e.b))
}

func TestNodeShellCommandUsesRowContext(t *testing.T) {
	e := newRouteEnv(t)
	rb, err := e.app.ref(pathOf(cB, "node-1"))
	require.NoError(t, err)

	opts := sshOptsFor(e.app.Config.K9s.ShellPod, &rb, "default/"+k9sShellPodName(), k9sShell, "linux")
	assert.Equal(t, cB, opts.context)
	args := kubectlArgs(e.app, opts)
	assert.Equal(t, 1, countArg(args, "--context"), args)
	assert.Contains(t, args, cB)
	assert.NotContains(t, args, cA)
}

func countArg(args []string, a string) int {
	var n int
	for _, s := range args {
		if s == a {
			n++
		}
	}

	return n
}

func TestNodeShellKeyRefusals(t *testing.T) {
	e := newRouteEnv(t, func(_ string, c *fakecluster.Cluster) {
		c.Add(fakecluster.NewObject("v1", "Node", "", "node-1"))
	})
	e.setNodeShell(t, cA, true)
	e.setContextRO(t, cB, true)
	e.setNodeShell(t, cB, true)
	require.True(t, e.app.Config.IsReadOnlyFor(cB))

	n := NewNode(client.NodeGVR)
	require.NoError(t, n.Init(e.ctx()))
	b := browserOf(t, n)
	loadRows(t, b, 2)
	evt := tcell.NewEventKey(tcell.KeyRune, 's', tcell.ModNone)

	// A read-only context refuses, whatever its gate says.
	selectPath(t, b, pathOf(cB, "node-1"))
	assert.Nil(t, n.(*Node).sshCmd(evt))
	eventually(t, "read-only refusal", func() bool { return e.flashed("read-only") })
	assert.Zero(t, count(e.b, http.MethodPost, "/pods"))

	// As does one without node shells.
	e.setContextRO(t, cB, false)
	e.setNodeShell(t, cB, false)
	assert.Nil(t, n.(*Node).sshCmd(evt))
	eventually(t, "gate refusal", func() bool { return e.flashed(`context "beta" has no node shell`) })
	assert.Zero(t, count(e.b, http.MethodPost, "/pods"))

	// And one that is down is named.
	e.failCluster(t, e.b)
	assert.Nil(t, n.(*Node).sshCmd(evt))
	eventually(t, "unreachable refusal", func() bool { return e.flashed(`cluster "beta" is unreachable`) })
	assert.Zero(t, count(e.a, http.MethodPost, "/pods"))
}
