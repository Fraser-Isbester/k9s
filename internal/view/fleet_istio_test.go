// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"encoding/base64"
	"testing"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

// remoteSecretFor is the secret istiod keeps to reach a remote cluster. Its
// credentials are istiod's, not ours.
func remoteSecretFor(t *testing.T, ns, name, clusterID, server string) *unstructured.Unstructured {
	t.Helper()

	cfg := clientcmdapi.NewConfig()
	cfg.Clusters["c"] = &clientcmdapi.Cluster{Server: server}
	cfg.AuthInfos["istiod"] = &clientcmdapi.AuthInfo{Token: "istiod-token"}
	cfg.Contexts["c"] = &clientcmdapi.Context{Cluster: "c", AuthInfo: "istiod"}
	cfg.CurrentContext = "c"
	bb, err := clientcmd.Write(*cfg)
	require.NoError(t, err)

	o := fakecluster.NewObject("v1", "Secret", ns, name)
	o.SetLabels(map[string]string{"istio/multiCluster": "true"})
	o.Object["data"] = map[string]any{clusterID: base64.StdEncoding.EncodeToString(bb)}

	return o
}

func TestIstioSelection(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma")
	a := e.app
	alpha := e.clusters["alpha"]
	alpha.Add(
		remoteSecretFor(t, "istio-system", "istio-remote-secret-beta", "beta-id", e.clusters["beta"].URL()+"/"),
		remoteSecretFor(t, "istio-system", "istio-remote-secret-gamma", "gamma-id", e.clusters["gamma"].URL()),
		remoteSecretFor(t, "istio-system", "istio-remote-secret-x", "cluster-x", "https://x.example.com"),
	)
	sn := takeSnapshot(a)

	sel, err := a.selectionFor("istio")
	require.NoError(t, err)
	assert.Equal(t, []string{"alpha", "beta", "gamma"}, sel.Contexts)
	assert.Equal(t, "alpha", sel.Current, "the current context stays")
	assert.Empty(t, sel.Name)

	require.NoError(t, a.setFleet(sel))
	waitReady(t, a, 3)

	assert.Equal(t, []string{"alpha", "beta", "gamma"}, names(a))
	assert.Same(t, sn.sessions["alpha"], a.currentSession())
	assert.Same(t, sn.factories["alpha"], a.currentSession().Factory())
	eventually(t, "the summary", func() bool {
		return len(e.flashes.matching("Istio mesh: 3 clusters (alpha, beta, gamma); 1 peer has no matching context: cluster-x (https://x.example.com)")) == 1
	})
	assert.Empty(t, e.flashes.matching("Fleet ad-hoc"), "the mesh summary stands for the fleet's")

	t.Run("again", func(t *testing.T) {
		// Nothing changes, but the user still gets told.
		_, err := a.selectionFor("istio")
		require.NoError(t, err)
		eventually(t, "the summary again", func() bool {
			return len(e.flashes.matching("Istio mesh: 3 clusters")) == 2
		})
	})
}

func TestIstioFromContextArg(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma")
	a := e.app
	e.clusters["alpha"].Add(remoteSecretFor(t, "istio-system", "r", "beta-id", e.clusters["beta"].URL()))

	require.NoError(t, a.useContextArg(cmd.NewInterpreter("pods @istio")))
	waitReady(t, a, 2)
	assert.Equal(t, []string{"alpha", "beta"}, names(a))
	eventually(t, "the summary", func() bool { return len(e.flashes.matching("Istio mesh: 2 clusters (alpha, beta)")) == 1 })
}

func TestIstioSelectionErrors(t *testing.T) {
	uu := map[string]struct {
		setup func(t *testing.T, e *fleetEnv)
		err   string
	}{
		"not-installed": {
			setup: func(*testing.T, *fleetEnv) {},
			err:   "istio is not installed",
		},
		"no-secrets": {
			setup: func(_ *testing.T, e *fleetEnv) {
				e.clusters["alpha"].Add(fakecluster.NewObject("v1", "Namespace", "", "istio-system"))
			},
			err: "no remote cluster secrets found",
		},
		"denied": {
			setup: func(t *testing.T, e *fleetEnv) {
				e.clusters["alpha"].Add(remoteSecretFor(t, "istio-system", "r", "b", e.clusters["beta"].URL()))
				e.clusters["alpha"].Deny("list", "secrets")
			},
			err: "access denied",
		},
		"no-match": {
			setup: func(t *testing.T, e *fleetEnv) {
				e.clusters["alpha"].Add(remoteSecretFor(t, "istio-system", "r", "cluster-x", "https://x.example.com"))
			},
			err: "none of the 1 remote clusters has a context in your kubeconfig: cluster-x (https://x.example.com)",
		},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			e := newFleetApp(t, false, "alpha", "beta")
			u.setup(t, e)
			a := e.app
			sn := takeSnapshot(a)

			err := useContext(a, "istio")
			require.ErrorContains(t, err, u.err)
			require.ErrorContains(t, err, "@istio on alpha")

			assert.Equal(t, []string{"alpha"}, names(a), "the fleet is as it was")
			assert.Same(t, sn.sessions["alpha"], a.currentSession())
			assert.False(t, a.Config.FleetSelection().IsFleet())
		})
	}
}

func TestIstioRootNamespaceFromConfig(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta")
	e.clusters["alpha"].Add(remoteSecretFor(t, "mesh-root", "r", "b", e.clusters["beta"].URL()))
	a := e.app

	_, err := a.selectionFor("istio")
	require.Error(t, err)

	a.Config.K9s.Istio = nil
	a.Config.K9s.Merge(nil)
	require.Equal(t, "istio-system", a.istioRootNS())
	a.Config.K9s.Istio = &config.Istio{RootNamespace: "mesh-root"}
	sel, err := a.selectionFor("istio")
	require.NoError(t, err)
	assert.Equal(t, []string{"alpha", "beta"}, sel.Contexts)
}

func TestIstioKeywordYieldsToAContext(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "istio")

	sel, err := e.app.selectionFor("istio")
	require.NoError(t, err)
	assert.Equal(t, []string{"istio"}, sel.Contexts)
	assert.Equal(t, "istio", sel.Current)
}
