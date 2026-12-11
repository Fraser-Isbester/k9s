// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package cmd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/derailed/k9s/internal/config"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/tools/clientcmd"
)

// withCurrentContext copies a kubeconfig with its current context set to
// current, or removed when current is empty.
func withCurrentContext(t *testing.T, kubeconfig, current string) string {
	t.Helper()

	cfg, err := clientcmd.LoadFromFile(kubeconfig)
	require.NoError(t, err)
	cfg.CurrentContext = current
	path := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, clientcmd.WriteToFile(*cfg, path))

	return path
}

func TestLoadConfigurationDialsTheCurrentContext(t *testing.T) {
	fleetCfg := "k9s:\n  fleets:\n    prod:\n      contexts:\n        - west\n        - east\n"

	uu := map[string]struct {
		current string
		args    []string
		want    string
	}{
		"contexts": {
			args: []string{"--contexts", "east,west"},
			want: "east",
		},
		"contexts-first-named": {
			args: []string{"--contexts", "west,east"},
			want: "west",
		},
		"single-context": {
			args: []string{"--contexts", "west"},
			want: "west",
		},
		"fleet": {
			args: []string{"--fleet", "prod"},
			want: "west",
		},
		"current-not-a-member": {
			current: "north",
			args:    []string{"--contexts", "east,west"},
			want:    "east",
		},
		"current-a-later-member": {
			current: "west",
			args:    []string{"--contexts", "east,west"},
			want:    "east",
		},
		"fleet-current-a-later-member": {
			current: "east",
			args:    []string{"--fleet", "prod"},
			want:    "west",
		},
		"context-flag": {
			args: []string{"--contexts", "east,west", "--context", "west"},
			want: "west",
		},
	}

	base := fakeFleet(t, "east", "west", "north")
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			kc := withCurrentContext(t, base, u.current)
			raw, err := clientcmd.LoadFromFile(kc)
			require.NoError(t, err)

			dir := t.TempDir()
			t.Setenv(config.K9sEnvConfigDir, dir)
			t.Setenv("KUBECACHEDIR", t.TempDir())
			require.NoError(t, config.InitLocs())
			require.NoError(t, os.WriteFile(config.AppConfigFile, []byte(fleetCfg), 0o600))

			// Parse the flags the way k9s does, into fresh persistent kube flags.
			oldK9s, oldK8s, oldRoot := k9sFlags, k8sFlags, rootCmd
			defer func() { k9sFlags, k8sFlags, rootCmd = oldK9s, oldK8s, oldRoot }()
			k9sFlags = config.NewFlags()
			var (
				cfg     *config.Config
				loadErr error
			)
			rootCmd = &cobra.Command{Use: "k9s", RunE: func(*cobra.Command, []string) error {
				cfg, loadErr = loadConfiguration()
				return nil
			}}
			initK9sFlags()
			initK8sFlags()
			rootCmd.SetArgs(append([]string{"--kubeconfig", kc}, u.args...))
			require.NoError(t, rootCmd.Execute())

			require.NoError(t, loadErr)
			require.NotNil(t, cfg)
			assert.Equal(t, u.want, cfg.FleetSelection().Current)
			conn := cfg.GetConnection()
			require.NotNil(t, conn)
			assert.Equal(t, u.want, conn.ActiveContext())
			assert.True(t, conn.ConnectionOK())
			rc, err := conn.Config().RESTConfig()
			require.NoError(t, err)
			assert.Equal(t, raw.Clusters[u.want].Server, rc.Host, "the connection dials the current context's cluster")
		})
	}
}
