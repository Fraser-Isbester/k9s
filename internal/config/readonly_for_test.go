// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config_test

import (
	"path/filepath"
	"testing"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/cli-runtime/pkg/genericclioptions"
)

// saveContextRO writes the stored configuration of a context.
func saveContextRO(t *testing.T, ct string, ro *bool) {
	t.Helper()

	cl := "cl-1"
	ks := mock.NewMockKubeSettings(&genericclioptions.ConfigFlags{ClusterName: &cl})
	api, err := ks.GetContext(ct)
	require.NoError(t, err)
	cfg := data.NewConfig(api)
	cfg.Context.ReadOnly = ro
	path := filepath.Join(config.AppContextsDir, data.SanitizeContextSubpath(cl, ct), data.MainConfigFile)
	require.NoError(t, data.NewDir(config.AppContextsDir).Save(path, cfg))
}

func TestIsReadOnlyFor(t *testing.T) {
	yes, no := true, false

	uu := map[string]struct {
		global   bool
		cli      *config.Flags
		ctxRO    *bool
		other    string
		expected bool
	}{
		"global-off-ctx-unset": {other: "ct-1-2"},
		"global-on-ctx-unset":  {global: true, other: "ct-1-2", expected: true},
		"ctx-on-beats-global":  {ctxRO: &yes, other: "ct-1-2", expected: true},
		"ctx-off-beats-global": {global: true, ctxRO: &no, other: "ct-1-2"},
		"cli-readonly-wins":    {ctxRO: &no, cli: &config.Flags{ReadOnly: &yes}, other: "ct-1-2", expected: true},
		"cli-write-wins":       {global: true, ctxRO: &yes, cli: &config.Flags{Write: &yes}, other: "ct-1-2"},
		"blank-is-active":      {global: true, other: "", expected: true},
		"active-by-name":       {global: true, other: "ct-1-1", expected: true},
		"unknown-context":      {global: true, other: "nope", expected: true},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			cfg := mock.NewMockConfig(t)
			_, err := cfg.K9s.ActivateContext("ct-1-1")
			require.NoError(t, err)
			cfg.K9s.ReadOnly = u.global
			if u.ctxRO != nil {
				saveContextRO(t, "ct-1-2", u.ctxRO)
			}
			if u.cli != nil {
				cfg.K9s.Override(u.cli)
			}

			assert.Equal(t, u.expected, cfg.IsReadOnlyFor(u.other))
		})
	}
}

func TestIsReadOnlyForDoesNotGenerate(t *testing.T) {
	cfg := mock.NewMockConfig(t)
	_, err := cfg.K9s.ActivateContext("ct-1-1")
	require.NoError(t, err)

	assert.False(t, cfg.IsReadOnlyFor("ct-1-3"))
	assert.NoFileExists(t, filepath.Join(config.AppContextsDir, data.SanitizeContextSubpath("cl-1", "ct-1-3"), data.MainConfigFile))
}
