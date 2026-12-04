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

func TestContextFor(t *testing.T) {
	cfg := mock.NewMockConfig(t)
	active, err := cfg.K9s.ActivateContext("ct-1-1")
	require.NoError(t, err)

	cl := "cl-1"
	ks := mock.NewMockKubeSettings(&genericclioptions.ConfigFlags{ClusterName: &cl})
	api, err := ks.GetContext("ct-1-2")
	require.NoError(t, err)
	stored := data.NewConfig(api)
	stored.Context.FeatureGates.NodeShell = true
	path := filepath.Join(config.AppContextsDir, data.SanitizeContextSubpath(cl, "ct-1-2"), data.MainConfigFile)
	require.NoError(t, data.NewDir(config.AppContextsDir).Save(path, stored))

	ct, err := cfg.K9s.ContextFor("ct-1-2")
	require.NoError(t, err)
	assert.True(t, ct.FeatureGates.NodeShell, "the stored configuration of another context")
	assert.Equal(t, "ct-1-1", cfg.K9s.ActiveContextName(), "it stays inactive")

	got, err := cfg.K9s.ContextFor("ct-1-1")
	require.NoError(t, err)
	assert.Same(t, active, got)
	got, err = cfg.K9s.ContextFor("")
	require.NoError(t, err)
	assert.Same(t, active, got, "blank is the active context")

	ct, err = cfg.K9s.ContextFor("ct-1-3")
	require.NoError(t, err)
	assert.NotNil(t, ct, "no configuration yet means defaults")
	assert.NoFileExists(t, filepath.Join(config.AppContextsDir, data.SanitizeContextSubpath(cl, "ct-1-3"), data.MainConfigFile))

	_, err = cfg.K9s.ContextFor("nope")
	require.Error(t, err)
}
