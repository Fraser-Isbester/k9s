// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config_test

import (
	"os"
	"testing"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestFleetViewDefaults(t *testing.T) {
	k := new(config.K9s)
	assert.True(t, k.FleetGrouped(), "grouped unless told otherwise")
	assert.Empty(t, k.FleetUngrouped())

	k.FleetView = &config.FleetView{}
	assert.True(t, k.FleetGrouped())

	off := false
	k.FleetView = &config.FleetView{Grouped: &off, Ungrouped: []string{"configmaps"}}
	assert.False(t, k.FleetGrouped())
	assert.Equal(t, []string{"configmaps"}, k.FleetUngrouped())

	other := new(config.K9s)
	other.Merge(k)
	assert.False(t, other.FleetGrouped())
	assert.Equal(t, []string{"configmaps"}, other.FleetUngrouped())
}

func TestFleetViewFromYAML(t *testing.T) {
	var cfg config.Config
	require.NoError(t, yaml.Unmarshal([]byte("k9s:\n  fleetView:\n    grouped: false\n    ungrouped: [secrets]\n"), &cfg))

	assert.False(t, cfg.K9s.FleetGrouped())
	assert.Equal(t, []string{"secrets"}, cfg.K9s.FleetUngrouped())

	var blank config.Config
	require.NoError(t, yaml.Unmarshal([]byte("k9s:\n  refreshRate: 2\n"), &blank))
	assert.True(t, blank.K9s.FleetGrouped())
}

func TestSetFleetGroupedPersists(t *testing.T) {
	path := useConfigFile(t)
	cfg := mock.NewMockConfig(t)

	require.NoError(t, cfg.SetFleetGrouped(false))
	assert.False(t, cfg.K9s.FleetGrouped())
	bb, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Contains(t, string(bb), "fleetView:")
	assert.Contains(t, string(bb), "grouped: false")

	require.NoError(t, cfg.SetFleetGrouped(true))
	assert.True(t, cfg.K9s.FleetGrouped())
	bb, err = os.ReadFile(path)
	require.NoError(t, err)
	assert.Contains(t, string(bb), "grouped: true")
}
