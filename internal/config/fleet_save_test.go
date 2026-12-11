// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// useConfigFile points the config file at a temp one for the test.
func useConfigFile(t *testing.T) string {
	t.Helper()

	old := config.AppConfigFile
	path := filepath.Join(t.TempDir(), "k9s", "config.yaml")
	config.AppConfigFile = path
	t.Cleanup(func() { config.AppConfigFile = old })

	return path
}

func TestValidateFleetName(t *testing.T) {
	uu := map[string]bool{
		"prod":       true,
		"Prod_1":     true,
		"eu-west.2":  true,
		"9lives":     true,
		"":           false,
		" ":          false,
		"a b":        false,
		"a,b":        false,
		"a:b":        false,
		"fleet:a":    false,
		"-a":         false,
		"+a":         false,
		"^a":         false,
		".a":         false,
		"_a":         false,
		`"a"`:        false,
		"a/b":        false,
		"*":          false,
		"tab\there":  false,
		"é":          false,
		"a\nb":       false,
		"x" + long63: false,
	}

	for name, ok := range uu {
		t.Run(name, func(t *testing.T) {
			err := config.ValidateFleetName(name)
			if ok {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "invalid fleet name")
		})
	}
	require.NoError(t, config.ValidateFleetName(long63))
}

const long63 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func TestSaveFleetRoundTrip(t *testing.T) {
	path := useConfigFile(t)
	cfg := mock.NewMockConfig(t)
	sel := config.FleetSelection{
		Contexts: []string{"ct-2", "ct-1", "ct-3"},
		Current:  "ct-1",
		Aliases:  map[string]string{"ct-1": "one", "gone": "x"},
		Colors:   map[string]string{"ct-3": "orange"},
	}

	require.NoError(t, cfg.SaveFleet("prod", sel))
	assert.Equal(t, []string{"prod"}, cfg.FleetNames())
	assert.True(t, cfg.HasFleet("prod"))

	// What is on disk loads back, schema included, as it was saved.
	back := mock.NewMockConfig(t)
	require.NoError(t, back.Load(path, true))
	got, ok := back.FleetDef("prod")
	require.True(t, ok)
	assert.Equal(t, config.Fleet{
		Contexts: []string{"ct-2", "ct-1", "ct-3"},
		Aliases:  map[string]string{"ct-1": "one"},
		Colors:   map[string]string{"ct-3": "orange"},
	}, got)

	s, err := back.NamedFleet("prod")
	require.NoError(t, err)
	assert.Equal(t, []string{"ct-2", "ct-1", "ct-3"}, s.Contexts)
	assert.Equal(t, "prod", s.Name)

	// A second fleet leaves the first alone, and a save does not eat the rest of the file.
	require.NoError(t, cfg.SaveFleet("dev", config.FleetSelection{Contexts: []string{"ct-1", "ct-2"}}))
	back = mock.NewMockConfig(t)
	require.NoError(t, back.Load(path, true))
	assert.Equal(t, []string{"dev", "prod"}, back.FleetNames())
	assert.InDelta(t, cfg.K9s.RefreshRate, back.K9s.RefreshRate, 0.001)

	// Replacing a fleet replaces it all.
	require.NoError(t, cfg.SaveFleet("prod", config.FleetSelection{Contexts: []string{"ct-3", "ct-1"}}))
	got, _ = cfg.FleetDef("prod")
	assert.Equal(t, config.Fleet{Contexts: []string{"ct-3", "ct-1"}}, got)
}

func TestSaveFleetKeepsWhatWasConfigured(t *testing.T) {
	path := useConfigFile(t)
	cfg := mock.NewMockConfig(t)
	require.NoError(t, cfg.Load("testdata/configs/k9s_fleets.yaml", true))

	require.NoError(t, cfg.SaveFleet("extra", config.FleetSelection{Contexts: []string{"ct-1-1", "ct-1-2"}}))

	back := mock.NewMockConfig(t)
	require.NoError(t, back.Load(path, true))
	assert.Equal(t, []string{"dev", "extra", "prod"}, back.FleetNames())
	prod, _ := back.FleetDef("prod")
	assert.Equal(t, map[string]string{"ct-1-1": "one"}, prod.Aliases)
	assert.Equal(t, map[string]string{"ct-1-1": "orange"}, prod.Colors)
}

func TestSaveFleetRefuses(t *testing.T) {
	path := useConfigFile(t)
	cfg := mock.NewMockConfig(t)

	require.ErrorContains(t, cfg.SaveFleet("a b", config.FleetSelection{Contexts: []string{"x", "y"}}), "invalid fleet name")
	require.ErrorContains(t, cfg.SaveFleet("ok", config.FleetSelection{Contexts: []string{"x"}}), "at least two")
	require.ErrorContains(t, cfg.SaveFleet("ok", config.FleetSelection{}), "at least two")

	assert.Empty(t, cfg.FleetNames())
	_, err := os.Stat(path)
	assert.ErrorIs(t, err, os.ErrNotExist, "nothing written")
}

func TestSaveFleetFailureDefinesNothing(t *testing.T) {
	old := config.AppConfigFile
	t.Cleanup(func() { config.AppConfigFile = old })
	blocker := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(blocker, nil, 0o600))
	config.AppConfigFile = filepath.Join(blocker, "k9s", "config.yaml")

	cfg := mock.NewMockConfig(t)
	err := cfg.SaveFleet("prod", config.FleetSelection{Contexts: []string{"a", "b"}})

	require.ErrorContains(t, err, "unable to save the fleet")
	assert.Empty(t, cfg.FleetNames())
}

func TestDeleteFleet(t *testing.T) {
	path := useConfigFile(t)
	cfg := mock.NewMockConfig(t)
	require.NoError(t, cfg.SaveFleet("prod", config.FleetSelection{Contexts: []string{"a", "b"}}))
	require.NoError(t, cfg.SaveFleet("dev", config.FleetSelection{Contexts: []string{"c", "d"}}))

	require.ErrorContains(t, cfg.DeleteFleet("nope"), `fleet "nope" not found in config, available fleets: dev, prod`)

	require.NoError(t, cfg.DeleteFleet("prod"))
	back := mock.NewMockConfig(t)
	require.NoError(t, back.Load(path, true))
	assert.Equal(t, []string{"dev"}, back.FleetNames())

	// The last one goes too, and the file no longer mentions fleets.
	require.NoError(t, cfg.DeleteFleet("dev"))
	bb, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.NotContains(t, string(bb), "fleets")
	back = mock.NewMockConfig(t)
	require.NoError(t, back.Load(path, true))
	assert.Empty(t, back.FleetNames())
}
