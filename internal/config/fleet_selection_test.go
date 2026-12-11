// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config_test

import (
	"testing"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateSelection(t *testing.T) {
	known := []string{"a", "b", "c"}

	uu := map[string]struct {
		sel config.FleetSelection
		err string
	}{
		"ok":      {sel: config.FleetSelection{Contexts: []string{"a", "b"}, Current: "b"}},
		"single":  {sel: config.FleetSelection{Contexts: []string{"c"}, Current: "c"}},
		"empty":   {err: "no context selected"},
		"unknown": {sel: config.FleetSelection{Contexts: []string{"a", "x", "y"}, Current: "a"}, err: "not found in kubeconfig: x, y"},
		"dupes":   {sel: config.FleetSelection{Contexts: []string{"a", "b", "a"}, Current: "a"}, err: "duplicate contexts: a"},
		"current": {sel: config.FleetSelection{Contexts: []string{"a", "b"}, Current: "c"}, err: `current context "c" is not a member`},
		"blank":   {sel: config.FleetSelection{Contexts: []string{"a"}}, err: "is not a member"},
		"alias_collision": {
			sel: config.FleetSelection{
				Contexts: []string{"a", "b"}, Current: "a",
				Aliases: map[string]string{"a": "b"},
			},
			err: "collides",
		},
		"color_key": {
			sel: config.FleetSelection{Contexts: []string{"a"}, Current: "a", Colors: map[string]string{"b": "red"}},
			err: "not a context of the fleet",
		},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			err := config.ValidateSelection(u.sel, known)
			if u.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, u.err)
		})
	}
}

func TestPickCurrent(t *testing.T) {
	ctxs := []string{"a", "b", "c"}

	assert.Equal(t, "b", config.PickCurrent(ctxs, "b"))
	assert.Equal(t, "c", config.PickCurrent(ctxs, "x", "", "c", "b"))
	assert.Equal(t, "a", config.PickCurrent(ctxs, "x"))
	assert.Equal(t, "a", config.PickCurrent(ctxs))
	assert.Empty(t, config.PickCurrent(nil, "a"))
}

func TestNamedFleet(t *testing.T) {
	cfg := mock.NewMockConfig(t)
	cfg.K9s.Fleets = map[string]*config.Fleet{
		"prod":  {Contexts: []string{"b", " a, b", "c"}, Aliases: map[string]string{"a": "x"}},
		"empty": {},
	}

	sel, err := cfg.NamedFleet("prod")
	require.NoError(t, err)
	assert.Equal(t, "prod", sel.Name)
	assert.Equal(t, []string{"b", "a", "c"}, sel.Contexts)
	assert.Equal(t, map[string]string{"a": "x"}, sel.Aliases)
	assert.Empty(t, sel.Current, "the caller picks it")

	// What was handed out is a copy.
	sel.Aliases["a"] = "changed"
	assert.Equal(t, "x", cfg.K9s.Fleets["prod"].Aliases["a"])

	_, err = cfg.NamedFleet("nope")
	require.ErrorContains(t, err, `fleet "nope" not found in config, available fleets: empty, prod`)
	_, err = cfg.NamedFleet("empty")
	require.ErrorContains(t, err, "does not list any context")
	assert.Equal(t, []string{"empty", "prod"}, cfg.FleetNames())
}
