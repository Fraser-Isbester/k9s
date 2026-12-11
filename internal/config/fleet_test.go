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
	"k8s.io/cli-runtime/pkg/genericclioptions"
)

func TestResolveFleet(t *testing.T) {
	// kubeconfig has ct-1-1 (current), ct-1-2 and ct-2-1.
	kubeCfg := "testdata/kubes/test.yaml"
	fleets := map[string]*config.Fleet{
		"prod": {
			Contexts: []string{"ct-1-2", "ct-2-1", "ct-1-1"},
			Aliases:  map[string]string{"ct-1-2": "two"},
			Colors:   map[string]string{"ct-2-1": "orange"},
		},
		"other": {Contexts: []string{"ct-1-2", "ct-2-1"}},
		"solo":  {Contexts: []string{"ct-2-1"}},
		"ghost": {Contexts: []string{"ct-1-1", "nope", "nada", "nope"}},
		"dupal": {
			Contexts: []string{"ct-1-1", "ct-1-2"},
			Aliases:  map[string]string{"ct-1-1": "x", "ct-1-2": "x"},
		},
		"clash": {
			Contexts: []string{"ct-1-1", "ct-1-2"},
			Aliases:  map[string]string{"ct-1-1": "ct-1-2"},
		},
		"selfal": {
			Contexts: []string{"ct-1-1", "ct-1-2"},
			Aliases:  map[string]string{"ct-1-1": "ct-1-1"},
		},
		"badal": {
			Contexts: []string{"ct-1-1", "ct-1-2"},
			Aliases:  map[string]string{"zzz": "z"},
		},
		"badcol": {
			Contexts: []string{"ct-1-1", "ct-1-2"},
			Colors:   map[string]string{"zzz": "red"},
		},
		"badhue": {
			Contexts: []string{"ct-1-1", "ct-1-2"},
			Colors:   map[string]string{"ct-1-1": "orange", "ct-1-2": "chartreusish"},
		},
		"badhex": {
			Contexts: []string{"ct-1-1", "ct-1-2"},
			Colors:   map[string]string{"ct-1-1": "#12345"},
		},
		"hexhue": {
			Contexts: []string{"ct-1-1", "ct-1-2"},
			Colors:   map[string]string{"ct-1-1": "#ff8800", "ct-1-2": "dodgerblue"},
		},
		"empty": {Contexts: []string{" ", ""}},
	}

	uu := map[string]struct {
		contexts []string
		fleet    string
		context  string
		want     config.FleetSelection
		isFleet  bool
		err      string
	}{
		"single-current": {
			want: config.FleetSelection{Contexts: []string{"ct-1-1"}, Current: "ct-1-1"},
		},
		"single-context-flag": {
			context: "ct-2-1",
			want:    config.FleetSelection{Contexts: []string{"ct-2-1"}, Current: "ct-2-1"},
		},
		"both-flags": {
			contexts: []string{"ct-1-1", "ct-1-2"},
			fleet:    "prod",
			err:      "mutually exclusive",
		},
		"fleet-unknown": {
			fleet: "nope",
			err:   `fleet "nope" not found in config, available fleets: badal, badcol, badhex, badhue, clash, dupal, empty, ghost, hexhue, other, prod, selfal, solo`,
		},
		"adhoc-unknown-all": {
			contexts: []string{"ct-1-1", "x", "y", "x"},
			err:      "contexts not found in kubeconfig: x, y",
		},
		"fleet-unknown-all": {
			fleet: "ghost",
			err:   "contexts not found in kubeconfig: nope, nada",
		},
		"adhoc-dedupe-trim": {
			contexts: []string{" ct-1-2 ", "", "ct-2-1,ct-1-2", "  "},
			want:     config.FleetSelection{Contexts: []string{"ct-1-2", "ct-2-1"}, Current: "ct-1-2"},
			isFleet:  true,
		},
		"adhoc-current-first-not-current": {
			contexts: []string{"ct-2-1", "ct-1-1"},
			want:     config.FleetSelection{Contexts: []string{"ct-2-1", "ct-1-1"}, Current: "ct-2-1"},
			isFleet:  true,
		},
		"adhoc-current-flag": {
			contexts: []string{"ct-1-1", "ct-2-1"},
			context:  "ct-2-1",
			want:     config.FleetSelection{Contexts: []string{"ct-1-1", "ct-2-1"}, Current: "ct-2-1"},
			isFleet:  true,
		},
		"adhoc-current-not-member": {
			contexts: []string{"ct-1-1", "ct-2-1"},
			context:  "ct-1-2",
			err:      `--context "ct-1-2" is not a member`,
		},
		"adhoc-one": {
			contexts: []string{"ct-2-1"},
			want:     config.FleetSelection{Contexts: []string{"ct-2-1"}, Current: "ct-2-1"},
		},
		"adhoc-blank-only": {
			contexts: []string{" ", ","},
			err:      "does not list any context",
		},
		"fleet-prod": {
			fleet: "prod",
			want: config.FleetSelection{
				Name:     "prod",
				Contexts: []string{"ct-1-2", "ct-2-1", "ct-1-1"},
				Current:  "ct-1-2",
				Aliases:  map[string]string{"ct-1-2": "two"},
				Colors:   map[string]string{"ct-2-1": "orange"},
			},
			isFleet: true,
		},
		"fleet-first-when-current-absent": {
			fleet:   "other",
			want:    config.FleetSelection{Name: "other", Contexts: []string{"ct-1-2", "ct-2-1"}, Current: "ct-1-2"},
			isFleet: true,
		},
		"fleet-one": {
			fleet: "solo",
			want:  config.FleetSelection{Name: "solo", Contexts: []string{"ct-2-1"}, Current: "ct-2-1"},
		},
		"fleet-empty": {
			fleet: "empty",
			err:   `fleet "empty" does not list any context`,
		},
		"alias-duplicate": {
			fleet: "dupal",
			err:   `alias "x" is used by both "ct-1-1" and "ct-1-2"`,
		},
		"alias-collides-with-member": {
			fleet: "clash",
			err:   `alias "ct-1-2" of context "ct-1-1" collides with context "ct-1-2"`,
		},
		"alias-same-as-own-name": {
			fleet: "selfal",
			want: config.FleetSelection{
				Name:     "selfal",
				Contexts: []string{"ct-1-1", "ct-1-2"},
				Current:  "ct-1-1",
				Aliases:  map[string]string{"ct-1-1": "ct-1-1"},
			},
			isFleet: true,
		},
		"alias-unknown-key": {
			fleet: "badal",
			err:   `alias key "zzz" is not a context of the fleet`,
		},
		"color-unknown-name": {
			fleet: "badhue",
			err:   `color "chartreusish" for context "ct-1-2" is not a color`,
		},
		"color-bad-hex": {
			fleet: "badhex",
			err:   `color "#12345" for context "ct-1-1" is not a color`,
		},
		"color-hex-and-names": {
			fleet: "hexhue",
			want: config.FleetSelection{
				Name:     "hexhue",
				Contexts: []string{"ct-1-1", "ct-1-2"},
				Current:  "ct-1-1",
				Colors:   map[string]string{"ct-1-1": "#ff8800", "ct-1-2": "dodgerblue"},
			},
			isFleet: true,
		},
		"color-unknown-key": {
			fleet: "badcol",
			err:   `color key "zzz" is not a context of the fleet`,
		},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			cfg := mock.NewMockConfig(t)
			cfg.K9s.Fleets = fleets

			kc, ctx := kubeCfg, u.context
			k8sFlags := &genericclioptions.ConfigFlags{KubeConfig: &kc, Context: &ctx}
			flags := config.NewFlags()
			*flags.Contexts = u.contexts
			*flags.Fleet = u.fleet

			sel, err := cfg.ResolveFleet(flags, k8sFlags)
			if u.err != "" {
				require.ErrorContains(t, err, u.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, u.want, sel)
			assert.Equal(t, u.isFleet, sel.IsFleet())
		})
	}
}

func TestResolveFleetNilFlags(t *testing.T) {
	cfg := mock.NewMockConfig(t)
	kc := "testdata/kubes/test.yaml"

	sel, err := cfg.ResolveFleet(nil, &genericclioptions.ConfigFlags{KubeConfig: &kc})
	require.NoError(t, err)
	assert.Equal(t, config.FleetSelection{Contexts: []string{"ct-1-1"}, Current: "ct-1-1"}, sel)
}

func TestFleetSelectionAccessor(t *testing.T) {
	cfg := mock.NewMockConfig(t)
	assert.Empty(t, cfg.FleetSelection().Contexts)

	cfg.SetFleetSelection(config.FleetSelection{Contexts: []string{"a", "b"}, Current: "a"})
	assert.True(t, cfg.FleetSelection().IsFleet())
	assert.Equal(t, "a", cfg.FleetSelection().Current)
}

func TestConfigFleetsRoundTrip(t *testing.T) {
	uu := map[string]struct {
		f      string
		fleets int
	}{
		"without": {f: "testdata/configs/k9s.yaml"},
		"with":    {f: "testdata/configs/k9s_fleets.yaml", fleets: 2},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			cfg := mock.NewMockConfig(t)
			require.NoError(t, cfg.Load(u.f, true))
			assert.Len(t, cfg.K9s.Fleets, u.fleets)
			cfg.Validate("ct-1-1", "cl-1")

			path := filepath.Join(t.TempDir(), "k9s.yaml")
			require.NoError(t, cfg.SaveFile(path))

			got, err := os.ReadFile(path)
			require.NoError(t, err)
			want, err := os.ReadFile(u.f)
			require.NoError(t, err)
			assert.Equal(t, string(want), string(got))
		})
	}
}

func TestConfigFleetsLoaded(t *testing.T) {
	cfg := mock.NewMockConfig(t)
	require.NoError(t, cfg.Load("testdata/configs/k9s_fleets.yaml", true))

	assert.Equal(t, &config.Fleet{
		Contexts: []string{"ct-1-1", "ct-1-2", "ct-2-1"},
		Aliases:  map[string]string{"ct-1-1": "one"},
		Colors:   map[string]string{"ct-1-1": "orange"},
	}, cfg.K9s.Fleets["prod"])
	assert.Equal(t, []string{"dev", "prod"}, config.FleetNames("testdata/configs/k9s_fleets.yaml"))
	assert.Empty(t, config.FleetNames("testdata/configs/k9s.yaml"))
	assert.Empty(t, config.FleetNames("testdata/configs/nope.yaml"))
}
