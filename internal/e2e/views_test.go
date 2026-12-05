// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Logs of a pod that exists in every cluster, from every cluster, each line
// said where it comes from.
func TestLogsAcrossClusters(t *testing.T) {
	h := startFleet(t, e2e.Options{Seed: seedMesh, Cols: 120, Rows: 35})
	filterTo(h, "shared", 3)

	h.Press("Shift-M")
	s := h.WaitFor("line 3 from charlie")
	for _, c := range []string{"alpha", "bravo", "charlie"} {
		for _, n := range []string{"1", "2", "3"} {
			assert.Contains(t, s, c+" line "+n+" from "+c, "the line says which cluster it is from")
		}
	}
	assert.NotContains(t, s, "\x1f", "the cluster separator leaked onto the screen")
	h.Press("Esc")
	h.WaitFor("CLUSTER")
}

// The pulse of a fleet cycles through the fleet and each of its members.
func TestPulseCyclesThroughTheClusters(t *testing.T) {
	h := startFleet(t, e2e.Options{Seed: seedMesh})
	allReady(h)

	h.Type(":pulse\n")
	h.WaitFor("Pulses(fleet) [default] ⎈3/3")
	for _, title := range []string{"Pulses(alpha)", "Pulses(bravo)", "Pulses(charlie)", "Pulses(fleet)"} {
		h.Press("c")
		h.WaitFor(title)
	}

	h.Type(":pulse @charlie\n")
	h.WaitFor("Pulses(charlie)")
}

var sameRow = regexp.MustCompile(`Deployment +same +3/3`)

// Drift lists what differs first, narrows to it with t, and opens the workload
// of every cluster with enter.
func TestDriftKeys(t *testing.T) {
	h := startFleet(t, e2e.Options{Seed: seedMesh})
	allReady(h)

	h.Type(":drift default\n")
	h.WaitFor("drift(default)[5/6]")
	h.Press("t")
	s := h.WaitGone(sameRow)
	assert.Contains(t, s, "api")
	h.Press("t")
	h.WaitFor(sameRow)

	h.Type("/api\n")
	h.WaitGone("only-alpha")
	h.Press("Enter")
	s = h.WaitFor("CLUSTER")
	assert.Contains(t, s, "api")
}

// Without a k9s.agent section nothing of the agent shows: not in the menu, the
// help, nor behind its key or its command.
// Without k9s.agent the panel still opens: it looks for model credentials,
// and without any says how to set one up.
func TestAgentWithoutConfigOrCredentials(t *testing.T) {
	noCreds := map[string]string{}
	for _, k := range []string{
		"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "OPENAI_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY",
		"GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_CLOUD_PROJECT", "CLOUDSDK_CONFIG", "CLOUDSDK_CORE_PROJECT",
	} {
		noCreds[k] = ""
	}
	h := startFleet(t, e2e.Options{Env: noCreds})
	allReady(h)

	s := h.Screen()
	assert.NotContains(t, strings.ToLower(s), "agent", "nothing is shown before it is asked for")

	h.Press("Ctrl-X")
	h.WaitFor("No model credentials were found")
	h.WaitFor("ANTHROPIC_API_KEY")
}

// The look of the fleet on a light skin: the same screens, in the colors of
// the skin, with nothing of the markup left on the screen.
func TestLightSkin(t *testing.T) {
	skin, err := os.ReadFile(filepath.Join("..", "..", "skins", "gruvbox-light.yaml"))
	require.NoError(t, err)

	h := startFleet(t, e2e.Options{
		Seed:   seedMesh,
		Config: outageConfig + "  ui:\n    skin: gruvbox-light\n",
		Files:  map[string]string{"skins/gruvbox-light.yaml": string(skin)},
	})
	allReady(h)
	for _, v := range []struct{ cmd, wait string }{
		{":pods", "web-alpha-1"}, {":ctx", "HEALTH"}, {":mesh", "net-alpha"}, {":traffic shop", "traffic(shop)"},
		{":drift default", "drift(default)"}, {":no", "n1"}, {":pulse", "Pulses("},
	} {
		h.Type(v.cmd + "\n")
		s := h.WaitFor(v.wait)
		assert.NotContains(t, s, "[-]", v.cmd)
		assert.NotContains(t, s, "[::", v.cmd)
		assert.NotContains(t, s, "::]", v.cmd)
		assert.NotContains(t, s, "[#", v.cmd)
		assert.NotContains(t, s, "\x1f", v.cmd)
	}
}
