// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"regexp"
	"strings"
	"testing"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const coloredFleet = `k9s:
  skipLatestRevCheck: true
  refreshRate: 2
  fleets:
    prod:
      contexts: [alpha, bravo, charlie]
      aliases: {bravo: bee}
      colors: {alpha: red, bravo: green, charlie: yellow}
`

// colorOf returns the escape sequence that sets the color of the cell that
// starts with text, taking the first cell of the text found past the border.
func colorOf(t *testing.T, ansi, text string) string {
	t.Helper()

	m := regexp.MustCompile(`(\x1b\[[0-9;]*m)+` + regexp.QuoteMeta(text) + `\b`).FindString(ansi)
	require.NotEmpty(t, m, "no colored %q on the screen:\n%s", text, ansi)

	return m[:len(m)-len(text)]
}

// A cluster is shown in the color its fleet gives it, under its alias, in
// every view that has a cluster column.
func TestClusterColorsAreTheSameInEveryView(t *testing.T) {
	h := e2e.Start(t, e2e.Options{
		Clusters: 3, Args: []string{"--fleet", "prod"}, Config: coloredFleet, Seed: seedMesh,
	})
	h.WaitFor("web-charlie-3")

	want := map[string]string{}
	for _, v := range []struct{ cmd, wait string }{
		{":pods", "web-charlie-3"}, {":mesh", "net-charlie"}, {":ns", "istio-system"}, {":no", "n1"},
	} {
		// It opens on the pods: asking for them again replaces the view, and
		// the screen may be caught between the two.
		if v.cmd != ":pods" {
			h.Type(v.cmd + "\n")
		}
		var ansi string
		h.Eventually("the clusters of "+v.cmd, func() bool {
			ansi = h.ScreenANSI()
			for _, want := range []string{v.wait, "alpha", "bee", "charlie"} {
				if !strings.Contains(ansi, want) {
					return false
				}
			}

			return true
		})
		for _, c := range []string{"alpha", "bee", "charlie"} {
			got := colorOf(t, ansi, c)
			if prev, ok := want[c]; ok {
				assert.Equal(t, prev, got, "%s in %s", c, v.cmd)
			}
			want[c] = got
		}
	}
	assert.NotEqual(t, want["alpha"], want["bee"])
	assert.NotEqual(t, want["bee"], want["charlie"])
}
