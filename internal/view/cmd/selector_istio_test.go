// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package cmd_test

import (
	"testing"

	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseContextSelectorIstio(t *testing.T) {
	uu := map[string]cmd.SelectorKind{
		"istio":   cmd.SelectIstio,
		`"istio"`: cmd.SelectIstio,
		"a,istio": cmd.SelectList, // a context that happens to be named so
		"istio2":  cmd.SelectOne,
		"Istio":   cmd.SelectOne,
	}
	for in, kind := range uu {
		t.Run(in, func(t *testing.T) {
			s, err := cmd.ParseContextSelector(in)
			require.NoError(t, err)
			assert.Equal(t, kind, s.Kind)
		})
	}
}

func TestInterpreterIstioSelector(t *testing.T) {
	for _, line := range []string{"ctx istio", "context istio", "pods @istio"} {
		t.Run(line, func(t *testing.T) {
			sel, ok, err := cmd.NewInterpreter(line).ContextSelector()
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, cmd.SelectIstio, sel.Kind)
			assert.Empty(t, sel.Contexts)
		})
	}
}
