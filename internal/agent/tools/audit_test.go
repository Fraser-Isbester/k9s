// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func readFile(t *testing.T, path string) string {
	t.Helper()

	raw, err := os.ReadFile(path)
	require.NoError(t, err)

	return string(raw)
}

func statMode(t *testing.T, path string) os.FileMode {
	t.Helper()

	fi, err := os.Stat(path)
	require.NoError(t, err)

	return fi.Mode().Perm()
}

func TestFileAuditorWritesJSONLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "deep", "dir", "audit.log")
	fa, err := tools.NewFileAuditor(path)
	require.NoError(t, err)
	assert.Equal(t, path, fa.Path())

	fa.Record(&tools.Record{At: time.Unix(1, 0).UTC(), Source: "panel", Tool: "scale", Cluster: "east", Decision: tools.DecisionApproved, Outcome: tools.OutcomeOK, Mutating: true})
	fa.Record(&tools.Record{At: time.Unix(2, 0).UTC(), Source: "mcp:x", Tool: "list_resources", Decision: tools.DecisionNA, Outcome: tools.OutcomeError, Error: "boom"})
	require.NoError(t, fa.Close())

	lines := strings.Split(strings.TrimSpace(readFile(t, path)), "\n")
	require.Len(t, lines, 2)
	assert.Contains(t, lines[0], `"tool":"scale"`)
	assert.Contains(t, lines[1], `"error":"boom"`)
	assert.Equal(t, os.FileMode(0o600), statMode(t, path))
	assert.Equal(t, os.FileMode(0o700), statMode(t, filepath.Dir(path)))

	fa, err = tools.NewFileAuditor(path)
	require.NoError(t, err)
	fa.Record(&tools.Record{Tool: "again"})
	require.NoError(t, fa.Close())
	assert.Len(t, strings.Split(strings.TrimSpace(readFile(t, path)), "\n"), 3, "appends")
}

func TestFileAuditorRotates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	big := make([]byte, 10<<20+1)
	for i := range big {
		big[i] = 'x'
	}
	require.NoError(t, os.WriteFile(path, big, 0o600))

	fa, err := tools.NewFileAuditor(path)
	require.NoError(t, err)
	fa.Record(&tools.Record{Tool: "fresh"})
	require.NoError(t, fa.Close())

	assert.Len(t, readFile(t, path+".1"), len(big), "the old log is kept as .1")
	assert.Contains(t, readFile(t, path), `"tool":"fresh"`)
	assert.Less(t, len(readFile(t, path)), 1024)
}
