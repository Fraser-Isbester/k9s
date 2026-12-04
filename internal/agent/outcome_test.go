// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package agent_test

import (
	"context"
	"testing"

	"github.com/derailed/k9s/internal/agent"
	"github.com/stretchr/testify/assert"
)

func TestReport(t *testing.T) {
	agent.Report(context.Background(), agent.ToolDone, "no reporter: nothing happens")

	var gotStatus agent.ToolStatus
	var gotNote string
	ctx := agent.WithReporter(context.Background(), func(st agent.ToolStatus, note string) { gotStatus, gotNote = st, note })
	agent.Report(ctx, agent.ToolDenied, "no")
	assert.Equal(t, agent.ToolDenied, gotStatus)
	assert.Equal(t, "no", gotNote)

	agent.Report(agent.WithReporter(ctx, nil), agent.ToolDone, "a nil reporter is ignored")
	assert.Equal(t, agent.ToolDenied, gotStatus)
}
