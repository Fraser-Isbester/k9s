// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package agent

import "context"

type reporterKey struct{}

// Reporter is told how a tool call progresses, while it runs.
type Reporter func(status ToolStatus, note string)

// WithReporter returns a context whose Report calls reach r. The loop sets one
// on the context of every tool call.
func WithReporter(ctx context.Context, r Reporter) context.Context {
	return context.WithValue(ctx, reporterKey{}, r)
}

// Report tells the host of a tool call that the call reached a state: awaiting
// approval, running, or one the guard ended (denied, refused). A done status
// carries the one-line outcome in note. It does nothing outside of a loop.
func Report(ctx context.Context, status ToolStatus, note string) {
	if r, ok := ctx.Value(reporterKey{}).(Reporter); ok && r != nil {
		r(status, note)
	}
}
