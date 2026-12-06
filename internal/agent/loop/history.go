// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package loop

import (
	"encoding/json"
	"fmt"
	"slices"

	"github.com/derailed/k9s/internal/agent"
)

// bytesPerToken is the rough size of a token, for budgeting.
const bytesPerToken = 4

// fixedTokens estimates what every request carries: the system prompt and the tool specs.
func fixedTokens(system string, specs []agent.ToolSpec) int {
	n := len(system)
	for i := range specs {
		n += len(specs[i].Name) + len(specs[i].Description) + len(specs[i].InputSchema)
	}

	return n / bytesPerToken
}

func tokensOf(msgs []agent.Message) int {
	var n int
	for i := range msgs {
		for j := range msgs[i].Blocks {
			b := &msgs[i].Blocks[j]
			n += len(b.Text) + len(b.Call.Name) + len(b.Call.Args) + len(b.Result.Text) + len(b.Raw)
		}
	}

	return n / bytesPerToken
}

func isTurnStart(m *agent.Message) bool {
	if m.Role != agent.RoleUser {
		return false
	}
	for i := range m.Blocks {
		if m.Blocks[i].Kind == agent.BlockToolResult {
			return false
		}
	}

	return true
}

// fit returns a copy of the history that fits the budget, as estimated.
//
// It first elides the oldest tool results, then drops whole old turns, then
// elides the results of the latest turn but the last ones. A tool use and its
// result are never separated: turns are dropped whole, and an elided result
// keeps its place.
func fit(msgs []agent.Message, fixed, budget int) []agent.Message {
	out := cloneMessages(msgs)
	over := func() bool { return fixed+tokensOf(out) > budget }
	if !over() {
		return out
	}

	lastTurn := 0
	for i := range out {
		if isTurnStart(&out[i]) {
			lastTurn = i
		}
	}
	calls := callIndex(out)
	elide := func(from, to int) {
		for i := from; i < to && over(); i++ {
			for j := range out[i].Blocks {
				if b := &out[i].Blocks[j]; b.Kind == agent.BlockToolResult {
					elideResult(&b.Result, calls[b.Result.CallID])
				}
				if !over() {
					return
				}
			}
		}
	}

	elide(0, lastTurn)
	for over() {
		next := slices.IndexFunc(out[1:], func(m agent.Message) bool { return isTurnStart(&m) })
		if next < 0 {
			break
		}
		out = out[next+1:]
	}
	elide(0, len(out)-1)

	return out
}

// callRef is what an elided result says about its call.
type callRef struct{ tool, cluster string }

func callIndex(msgs []agent.Message) map[string]callRef {
	idx := make(map[string]callRef)
	for i := range msgs {
		for j := range msgs[i].Blocks {
			b := &msgs[i].Blocks[j]
			if b.Kind != agent.BlockToolUse {
				continue
			}
			var a struct {
				Cluster string `json:"cluster"`
			}
			_ = json.Unmarshal(b.Call.Args, &a)
			idx[b.Call.ID] = callRef{tool: b.Call.Name, cluster: a.Cluster}
		}
	}

	return idx
}

func elideResult(r *agent.ToolResult, ref callRef) {
	note := fmt.Sprintf("[earlier result elided: %s", ref.tool)
	if ref.cluster != "" {
		note += " @" + ref.cluster
	}
	note += fmt.Sprintf(", %d bytes]", len(r.Text))
	if len(r.Text) <= len(note) {
		return
	}
	r.Text, r.Truncated = note, false
}

func cloneMessages(msgs []agent.Message) []agent.Message {
	out := make([]agent.Message, len(msgs))
	for i := range msgs {
		out[i] = agent.Message{Role: msgs[i].Role, Blocks: slices.Clone(msgs[i].Blocks)}
	}

	return out
}
