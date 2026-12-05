// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package provider

import (
	"encoding/json"
	"testing"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func anthropicFor(t *testing.T, file string) (agent.Provider, *replay) {
	t.Helper()

	rp := newReplay(t, fixture(file))

	return newProvider(t, cfgFor(t, config.AgentProviderAnthropic, rp.srv.URL)), rp
}

func TestAnthropicText(t *testing.T) {
	p, rp := anthropicFor(t, "anthropic_text.sse")
	evs, err := run(t, p, &simpleReq)
	require.NoError(t, err)

	assert.Equal(t, "Hello, world", texts(evs))
	done := last(evs)
	require.Equal(t, agent.StreamDone, done.Kind)
	assert.Equal(t, agent.StopEnd, done.Stop)
	assert.Equal(t, agent.Usage{InputTokens: 25, OutputTokens: 7}, done.Usage)
	assert.Equal(t, agent.Message{Role: agent.RoleAssistant, Blocks: []agent.Block{{Kind: agent.BlockText, Text: "Hello, world"}}}, done.Message)

	req := rp.requests()[0]
	assert.Equal(t, "/v1/messages", req.Path)
	assert.Equal(t, "2023-06-01", req.Header.Get("Anthropic-Version"))
	assert.Equal(t, "application/json", req.Header.Get("Content-Type"))
	assert.Empty(t, req.Header.Get("X-Api-Key"))
}

func TestAnthropicHeaders(t *testing.T) {
	t.Setenv("MODEL_KEY", "k-1")
	rp := newReplay(t, fixture("anthropic_text.sse"))
	c := cfgFor(t, config.AgentProviderAnthropic, rp.srv.URL)
	c.APIKeyEnv = "MODEL_KEY"
	c.Headers = map[string]string{"X-Team": "ops"}
	_, err := run(t, newProvider(t, c), &simpleReq)
	require.NoError(t, err)

	h := rp.requests()[0].Header
	assert.Equal(t, "k-1", h.Get("X-Api-Key"))
	assert.Equal(t, "ops", h.Get("X-Team"))
	assert.Empty(t, h.Get("Authorization"))

	t.Run("custom auth header", func(t *testing.T) {
		rp := newReplay(t, fixture("anthropic_text.sse"))
		c := cfgFor(t, config.AgentProviderAnthropic, rp.srv.URL)
		c.APIKeyEnv, c.AuthHeader = "MODEL_KEY", "X-Gateway-Key"
		_, err := run(t, newProvider(t, c), &simpleReq)
		require.NoError(t, err)
		assert.Equal(t, "k-1", rp.requests()[0].Header.Get("X-Gateway-Key"))
		assert.Empty(t, rp.requests()[0].Header.Get("X-Api-Key"))
	})
}

func TestAnthropicToolUseSplitAcrossDeltas(t *testing.T) {
	p, _ := anthropicFor(t, "anthropic_tool_split.sse")
	evs, err := run(t, p, &simpleReq)
	require.NoError(t, err)

	var kinds []agent.StreamEventKind
	for i := range evs {
		kinds = append(kinds, evs[i].Kind)
	}
	assert.Equal(t, []agent.StreamEventKind{agent.StreamText, agent.StreamToolStart, agent.StreamDone}, kinds)
	assert.Equal(t, agent.ToolCall{ID: "toolu_1", Name: "list_resources"}, evs[1].Call)

	done := last(evs)
	assert.Equal(t, agent.StopToolUse, done.Stop)
	require.Len(t, done.Message.Blocks, 3, "the thinking block is kept, to be sent back")
	assert.Equal(t, agent.BlockOpaque, done.Message.Blocks[0].Kind)
	assert.Equal(t, agent.Block{Kind: agent.BlockText, Text: "Let me look."}, done.Message.Blocks[1])
	call := done.Message.Blocks[2].Call
	assert.Equal(t, "toolu_1", call.ID)
	assert.JSONEq(t, `{"cluster":"us-east","resource":"pods"}`, string(call.Args))
}

func TestAnthropicParallelToolUse(t *testing.T) {
	p, _ := anthropicFor(t, "anthropic_parallel.sse")
	evs, err := run(t, p, &simpleReq)
	require.NoError(t, err)

	require.Len(t, evs, 3)
	assert.Equal(t, "toolu_a", evs[0].Call.ID)
	assert.Equal(t, "toolu_b", evs[1].Call.ID)
	bb := evs[2].Message.Blocks
	require.Len(t, bb, 2)
	assert.JSONEq(t, `{"cluster":"a","name":"x"}`, string(bb[0].Call.Args))
	assert.JSONEq(t, `{}`, string(bb[1].Call.Args), "empty arguments become an empty object")
	assert.Equal(t, agent.StopToolUse, evs[2].Stop)
}

func TestAnthropicMidStreamError(t *testing.T) {
	p, _ := anthropicFor(t, "anthropic_error.sse")
	evs, err := run(t, p, &simpleReq)

	var pe *agent.ProviderError
	require.ErrorAs(t, err, &pe)
	assert.Equal(t, "overloaded_error", pe.Type)
	assert.Equal(t, "Overloaded", pe.Message)
	assert.Equal(t, "partial", texts(evs), "text received before the error is still delivered")
}

func TestAnthropicTruncatedStream(t *testing.T) {
	p, _ := anthropicFor(t, "anthropic_truncated.sse")
	evs, err := run(t, p, &simpleReq)
	require.ErrorIs(t, err, errEarlyEnd)
	assert.Equal(t, "cut", texts(evs))
}

func TestAnthropicRefusal(t *testing.T) {
	p, _ := anthropicFor(t, "anthropic_refusal.sse")
	evs, err := run(t, p, &simpleReq)
	require.NoError(t, err)
	assert.Equal(t, agent.StopRefusal, last(evs).Stop)
	assert.Empty(t, last(evs).Message.Blocks)
}

func TestAnthropicStopReasons(t *testing.T) {
	for in, want := range map[string]agent.StopReason{
		"end_turn": agent.StopEnd, "tool_use": agent.StopToolUse, "max_tokens": agent.StopMaxTokens,
		"refusal": agent.StopRefusal, "stop_sequence": agent.StopEnd, "pause_turn": agent.StopEnd, "": agent.StopEnd,
	} {
		assert.Equal(t, want, anthStop(in), in)
	}
}

func TestAnthropicRequestBody(t *testing.T) {
	rp := newReplay(t, fixture("anthropic_text.sse"))
	p := newProvider(t, cfgFor(t, config.AgentProviderAnthropic, rp.srv.URL))
	req := agent.Request{
		System:    "be brief",
		MaxTokens: 512,
		Tools: []agent.ToolSpec{
			{Name: "list_clusters", Description: "List clusters", InputSchema: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)},
			{Name: "bare", Description: "No schema"},
		},
		Messages: []agent.Message{
			{Role: agent.RoleUser, Blocks: []agent.Block{{Kind: agent.BlockText, Text: "scale it"}}},
			{Role: agent.RoleAssistant, Blocks: []agent.Block{
				{Kind: agent.BlockText, Text: "On it."},
				{Kind: agent.BlockToolUse, Call: agent.ToolCall{ID: "t1", Name: "list_clusters", Args: json.RawMessage(`{}`)}},
				{Kind: agent.BlockToolUse, Call: agent.ToolCall{ID: "t2", Name: "bare", Args: json.RawMessage(`{"broken`)}},
			}},
			{Role: agent.RoleUser, Blocks: []agent.Block{
				{Kind: agent.BlockText, Text: "extra text"},
				{Kind: agent.BlockToolResult, Result: agent.ToolResult{CallID: "t1", Text: "a\nb"}},
				{Kind: agent.BlockToolResult, Result: agent.ToolResult{CallID: "t2", Text: "", IsError: true}},
			}},
		},
	}
	_, err := run(t, p, &req)
	require.NoError(t, err)

	const want = `{
	  "model": "test-model",
	  "max_tokens": 512,
	  "system": "be brief",
	  "stream": true,
	  "tools": [
	    {"name": "list_clusters", "description": "List clusters", "input_schema": {"type":"object","properties":{},"additionalProperties":false}},
	    {"name": "bare", "description": "No schema", "input_schema": {"type":"object"}}
	  ],
	  "messages": [
	    {"role": "user", "content": [{"type": "text", "text": "scale it"}]},
	    {"role": "assistant", "content": [
	      {"type": "text", "text": "On it."},
	      {"type": "tool_use", "id": "t1", "name": "list_clusters", "input": {}},
	      {"type": "tool_use", "id": "t2", "name": "bare", "input": {}}
	    ]},
	    {"role": "user", "content": [
	      {"type": "tool_result", "tool_use_id": "t1", "content": [{"type": "text", "text": "a\nb"}]},
	      {"type": "tool_result", "tool_use_id": "t2", "is_error": true, "content": [{"type": "text", "text": "(no output)"}]},
	      {"type": "text", "text": "extra text"}
	    ]}
	  ]
	}`
	assert.JSONEq(t, want, string(rp.requests()[0].Body))
}

func TestAnthropicDefaultMaxTokens(t *testing.T) {
	rp := newReplay(t, fixture("anthropic_text.sse"))
	c := cfgFor(t, config.AgentProviderAnthropic, rp.srv.URL)
	_, err := run(t, newProvider(t, c), &agent.Request{Messages: simpleReq.Messages})
	require.NoError(t, err)

	var body struct {
		MaxTokens int `json:"max_tokens"`
	}
	require.NoError(t, json.Unmarshal(rp.requests()[0].Body, &body))
	assert.Equal(t, config.DefaultAgentMaxTokens, body.MaxTokens)
}

func TestAnthropicSkipsEmptyMessages(t *testing.T) {
	_, ok := anthMessageOf(&agent.Message{Role: agent.RoleUser, Blocks: []agent.Block{{Kind: agent.BlockText, Text: "  "}}})
	assert.False(t, ok)
}

// Thinking blocks are kept, never shown, and sent back unchanged where they were.
func TestAnthropicThinkingRoundTrip(t *testing.T) {
	p, rp := anthropicFor(t, "anthropic_thinking.sse")
	evs, err := run(t, p, &simpleReq)
	require.NoError(t, err)

	for _, ev := range evs {
		if ev.Kind == agent.StreamText {
			assert.Equal(t, "Checking.", ev.Text, "thinking is not shown as text")
		}
	}
	msg := evs[len(evs)-1].Message
	require.Len(t, msg.Blocks, 4)
	assert.Equal(t, agent.BlockOpaque, msg.Blocks[0].Kind)
	assert.JSONEq(t, `{"type":"thinking","thinking":"look at the pods","signature":"sig-abc"}`, string(msg.Blocks[0].Raw))
	assert.JSONEq(t, `{"type":"redacted_thinking","data":"opaque-xyz"}`, string(msg.Blocks[1].Raw))
	assert.Equal(t, agent.BlockText, msg.Blocks[2].Kind)
	assert.Equal(t, agent.BlockToolUse, msg.Blocks[3].Kind)

	// The next request carries the blocks back; another provider's are left out.
	foreign := agent.Block{Kind: agent.BlockOpaque, Raw: json.RawMessage(`{"type":"reasoning"}`), Provider: config.AgentProviderOpenAI}
	msg.Blocks = append([]agent.Block{foreign}, msg.Blocks...)
	next := agent.Request{Messages: []agent.Message{
		simpleReq.Messages[0],
		msg,
		{Role: agent.RoleUser, Blocks: []agent.Block{{Kind: agent.BlockToolResult, Result: agent.ToolResult{CallID: "toolu_1", Text: "a"}}}},
	}}
	_, err = run(t, p, &next)
	require.NoError(t, err)

	var body struct {
		Messages []struct {
			Content []json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	require.NoError(t, json.Unmarshal(rp.requests()[1].Body, &body))
	got := body.Messages[1].Content
	require.Len(t, got, 4)
	assert.JSONEq(t, `{"type":"thinking","thinking":"look at the pods","signature":"sig-abc"}`, string(got[0]))
	assert.JSONEq(t, `{"type":"redacted_thinking","data":"opaque-xyz"}`, string(got[1]))
	assert.JSONEq(t, `{"type":"text","text":"Checking."}`, string(got[2]))
}
