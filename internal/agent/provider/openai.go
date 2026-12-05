// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/config"
)

const (
	oaiDone         = "[DONE]"
	maxCompletionKW = "max_completion_tokens"
)

// openai speaks the Chat Completions API.
type openai struct {
	base
}

// Name implements agent.Provider.
func (*openai) Name() string { return config.AgentProviderOpenAI }

// Model implements agent.Provider.
func (o *openai) Model() string { return o.cfg.Model }

type oaiRequest struct {
	Model               string       `json:"model"`
	Messages            []oaiMessage `json:"messages"`
	Tools               []oaiTool    `json:"tools,omitempty"`
	ToolChoice          string       `json:"tool_choice,omitempty"`
	Stream              bool         `json:"stream"`
	MaxTokens           int          `json:"max_tokens,omitempty"`
	MaxCompletionTokens int          `json:"max_completion_tokens,omitempty"`
}

type oaiTool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"function"`
}

type oaiMessage struct {
	Role       string        `json:"role"`
	Content    any           `json:"content"`
	ToolCalls  []oaiToolCall `json:"tool_calls,omitempty"`
	ToolCallID string        `json:"tool_call_id,omitempty"`
}

type oaiToolCall struct {
	Index    *int   `json:"index,omitempty"`
	ID       string `json:"id,omitempty"`
	Type     string `json:"type,omitempty"`
	Function struct {
		Name      string `json:"name,omitempty"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

func (o *openai) body(r *agent.Request) ([]byte, error) {
	req := oaiRequest{Model: o.cfg.Model, Stream: true}
	if o.cfg.Vertex != nil && !strings.Contains(req.Model, "/") {
		// Vertex names models by their publisher.
		req.Model = "google/" + req.Model
	}
	n := r.MaxTokens
	if n < 1 {
		n = o.cfg.MaxTokens
	}
	if o.cfg.MaxTokensParam == maxCompletionKW {
		req.MaxCompletionTokens = n
	} else {
		req.MaxTokens = n
	}
	if r.System != "" {
		req.Messages = append(req.Messages, oaiMessage{Role: "system", Content: r.System})
	}
	for i := range r.Messages {
		req.Messages = append(req.Messages, oaiMessagesOf(&r.Messages[i])...)
	}
	for i := range r.Tools {
		t := &r.Tools[i]
		ot := oaiTool{Type: "function"}
		ot.Function.Name, ot.Function.Description, ot.Function.Parameters = t.Name, t.Description, schemaOf(t.InputSchema)
		req.Tools = append(req.Tools, ot)
	}
	if len(req.Tools) > 0 {
		req.ToolChoice = "auto"
	}

	return json.Marshal(&req)
}

// oaiMessagesOf maps a message: tool results become messages of their own,
// ahead of any text of the same user message.
func oaiMessagesOf(m *agent.Message) []oaiMessage {
	var (
		out   []oaiMessage
		text  []string
		calls []oaiToolCall
	)
	for i := range m.Blocks {
		b := &m.Blocks[i]
		switch b.Kind {
		case agent.BlockText:
			text = append(text, b.Text)
		case agent.BlockToolUse:
			args := string(b.Call.Args)
			if !json.Valid(b.Call.Args) || len(b.Call.Args) == 0 {
				args = "{}"
			}
			tc := oaiToolCall{ID: b.Call.ID, Type: "function"}
			tc.Function.Name, tc.Function.Arguments = b.Call.Name, args
			calls = append(calls, tc)
		case agent.BlockToolResult:
			txt := b.Result.Text
			if txt == "" {
				txt = emptyResult
			}
			out = append(out, oaiMessage{Role: "tool", ToolCallID: b.Result.CallID, Content: txt})
		}
	}
	joined := strings.Join(text, "\n")
	switch {
	case m.Role == agent.RoleAssistant:
		am := oaiMessage{Role: "assistant", ToolCalls: calls}
		if joined != "" {
			am.Content = joined
		}
		if joined != "" || len(calls) > 0 {
			out = append(out, am)
		}
	case strings.TrimSpace(joined) != "":
		out = append(out, oaiMessage{Role: "user", Content: joined})
	}

	return out
}

// Stream implements agent.Provider.
func (o *openai) Stream(ctx context.Context, r agent.Request) (agent.Stream, error) {
	payload, err := o.body(&r)
	if err != nil {
		return nil, fmt.Errorf("encoding request: %w", err)
	}
	auth := func(h http.Header, key string) {
		switch {
		case key == "":
		case o.cfg.AuthHeader != "":
			h.Set(o.cfg.AuthHeader, o.credential(key))
		default:
			h.Set("Authorization", "Bearer "+key)
		}
	}

	path := "/chat/completions"
	if o.cfg.Vertex != nil {
		path = "/endpoints/openapi/chat/completions"
	}

	return o.open(ctx, path, payload, auth, func(s *sseReader) streamer {
		return &oaiStream{sse: s}
	})
}

// oaiCall is a tool call being received.
type oaiCall struct {
	index   *int
	id      string
	name    string
	args    strings.Builder
	started bool
}

// oaiStream reads the chunks of a Chat Completions response.
type oaiStream struct {
	sse    *sseReader
	text   strings.Builder
	calls  []*oaiCall
	finish string
	usage  agent.Usage
}

func (s *oaiStream) next() ([]agent.StreamEvent, error) {
	for {
		ev, err := s.sse.Next()
		if err != nil {
			if errors.Is(err, io.EOF) && s.finish != "" {
				return s.done(), nil
			}
			if errors.Is(err, io.EOF) {
				return nil, errEarlyEnd
			}
			return nil, err
		}
		if strings.TrimSpace(ev.Data) == oaiDone {
			return s.done(), nil
		}
		out, err := s.chunk(ev.Data)
		if err != nil || len(out) > 0 {
			return out, err
		}
	}
}

func (s *oaiStream) chunk(data string) ([]agent.StreamEvent, error) {
	var c struct {
		Error *struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
		Choices []struct {
			Delta struct {
				Content   string        `json:"content"`
				ToolCalls []oaiToolCall `json:"tool_calls"`
			} `json:"delta"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage *struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal([]byte(data), &c); err != nil {
		return nil, fmt.Errorf("malformed chunk from the model endpoint: %w", err)
	}
	if c.Error != nil {
		return nil, &agent.ProviderError{Status: http.StatusOK, Type: c.Error.Type, Message: c.Error.Message}
	}
	if c.Usage != nil {
		s.usage = agent.Usage{InputTokens: c.Usage.PromptTokens, OutputTokens: c.Usage.CompletionTokens}
	}

	var out []agent.StreamEvent
	for i := range c.Choices {
		ch := &c.Choices[i]
		if ch.Delta.Content != "" {
			s.text.WriteString(ch.Delta.Content)
			out = append(out, agent.StreamEvent{Kind: agent.StreamText, Text: ch.Delta.Content})
		}
		for pos := range ch.Delta.ToolCalls {
			out = append(out, s.fragment(&ch.Delta.ToolCalls[pos], pos)...)
		}
		if ch.FinishReason != "" {
			s.finish = ch.FinishReason
		}
	}

	return out, nil
}

// fragment adds a piece of a tool call. A gateway may omit the index, as
// Ollama does: the id then tells calls apart, else the position in the array.
func (s *oaiStream) fragment(tc *oaiToolCall, pos int) []agent.StreamEvent {
	call := s.callFor(tc, pos)
	if tc.ID != "" && call.id == "" {
		call.id = tc.ID
	}
	if tc.Function.Name != "" && call.name == "" {
		call.name = tc.Function.Name
	}
	call.args.WriteString(tc.Function.Arguments)
	if call.started || call.name == "" {
		return nil
	}
	call.started = true
	if call.id == "" {
		call.id = fmt.Sprintf("call_%d", len(s.calls))
	}

	return []agent.StreamEvent{{Kind: agent.StreamToolStart, Call: agent.ToolCall{ID: call.id, Name: call.name}}}
}

func (s *oaiStream) callFor(tc *oaiToolCall, pos int) *oaiCall {
	add := func() *oaiCall {
		c := &oaiCall{index: tc.Index}
		s.calls = append(s.calls, c)
		return c
	}
	switch {
	case tc.Index != nil:
		for _, c := range s.calls {
			if c.index != nil && *c.index == *tc.Index {
				return c
			}
		}
		return add()
	case tc.ID != "":
		for _, c := range s.calls {
			if c.id == tc.ID {
				return c
			}
		}
		return add()
	case pos < len(s.calls):
		return s.calls[pos]
	case len(s.calls) > 0:
		return s.calls[len(s.calls)-1]
	}

	return add()
}

func (s *oaiStream) done() []agent.StreamEvent {
	m := agent.Message{Role: agent.RoleAssistant}
	if s.text.Len() > 0 {
		m.Blocks = append(m.Blocks, agent.Block{Kind: agent.BlockText, Text: s.text.String()})
	}
	for i, c := range s.calls {
		if c.name == "" {
			continue
		}
		id := c.id
		if id == "" {
			id = fmt.Sprintf("call_%d", i)
		}
		args := json.RawMessage(strings.TrimSpace(c.args.String()))
		if len(args) == 0 {
			args = emptyInput
		}
		m.Blocks = append(m.Blocks, agent.Block{Kind: agent.BlockToolUse, Call: agent.ToolCall{ID: id, Name: c.name, Args: args}})
	}
	stop := agent.StopEnd
	switch {
	case hasToolUse(&m):
		stop = agent.StopToolUse
	case s.finish == "length":
		stop = agent.StopMaxTokens
	case s.finish == "content_filter":
		stop = agent.StopRefusal
	}

	return []agent.StreamEvent{{Kind: agent.StreamDone, Message: m, Stop: stop, Usage: s.usage}}
}

func hasToolUse(m *agent.Message) bool {
	for i := range m.Blocks {
		if m.Blocks[i].Kind == agent.BlockToolUse {
			return true
		}
	}

	return false
}
