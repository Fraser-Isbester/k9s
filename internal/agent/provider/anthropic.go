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
	"slices"
	"strings"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/config"
)

const (
	anthropicVersion = "2023-06-01"
	emptyResult      = "(no output)"
	kindText         = "text"
	kindToolUse      = "tool_use"
)

var emptyInput = json.RawMessage(`{}`)

// anthropic speaks the Messages API.
type anthropic struct {
	base
}

// Name implements agent.Provider.
func (*anthropic) Name() string { return config.AgentProviderAnthropic }

// Model implements agent.Provider.
func (a *anthropic) Model() string { return a.cfg.Model }

type anthRequest struct {
	Model     string        `json:"model"`
	MaxTokens int           `json:"max_tokens"`
	System    string        `json:"system,omitempty"`
	Stream    bool          `json:"stream"`
	Tools     []anthTool    `json:"tools,omitempty"`
	Messages  []anthMessage `json:"messages"`
}

type anthTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"input_schema"`
}

type anthMessage struct {
	Role    string      `json:"role"`
	Content []anthBlock `json:"content"`
}

type anthBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	ToolUseID string          `json:"tool_use_id,omitempty"`
	Content   []anthBlock     `json:"content,omitempty"`
	IsError   bool            `json:"is_error,omitempty"`
}

// body builds the request body.
func (a *anthropic) body(r *agent.Request) ([]byte, error) {
	req := anthRequest{
		Model:     a.cfg.Model,
		MaxTokens: r.MaxTokens,
		System:    r.System,
		Stream:    true,
	}
	if req.MaxTokens < 1 {
		req.MaxTokens = a.cfg.MaxTokens
	}
	for i := range r.Tools {
		t := &r.Tools[i]
		req.Tools = append(req.Tools, anthTool{Name: t.Name, Description: t.Description, InputSchema: schemaOf(t.InputSchema)})
	}
	for i := range r.Messages {
		if m, ok := anthMessageOf(&r.Messages[i]); ok {
			req.Messages = append(req.Messages, m)
		}
	}

	return json.Marshal(&req)
}

func schemaOf(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 || !json.Valid(raw) {
		return json.RawMessage(`{"type":"object"}`)
	}

	return raw
}

// anthMessageOf maps a message. Tool results come first: the API wants them
// ahead of any text in the user message that answers a tool use.
func anthMessageOf(m *agent.Message) (anthMessage, bool) {
	out := anthMessage{Role: string(m.Role)}
	var results, rest []anthBlock
	for i := range m.Blocks {
		b := &m.Blocks[i]
		switch b.Kind {
		case agent.BlockText:
			if strings.TrimSpace(b.Text) != "" {
				rest = append(rest, anthBlock{Type: kindText, Text: b.Text})
			}
		case agent.BlockToolUse:
			in := b.Call.Args
			if !json.Valid(in) || len(in) == 0 {
				in = emptyInput
			}
			rest = append(rest, anthBlock{Type: kindToolUse, ID: b.Call.ID, Name: b.Call.Name, Input: in})
		case agent.BlockToolResult:
			txt := b.Result.Text
			if txt == "" {
				txt = emptyResult
			}
			results = append(results, anthBlock{
				Type: "tool_result", ToolUseID: b.Result.CallID, IsError: b.Result.IsError,
				Content: []anthBlock{{Type: "text", Text: txt}},
			})
		}
	}
	out.Content = slices.Concat(results, rest)

	return out, len(out.Content) > 0
}

// Stream implements agent.Provider.
func (a *anthropic) Stream(ctx context.Context, r agent.Request) (agent.Stream, error) {
	payload, err := a.body(&r)
	if err != nil {
		return nil, fmt.Errorf("encoding request: %w", err)
	}
	auth := func(h http.Header, key string) {
		h.Set("anthropic-version", anthropicVersion)
		switch {
		case key == "":
		case a.cfg.AuthHeader != "":
			h.Set(a.cfg.AuthHeader, key)
		default:
			h.Set("x-api-key", key)
		}
	}

	return a.open(ctx, "/v1/messages", payload, auth, func(s *sseReader) streamer {
		return &anthStream{sse: s, blocks: map[int]*anthPart{}}
	})
}

// anthPart is a content block being received.
type anthPart struct {
	kind string
	text strings.Builder
	call agent.ToolCall
	args strings.Builder
}

// anthStream reads the events of a Messages API response.
type anthStream struct {
	sse    *sseReader
	blocks map[int]*anthPart
	order  []int
	usage  agent.Usage
	stop   agent.StopReason
}

func (s *anthStream) next() ([]agent.StreamEvent, error) {
	for {
		ev, err := s.sse.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, errEarlyEnd
			}
			return nil, err
		}
		out, err := s.handle(&ev)
		if err != nil || len(out) > 0 {
			return out, err
		}
	}
}

func (s *anthStream) handle(ev *sseEvent) ([]agent.StreamEvent, error) {
	var d struct {
		Type         string `json:"type"`
		Index        int    `json:"index"`
		ContentBlock struct {
			Type string `json:"type"`
			ID   string `json:"id"`
			Name string `json:"name"`
			Text string `json:"text"`
		} `json:"content_block"`
		Delta struct {
			Type        string `json:"type"`
			Text        string `json:"text"`
			PartialJSON string `json:"partial_json"`
			StopReason  string `json:"stop_reason"`
		} `json:"delta"`
		Message struct {
			Usage struct {
				InputTokens  int `json:"input_tokens"`
				OutputTokens int `json:"output_tokens"`
			} `json:"usage"`
		} `json:"message"`
		Usage struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(ev.Data), &d); err != nil {
		return nil, fmt.Errorf("malformed event from the model endpoint: %w", err)
	}
	if d.Type == "" {
		d.Type = ev.Name
	}

	switch d.Type {
	case "message_start":
		s.usage.InputTokens = d.Message.Usage.InputTokens
		s.usage.OutputTokens = d.Message.Usage.OutputTokens
	case "content_block_start":
		return s.start(d.Index, d.ContentBlock.Type, d.ContentBlock.ID, d.ContentBlock.Name, d.ContentBlock.Text), nil
	case "content_block_delta":
		return s.delta(d.Index, d.Delta.Type, d.Delta.Text, d.Delta.PartialJSON), nil
	case "message_delta":
		if d.Delta.StopReason != "" {
			s.stop = anthStop(d.Delta.StopReason)
		}
		if d.Usage.OutputTokens > 0 {
			s.usage.OutputTokens = d.Usage.OutputTokens
		}
		if d.Usage.InputTokens > 0 {
			s.usage.InputTokens = d.Usage.InputTokens
		}
	case "message_stop":
		return []agent.StreamEvent{{Kind: agent.StreamDone, Message: s.message(), Stop: s.stop, Usage: s.usage}}, nil
	case "error":
		return nil, &agent.ProviderError{Status: http.StatusOK, Type: d.Error.Type, Message: d.Error.Message}
	}

	return nil, nil
}

func (s *anthStream) start(idx int, kind, id, name, text string) []agent.StreamEvent {
	p := &anthPart{kind: kind}
	s.blocks[idx] = p
	s.order = append(s.order, idx)
	switch kind {
	case kindText:
		p.text.WriteString(text)
		if text != "" {
			return []agent.StreamEvent{{Kind: agent.StreamText, Text: text}}
		}
	case kindToolUse:
		p.call = agent.ToolCall{ID: id, Name: name}
		return []agent.StreamEvent{{Kind: agent.StreamToolStart, Call: agent.ToolCall{ID: id, Name: name}}}
	}

	return nil
}

func (s *anthStream) delta(idx int, kind, text, partial string) []agent.StreamEvent {
	p, ok := s.blocks[idx]
	if !ok {
		return nil
	}
	switch kind {
	case "text_delta":
		p.text.WriteString(text)
		if text != "" {
			return []agent.StreamEvent{{Kind: agent.StreamText, Text: text}}
		}
	case "input_json_delta":
		p.args.WriteString(partial)
	}

	return nil
}

// message assembles the response, text and tool use blocks in the order received.
func (s *anthStream) message() agent.Message {
	m := agent.Message{Role: agent.RoleAssistant}
	for _, idx := range s.order {
		p := s.blocks[idx]
		switch p.kind {
		case kindText:
			if p.text.Len() > 0 {
				m.Blocks = append(m.Blocks, agent.Block{Kind: agent.BlockText, Text: p.text.String()})
			}
		case kindToolUse:
			c := p.call
			c.Args = json.RawMessage(strings.TrimSpace(p.args.String()))
			if len(c.Args) == 0 {
				c.Args = emptyInput
			}
			m.Blocks = append(m.Blocks, agent.Block{Kind: agent.BlockToolUse, Call: c})
		}
	}

	return m
}

func anthStop(reason string) agent.StopReason {
	switch reason {
	case "tool_use":
		return agent.StopToolUse
	case "max_tokens":
		return agent.StopMaxTokens
	case "refusal":
		return agent.StopRefusal
	}

	return agent.StopEnd
}
