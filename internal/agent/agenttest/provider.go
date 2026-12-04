// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package agenttest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/agent"
)

var (
	_ agent.Provider = (*Provider)(nil)
	_ agent.Stream   = (*stream)(nil)
)

// Step is one scripted model response.
type Step struct {
	// Events are returned by Recv in order. A StreamDone is not added for you:
	// see TextStep and ToolUseStep.
	Events []agent.StreamEvent
	// Delay is waited before each event.
	Delay time.Duration
	// Err ends the response in place of io.EOF once Events are consumed.
	// With no Events, Stream itself fails with Err, like an endpoint that
	// refuses the request.
	Err error
	// Block makes Recv wait for the request context to end once Events are
	// consumed, like a stalled connection.
	Block bool
}

// Provider is a fake agent.Provider that answers with scripted steps.
type Provider struct {
	// ProviderName and ModelName are what Name and Model return.
	ProviderName, ModelName string

	mx       sync.Mutex
	steps    []Step
	requests []agent.Request
}

// NewProvider returns a provider that answers its n-th request with the n-th step.
func NewProvider(steps ...Step) *Provider {
	return &Provider{ProviderName: "scripted", ModelName: "test-model", steps: slices.Clone(steps)}
}

// Name implements agent.Provider.
func (p *Provider) Name() string { return p.ProviderName }

// Model implements agent.Provider.
func (p *Provider) Model() string { return p.ModelName }

// Requests returns the requests received so far.
func (p *Provider) Requests() []agent.Request {
	p.mx.Lock()
	defer p.mx.Unlock()

	return slices.Clone(p.requests)
}

// Stream implements agent.Provider. It fails once the steps ran out.
func (p *Provider) Stream(ctx context.Context, r agent.Request) (agent.Stream, error) {
	p.mx.Lock()
	p.requests = append(p.requests, r)
	if len(p.steps) == 0 {
		p.mx.Unlock()
		return nil, errors.New("agenttest: no scripted step left")
	}
	st := p.steps[0]
	p.steps = p.steps[1:]
	p.mx.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(st.Events) == 0 && st.Err != nil {
		return nil, st.Err
	}
	sctx, cancel := context.WithCancel(ctx)

	return &stream{ctx: sctx, cancel: cancel, step: st}, nil
}

type stream struct {
	ctx    context.Context
	cancel context.CancelFunc
	step   Step
	next   int
}

// Recv implements agent.Stream.
func (s *stream) Recv() (agent.StreamEvent, error) {
	if s.next < len(s.step.Events) {
		if s.step.Delay > 0 {
			if e := sleep(s.ctx, s.step.Delay); e.Kind == agent.EventTurnEnded {
				return agent.StreamEvent{}, s.ctx.Err()
			}
		}
		if err := s.ctx.Err(); err != nil {
			return agent.StreamEvent{}, err
		}
		ev := s.step.Events[s.next]
		s.next++

		return ev, nil
	}
	if s.step.Block {
		<-s.ctx.Done()

		return agent.StreamEvent{}, s.ctx.Err()
	}
	if s.step.Err != nil {
		return agent.StreamEvent{}, s.step.Err
	}

	return agent.StreamEvent{}, io.EOF
}

// Close implements agent.Stream.
func (s *stream) Close() error {
	s.cancel()

	return nil
}

// TextStep answers with text, split in chunk-rune deltas (all at once if chunk
// is below 1), then ends with stop.
func TextStep(text string, chunk int, stop agent.StopReason) Step {
	var ee []agent.StreamEvent
	for _, part := range split(text, chunk) {
		ee = append(ee, agent.StreamEvent{Kind: agent.StreamText, Text: part})
	}

	return Step{Events: append(ee, done(agent.Message{
		Role:   agent.RoleAssistant,
		Blocks: []agent.Block{{Kind: agent.BlockText, Text: text}},
	}, stop))}
}

// ToolUseStep answers with the calls, each announced by a StreamToolStart,
// and ends with StopToolUse. args is the raw JSON of the arguments.
func ToolUseStep(calls ...agent.ToolCall) Step {
	var (
		ee []agent.StreamEvent
		bb []agent.Block
	)
	for _, c := range calls {
		if c.Args == nil {
			c.Args = json.RawMessage(`{}`)
		}
		ee = append(ee, agent.StreamEvent{Kind: agent.StreamToolStart, Call: agent.ToolCall{ID: c.ID, Name: c.Name}})
		bb = append(bb, agent.Block{Kind: agent.BlockToolUse, Call: c})
	}

	return Step{Events: append(ee, done(agent.Message{Role: agent.RoleAssistant, Blocks: bb}, agent.StopToolUse))}
}

// Call returns a tool call with the given arguments, encoded as JSON.
func Call(id, name string, args any) agent.ToolCall {
	bb, err := json.Marshal(args)
	if err != nil {
		panic(fmt.Sprintf("agenttest: encoding args: %v", err))
	}

	return agent.ToolCall{ID: id, Name: name, Args: bb}
}

func done(m agent.Message, stop agent.StopReason) agent.StreamEvent {
	return agent.StreamEvent{Kind: agent.StreamDone, Message: m, Stop: stop, Usage: agent.Usage{InputTokens: 10, OutputTokens: 5}}
}
