// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package loop

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/slogs"
)

const (
	canceledText         = "canceled by the user"
	maxParallelReadCalls = 8
)

// turn is a run of the loop for one user message.
type turn struct {
	c      *Conversation
	ctx    context.Context
	gen    int
	system string
	usage  agent.Usage

	// text is the assistant entry being written, 0 when there is none.
	text int
	// tools maps the id of a call the model is writing to its entry.
	tools map[string]int
}

func (c *Conversation) run(ctx context.Context, gen int, text string) {
	sys := c.o.System
	if c.o.Context != nil {
		if block := c.o.Context(ctx); block != "" {
			if sys != "" {
				sys += "\n\n" + block
			} else {
				sys = block
			}
		}
	}
	t := &turn{c: c, ctx: ctx, gen: gen, system: sys, tools: map[string]int{}}

	c.remember(gen, agent.Message{Role: agent.RoleUser, Blocks: []agent.Block{{Kind: agent.BlockText, Text: text}}})

	stop, err := t.steps()
	t.end(stop, err)
}

func (t *turn) end(stop agent.StopReason, err error) {
	if err != nil {
		slog.Warn("Agent turn failed", slogs.Provider, t.c.o.Provider.Name(), slogs.Error, err)
		t.notice(agent.NoticeError, err.Error())
		stop = agent.StopError
	}
	if stop == agent.StopCanceled {
		t.notice(agent.NoticeInfo, "stopped")
	}
	t.c.emit(t.gen, &agent.Event{Kind: agent.EventTurnEnded, Stop: stop, Err: err, Usage: t.usage})
}

func (t *turn) notice(level agent.NoticeLevel, text string) {
	t.text = 0
	t.c.add(t.gen, &agent.Entry{Kind: agent.EntryNotice, Level: level, Text: text, At: time.Now()})
}

// steps runs requests until the model is done, the user cancels or the steps run out.
func (t *turn) steps() (agent.StopReason, error) {
	for range t.c.o.MaxSteps {
		msg, stop, err := t.request()
		if err != nil {
			if t.ctx.Err() != nil {
				return agent.StopCanceled, nil
			}
			return agent.StopError, err
		}
		calls := t.keep(&msg, stop)
		if stop != agent.StopToolUse || len(calls) == 0 {
			t.finish(stop)
			return stop, nil
		}
		if !t.runCalls(calls) {
			return agent.StopCanceled, nil
		}
	}
	t.notice(agent.NoticeWarn, fmt.Sprintf("Stopped after %d steps. Send a message to continue.", t.c.o.MaxSteps))

	return agent.StopMaxSteps, nil
}

// finish adds the notice a stop reason deserves.
func (t *turn) finish(stop agent.StopReason) {
	switch stop {
	case agent.StopMaxTokens:
		t.notice(agent.NoticeWarn, "The answer was cut off at the output token limit (maxTokens).")
	case agent.StopRefusal:
		t.notice(agent.NoticeWarn, "The model declined to answer.")
	case agent.StopEnd, agent.StopToolUse, agent.StopMaxSteps, agent.StopCanceled, agent.StopError:
	}
}

// request streams one response and returns it, with why it ended.
func (t *turn) request() (agent.Message, agent.StopReason, error) {
	c := t.c
	specs := c.o.Tools.Specs()
	c.mx.Lock()
	hist := fit(c.history, fixedTokens(t.system, specs), c.o.ContextBudget)
	c.mx.Unlock()

	s, err := c.o.Provider.Stream(t.ctx, agent.Request{System: t.system, Messages: hist, Tools: specs, MaxTokens: c.o.MaxTokens})
	if err != nil {
		return agent.Message{}, agent.StopError, err
	}
	defer func() { _ = s.Close() }()

	for {
		ev, err := s.Recv()
		if errors.Is(err, io.EOF) {
			err = errors.New("the model's response ended without a stop reason")
		}
		if err != nil {
			t.abandon(t.ctx.Err() != nil)
			return agent.Message{}, agent.StopError, err
		}
		switch ev.Kind {
		case agent.StreamText:
			t.write(ev.Text)
		case agent.StreamToolStart:
			t.startTool(&ev.Call)
		case agent.StreamDone:
			t.usage.InputTokens += ev.Usage.InputTokens
			t.usage.OutputTokens += ev.Usage.OutputTokens

			return ev.Message, ev.Stop, nil
		}
	}
}

// write appends streamed text to the assistant entry, opening one if needed.
func (t *turn) write(text string) {
	if text == "" {
		return
	}
	if t.text == 0 {
		t.text = t.c.add(t.gen, &agent.Entry{Kind: agent.EntryAssistant, At: time.Now()})
		if t.text == 0 {
			return
		}
	}
	t.c.emit(t.gen, &agent.Event{Kind: agent.EventTextAppended, EntryID: t.text, Text: text})
}

func (t *turn) startTool(call *agent.ToolCall) {
	t.text = 0
	id := t.c.add(t.gen, &agent.Entry{
		Kind: agent.EntryTool,
		Tool: &agent.ToolActivity{CallID: call.ID, Tool: call.Name, Action: t.c.o.Tools.Describe(*call), Status: agent.ToolPending},
		At:   time.Now(),
	})
	t.tools[call.ID] = id
}

// abandon ends the calls the model was still writing.
func (t *turn) abandon(canceled bool) {
	status, note := agent.ToolFailed, "the response was interrupted"
	if canceled {
		status, note = agent.ToolCanceled, ""
	}
	for callID, id := range t.tools {
		t.c.mutate(t.gen, id, func(e *agent.Entry) {
			if e.Tool.Status == agent.ToolPending {
				e.Tool.Status, e.Tool.Note = status, note
			}
		})
		delete(t.tools, callID)
	}
}

// keep records the response in the history and returns the calls to run. A
// response cut off at the token limit cannot be trusted with its calls: they
// are dropped, so the history stays valid.
func (t *turn) keep(msg *agent.Message, stop agent.StopReason) []agent.ToolCall {
	var calls []agent.ToolCall
	blocks := make([]agent.Block, 0, len(msg.Blocks))
	for i := range msg.Blocks {
		b := msg.Blocks[i]
		if b.Kind == agent.BlockToolUse {
			if stop != agent.StopToolUse {
				continue
			}
			calls = append(calls, b.Call)
		}
		blocks = append(blocks, b)
	}
	if stop != agent.StopToolUse {
		for _, id := range t.tools {
			t.c.mutate(t.gen, id, func(e *agent.Entry) {
				e.Tool.Status, e.Tool.Note = agent.ToolFailed, "cut off before the call was complete"
			})
		}
		t.tools = map[string]int{}
	}
	if len(blocks) > 0 {
		t.c.remember(t.gen, agent.Message{Role: agent.RoleAssistant, Blocks: blocks})
	}

	return calls
}

// runCalls runs consecutive read-only calls concurrently (bounded) and mutating
// calls strictly sequentially, preserving result order. It returns false if the
// user canceled meanwhile.
func (t *turn) runCalls(calls []agent.ToolCall) bool {
	ids := make([]int, len(calls))
	mutating := make([]bool, len(calls))
	for i := range calls {
		id := t.tools[calls[i].ID]
		if id == 0 {
			t.startTool(&calls[i])
			id = t.tools[calls[i].ID]
		}
		delete(t.tools, calls[i].ID)
		ids[i] = id
		mutating[i] = t.c.o.Tools.Describe(calls[i]).Mutating
	}

	results := make([]agent.Block, len(calls))
	for i := 0; i < len(calls); {
		if mutating[i] {
			res := t.runCallWithID(&calls[i], ids[i])
			results[i] = agent.Block{Kind: agent.BlockToolResult, Result: res}
			i++
			continue
		}
		j := i + 1
		for j < len(calls) && !mutating[j] {
			j++
		}
		if j-i == 1 {
			res := t.runCallWithID(&calls[i], ids[i])
			results[i] = agent.Block{Kind: agent.BlockToolResult, Result: res}
		} else {
			sem := make(chan struct{}, maxParallelReadCalls)
			var wg sync.WaitGroup
			for k := i; k < j; k++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					sem <- struct{}{}
					defer func() { <-sem }()
					res := t.runCallWithID(&calls[idx], ids[idx])
					results[idx] = agent.Block{Kind: agent.BlockToolResult, Result: res}
				}(k)
			}
			wg.Wait()
		}
		i = j
	}
	t.c.remember(t.gen, agent.Message{Role: agent.RoleUser, Blocks: results})
	t.text = 0

	return t.ctx.Err() == nil
}

// progress is what the tool layer reported while a call ran.
type progress struct {
	mx     sync.Mutex
	status agent.ToolStatus
	note   string
}

func (t *turn) runCallWithID(call *agent.ToolCall, id int) agent.ToolResult {
	if t.ctx.Err() != nil {
		t.setStatus(id, agent.ToolCanceled, "")
		return agent.ToolResult{CallID: call.ID, Text: canceledText, IsError: true}
	}
	action := t.c.o.Tools.Describe(*call)
	t.c.mutate(t.gen, id, func(e *agent.Entry) {
		e.Tool.Action, e.Tool.Status = action, agent.ToolRunning
	})

	var p progress
	report := func(st agent.ToolStatus, note string) {
		p.mx.Lock()
		p.status, p.note = st, note
		p.mx.Unlock()
		if st == agent.ToolAwaitingApproval || st == agent.ToolRunning {
			t.setStatus(id, st, "")
		}
	}
	start := time.Now()
	res := t.c.o.Tools.Call(agent.WithReporter(t.ctx, report), *call)
	res.CallID = call.ID
	elapsed := time.Since(start)

	if t.ctx.Err() != nil {
		t.c.mutate(t.gen, id, func(e *agent.Entry) {
			e.Tool.Status, e.Tool.Note, e.Tool.Elapsed = agent.ToolCanceled, "", elapsed
		})
		return agent.ToolResult{CallID: call.ID, Text: canceledText, IsError: true}
	}
	p.mx.Lock()
	status, note := p.status, p.note
	p.mx.Unlock()

	t.c.mutate(t.gen, id, func(e *agent.Entry) {
		e.Tool.Status, e.Tool.Note = outcome(&res, status, note)
		e.Tool.Detail, e.Tool.Elapsed = capText(res.Text, maxDetail), elapsed
	})

	return res
}

func (t *turn) setStatus(id int, st agent.ToolStatus, note string) {
	t.c.mutate(t.gen, id, func(e *agent.Entry) {
		e.Tool.Status, e.Tool.Note = st, note
	})
}

// outcome classifies a finished call from its result and what the tool layer reported.
func outcome(res *agent.ToolResult, reported agent.ToolStatus, note string) (status agent.ToolStatus, text string) {
	switch {
	case reported == agent.ToolDenied || reported == agent.ToolRefused:
		if note == "" {
			note = firstLine(res.Text)
		}
		return reported, note
	case res.IsError:
		if note == "" {
			note = firstLine(res.Text)
		}
		return agent.ToolFailed, note
	}
	if res.Truncated && !strings.Contains(note, "truncated") {
		note = strings.TrimSpace(note + " (truncated)")
	}

	return agent.ToolDone, note
}

const maxNote = 120

func firstLine(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")

	return capText(line, maxNote)
}

// capText cuts s to at most n bytes at a rune boundary.
func capText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}

	return s[:cut] + "…"
}
