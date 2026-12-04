// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package agenttest

import (
	"context"
	"time"
	"unicode/utf8"

	"github.com/derailed/k9s/internal/agent"
)

// ToolStep describes a tool call for Script.Tool.
type ToolStep struct {
	// Name is the tool name shown on the entry.
	Name string
	// Action is what the call does.
	Action agent.Action
	// Ask, if set, makes the call wait for the conversation's approver.
	Ask *Ask
	// Run is how long the call stays running.
	Run time.Duration
	// Outcome is the final status once the call ran: ToolDone if zero.
	// A denied approval overrides it with ToolDenied.
	Outcome agent.ToolStatus
	// Note and Detail fill the entry once the call ended.
	Note, Detail string
}

// Ask is the approval a ToolStep waits for.
type Ask struct {
	Summary, Detail string
	CanTrust        bool
}

type beat func(ctx context.Context, c *Conversation, gen int) (stop bool, end agent.Event)

// Script is a turn to play: a list of things the model and the tools do, with
// the time they take. Build it with the chained methods, queue it with
// Conversation.Queue.
type Script struct {
	beats []beat
	usage agent.Usage
}

// NewScript returns an empty script. Played as is, it ends the turn at once.
func NewScript() *Script { return &Script{} }

func (s *Script) add(b beat) *Script {
	s.beats = append(s.beats, b)

	return s
}

// Pause waits for d.
func (s *Script) Pause(d time.Duration) *Script {
	return s.add(func(ctx context.Context, _ *Conversation, _ int) (bool, agent.Event) {
		e := sleep(ctx, d)

		return e.Kind == agent.EventTurnEnded, e
	})
}

// Say streams an assistant message of text, chunk runes at a time, one chunk per pace.
// A chunk below 1 sends the text at once.
func (s *Script) Say(text string, chunk int, pace time.Duration) *Script {
	return s.add(func(ctx context.Context, c *Conversation, gen int) (bool, agent.Event) {
		id := c.newID()
		c.emit(gen, &agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{ID: id, Kind: agent.EntryAssistant, At: time.Now()}})
		for _, part := range split(text, chunk) {
			if e := sleep(ctx, pace); e.Kind == agent.EventTurnEnded {
				return true, e
			}
			c.emit(gen, &agent.Event{Kind: agent.EventTextAppended, EntryID: id, Text: part})
		}

		return false, agent.Event{}
	})
}

// Notice adds a notice entry.
func (s *Script) Notice(level agent.NoticeLevel, text string) *Script {
	return s.add(func(_ context.Context, c *Conversation, gen int) (bool, agent.Event) {
		c.emit(gen, &agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryNotice, Level: level, Text: text, At: time.Now()}})

		return false, agent.Event{}
	})
}

// Tool plays a tool call: pending, awaiting approval if Ask is set, running,
// then its outcome. Canceling the turn leaves the call canceled.
func (s *Script) Tool(t *ToolStep) *Script {
	return s.add(func(ctx context.Context, c *Conversation, gen int) (bool, agent.Event) {
		return runTool(ctx, c, gen, t)
	})
}

// Fail ends the turn with err.
func (s *Script) Fail(err error) *Script {
	return s.add(func(_ context.Context, c *Conversation, gen int) (bool, agent.Event) {
		c.emit(gen, &agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryNotice, Level: agent.NoticeError, Text: err.Error(), At: time.Now()}})

		return true, agent.Event{Kind: agent.EventTurnEnded, Stop: agent.StopError, Err: err}
	})
}

// Hang waits until the turn is canceled, like a model that never answers.
func (s *Script) Hang() *Script {
	return s.add(func(ctx context.Context, _ *Conversation, _ int) (bool, agent.Event) {
		<-ctx.Done()

		return true, agent.Event{Kind: agent.EventTurnEnded, Stop: agent.StopCanceled}
	})
}

// WithUsage sets the tokens the turn reports when it ends.
func (s *Script) WithUsage(u agent.Usage) *Script {
	s.usage = u

	return s
}

func (s *Script) run(ctx context.Context, c *Conversation, gen int) agent.Event {
	for _, b := range s.beats {
		if stop, end := b(ctx, c, gen); stop {
			end.Usage = s.usage
			return end
		}
	}

	return agent.Event{Kind: agent.EventTurnEnded, Stop: agent.StopEnd, Usage: s.usage}
}

func runTool(ctx context.Context, c *Conversation, gen int, t *ToolStep) (bool, agent.Event) {
	ta := &agent.ToolActivity{
		CallID: "call-" + t.Name,
		Tool:   t.Name,
		Action: t.Action,
		Status: agent.ToolPending,
	}
	entry := agent.Entry{ID: c.newID(), Kind: agent.EntryTool, Tool: ta, At: time.Now()}
	update := func(st agent.ToolStatus) {
		ta.Status = st
		cp := *ta
		entry.Tool = &cp
		c.emit(gen, &agent.Event{Kind: agent.EventEntryUpdated, Entry: entry})
	}
	canceled := agent.Event{Kind: agent.EventTurnEnded, Stop: agent.StopCanceled}

	cp := *ta
	added := entry
	added.Tool = &cp
	c.emit(gen, &agent.Event{Kind: agent.EventEntryAdded, Entry: added})
	start := time.Now()
	if t.Ask != nil {
		update(agent.ToolAwaitingApproval)
		d, err := c.ask(ctx, &agent.Approval{
			Tool: t.Name, Action: t.Action, Summary: t.Ask.Summary, Detail: t.Ask.Detail, CanTrust: t.Ask.CanTrust,
		})
		switch {
		case err != nil:
			update(agent.ToolCanceled)
			return true, canceled
		case d == agent.Deny:
			ta.Note = "denied"
			update(agent.ToolDenied)
			return false, agent.Event{}
		case d == agent.ApproveContext && t.Action.Cluster != "":
			_ = c.SetAutoApprove(t.Action.Cluster, true)
		}
	}
	update(agent.ToolRunning)
	if e := sleep(ctx, t.Run); e.Kind == agent.EventTurnEnded {
		update(agent.ToolCanceled)
		return true, e
	}
	ta.Note, ta.Detail, ta.Elapsed = t.Note, t.Detail, time.Since(start)
	outcome := t.Outcome
	if outcome == agent.ToolPending {
		outcome = agent.ToolDone
	}
	update(outcome)

	return false, agent.Event{}
}

func (c *Conversation) ask(ctx context.Context, a *agent.Approval) (agent.Decision, error) {
	c.mx.Lock()
	ap := c.approver
	c.mx.Unlock()
	if ap == nil {
		return agent.ApproveOnce, nil
	}

	return ap.Approve(ctx, a)
}

func (c *Conversation) newID() int {
	c.mx.Lock()
	defer c.mx.Unlock()

	id := c.nextID
	c.nextID++

	return id
}

// sleep waits for d. It returns a TurnEnded event if ctx ended first.
func sleep(ctx context.Context, d time.Duration) agent.Event {
	if d <= 0 {
		if ctx.Err() != nil {
			return agent.Event{Kind: agent.EventTurnEnded, Stop: agent.StopCanceled}
		}

		return agent.Event{}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return agent.Event{Kind: agent.EventTurnEnded, Stop: agent.StopCanceled}
	case <-t.C:
		return agent.Event{}
	}
}

func split(text string, n int) []string {
	if n < 1 || utf8.RuneCountInString(text) <= n {
		return []string{text}
	}
	var out []string
	rr := []rune(text)
	for len(rr) > 0 {
		k := min(n, len(rr))
		out = append(out, string(rr[:k]))
		rr = rr[k:]
	}

	return out
}
