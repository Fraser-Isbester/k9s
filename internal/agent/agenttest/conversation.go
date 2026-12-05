// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package agenttest holds fakes of the agent interfaces, so that a panel can be
// built and tested without a model, a network or a cluster.
package agenttest

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/agent"
)

var _ agent.Conversation = (*Conversation)(nil)

// Conversation is a fake agent.Conversation.
//
// Submit plays the next queued Script, if any, on a goroutine of its own, then
// ends the turn. Tests may also drive it by hand with Emit and SetBusy.
// Subscribers are called one event at a time, in order, with no lock held;
// they must not call Emit.
type Conversation struct {
	// AutoApproveErr, if set, decides which contexts SetAutoApprove refuses.
	AutoApproveErr func(contextName string) error
	// AutoModeErr, if set, is what SetAutoMode(true) returns.
	AutoModeErr error

	// dmu serializes delivery so subscribers see events in order.
	dmu sync.Mutex

	mx        sync.Mutex
	info      agent.Info
	entries   []agent.Entry
	nextID    int
	subs      map[int]func(agent.Event)
	nextSub   int
	busy      bool
	closed    bool
	gen       int
	cancel    context.CancelFunc
	scripts   []*Script
	approver  agent.Approver
	submitted []string
	cancels   int
	resets    int
	auto      map[string]bool
}

// NewConversation returns an idle conversation described by info.
func NewConversation(info *agent.Info) *Conversation {
	return &Conversation{
		info:   cloneInfo(info),
		subs:   make(map[int]func(agent.Event)),
		auto:   make(map[string]bool),
		nextID: 1,
	}
}

// Opener returns an Opener that hands out c, or fails with err.
func Opener(c agent.Conversation, err error) agent.Opener {
	return func(context.Context, agent.Deps) (agent.Conversation, error) {
		if err != nil {
			return nil, err
		}

		return c, nil
	}
}

// Queue adds scripts, one of which is played by each following Submit.
func (c *Conversation) Queue(ss ...*Script) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.scripts = append(c.scripts, ss...)
}

// SetApprover sets who is asked when a script step needs approval.
// Without one, such steps are approved once.
func (c *Conversation) SetApprover(a agent.Approver) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.approver = a
}

// SetInfo replaces what Info returns and tells the subscribers.
func (c *Conversation) SetInfo(info *agent.Info) {
	c.mx.Lock()
	c.info = cloneInfo(info)
	c.mx.Unlock()

	c.Emit(&agent.Event{Kind: agent.EventInfoChanged})
}

// SetBusy flips the busy flag without playing anything or telling subscribers.
func (c *Conversation) SetBusy(b bool) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.busy = b
}

// Submitted returns the texts passed to Submit.
func (c *Conversation) Submitted() []string {
	c.mx.Lock()
	defer c.mx.Unlock()

	return slices.Clone(c.submitted)
}

// Cancels returns how many times Cancel was called.
func (c *Conversation) Cancels() int {
	c.mx.Lock()
	defer c.mx.Unlock()

	return c.cancels
}

// Resets returns how many times Reset was called.
func (c *Conversation) Resets() int {
	c.mx.Lock()
	defer c.mx.Unlock()

	return c.resets
}

// AutoApproved returns the contexts that SetAutoApprove turned on.
func (c *Conversation) AutoApproved() map[string]bool {
	c.mx.Lock()
	defer c.mx.Unlock()

	return maps.Clone(c.auto)
}

// Closed reports whether Close was called.
func (c *Conversation) Closed() bool {
	c.mx.Lock()
	defer c.mx.Unlock()

	return c.closed
}

// Emit updates the transcript the way the real conversation does, then
// delivers e to the subscribers. An EventEntryAdded whose entry has no ID is
// given the next one; the subscribers see the assigned ID.
func (c *Conversation) Emit(e *agent.Event) {
	c.emit(-1, e)
}

// emit drops e if gen is not the current generation, unless gen is negative.
func (c *Conversation) emit(gen int, src *agent.Event) {
	c.dmu.Lock()
	defer c.dmu.Unlock()

	e := *src
	c.mx.Lock()
	if gen >= 0 && gen != c.gen {
		c.mx.Unlock()
		return
	}
	c.apply(&e)
	subs := make([]func(agent.Event), 0, len(c.subs))
	for _, id := range slices.Sorted(maps.Keys(c.subs)) {
		subs = append(subs, c.subs[id])
	}
	c.mx.Unlock()

	for _, fn := range subs {
		fn(e)
	}
}

func (c *Conversation) apply(e *agent.Event) {
	switch e.Kind {
	case agent.EventTurnStarted:
		c.busy = true
	case agent.EventTurnEnded:
		c.busy = false
	case agent.EventReset:
		c.entries = nil
	case agent.EventEntryAdded:
		if e.Entry.ID == 0 {
			e.Entry.ID = c.nextID
		}
		c.nextID = max(c.nextID, e.Entry.ID+1)
		c.entries = append(c.entries, cloneEntry(e.Entry))
	case agent.EventTextAppended:
		if i := c.index(e.EntryID); i >= 0 {
			c.entries[i].Text += e.Text
		}
	case agent.EventEntryUpdated:
		if i := c.index(e.Entry.ID); i >= 0 {
			c.entries[i] = cloneEntry(e.Entry)
		}
	case agent.EventInfoChanged:
	}
}

func (c *Conversation) index(id int) int {
	return slices.IndexFunc(c.entries, func(e agent.Entry) bool { return e.ID == id })
}

// Submit implements agent.Conversation.
func (c *Conversation) Submit(text string) error {
	c.mx.Lock()
	switch {
	case c.closed:
		c.mx.Unlock()
		return agent.ErrClosed
	case c.busy:
		c.mx.Unlock()
		return agent.ErrBusy
	}
	c.submitted = append(c.submitted, text)
	var s *Script
	if len(c.scripts) > 0 {
		s, c.scripts = c.scripts[0], c.scripts[1:]
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	gen := c.gen
	c.busy = true
	c.mx.Unlock()

	c.emit(gen, &agent.Event{Kind: agent.EventTurnStarted})
	c.emit(gen, &agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryUser, Text: text, At: time.Now()}})
	go c.play(ctx, cancel, gen, s)

	return nil
}

func (c *Conversation) play(ctx context.Context, cancel context.CancelFunc, gen int, s *Script) {
	defer cancel()

	end := agent.Event{Kind: agent.EventTurnEnded, Stop: agent.StopEnd}
	if s != nil {
		end = s.run(ctx, c, gen)
	}
	if ctx.Err() != nil {
		end.Stop = agent.StopCanceled
	}
	c.mx.Lock()
	if gen == c.gen {
		c.cancel = nil
	}
	c.mx.Unlock()
	c.emit(gen, &end)
}

// Cancel implements agent.Conversation. While a script plays it is stopped;
// otherwise a busy conversation is ended at once.
func (c *Conversation) Cancel() {
	c.mx.Lock()
	c.cancels++
	cancel, busy := c.cancel, c.busy
	c.mx.Unlock()

	switch {
	case cancel != nil:
		cancel()
	case busy:
		c.Emit(&agent.Event{Kind: agent.EventTurnEnded, Stop: agent.StopCanceled})
	}
}

// Reset implements agent.Conversation. Events of a script still playing are dropped.
func (c *Conversation) Reset() {
	c.mx.Lock()
	c.resets++
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
	}
	c.gen++
	c.busy = false
	c.auto = make(map[string]bool)
	c.info.AutoApproved = nil
	c.mx.Unlock()

	c.Emit(&agent.Event{Kind: agent.EventReset})
}

// Busy implements agent.Conversation.
func (c *Conversation) Busy() bool {
	c.mx.Lock()
	defer c.mx.Unlock()

	return c.busy
}

// Transcript implements agent.Conversation.
func (c *Conversation) Transcript() []agent.Entry {
	c.mx.Lock()
	defer c.mx.Unlock()

	out := make([]agent.Entry, len(c.entries))
	for i := range c.entries {
		out[i] = cloneEntry(c.entries[i])
	}

	return out
}

// Subscribe implements agent.Conversation.
func (c *Conversation) Subscribe(fn func(agent.Event)) func() {
	c.mx.Lock()
	defer c.mx.Unlock()

	id := c.nextSub
	c.nextSub++
	c.subs[id] = fn

	return func() {
		c.mx.Lock()
		defer c.mx.Unlock()

		delete(c.subs, id)
	}
}

// Info implements agent.Conversation.
func (c *Conversation) Info() agent.Info {
	c.mx.Lock()
	defer c.mx.Unlock()

	return cloneInfo(&c.info)
}

// SetAutoApprove implements agent.Conversation.
func (c *Conversation) SetAutoApprove(contextName string, on bool) error {
	c.mx.Lock()
	if c.AutoApproveErr != nil {
		if err := c.AutoApproveErr(contextName); err != nil {
			c.mx.Unlock()
			return err
		}
	}
	c.setAuto(contextName, on)
	c.mx.Unlock()

	c.Emit(&agent.Event{Kind: agent.EventInfoChanged})

	return nil
}

func (c *Conversation) setAuto(contextName string, on bool) {
	if on {
		c.auto[contextName] = true
	} else {
		delete(c.auto, contextName)
	}
	c.info.AutoApproved = slices.Sorted(maps.Keys(c.auto))
}

// SetAutoMode implements agent.Conversation. AutoModeErr, if set, refuses it.
func (c *Conversation) SetAutoMode(on bool) error {
	c.mx.Lock()
	if on && c.AutoModeErr != nil {
		c.mx.Unlock()
		return c.AutoModeErr
	}
	c.info.AutoMode = on
	c.mx.Unlock()

	c.Emit(&agent.Event{Kind: agent.EventInfoChanged})

	return nil
}

// Close implements agent.Conversation.
func (c *Conversation) Close() error {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.closed = true
	if c.cancel != nil {
		c.cancel()
	}

	return nil
}

func cloneInfo(i *agent.Info) agent.Info {
	c := *i
	c.Servers = slices.Clone(i.Servers)
	c.AutoApproved = slices.Clone(i.AutoApproved)

	return c
}

func cloneEntry(e agent.Entry) agent.Entry {
	if e.Tool != nil {
		t := *e.Tool
		t.Action.Clusters = slices.Clone(t.Action.Clusters)
		e.Tool = &t
	}

	return e
}
