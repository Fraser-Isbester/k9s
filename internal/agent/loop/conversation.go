// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package loop runs a conversation with a language model: it streams the
// model's answers, runs the tools it calls and feeds the results back.
package loop

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/agent"
)

var _ agent.Conversation = (*Conversation)(nil)

// AutoApprover is a tool set that lets the user trust a context.
type AutoApprover interface {
	SetAutoApprove(contextName string, on bool) error
	AutoApproved() []string
	SetAutoMode(on bool) error
	AutoMode() bool
}

// Options configures a conversation.
type Options struct {
	Provider agent.Provider
	Tools    agent.ToolSet
	// Auto is who SetAutoApprove goes to. Nil refuses it.
	Auto AutoApprover
	// System is the system prompt, as sent.
	System string
	// MaxSteps bounds the model requests of a turn.
	MaxSteps int
	// MaxTokens is the output limit of a request.
	MaxTokens int
	// ContextBudget is the estimated tokens of the history sent.
	ContextBudget int
	// Context returns text to prepend to each user message, such as the
	// clusters and the current view. It runs on the turn goroutine.
	Context func(ctx context.Context) string
	// Info describes the conversation. Tools, Servers and AutoApproved are
	// filled in when Info is called.
	Info agent.Info
	// Servers reports the external tool servers, if any.
	Servers func() []agent.ServerInfo
	// OnClose runs once when the conversation is closed.
	OnClose func() error
}

// Defaults of a conversation.
const (
	DefaultMaxSteps      = 16
	DefaultMaxTokens     = 4096
	DefaultContextBudget = 60000
	// maxDetail caps the result text kept in the transcript.
	maxDetail = 8192
)

// Conversation is an agent.Conversation backed by a provider and a tool set.
type Conversation struct {
	o Options

	// dmu serializes delivery so subscribers see the events in order.
	dmu sync.Mutex

	mx      sync.Mutex
	entries []agent.Entry
	history []agent.Message
	nextID  int
	subs    map[int]func(agent.Event)
	nextSub int
	busy    bool
	closed  bool
	gen     int
	cancel  context.CancelFunc
	done    chan struct{}
}

// New returns an idle conversation.
func New(o *Options) *Conversation {
	opts := *o
	if opts.MaxSteps < 1 {
		opts.MaxSteps = DefaultMaxSteps
	}
	if opts.MaxTokens < 1 {
		opts.MaxTokens = DefaultMaxTokens
	}
	if opts.ContextBudget < 1 {
		opts.ContextBudget = DefaultContextBudget
	}
	if opts.System == "" {
		opts.System = SystemPrompt("")
	}

	return &Conversation{o: opts, nextID: 1, subs: make(map[int]func(agent.Event))}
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
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	c.busy = true
	gen := c.gen
	done := make(chan struct{})
	c.done = done
	c.mx.Unlock()

	c.emit(gen, &agent.Event{Kind: agent.EventTurnStarted})
	c.emit(gen, &agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryUser, Text: text, At: time.Now()}})
	go func() {
		defer close(done)
		defer cancel()
		c.run(ctx, gen, text)
	}()

	return nil
}

// Cancel implements agent.Conversation.
func (c *Conversation) Cancel() {
	c.mx.Lock()
	cancel := c.cancel
	c.mx.Unlock()

	if cancel != nil {
		cancel()
	}
}

// Reset implements agent.Conversation.
func (c *Conversation) Reset() {
	c.mx.Lock()
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
	}
	c.gen++
	c.busy = false
	c.history = nil
	c.mx.Unlock()

	if c.o.Auto != nil {
		for _, name := range c.o.Auto.AutoApproved() {
			_ = c.o.Auto.SetAutoApprove(name, false)
		}
	}
	c.emit(-1, &agent.Event{Kind: agent.EventReset})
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
		out[i] = cloneEntry(&c.entries[i])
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
	info := c.o.Info
	if c.o.Tools != nil {
		info.Tools = len(c.o.Tools.Specs())
	}
	if c.o.Servers != nil {
		info.Servers = c.o.Servers()
	}
	if c.o.Auto != nil {
		info.AutoApproved = slices.Sorted(slices.Values(c.o.Auto.AutoApproved()))
		info.AutoMode = c.o.Auto.AutoMode()
	}

	return info
}

// NotifyInfo tells the subscribers that Info changed, for instance once an
// external tool server finished starting.
func (c *Conversation) NotifyInfo() {
	c.emit(-1, &agent.Event{Kind: agent.EventInfoChanged})
}

// SetAutoApprove implements agent.Conversation.
func (c *Conversation) SetAutoApprove(contextName string, on bool) error {
	if c.o.Auto == nil {
		return errors.New("this conversation has no tools that can change a cluster")
	}
	if err := c.o.Auto.SetAutoApprove(contextName, on); err != nil {
		return err
	}
	c.NotifyInfo()

	return nil
}

// SetAutoMode implements agent.Conversation.
func (c *Conversation) SetAutoMode(on bool) error {
	if c.o.Auto == nil {
		if !on {
			return nil
		}
		return errors.New("this conversation has no tools that can change a cluster")
	}
	if err := c.o.Auto.SetAutoMode(on); err != nil {
		return err
	}
	c.NotifyInfo()

	return nil
}

// Close implements agent.Conversation. It waits for a running turn to wind down.
func (c *Conversation) Close() error {
	c.mx.Lock()
	if c.closed {
		c.mx.Unlock()
		return nil
	}
	c.closed = true
	cancel, done := c.cancel, c.done
	c.mx.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	if c.o.OnClose != nil {
		return c.o.OnClose()
	}

	return nil
}

// emit applies e to the transcript and delivers it. A negative gen always
// applies; a stale one is dropped, which is how a reset silences a canceled turn.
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
	subs := c.subscribers()
	c.mx.Unlock()

	for _, fn := range subs {
		fn(e)
	}
}

func (c *Conversation) subscribers() []func(agent.Event) {
	subs := make([]func(agent.Event), 0, len(c.subs))
	for _, id := range slices.Sorted(maps.Keys(c.subs)) {
		subs = append(subs, c.subs[id])
	}

	return subs
}

// remember appends to the history, unless a reset made the turn stale.
func (c *Conversation) remember(gen int, m agent.Message) {
	c.mx.Lock()
	defer c.mx.Unlock()

	if gen == c.gen {
		c.history = append(c.history, m)
	}
}

// mutate changes an entry and delivers it as updated.
func (c *Conversation) mutate(gen, id int, fn func(*agent.Entry)) {
	c.dmu.Lock()
	defer c.dmu.Unlock()

	c.mx.Lock()
	i := slices.IndexFunc(c.entries, func(e agent.Entry) bool { return e.ID == id })
	if gen != c.gen || i < 0 {
		c.mx.Unlock()
		return
	}
	fn(&c.entries[i])
	e := agent.Event{Kind: agent.EventEntryUpdated, Entry: cloneEntry(&c.entries[i])}
	subs := c.subscribers()
	c.mx.Unlock()

	for _, fn := range subs {
		fn(e)
	}
}

// add appends an entry and returns its ID, or 0 if the turn is stale.
func (c *Conversation) add(gen int, e *agent.Entry) int {
	c.dmu.Lock()
	defer c.dmu.Unlock()

	c.mx.Lock()
	if gen != c.gen {
		c.mx.Unlock()
		return 0
	}
	ev := agent.Event{Kind: agent.EventEntryAdded, Entry: *e}
	c.apply(&ev)
	subs := c.subscribers()
	c.mx.Unlock()

	for _, fn := range subs {
		fn(ev)
	}

	return ev.Entry.ID
}

// apply updates the state for e. The caller holds mx.
func (c *Conversation) apply(e *agent.Event) {
	switch e.Kind {
	case agent.EventTurnEnded:
		c.busy = false
		c.cancel = nil
	case agent.EventReset:
		c.entries = nil
	case agent.EventEntryAdded:
		if e.Entry.ID == 0 {
			e.Entry.ID = c.nextID
		}
		c.nextID = max(c.nextID, e.Entry.ID+1)
		c.entries = append(c.entries, cloneEntry(&e.Entry))
		e.Entry = cloneEntry(&e.Entry)
	case agent.EventTextAppended:
		if i := slices.IndexFunc(c.entries, func(x agent.Entry) bool { return x.ID == e.EntryID }); i >= 0 {
			c.entries[i].Text += e.Text
		}
	case agent.EventTurnStarted, agent.EventEntryUpdated, agent.EventInfoChanged:
	}
}

func cloneEntry(e *agent.Entry) agent.Entry {
	out := *e
	if e.Tool != nil {
		t := *e.Tool
		t.Action.Clusters = slices.Clone(t.Action.Clusters)
		out.Tool = &t
	}

	return out
}
