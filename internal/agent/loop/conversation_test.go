// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package loop_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/agent/loop"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const wait = 5 * time.Second

// rec records the events of a conversation.
type rec struct {
	mx    sync.Mutex
	evs   []agent.Event
	ended chan agent.Event
}

func record(c *loop.Conversation) *rec {
	r := &rec{ended: make(chan agent.Event, 16)}
	c.Subscribe(func(e agent.Event) {
		r.mx.Lock()
		r.evs = append(r.evs, e)
		r.mx.Unlock()
		if e.Kind == agent.EventTurnEnded {
			r.ended <- e
		}
	})

	return r
}

func (r *rec) events() []agent.Event {
	r.mx.Lock()
	defer r.mx.Unlock()

	return append([]agent.Event(nil), r.evs...)
}

func (r *rec) kinds() []agent.EventKind {
	var kk []agent.EventKind
	for i, evs := 0, r.events(); i < len(evs); i++ {
		kk = append(kk, evs[i].Kind)
	}

	return kk
}

func (r *rec) waitEnd(t *testing.T) agent.Event {
	t.Helper()

	select {
	case e := <-r.ended:
		return e
	case <-time.After(wait):
		t.Fatal("the turn did not end")
		return agent.Event{}
	}
}

// toolsOnly is a tool set whose Fn is the given function.
func toolSet(fn func(context.Context, agent.ToolCall) agent.ToolResult, names ...string) *agenttest.ToolSet {
	ts := &agenttest.ToolSet{Fn: fn}
	for _, n := range names {
		ts.Tools = append(ts.Tools, agent.ToolSpec{Name: n, Description: n, InputSchema: []byte(`{"type":"object"}`)})
	}

	return ts
}

func newConv(t *testing.T, p agent.Provider, ts agent.ToolSet, mod ...func(*loop.Options)) (*loop.Conversation, *rec) {
	t.Helper()

	o := loop.Options{Provider: p, Tools: ts, Info: agent.Info{Provider: "scripted", Model: "test-model"}}
	for _, m := range mod {
		m(&o)
	}
	c := loop.New(&o)
	t.Cleanup(func() { _ = c.Close() })

	return c, record(c)
}

func entries(c *loop.Conversation, kind agent.EntryKind) []agent.Entry {
	var out []agent.Entry
	for _, e := range c.Transcript() {
		if e.Kind == kind {
			out = append(out, e)
		}
	}

	return out
}

func TestTextOnlyTurn(t *testing.T) {
	p := agenttest.NewProvider(agenttest.TextStep("Hello there", 4, agent.StopEnd))
	c, r := newConv(t, p, toolSet(nil))

	require.NoError(t, c.Submit("hi"))
	end := r.waitEnd(t)
	assert.Equal(t, agent.StopEnd, end.Stop)
	require.NoError(t, end.Err)
	assert.Equal(t, agent.Usage{InputTokens: 10, OutputTokens: 5}, end.Usage)
	assert.False(t, c.Busy())

	tr := c.Transcript()
	require.Len(t, tr, 2)
	assert.Equal(t, agent.EntryUser, tr[0].Kind)
	assert.Equal(t, "hi", tr[0].Text)
	assert.Equal(t, agent.EntryAssistant, tr[1].Kind)
	assert.Equal(t, "Hello there", tr[1].Text)

	kk := r.kinds()
	assert.Equal(t, agent.EventTurnStarted, kk[0])
	assert.Equal(t, agent.EventEntryAdded, kk[1])
	assert.Equal(t, agent.EventEntryAdded, kk[2])
	assert.Equal(t, agent.EventTurnEnded, kk[len(kk)-1])
	for _, k := range kk[3 : len(kk)-1] {
		assert.Equal(t, agent.EventTextAppended, k)
	}

	reqs := p.Requests()
	require.Len(t, reqs, 1)
	assert.Contains(t, reqs[0].System, "Rules:")
	assert.Equal(t, loop.DefaultMaxTokens, reqs[0].MaxTokens)
}

func TestToolCallRoundTrip(t *testing.T) {
	p := agenttest.NewProvider(
		agenttest.ToolUseStep(
			agenttest.Call("c1", "list_clusters", map[string]any{}),
			agenttest.Call("c2", "list_clusters", map[string]any{"x": 1}),
		),
		agenttest.TextStep("two clusters", 0, agent.StopEnd),
	)
	ts := toolSet(func(ctx context.Context, c agent.ToolCall) agent.ToolResult {
		agent.Report(ctx, agent.ToolDone, "2 rows")
		return agent.ToolResult{Text: "result of " + c.ID}
	}, "list_clusters")
	ts.Describer = func(c agent.ToolCall) agent.Action { return agent.Action{Verb: "list", Object: c.Name} }
	c, r := newConv(t, p, ts)

	require.NoError(t, c.Submit("what clusters"))
	end := r.waitEnd(t)
	assert.Equal(t, agent.StopEnd, end.Stop)
	assert.Equal(t, agent.Usage{InputTokens: 20, OutputTokens: 10}, end.Usage, "usage adds up over the steps")

	tools := entries(c, agent.EntryTool)
	require.Len(t, tools, 2)
	for _, e := range tools {
		assert.Equal(t, agent.ToolDone, e.Tool.Status)
		assert.Equal(t, "2 rows", e.Tool.Note)
		assert.Equal(t, "list", e.Tool.Action.Verb)
		assert.Equal(t, "result of "+e.Tool.CallID, e.Tool.Detail)
	}
	assert.Equal(t, "c1", tools[0].Tool.CallID)

	reqs := p.Requests()
	require.Len(t, reqs, 2)
	msgs := reqs[1].Messages
	require.Len(t, msgs, 3)
	assert.Equal(t, agent.RoleAssistant, msgs[1].Role)
	assert.Equal(t, agent.RoleUser, msgs[2].Role)
	require.Len(t, msgs[2].Blocks, 2, "all results travel in one message")
	assert.Equal(t, "c1", msgs[2].Blocks[0].Result.CallID)
	assert.Equal(t, "result of c2", msgs[2].Blocks[1].Result.Text)
	assert.Len(t, reqs[1].Tools, 1)
}

func TestToolStatesAreReportedLive(t *testing.T) {
	p := agenttest.NewProvider(
		agenttest.ToolUseStep(agenttest.Call("c1", "scale", map[string]any{})),
		agenttest.ToolUseStep(agenttest.Call("c2", "scale", map[string]any{})),
		agenttest.ToolUseStep(agenttest.Call("c3", "scale", map[string]any{})),
		agenttest.TextStep("ok", 0, agent.StopEnd),
	)
	ts := toolSet(func(ctx context.Context, c agent.ToolCall) agent.ToolResult {
		switch c.ID {
		case "c1":
			agent.Report(ctx, agent.ToolAwaitingApproval, "")
			agent.Report(ctx, agent.ToolDenied, "denied by the user")
			return agent.ToolResult{Text: "the user denied the change", IsError: true}
		case "c2":
			agent.Report(ctx, agent.ToolRefused, "")
			return agent.ToolResult{Text: "context \"prod\" is read-only\nmore", IsError: true}
		}
		return agent.ToolResult{Text: "boom", IsError: true}
	}, "scale")
	c, r := newConv(t, p, ts)

	require.NoError(t, c.Submit("scale"))
	r.waitEnd(t)

	var sawAwaiting bool
	for _, e := range r.events() {
		if e.Kind == agent.EventEntryUpdated && e.Entry.Tool.Status == agent.ToolAwaitingApproval {
			sawAwaiting = true
		}
	}
	assert.True(t, sawAwaiting)

	tools := entries(c, agent.EntryTool)
	require.Len(t, tools, 3)
	assert.Equal(t, agent.ToolDenied, tools[0].Tool.Status)
	assert.Equal(t, "denied by the user", tools[0].Tool.Note)
	assert.Equal(t, agent.ToolRefused, tools[1].Tool.Status)
	assert.Equal(t, `context "prod" is read-only`, tools[1].Tool.Note)
	assert.Equal(t, agent.ToolFailed, tools[2].Tool.Status)
	assert.Equal(t, "boom", tools[2].Tool.Note)

	last := p.Requests()[1].Messages
	res := last[len(last)-1].Blocks[0].Result
	assert.True(t, res.IsError, "a denial is fed back to the model as an error result")
	assert.Equal(t, "the user denied the change", res.Text)
}

func TestMaxSteps(t *testing.T) {
	steps := make([]agenttest.Step, 0, 2)
	for range 2 {
		steps = append(steps, agenttest.ToolUseStep(agenttest.Call("c", "t", map[string]any{})))
	}
	p := agenttest.NewProvider(steps...)
	c, r := newConv(t, p, toolSet(nil, "t"), func(o *loop.Options) { o.MaxSteps = 2 })

	require.NoError(t, c.Submit("loop"))
	end := r.waitEnd(t)
	assert.Equal(t, agent.StopMaxSteps, end.Stop)
	assert.Len(t, p.Requests(), 2)

	notes := entries(c, agent.EntryNotice)
	require.Len(t, notes, 1)
	assert.Equal(t, agent.NoticeWarn, notes[0].Level)
	assert.Contains(t, notes[0].Text, "2 steps")

	// The history is valid for a follow up: the results of the last step are in.
	require.NoError(t, c.Submit("go on"))
	end = r.waitEnd(t)
	assert.Equal(t, agent.StopError, end.Stop, "the script ran out")
	reqs := p.Requests()
	require.Len(t, reqs, 3)
	last := reqs[2].Messages
	assert.Equal(t, agent.BlockToolResult, last[len(last)-2].Blocks[0].Kind)
}

func TestCancelDuringStreamKeepsHistoryValid(t *testing.T) {
	blocked := agenttest.TextStep("partial", 0, agent.StopEnd)
	blocked.Events = blocked.Events[:1]
	blocked.Block = true
	p := agenttest.NewProvider(blocked, agenttest.TextStep("fine", 0, agent.StopEnd))
	c, r := newConv(t, p, toolSet(nil))

	require.NoError(t, c.Submit("one"))
	require.Eventually(t, func() bool { return len(entries(c, agent.EntryAssistant)) == 1 }, wait, time.Millisecond)
	c.Cancel()
	end := r.waitEnd(t)
	assert.Equal(t, agent.StopCanceled, end.Stop)
	require.NoError(t, end.Err)
	assert.Equal(t, "partial", entries(c, agent.EntryAssistant)[0].Text, "partial text stays")
	notes := entries(c, agent.EntryNotice)
	require.Len(t, notes, 1, "a stopped turn leaves a mark")
	assert.Equal(t, "stopped", notes[0].Text)
	assert.Equal(t, agent.NoticeInfo, notes[0].Level)
	assert.False(t, c.Busy())

	require.NoError(t, c.Submit("two"))
	assert.Equal(t, agent.StopEnd, r.waitEnd(t).Stop)
	msgs := p.Requests()[1].Messages
	require.Len(t, msgs, 2, "the canceled partial answer is not in the history")
	assert.Equal(t, agent.RoleUser, msgs[0].Role)
}

func TestCancelWhileToolRuns(t *testing.T) {
	started := make(chan struct{})
	p := agenttest.NewProvider(
		agenttest.ToolUseStep(
			agenttest.Call("c1", "slow", map[string]any{}),
			agenttest.Call("c2", "slow", map[string]any{}),
		),
		agenttest.TextStep("later", 0, agent.StopEnd),
	)
	// Read-only calls run together: either of them tells the test it started.
	var once sync.Once
	ts := toolSet(func(ctx context.Context, _ agent.ToolCall) agent.ToolResult {
		once.Do(func() { close(started) })
		<-ctx.Done()
		return agent.ToolResult{Text: "interrupted", IsError: true}
	}, "slow")
	c, r := newConv(t, p, ts)

	require.NoError(t, c.Submit("go"))
	<-started
	c.Cancel()
	assert.Equal(t, agent.StopCanceled, r.waitEnd(t).Stop)

	tools := entries(c, agent.EntryTool)
	require.Len(t, tools, 2)
	assert.Equal(t, agent.ToolCanceled, tools[0].Tool.Status)
	assert.Equal(t, agent.ToolCanceled, tools[1].Tool.Status)
	// Either started before the cancel, or both: they run together.
	assert.NotEmpty(t, ts.Calls())

	require.NoError(t, c.Submit("again"))
	r.waitEnd(t)
	msgs := p.Requests()[1].Messages
	require.Len(t, msgs, 4)
	results := msgs[2].Blocks
	require.Len(t, results, 2, "every call of the canceled step has a result")
	for _, b := range results {
		assert.True(t, b.Result.IsError)
		assert.Equal(t, "canceled by the user", b.Result.Text)
	}
}

func TestBusy(t *testing.T) {
	step := agenttest.TextStep("x", 0, agent.StopEnd)
	step.Events = step.Events[:1]
	step.Block = true
	c, r := newConv(t, agenttest.NewProvider(step), toolSet(nil))

	require.NoError(t, c.Submit("one"))
	assert.True(t, c.Busy())
	require.ErrorIs(t, c.Submit("two"), agent.ErrBusy)
	c.Cancel()
	r.waitEnd(t)

	require.NoError(t, c.Close())
	require.ErrorIs(t, c.Submit("three"), agent.ErrClosed)
	require.NoError(t, c.Close(), "closing twice is harmless")
}

func TestResetDropsLateEvents(t *testing.T) {
	release := make(chan struct{})
	p := agenttest.NewProvider(agenttest.ToolUseStep(agenttest.Call("c1", "slow", map[string]any{})), agenttest.TextStep("fresh", 0, agent.StopEnd))
	ts := toolSet(func(context.Context, agent.ToolCall) agent.ToolResult {
		<-release
		return agent.ToolResult{Text: "late"}
	}, "slow")
	c, r := newConv(t, p, ts)

	require.NoError(t, c.Submit("go"))
	require.Eventually(t, func() bool { return len(ts.Calls()) == 1 }, wait, time.Millisecond)
	c.Reset()
	assert.False(t, c.Busy())
	assert.Empty(t, c.Transcript())
	nBefore := len(r.events())
	close(release)

	require.NoError(t, c.Submit("new"))
	end := r.waitEnd(t)
	assert.Equal(t, agent.StopEnd, end.Stop)
	for _, e := range r.events()[nBefore:] {
		if e.Kind == agent.EventEntryUpdated {
			assert.NotEqual(t, "c1", e.Entry.Tool.CallID, "events of the canceled turn are dropped")
		}
	}
	tr := c.Transcript()
	require.Len(t, tr, 2)
	assert.Equal(t, "new", tr[0].Text)
	assert.Len(t, p.Requests()[1].Messages, 1, "the history was forgotten")
}

func TestProviderError(t *testing.T) {
	pe := &agent.ProviderError{Status: 429, Type: "rate_limit_error", Message: "slow down"}
	c, r := newConv(t, agenttest.NewProvider(agenttest.Step{Err: pe}), toolSet(nil))

	require.NoError(t, c.Submit("hi"))
	end := r.waitEnd(t)
	assert.Equal(t, agent.StopError, end.Stop)
	var got *agent.ProviderError
	require.ErrorAs(t, end.Err, &got)
	assert.Equal(t, 429, got.Status)

	notes := entries(c, agent.EntryNotice)
	require.Len(t, notes, 1)
	assert.Equal(t, agent.NoticeError, notes[0].Level)
	assert.Contains(t, notes[0].Text, "slow down")
	assert.False(t, c.Busy())
}

func TestMidStreamErrorEndsTurnButKeepsText(t *testing.T) {
	step := agenttest.TextStep("half", 0, agent.StopEnd)
	step.Events = step.Events[:1]
	step.Err = errors.New("connection reset")
	c, r := newConv(t, agenttest.NewProvider(step), toolSet(nil))

	require.NoError(t, c.Submit("hi"))
	end := r.waitEnd(t)
	assert.Equal(t, agent.StopError, end.Stop)
	assert.Equal(t, "half", entries(c, agent.EntryAssistant)[0].Text)
}

func TestMaxTokensDropsIncompleteCalls(t *testing.T) {
	step := agenttest.ToolUseStep(agenttest.Call("c1", "t", map[string]any{}))
	step.Events[len(step.Events)-1].Stop = agent.StopMaxTokens
	p := agenttest.NewProvider(step, agenttest.TextStep("ok", 0, agent.StopEnd))
	ts := toolSet(nil, "t")
	c, r := newConv(t, p, ts)

	require.NoError(t, c.Submit("hi"))
	end := r.waitEnd(t)
	assert.Equal(t, agent.StopMaxTokens, end.Stop)
	assert.Empty(t, ts.Calls())
	tools := entries(c, agent.EntryTool)
	require.Len(t, tools, 1)
	assert.Equal(t, agent.ToolFailed, tools[0].Tool.Status)
	assert.Contains(t, entries(c, agent.EntryNotice)[0].Text, "maxTokens")

	require.NoError(t, c.Submit("again"))
	r.waitEnd(t)
	for _, m := range p.Requests()[1].Messages {
		for _, b := range m.Blocks {
			assert.NotEqual(t, agent.BlockToolUse, b.Kind, "an unanswerable tool use stays out of the history")
		}
	}
}

func TestRefusalNotice(t *testing.T) {
	c, r := newConv(t, agenttest.NewProvider(agenttest.TextStep("", 0, agent.StopRefusal)), toolSet(nil))
	require.NoError(t, c.Submit("hi"))
	assert.Equal(t, agent.StopRefusal, r.waitEnd(t).Stop)
	assert.Contains(t, entries(c, agent.EntryNotice)[0].Text, "declined")
}

func TestContextBlockInjectedInDynamicSystemPrompt(t *testing.T) {
	turnNum := 0
	p := agenttest.NewProvider(
		agenttest.TextStep("ok1", 0, agent.StopEnd),
		agenttest.TextStep("ok2", 0, agent.StopEnd),
	)
	c, r := newConv(t, p, toolSet(nil), func(o *loop.Options) {
		o.System = "base system"
		o.Context = func(context.Context) string {
			turnNum++
			return "<k9s>turn:" + string(rune('0'+turnNum)) + "</k9s>"
		}
	})
	require.NoError(t, c.Submit("hi"))
	r.waitEnd(t)
	require.NoError(t, c.Submit("next"))
	r.waitEnd(t)

	assert.Equal(t, "hi", entries(c, agent.EntryUser)[0].Text)
	reqs := p.Requests()
	require.Len(t, reqs, 2)
	assert.Contains(t, reqs[0].System, "base system")
	assert.Contains(t, reqs[0].System, "<k9s>turn:1</k9s>")
	assert.Equal(t, "hi", reqs[0].Messages[0].Blocks[0].Text)

	assert.Contains(t, reqs[1].System, "<k9s>turn:2</k9s>")
	assert.NotContains(t, reqs[1].System, "<k9s>turn:1</k9s>")
	assert.Equal(t, "hi", reqs[1].Messages[0].Blocks[0].Text)
	assert.Equal(t, "next", reqs[1].Messages[2].Blocks[0].Text)
}

func TestParallelReadCallsAndSequentialMutatingCalls(t *testing.T) {
	started := make(chan string, 4)
	release := make(chan struct{})
	var mu sync.Mutex
	var maxConcurrent, curConcurrent int
	var order []string

	ts := &agenttest.ToolSet{
		Describer: func(c agent.ToolCall) agent.Action {
			return agent.Action{Verb: c.Name, Mutating: c.Name == "write_op"}
		},
		Fn: func(_ context.Context, c agent.ToolCall) agent.ToolResult {
			if c.Name == "read_op" {
				mu.Lock()
				curConcurrent++
				if curConcurrent > maxConcurrent {
					maxConcurrent = curConcurrent
				}
				mu.Unlock()
				started <- c.ID
				<-release
				mu.Lock()
				curConcurrent--
				mu.Unlock()
				return agent.ToolResult{CallID: c.ID, Text: "read:" + c.ID}
			}
			mu.Lock()
			order = append(order, c.ID)
			mu.Unlock()
			return agent.ToolResult{CallID: c.ID, Text: "write:" + c.ID}
		},
	}

	p := agenttest.NewProvider(
		agenttest.ToolUseStep(
			agent.ToolCall{ID: "r1", Name: "read_op"},
			agent.ToolCall{ID: "r2", Name: "read_op"},
			agent.ToolCall{ID: "w1", Name: "write_op"},
			agent.ToolCall{ID: "w2", Name: "write_op"},
		),
		agenttest.TextStep("done", 0, agent.StopEnd),
	)
	c, r := newConv(t, p, ts)
	require.NoError(t, c.Submit("run"))

	// Both read_op calls should start concurrently before either finishes.
	<-started
	<-started
	close(release)

	assert.Equal(t, agent.StopEnd, r.waitEnd(t).Stop)
	assert.Equal(t, 2, maxConcurrent, "consecutive read-only calls should run concurrently")
	assert.Equal(t, []string{"w1", "w2"}, order, "mutating calls should run sequentially in order")

	// Verify result order is strictly preserved in the follow-up request.
	reqs := p.Requests()
	require.Len(t, reqs, 2)
	resBlocks := reqs[1].Messages[2].Blocks
	require.Len(t, resBlocks, 4)
	assert.Equal(t, "read:r1", resBlocks[0].Result.Text)
	assert.Equal(t, "read:r2", resBlocks[1].Result.Text)
	assert.Equal(t, "write:w1", resBlocks[2].Result.Text)
	assert.Equal(t, "write:w2", resBlocks[3].Result.Text)
}

type fakeAuto struct {
	mx   sync.Mutex
	on   map[string]bool
	mode bool
	err  error
}

func (f *fakeAuto) SetAutoApprove(name string, on bool) error {
	f.mx.Lock()
	defer f.mx.Unlock()

	if f.err != nil {
		return f.err
	}
	if f.on == nil {
		f.on = map[string]bool{}
	}
	if on {
		f.on[name] = true
	} else {
		delete(f.on, name)
	}

	return nil
}

func (f *fakeAuto) SetAutoMode(on bool) error {
	f.mx.Lock()
	defer f.mx.Unlock()
	f.mode = on

	return nil
}

func (f *fakeAuto) AutoMode() bool {
	f.mx.Lock()
	defer f.mx.Unlock()

	return f.mode
}

func (f *fakeAuto) AutoApproved() []string {
	f.mx.Lock()
	defer f.mx.Unlock()

	var out []string
	for k := range f.on {
		out = append(out, k)
	}

	return out
}

func TestAutoApproveAndInfo(t *testing.T) {
	auto := &fakeAuto{}
	c, r := newConv(t, agenttest.NewProvider(), toolSet(nil, "a", "b"), func(o *loop.Options) {
		o.Auto = auto
		o.Info.WritesEnabled = true
		o.Servers = func() []agent.ServerInfo { return []agent.ServerInfo{{Name: "x", Tools: 2}} }
	})

	require.NoError(t, c.SetAutoApprove("prod", true))
	info := c.Info()
	assert.Equal(t, []string{"prod"}, info.AutoApproved)
	assert.Equal(t, 2, info.Tools)
	assert.True(t, info.WritesEnabled)
	assert.Equal(t, []agent.ServerInfo{{Name: "x", Tools: 2}}, info.Servers)
	assert.Equal(t, []agent.EventKind{agent.EventInfoChanged}, r.kinds())

	auto.err = errors.New("read-only")
	require.Error(t, c.SetAutoApprove("ro", true))

	auto.err = nil
	c.Reset()
	assert.Empty(t, c.Info().AutoApproved, "reset forgets the auto approvals")

	none, _ := newConv(t, agenttest.NewProvider(), toolSet(nil))
	require.Error(t, none.SetAutoApprove("prod", true))
}

func TestCloseRunsHook(t *testing.T) {
	var closed int
	c := loop.New(&loop.Options{Provider: agenttest.NewProvider(), Tools: toolSet(nil), OnClose: func() error { closed++; return nil }})
	require.NoError(t, c.Close())
	require.NoError(t, c.Close())
	assert.Equal(t, 1, closed)
}

func TestSystemPrompt(t *testing.T) {
	def := loop.SystemPrompt("")
	assert.Contains(t, def, "k9s")
	assert.Contains(t, def, `"cluster" argument`)

	custom := loop.SystemPrompt("  You are a terse SRE.  ")
	assert.True(t, strings.HasPrefix(custom, "You are a terse SRE.\n\nRules:"))
	assert.NotContains(t, custom, "inside k9s")
}

func TestRepeatedTurnsRace(t *testing.T) {
	steps := make([]agenttest.Step, 0, 10)
	for range 10 {
		steps = append(steps, agenttest.TextStep("answer", 2, agent.StopEnd))
	}
	c, r := newConv(t, agenttest.NewProvider(steps...), toolSet(nil))
	for range 10 {
		require.NoError(t, c.Submit("q"))
		r.waitEnd(t)
		_ = c.Transcript()
	}
	assert.Len(t, entries(c, agent.EntryAssistant), 10)
}
