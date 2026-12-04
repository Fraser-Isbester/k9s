// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package agenttest_test

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recorder struct {
	mx sync.Mutex
	ee []agent.Event
	ch chan agent.Event
}

func record(c *agenttest.Conversation) *recorder {
	r := &recorder{ch: make(chan agent.Event, 256)}
	c.Subscribe(func(e agent.Event) {
		r.mx.Lock()
		r.ee = append(r.ee, e)
		r.mx.Unlock()
		r.ch <- e
	})

	return r
}

func (r *recorder) events() []agent.Event {
	r.mx.Lock()
	defer r.mx.Unlock()

	return append([]agent.Event(nil), r.ee...)
}

func (r *recorder) waitFor(t *testing.T, k agent.EventKind) agent.Event {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case e := <-r.ch:
			if e.Kind == k {
				return e
			}
		case <-timeout:
			require.FailNow(t, "timed out waiting for event", "kind %d", k)
		}
	}
}

func kinds(ee []agent.Event) []agent.EventKind {
	out := make([]agent.EventKind, len(ee))
	for i := range ee {
		out[i] = ee[i].Kind
	}

	return out
}

func TestConversationStreamsText(t *testing.T) {
	c := agenttest.NewConversation(&agent.Info{Provider: "p", Model: "test-model"})
	c.Queue(agenttest.NewScript().Say("hello world", 4, time.Millisecond).WithUsage(agent.Usage{InputTokens: 3, OutputTokens: 2}))
	r := record(c)

	require.NoError(t, c.Submit("hi"))
	require.ErrorIs(t, c.Submit("again"), agent.ErrBusy)
	end := r.waitFor(t, agent.EventTurnEnded)

	assert.Equal(t, agent.StopEnd, end.Stop)
	assert.Equal(t, agent.Usage{InputTokens: 3, OutputTokens: 2}, end.Usage)
	assert.Equal(t, []agent.EventKind{
		agent.EventTurnStarted, agent.EventEntryAdded, agent.EventEntryAdded,
		agent.EventTextAppended, agent.EventTextAppended, agent.EventTextAppended, agent.EventTurnEnded,
	}, kinds(r.events()))
	tr := c.Transcript()
	require.Len(t, tr, 2)
	assert.Equal(t, agent.EntryUser, tr[0].Kind)
	assert.Equal(t, "hi", tr[0].Text)
	assert.Equal(t, "hello world", tr[1].Text)
	assert.NotEqual(t, tr[0].ID, tr[1].ID)
	assert.False(t, c.Busy())
	assert.Equal(t, []string{"hi"}, c.Submitted())
}

func TestConversationToolApproval(t *testing.T) {
	uu := map[string]struct {
		d      agent.Decision
		status agent.ToolStatus
		auto   bool
	}{
		"once":    {d: agent.ApproveOnce, status: agent.ToolDone},
		"context": {d: agent.ApproveContext, status: agent.ToolDone, auto: true},
		"deny":    {d: agent.Deny, status: agent.ToolDenied},
	}
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			c := agenttest.NewConversation(&agent.Info{})
			c.SetApprover(agenttest.Always(u.d))
			c.Queue(agenttest.NewScript().Tool(&agenttest.ToolStep{
				Name:   "scale",
				Action: agent.Action{Verb: "scale", Object: "deploy default/api → 3", Cluster: "prod", Mutating: true},
				Ask:    &agenttest.Ask{Summary: "replicas 2 → 3", CanTrust: true},
				Run:    time.Millisecond,
				Note:   "scaled",
			}))
			r := record(c)

			require.NoError(t, c.Submit("scale it"))
			r.waitFor(t, agent.EventTurnEnded)

			var seen []agent.ToolStatus
			for _, e := range r.events() {
				if e.Entry.Tool != nil {
					seen = append(seen, e.Entry.Tool.Status)
				}
			}
			tr := c.Transcript()
			require.Len(t, tr, 2)
			assert.Equal(t, u.status, tr[1].Tool.Status)
			assert.Equal(t, u.auto, c.AutoApproved()["prod"])
			assert.Equal(t, agent.ToolPending, seen[0])
			assert.Equal(t, agent.ToolAwaitingApproval, seen[1])
		})
	}
}

func TestConversationToolWithoutApproval(t *testing.T) {
	c := agenttest.NewConversation(&agent.Info{})
	c.Queue(agenttest.NewScript().Tool(&agenttest.ToolStep{
		Name: "list", Action: agent.Action{Verb: "list"}, Outcome: agent.ToolFailed, Note: "boom", Detail: "detail",
	}))
	r := record(c)

	require.NoError(t, c.Submit("x"))
	r.waitFor(t, agent.EventTurnEnded)

	tool := c.Transcript()[1].Tool
	assert.Equal(t, agent.ToolFailed, tool.Status)
	assert.Equal(t, "boom", tool.Note)
	assert.Equal(t, "detail", tool.Detail)
}

func TestConversationError(t *testing.T) {
	boom := errors.New("boom")
	c := agenttest.NewConversation(&agent.Info{})
	c.Queue(agenttest.NewScript().Say("partial", 0, 0).Fail(boom))
	r := record(c)

	require.NoError(t, c.Submit("x"))
	end := r.waitFor(t, agent.EventTurnEnded)

	assert.Equal(t, agent.StopError, end.Stop)
	require.ErrorIs(t, end.Err, boom)
	tr := c.Transcript()
	assert.Equal(t, agent.EntryNotice, tr[len(tr)-1].Kind)
	assert.Equal(t, agent.NoticeError, tr[len(tr)-1].Level)
}

func TestConversationCancel(t *testing.T) {
	c := agenttest.NewConversation(&agent.Info{})
	gate := agenttest.NewGate(1)
	c.SetApprover(gate)
	c.Queue(agenttest.NewScript().Tool(&agenttest.ToolStep{
		Name: "delete", Action: agent.Action{Verb: "delete", Mutating: true}, Ask: &agenttest.Ask{Summary: "delete"},
	}))
	r := record(c)

	require.NoError(t, c.Submit("x"))
	<-gate.Requests()
	c.Cancel()
	end := r.waitFor(t, agent.EventTurnEnded)

	assert.Equal(t, agent.StopCanceled, end.Stop)
	assert.Equal(t, 1, c.Cancels())
	assert.Equal(t, agent.ToolCanceled, c.Transcript()[1].Tool.Status)
	assert.False(t, c.Busy())
}

func TestConversationCancelManualBusy(t *testing.T) {
	c := agenttest.NewConversation(&agent.Info{})
	r := record(c)
	c.SetBusy(true)
	assert.True(t, c.Busy())

	c.Cancel()

	assert.Equal(t, agent.StopCanceled, r.waitFor(t, agent.EventTurnEnded).Stop)
	assert.False(t, c.Busy())
}

func TestConversationHang(t *testing.T) {
	c := agenttest.NewConversation(&agent.Info{})
	c.Queue(agenttest.NewScript().Hang())
	r := record(c)

	require.NoError(t, c.Submit("x"))
	r.waitFor(t, agent.EventEntryAdded)
	assert.True(t, c.Busy())
	c.Cancel()

	assert.Equal(t, agent.StopCanceled, r.waitFor(t, agent.EventTurnEnded).Stop)
}

func TestConversationResetDropsLateEvents(t *testing.T) {
	c := agenttest.NewConversation(&agent.Info{})
	c.Queue(agenttest.NewScript().Say("slow text", 1, 20*time.Millisecond))
	r := record(c)

	require.NoError(t, c.Submit("x"))
	r.waitFor(t, agent.EventEntryAdded)
	require.NoError(t, c.SetAutoApprove("prod", true))
	c.Reset()
	r.waitFor(t, agent.EventReset)
	n := len(r.events())
	time.Sleep(80 * time.Millisecond)

	assert.Len(t, r.events(), n)
	assert.Empty(t, c.Transcript())
	assert.Empty(t, c.AutoApproved())
	assert.Equal(t, 1, c.Resets())
	assert.False(t, c.Busy())
	require.NoError(t, c.Submit("again"))
}

func TestConversationEmit(t *testing.T) {
	c := agenttest.NewConversation(&agent.Info{Model: "test-model"})
	r := record(c)

	c.Emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryAssistant, Text: "a"}})
	c.Emit(&agent.Event{Kind: agent.EventTextAppended, EntryID: 1, Text: "b"})
	c.Emit(&agent.Event{Kind: agent.EventEntryAdded, Entry: agent.Entry{Kind: agent.EntryTool, Tool: &agent.ToolActivity{Tool: "t"}}})
	c.Emit(&agent.Event{Kind: agent.EventEntryUpdated, Entry: agent.Entry{ID: 2, Kind: agent.EntryTool, Tool: &agent.ToolActivity{Tool: "t", Status: agent.ToolDone}}})

	tr := c.Transcript()
	require.Len(t, tr, 2)
	assert.Equal(t, "ab", tr[0].Text)
	assert.Equal(t, agent.ToolDone, tr[1].Tool.Status)
	assert.Equal(t, 1, r.events()[0].Entry.ID)

	tr[1].Tool.Status = agent.ToolFailed
	assert.Equal(t, agent.ToolDone, c.Transcript()[1].Tool.Status)
}

func TestConversationSubscribeInfoClose(t *testing.T) {
	c := agenttest.NewConversation(&agent.Info{Model: "test-model"})
	var n int
	un := c.Subscribe(func(agent.Event) { n++ })

	c.SetInfo(&agent.Info{Model: "other-model"})
	assert.Equal(t, "other-model", c.Info().Model)
	un()
	c.SetInfo(&agent.Info{})
	assert.Equal(t, 1, n)

	c.AutoApproveErr = func(name string) error { return errors.New("read-only " + name) }
	require.Error(t, c.SetAutoApprove("prod", true))
	assert.Empty(t, c.AutoApproved())
	c.AutoApproveErr = nil
	require.NoError(t, c.SetAutoApprove("prod", true))
	assert.Equal(t, []string{"prod"}, c.Info().AutoApproved)

	require.NoError(t, c.Close())
	assert.True(t, c.Closed())
	require.ErrorIs(t, c.Submit("x"), agent.ErrClosed)
}

func TestOpener(t *testing.T) {
	c := agenttest.NewConversation(&agent.Info{})
	got, err := agenttest.Opener(c, nil)(t.Context(), agent.Deps{})
	require.NoError(t, err)
	assert.Same(t, c, got)

	boom := errors.New("boom")
	_, err = agenttest.Opener(nil, boom)(t.Context(), agent.Deps{})
	require.ErrorIs(t, err, boom)
}

func TestProviderSteps(t *testing.T) {
	boom := errors.New("boom")
	p := agenttest.NewProvider(
		agenttest.TextStep("hello", 2, agent.StopEnd),
		agenttest.ToolUseStep(agenttest.Call("c1", "scale", map[string]int{"replicas": 3})),
		agenttest.Step{Events: []agent.StreamEvent{{Kind: agent.StreamText, Text: "x"}}, Err: boom},
		agenttest.Step{Err: boom},
		agenttest.Step{Block: true},
	)
	ctx := t.Context()

	s, err := p.Stream(ctx, agent.Request{System: "sys"})
	require.NoError(t, err)
	var text string
	for {
		e, rerr := s.Recv()
		if errors.Is(rerr, io.EOF) {
			break
		}
		require.NoError(t, rerr)
		if e.Kind == agent.StreamText {
			text += e.Text
		}
		if e.Kind == agent.StreamDone {
			assert.Equal(t, agent.StopEnd, e.Stop)
			assert.Equal(t, "hello", e.Message.Blocks[0].Text)
		}
	}
	assert.Equal(t, "hello", text)

	s, err = p.Stream(ctx, agent.Request{})
	require.NoError(t, err)
	e, err := s.Recv()
	require.NoError(t, err)
	assert.Equal(t, agent.StreamToolStart, e.Kind)
	assert.Equal(t, "scale", e.Call.Name)
	e, err = s.Recv()
	require.NoError(t, err)
	assert.Equal(t, agent.StopToolUse, e.Stop)
	assert.JSONEq(t, `{"replicas":3}`, string(e.Message.Blocks[0].Call.Args))

	s, err = p.Stream(ctx, agent.Request{})
	require.NoError(t, err)
	_, err = s.Recv()
	require.NoError(t, err)
	_, err = s.Recv()
	require.ErrorIs(t, err, boom)

	_, err = p.Stream(ctx, agent.Request{})
	require.ErrorIs(t, err, boom)

	bctx, cancel := context.WithCancel(ctx)
	s, err = p.Stream(bctx, agent.Request{})
	require.NoError(t, err)
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()
	_, err = s.Recv()
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, s.Close())

	_, err = p.Stream(ctx, agent.Request{})
	require.Error(t, err)
	assert.Len(t, p.Requests(), 6)
	assert.Equal(t, "sys", p.Requests()[0].System)
	assert.Equal(t, "scripted", p.Name())
	assert.Equal(t, "test-model", p.Model())
}

func TestProviderBlockClose(t *testing.T) {
	p := agenttest.NewProvider(agenttest.Step{Block: true})
	s, err := p.Stream(t.Context(), agent.Request{})
	require.NoError(t, err)

	go func() {
		time.Sleep(10 * time.Millisecond)
		_ = s.Close()
	}()
	_, err = s.Recv()
	require.ErrorIs(t, err, context.Canceled)
}

func TestToolSetAndApprovers(t *testing.T) {
	ts := &agenttest.ToolSet{Tools: []agent.ToolSpec{{Name: "list"}}}
	assert.Len(t, ts.Specs(), 1)
	assert.Equal(t, "list", ts.Describe(agent.ToolCall{Name: "list"}).Verb)
	r := ts.Call(t.Context(), agent.ToolCall{ID: "1", Name: "list"})
	assert.Equal(t, agent.ToolResult{CallID: "1", Text: "ok"}, r)

	ts.Fn = func(context.Context, agent.ToolCall) agent.ToolResult {
		return agent.ToolResult{Text: "no", IsError: true}
	}
	r = ts.Call(t.Context(), agent.ToolCall{ID: "2"})
	assert.True(t, r.IsError)
	assert.Equal(t, "2", r.CallID)
	assert.Len(t, ts.Calls(), 2)

	d, err := agenttest.Always(agent.ApproveOnce).Approve(t.Context(), &agent.Approval{})
	require.NoError(t, err)
	assert.Equal(t, agent.ApproveOnce, d)

	v := agenttest.ViewFunc(func(context.Context) (agent.ViewSnapshot, error) {
		return agent.ViewSnapshot{Command: "pods"}, nil
	})
	s, err := v.Snapshot(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "pods", s.Command)
}

func TestGateCanceled(t *testing.T) {
	g := agenttest.NewGate(1)
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-g.Requests()
		cancel()
	}()

	_, err := g.Approve(ctx, &agent.Approval{})
	require.ErrorIs(t, err, context.Canceled)
}

func TestFleet(t *testing.T) {
	f := agenttest.NewFleetWith([]string{"a", "b", "c"}, agenttest.Unreachable("c"))
	defer f.Close()

	assert.Len(t, f.Sessions(), 3)
	assert.Equal(t, "a", f.Primary().Context())
	s, ok := f.Get("c")
	require.True(t, ok)
	assert.Equal(t, fleet.Failed, s.Health())
	s, ok = f.Get("b")
	require.True(t, ok)
	assert.Equal(t, fleet.Ready, s.Health())
	_, ok = f.Get("x")
	assert.False(t, ok)
	assert.Empty(t, agenttest.NewFleet().Sessions())
}
