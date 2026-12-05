// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"testing"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/agent/discover"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// zeroEnv is an app with an opener and no k9s.agent, as k9s starts.
type zeroEnv struct {
	*wireEnv
	found    []discover.Candidate
	finds    int
	resolved string // the model Resolve picks, when the candidate has none
	resolveE error
	got      []*config.Agent
}

func newZeroEnv(t *testing.T, found ...discover.Candidate) *zeroEnv {
	t.Helper()
	cfg := mock.NewMockConfig(t)
	z := &zeroEnv{wireEnv: &wireEnv{t: t, conv: agenttest.NewConversation(testInfo()), pump: newPump()}, found: found, resolved: "picked"}
	a := NewApp(cfg)
	a.flashFn = func(_ model.FlashLevel, m string) {
		z.mx.Lock()
		z.msgs = append(z.msgs, m)
		z.mx.Unlock()
	}
	a.agentQueue = func(func()) {}
	a.agentUI = z.pump.post
	a.agentFind = func(context.Context) []discover.Candidate {
		z.finds++
		return z.found
	}
	a.agentResolve = func(_ context.Context, c *discover.Candidate) error {
		if z.resolveE != nil {
			return z.resolveE
		}
		if c.Config.Model == "" {
			c.Config.Model = z.resolved
		}
		return nil
	}
	a.SetAgentOpener(func(_ context.Context, d agent.Deps) (agent.Conversation, error) {
		z.opens++
		z.got = append(z.got, d.Config)
		return z.conv, nil
	})
	require.NoError(t, a.Init("v0.0.0", 10))
	z.app = a
	t.Cleanup(a.closeAgent)
	z.size(160, 40)

	return z
}

func cand(id string, c *config.Agent) discover.Candidate {
	return discover.Candidate{ID: id, Label: id, Via: "test", Config: *c}
}

var (
	claude = cand(discover.Anthropic, &config.Agent{Provider: config.AgentProviderAnthropic, Model: "claude-opus-5-5", APIKeyEnv: "ANTHROPIC_API_KEY"})       //nolint:gosec // G101: names a variable or a command, holds no credential
	gpt    = cand(discover.OpenAI, &config.Agent{Provider: config.AgentProviderOpenAI, APIKeyEnv: "OPENAI_API_KEY", MaxTokensParam: "max_completion_tokens"}) //nolint:gosec // G101: names a variable or a command, holds no credential
)

func TestZeroConfigBindsCtrlX(t *testing.T) {
	z := newZeroEnv(t, claude)
	_, ok := z.app.GetActions().Get(tcell.KeyCtrlX)
	require.True(t, ok)
	require.NotNil(t, z.app.agentBody)
	assert.Zero(t, z.finds, "nothing is looked for before the panel is asked for")
}

func TestZeroConfigOneCandidateOpens(t *testing.T) {
	z := newZeroEnv(t, claude)
	z.ctrlX()
	require.NotNil(t, z.app.agentPanel)
	assert.Nil(t, z.app.agentPanel.Conversation())
	assert.Contains(t, z.app.agentPanel.host.status, "Looking")

	z.pump.run(t) // found
	z.pump.run(t) // resolved
	require.Len(t, z.got, 1)
	assert.Equal(t, "claude-opus-5-5", z.got[0].Model)
	assert.NotEmpty(t, z.got[0].AuditLog, "validated: the audit log has its default")
	assert.Equal(t, config.DefaultAgentMaxTokens, z.got[0].MaxTokens)
	assert.Same(t, z.conv, z.app.agentPanel.Conversation())
	assert.True(t, z.app.agentBody.shown)

	z.ctrlX() // hide
	z.ctrlX() // show
	assert.Equal(t, 1, z.finds, "found once a session")
	assert.Equal(t, 1, z.opens)
}

func TestZeroConfigNothingFound(t *testing.T) {
	z := newZeroEnv(t)
	z.ctrlX()
	z.pump.run(t)
	h := z.app.agentPanel.host
	assert.Equal(t, agentNoCredentials, h.problem)
	assert.Contains(t, h.fix, "ANTHROPIC_API_KEY")
	assert.Empty(t, h.status)
	assert.Zero(t, z.opens)

	// Credentials set later: :agent use looks again.
	z.found = []discover.Candidate{claude}
	z.app.agentCmd(cmd.NewInterpreter("agent use"))
	z.pump.run(t)
	assert.True(t, dialogShown(z.app), ":agent use always asks")
}

func dialogShown(a *App) bool {
	return a.Main.HasPage("dialog")
}

func TestZeroConfigPickerOnSeveral(t *testing.T) {
	z := newZeroEnv(t, claude, gpt)
	z.ctrlX()
	z.pump.run(t)
	require.True(t, dialogShown(z.app))
	assert.Zero(t, z.opens)
	assert.Contains(t, z.app.agentPanel.host.status, "Pick")

	f := z.app.GetFocus()
	require.NotNil(t, f)
	assert.NotSame(t, z.app.agentPanel, f, "the picker has the keyboard")
	press := func(k tcell.Key) {
		z.app.GetFocus().InputHandler()(tcell.NewEventKey(k, 0, tcell.ModNone), func(p tview.Primitive) { z.app.SetFocus(p) })
	}
	press(tcell.KeyDown)
	press(tcell.KeyEnter)
	assert.False(t, dialogShown(z.app))
	z.pump.run(t) // resolved
	require.Len(t, z.got, 1)
	assert.Equal(t, config.AgentProviderOpenAI, z.got[0].Provider, "the second entry")
	assert.Equal(t, "max_completion_tokens", z.got[0].MaxTokensParam)
}

func TestZeroConfigPickerEsc(t *testing.T) {
	z := newZeroEnv(t, claude, gpt)
	z.ctrlX()
	z.pump.run(t)
	z.app.GetFocus().InputHandler()(tcell.NewEventKey(tcell.KeyEscape, 0, tcell.ModNone), func(p tview.Primitive) { z.app.SetFocus(p) })
	assert.False(t, dialogShown(z.app))
	assert.Equal(t, "No model picked.", z.app.agentPanel.host.problem)
	assert.Zero(t, z.opens)
}

func TestZeroConfigUseByName(t *testing.T) {
	z := newZeroEnv(t, claude, gpt)
	z.app.agentCmd(cmd.NewInterpreter("agent use openai"))
	z.pump.run(t) // found: no picker
	z.pump.run(t) // resolved
	require.Len(t, z.got, 1)
	assert.Equal(t, "picked", z.got[0].Model, "the model is resolved")
	assert.Equal(t, config.AgentProviderOpenAI, z.got[0].Provider)

	z.app.agentCmd(cmd.NewInterpreter("agent use mars"))
	z.pump.run(t)
	assert.Contains(t, z.flashed()[len(z.flashed())-1], "No credentials for mars")
	assert.Len(t, z.got, 1, "the conversation goes on")
}

func TestZeroConfigResolveFailsThenModel(t *testing.T) {
	z := newZeroEnv(t, gpt)
	z.resolveE = errors.New("listing the models of openai: the endpoint answered 401")
	z.ctrlX()
	z.pump.run(t)
	z.pump.run(t)
	assert.Contains(t, z.app.agentPanel.host.problem, "401")
	assert.Contains(t, z.app.agentPanel.host.fix, ":agent model")
	assert.Zero(t, z.opens)

	z.app.agentCmd(cmd.NewInterpreter("agent model gpt-6"))
	require.Len(t, z.got, 1)
	assert.Equal(t, "gpt-6", z.got[0].Model)
	assert.Equal(t, "OPENAI_API_KEY", z.got[0].APIKeyEnv)
}

func TestAgentModelSwitchesTheModel(t *testing.T) {
	e := newWireEnv(t, true)
	var got []*config.Agent
	e.app.SetAgentOpener(func(_ context.Context, d agent.Deps) (agent.Conversation, error) {
		got = append(got, d.Config)
		return agenttest.NewConversation(testInfo()), nil
	})
	e.size(160, 40)
	e.app.agentCmd(cmd.NewInterpreter("agent"))
	e.app.agentCmd(cmd.NewInterpreter("agent model other"))
	require.Len(t, got, 2)
	assert.Equal(t, "m", got[0].Model)
	assert.Equal(t, "other", got[1].Model)
	assert.Equal(t, config.AgentProviderAnthropic, got[1].Provider)

	z := newZeroEnv(t)
	z.app.agentCmd(cmd.NewInterpreter("agent model x"))
	assert.Contains(t, z.flashed()[len(z.flashed())-1], "no provider yet")
}

func TestAutoMode(t *testing.T) {
	z := newZeroEnv(t, claude)
	z.ctrlX()
	z.pump.run(t)
	z.pump.run(t)
	require.NotNil(t, z.app.agentPanel.Conversation())

	z.app.agentCmd(cmd.NewInterpreter("agent auto on"))
	assert.True(t, z.conv.Info().AutoMode)
	z.app.agentPanel.info = z.conv.Info()
	assert.Contains(t, z.app.agentPanel.title(), "auto mode")

	// Shift-Tab in the panel turns it off.
	z.app.agentPanel.InputHandler()(tcell.NewEventKey(tcell.KeyBacktab, 0, tcell.ModNone), nil)
	assert.False(t, z.conv.Info().AutoMode)

	// It is kept for the next conversation.
	z.app.agentCmd(cmd.NewInterpreter("agent auto"))
	next := agenttest.NewConversation(testInfo())
	z.conv = next
	z.app.agentCmd(cmd.NewInterpreter("agent new"))
	assert.True(t, next.Info().AutoMode)

	next.AutoModeErr = errors.New("writes are disabled")
	_ = next.SetAutoMode(false)
	z.app.agentCmd(cmd.NewInterpreter("agent auto on"))
	assert.Contains(t, z.flashed()[len(z.flashed())-1], "writes are disabled")
	assert.False(t, z.app.agentAuto)
}
