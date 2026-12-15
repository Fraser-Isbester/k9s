// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"testing"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestContextSnapshotDetailsAndFlow(t *testing.T) {
	d := &Details{
		Flex:        tview.NewFlex(),
		text:        tview.NewTextView(),
		title:       "YAML",
		subject:     "default/nginx",
		contentType: contentYAML,
	}
	d.text.SetText("apiVersion: v1\nkind: Pod\nmetadata:\n  name: nginx\n")
	snap := d.AgentContext()
	assert.Equal(t, "yaml", snap.Kind)
	assert.Equal(t, "yaml", snap.Command)
	assert.Equal(t, "default/nginx", snap.Subject)
	assert.Contains(t, snap.Excerpt, "kind: Pod")
	assert.Contains(t, snap.SeedPrompt(), "default/nginx")

	f := NewFlowOf(client.SvcGVR, flow.ServiceRef{Namespace: "prod", Name: "api"}).(*Flow)
	f.split = true
	fsnap := f.AgentContext()
	assert.Equal(t, "flow", fsnap.Kind)
	assert.Equal(t, "prod", fsnap.Namespace)
	assert.Equal(t, "prod/api", fsnap.Subject)
	assert.Contains(t, fsnap.Metadata, "mode=split")
}

func TestContextSnapshotMarkedRows(t *testing.T) {
	s := ContextSnapshot{
		Kind:    "table",
		Command: "pods",
		Marked: []agent.RowRef{
			{Namespace: "default", Name: "api-1"},
			{Namespace: "default", Name: "api-2"},
		},
	}
	seed := s.SeedPrompt()
	assert.Contains(t, seed, "2 marked pods")
	assert.Contains(t, seed, "default/api-1")
	assert.Contains(t, seed, "default/api-2")
}

func TestAgentPanelSlashIntercept(t *testing.T) {
	var got string
	host := &agentHost{
		styles: config.NewStyles(),
		flash:  func(model.FlashLevel, string) {},
		queue:  func(f func()) { f() },
		slash: func(line string) bool {
			got = line
			return true
		},
	}
	p := newAgentPanel(host, nil)
	p.submit("/perms")
	assert.Equal(t, "/perms", got)
}

func TestAgentPanelInlineApproval(t *testing.T) {
	host := &agentHost{
		styles: config.NewStyles(),
		flash:  func(model.FlashLevel, string) {},
		queue:  func(f func()) { f() },
	}
	p := newAgentPanel(host, nil)
	ap := &agent.Approval{
		Tool:     "k8s_scale",
		Action:   agent.Action{Verb: "scale", Object: "deploy/api", Cluster: "prod"},
		Summary:  "replicas 2 -> 3",
		CanTrust: true,
	}

	ans := make(chan agent.Decision, 1)
	p.setPendingApproval(ap, "prod", ans)
	require.NotNil(t, p.pendingApproval)
	p.InputHandler()(tcell.NewEventKey(tcell.KeyRune, 'y', tcell.ModNone), func(tview.Primitive) {})
	assert.Nil(t, p.pendingApproval)
	assert.Equal(t, agent.ApproveOnce, <-ans)

	ans2 := make(chan agent.Decision, 1)
	p.setPendingApproval(ap, "prod", ans2)
	p.InputHandler()(tcell.NewEventKey(tcell.KeyRune, 'a', tcell.ModNone), func(tview.Primitive) {})
	assert.Equal(t, agent.ApproveContext, <-ans2)

	ans3 := make(chan agent.Decision, 1)
	p.setPendingApproval(ap, "prod", ans3)
	p.InputHandler()(tcell.NewEventKey(tcell.KeyRune, 'n', tcell.ModNone), func(tview.Primitive) {})
	assert.Equal(t, agent.Deny, <-ans3)
}

func TestContextSnapshotScrubSecrets(t *testing.T) {
	raw := "apiVersion: v1\n" +
		"users:\n" +
		"- name: admin\n" +
		"  user:\n" +
		"    client-certificate-data: LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0t\n" +
		"    client-key-data: \"LS0tLS1CRUdJTiBSU0EgUFJJVkFURSBLRVktLS0tLQ==\"\n" +
		"    certificate-authority-data: Q0FEQVRB\n" +
		"    password: \"hunter2\"\n" +
		"-----BEGIN RSA PRIVATE KEY-----\n" +
		"MIIEowIBAAKCAQEAsupersecrettruncatedkeymaterial"

	got := scrubContextExcerpt(raw)
	assert.NotContains(t, got, "LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0t")
	assert.NotContains(t, got, "LS0tLS1CRUdJTiBSU0EgUFJJVkFURSBLRVktLS0tLQ==")
	assert.NotContains(t, got, "Q0FEQVRB")
	assert.NotContains(t, got, "hunter2")
	assert.NotContains(t, got, "MIIEowIBAAKCAQEAsupersecrettruncatedkeymaterial")
	assert.Contains(t, got, "client-certificate-data: [REDACTED]")
	assert.Contains(t, got, "client-key-data: [REDACTED]")
	assert.Contains(t, got, "certificate-authority-data: [REDACTED]")
	assert.Contains(t, got, "[REDACTED PRIVATE KEY]")
}

func TestContextSnapshotViewSnapshotIncludesExcerpt(t *testing.T) {
	s := ContextSnapshot{
		Kind:    "logs",
		Command: "logs",
		Cluster: "prod",
		Excerpt: "ERROR OOMKilled",
		Marked: []agent.RowRef{
			{Namespace: "default", Name: "api-1"},
		},
	}
	vs := s.ViewSnapshot()
	assert.Equal(t, "ERROR OOMKilled", vs.Excerpt)
	require.Len(t, vs.Marked, 1)
	assert.Equal(t, "api-1", vs.Marked[0].Name)
}

func TestAgentPanelMouseScroll(t *testing.T) {
	host := &agentHost{
		styles: config.NewStyles(),
		flash:  func(model.FlashLevel, string) {},
		queue:  func(f func()) { f() },
	}
	p := newAgentPanel(host, nil)
	p.SetRect(0, 0, 60, 20)
	for i := range 30 {
		p.addNotice(agent.NoticeInfo, "line "+string(rune('a'+i%26)))
	}
	// Scroll even when cursor is near the bottom (over the input box).
	evUp := tcell.NewEventMouse(10, 18, tcell.WheelUp, tcell.ModNone)
	consumed, _ := p.MouseHandler()(tview.MouseScrollUp, evUp, func(tview.Primitive) {})
	assert.True(t, consumed)

	evDown := tcell.NewEventMouse(10, 18, tcell.WheelDown, tcell.ModNone)
	consumed, _ = p.MouseHandler()(tview.MouseScrollDown, evDown, func(tview.Primitive) {})
	assert.True(t, consumed)
}

func TestAgentSlashWatchesAndPermsDeterministic(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)
	e.ctrlX()
	require.NotNil(t, e.app.agentPanel)

	// /watches must be 100% deterministic (0 LLM submissions).
	assert.True(t, e.app.agentSlashCmd("/watches"))
	assert.Empty(t, e.conv.Submitted(), "/watches must never submit to the LLM")
	require.NotEmpty(t, e.app.agentPanel.tr.blocks)
	assert.Contains(t, e.app.agentPanel.tr.blocks[len(e.app.agentPanel.tr.blocks)-1].e.Text, "No active watches")

	// /perms must be 100% deterministic (0 LLM submissions).
	assert.True(t, e.app.agentSlashCmd("/perms"))
	assert.Empty(t, e.conv.Submitted(), "/perms must never submit to the LLM")
	assert.Contains(t, e.app.agentPanel.tr.blocks[len(e.app.agentPanel.tr.blocks)-1].e.Text, "Permissions:")
}

func TestCtrlYDoesNotDumpIntoInput(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)

	k := tcell.NewEventKey(tcell.KeyCtrlY, 0, tcell.ModCtrl)
	assert.Nil(t, e.app.keyboard(k))
	require.NotNil(t, e.app.agentPanel)
	assert.True(t, e.app.agentFocused())
	assert.Empty(t, e.app.agentPanel.in.Text(), "Ctrl-Y must not dump text into the input box")
}

func TestAgentMultiSessions(t *testing.T) {
	e := newWireEnv(t, true)
	e.open()
	e.push("pods")
	e.size(160, 40)
	e.ctrlX()

	require.Len(t, e.app.listAgentSessions(), 1)
	firstID := e.app.listAgentSessions()[0].Session

	// /new spawns a second concurrent session without closing the first.
	assert.True(t, e.app.agentSlashCmd("/new"))
	sessions := e.app.listAgentSessions()
	require.Len(t, sessions, 2)
	secondID := sessions[1].Session
	assert.Equal(t, secondID, e.app.activeSessionID)

	// Switch back to the first session.
	require.NoError(t, e.app.focusAgentSession(firstID))
	assert.Equal(t, firstID, e.app.activeSessionID)

	// Close the second session; first remains active.
	require.NoError(t, e.app.closeAgentSession(secondID))
	require.Len(t, e.app.listAgentSessions(), 1)
	assert.Equal(t, firstID, e.app.activeSessionID)
}
