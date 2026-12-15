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
