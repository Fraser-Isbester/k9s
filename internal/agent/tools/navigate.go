// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/derailed/k9s/internal/agent"
)

var _ agent.ToolSet = (*NavigateTools)(nil)

// NavigateTools exposes the navigate_view tool for driving the k9s UI.
type NavigateTools struct {
	nav   agent.Navigator
	specs []agent.ToolSpec
}

type navArgs struct {
	View      string `json:"view"`
	Cluster   string `json:"cluster"`
	Namespace string `json:"namespace"`
	Resource  string `json:"resource"`
	Filter    string `json:"filter"`
}

// NewNavigateTools returns a ToolSet that exposes navigate_view when nav is non-nil.
func NewNavigateTools(nav agent.Navigator) *NavigateTools {
	if nav == nil {
		return nil
	}
	schema := objectSchema([]string{argView}, props{
		argView:      sStr("Target k9s view or command, e.g. pods, deploy, logs, yaml, describe, events, flow, gpu, drift, watches, perms, agents."),
		argCluster:   sStr("Optional kube context name to switch to or pin."),
		argNamespace: sStr("Optional namespace to scope the view to."),
		argResource:  sStr("Optional resource name (e.g. pod-name or ns/name) for detail views like logs, yaml, or describe."),
		argFilter:    sStr("Optional filter expression to apply in the view."),
	})

	return &NavigateTools{
		nav: nav,
		specs: []agent.ToolSpec{
			{
				Name: toolNavigate,
				Description: "Navigate the k9s UI to a specific view (pods, deploy, logs, yaml, describe, events, flow, gpu, drift, watches, perms, agents), " +
					"optionally scoped by cluster, namespace, resource, or filter.",
				InputSchema: schema,
				Mutating:    false,
			},
		},
	}
}

// Specs implements agent.ToolSet.
func (n *NavigateTools) Specs() []agent.ToolSpec {
	if n == nil {
		return nil
	}

	return n.specs
}

// Describe implements agent.ToolSet.
func (*NavigateTools) Describe(c agent.ToolCall) agent.Action {
	var a navArgs
	_ = json.Unmarshal(c.Args, &a)
	obj := strings.TrimSpace(a.View)
	if a.Namespace != "" {
		obj += " " + a.Namespace
	}
	if a.Resource != "" {
		obj += "/" + a.Resource
	}
	if a.Filter != "" {
		obj += " /" + a.Filter
	}

	return agent.Action{
		Verb:    "navigate",
		Object:  strings.TrimSpace(obj),
		Cluster: strings.TrimSpace(a.Cluster),
	}
}

// Call implements agent.ToolSet.
func (n *NavigateTools) Call(ctx context.Context, c agent.ToolCall) agent.ToolResult {
	if c.Name != toolNavigate {
		return agent.ToolResult{CallID: c.ID, Text: fmt.Sprintf("unknown tool %q", c.Name), IsError: true}
	}
	if n == nil || n.nav == nil {
		return agent.ToolResult{CallID: c.ID, Text: "navigation is unavailable", IsError: true}
	}
	var a navArgs
	if len(c.Args) > 0 {
		if err := json.Unmarshal(c.Args, &a); err != nil {
			return agent.ToolResult{CallID: c.ID, Text: fmt.Sprintf("invalid arguments: %v", err), IsError: true}
		}
	}
	target := agent.NavTarget{
		View:      strings.TrimSpace(a.View),
		Cluster:   strings.TrimSpace(a.Cluster),
		Namespace: strings.TrimSpace(a.Namespace),
		Resource:  strings.TrimSpace(a.Resource),
		Filter:    strings.TrimSpace(a.Filter),
	}
	if target.View == "" {
		return agent.ToolResult{CallID: c.ID, Text: "invalid arguments: view is required", IsError: true}
	}

	nctx, cancel := context.WithTimeout(ctx, viewTimeout)
	defer cancel()
	if err := n.nav.Navigate(nctx, &target); err != nil {
		return agent.ToolResult{CallID: c.ID, Text: fmt.Sprintf("navigate_view failed: %v", err), IsError: true}
	}

	var parts []string
	parts = append(parts, "view="+target.View)
	if target.Cluster != "" {
		parts = append(parts, "cluster="+target.Cluster)
	}
	if target.Namespace != "" {
		parts = append(parts, "namespace="+target.Namespace)
	}
	if target.Resource != "" {
		parts = append(parts, "resource="+target.Resource)
	}
	if target.Filter != "" {
		parts = append(parts, "filter="+target.Filter)
	}

	return agent.ToolResult{
		CallID: c.ID,
		Text:   "navigated to " + strings.Join(parts, " "),
	}
}
