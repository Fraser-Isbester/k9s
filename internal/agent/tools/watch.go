// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/watch"
)

const (
	toolWatchCondition = "watch_condition"
	toolListWatches    = "list_watches"
	toolCancelWatch    = "cancel_watch"
	verbList           = "list"
)

// WatchTools exposes background watcher management as an agent.ToolSet.
type WatchTools struct {
	mgr   *watch.Manager
	specs []agent.ToolSpec
}

var _ agent.ToolSet = (*WatchTools)(nil)

// WatchToolSpecs returns an agent.ToolSet backed by mgr exposing
// watch_condition, list_watches, and cancel_watch.
func WatchToolSpecs(mgr *watch.Manager) agent.ToolSet {
	return &WatchTools{
		mgr:   mgr,
		specs: buildWatchToolSpecs(),
	}
}

// Specs implements agent.ToolSet.
func (w *WatchTools) Specs() []agent.ToolSpec {
	out := make([]agent.ToolSpec, len(w.specs))
	copy(out, w.specs)
	return out
}

// Describe implements agent.ToolSet.
func (*WatchTools) Describe(c agent.ToolCall) agent.Action {
	switch c.Name {
	case toolWatchCondition:
		var a watchConditionArgs
		_ = json.Unmarshal(c.Args, &a)
		obj := a.Label
		if obj == "" {
			obj = a.Kind
			if a.Reason != "" {
				obj += " " + a.Reason
			} else if a.Condition != "" {
				obj += " " + a.Condition
			} else if a.Expr != "" {
				obj += " " + a.Expr
			}
		}
		return agent.Action{Verb: "watch", Object: strings.TrimSpace(obj), Cluster: a.Cluster}
	case toolListWatches:
		return agent.Action{Verb: verbList, Object: "watches"}
	case toolCancelWatch:
		var a cancelWatchArgs
		_ = json.Unmarshal(c.Args, &a)
		return agent.Action{Verb: "cancel", Object: a.ID}
	default:
		return agent.Action{Verb: c.Name}
	}
}

// Call implements agent.ToolSet.
func (w *WatchTools) Call(_ context.Context, c agent.ToolCall) agent.ToolResult {
	if w.mgr == nil {
		return agent.ToolResult{CallID: c.ID, Text: "watch manager is not configured", IsError: true}
	}

	switch c.Name {
	case toolWatchCondition:
		return w.callWatchCondition(c)
	case toolListWatches:
		return w.callListWatches(c)
	case toolCancelWatch:
		return w.callCancelWatch(c)
	default:
		return agent.ToolResult{CallID: c.ID, Text: fmt.Sprintf("unknown watch tool %q", c.Name), IsError: true}
	}
}

type watchConditionArgs struct {
	Label     string  `json:"label"`
	Kind      string  `json:"kind"`
	Cluster   string  `json:"cluster"`
	Namespace string  `json:"namespace"`
	Resource  string  `json:"resource"`
	Name      string  `json:"name"`
	Reason    string  `json:"reason"`
	Condition string  `json:"condition"`
	Restarts  *int    `json:"restarts"`
	Expr      string  `json:"expr"`
	Op        string  `json:"op"`
	Value     float64 `json:"value"`
	For       string  `json:"for"`
	Interval  string  `json:"interval"`
	Timeout   string  `json:"timeout"`
	OnFire    string  `json:"on_fire"`
}

type cancelWatchArgs struct {
	ID string `json:"id"`
}

func (w *WatchTools) callWatchCondition(c agent.ToolCall) agent.ToolResult {
	var a watchConditionArgs
	if err := json.Unmarshal(c.Args, &a); err != nil {
		return agent.ToolResult{CallID: c.ID, Text: "invalid arguments: " + err.Error(), IsError: true}
	}

	var forDur, intervalDur, timeoutDur time.Duration
	var err error
	if a.For != "" {
		if forDur, err = time.ParseDuration(a.For); err != nil {
			return agent.ToolResult{CallID: c.ID, Text: "invalid for duration: " + err.Error(), IsError: true}
		}
	}
	if a.Interval != "" {
		if intervalDur, err = time.ParseDuration(a.Interval); err != nil {
			return agent.ToolResult{CallID: c.ID, Text: "invalid interval duration: " + err.Error(), IsError: true}
		}
	}
	if a.Timeout != "" {
		if timeoutDur, err = time.ParseDuration(a.Timeout); err != nil {
			return agent.ToolResult{CallID: c.ID, Text: "invalid timeout duration: " + err.Error(), IsError: true}
		}
	}

	spec := watch.Spec{
		Label:     a.Label,
		Kind:      watch.Kind(a.Kind),
		Cluster:   a.Cluster,
		Namespace: a.Namespace,
		Resource:  a.Resource,
		Name:      a.Name,
		Reason:    a.Reason,
		Condition: a.Condition,
		Restarts:  a.Restarts,
		Expr:      a.Expr,
		Op:        watch.Op(a.Op),
		Value:     a.Value,
		For:       forDur,
		Interval:  intervalDur,
		Timeout:   timeoutDur,
		OnFire:    watch.Action(a.OnFire),
	}

	id, err := w.mgr.Add(&spec)
	if err != nil {
		return agent.ToolResult{CallID: c.ID, Text: err.Error(), IsError: true}
	}

	out, _ := json.Marshal(map[string]any{
		"id":      id,
		"status":  "watching",
		"active":  w.mgr.Count(),
		"on_fire": spec.OnFire,
	})
	return agent.ToolResult{CallID: c.ID, Text: string(out)}
}

func (w *WatchTools) callListWatches(c agent.ToolCall) agent.ToolResult {
	list := w.mgr.List()
	out, _ := json.Marshal(map[string]any{
		"count":   len(list),
		"watches": list,
	})
	return agent.ToolResult{CallID: c.ID, Text: string(out)}
}

func (w *WatchTools) callCancelWatch(c agent.ToolCall) agent.ToolResult {
	var a cancelWatchArgs
	if err := json.Unmarshal(c.Args, &a); err != nil {
		return agent.ToolResult{CallID: c.ID, Text: "invalid arguments: " + err.Error(), IsError: true}
	}
	if strings.TrimSpace(a.ID) == "" {
		return agent.ToolResult{CallID: c.ID, Text: "id is required", IsError: true}
	}
	canceled := w.mgr.Cancel(a.ID)
	out, _ := json.Marshal(map[string]any{
		"id":       a.ID,
		"canceled": canceled,
		"active":   w.mgr.Count(),
	})
	return agent.ToolResult{CallID: c.ID, Text: string(out)}
}

func buildWatchToolSpecs() []agent.ToolSpec {
	return []agent.ToolSpec{
		{
			Name: toolWatchCondition,
			Description: "Register a zero-token background watcher for a Kubernetes event, " +
				"resource condition/restarts, or PromQL threshold. " +
				"Fires a notification or 1-turn triage when matched or timed out.",
			InputSchema: json.RawMessage(`{
				"type": "object",
				"required": ["kind"],
				"properties": {
					"label": {"type": "string", "description": "Short human-readable label for the watch"},
					"kind": {"type": "string", "enum": ["k8s_event", "k8s_condition", "promql"]},
					"cluster": {"type": "string", "description": "Target cluster context name"},
					"namespace": {"type": "string"},
					"resource": {"type": "string", "description": "Kubernetes resource kind/plural (e.g. pods, deployments)"},
					"name": {"type": "string", "description": "Optional resource name"},
					"reason": {"type": "string", "description": "For k8s_event: event reason to match (e.g. OOMKilled, BackOff)"},
					"condition": {"type": "string", "description": "For k8s_condition: condition type to match (e.g. Ready, Available)"},
					"restarts": {"type": "integer", "description": "For k8s_condition: fire when pod restart count >= restarts"},
					"expr": {"type": "string", "description": "For promql: PromQL instant query expression"},
					"op": {"type": "string", "enum": [">", "<", ">=", "<=", "=="], "description": "For promql: comparison operator"},
					"value": {"type": "number", "description": "For promql: threshold value"},
					"for": {"type": "string", "description": "For promql: duration condition must hold before firing (e.g. 2m)"},
					"interval": {"type": "string", "description": "Check interval duration (e.g. 5s)"},
					"timeout": {"type": "string", "description": "Auto-fire with timeout reason after this duration (e.g. 10m)"},
					"on_fire": {"type": "string", "enum": ["notify", "triage"], "description": "Action when fired: notify (default) or triage"}
				}
			}`),
		},
		{
			Name:        toolListWatches,
			Description: "List all active background watches.",
			InputSchema: json.RawMessage(`{"type": "object", "properties": {}}`),
		},
		{
			Name:        toolCancelWatch,
			Description: "Cancel an active background watch by ID.",
			InputSchema: json.RawMessage(`{
				"type": "object",
				"required": ["id"],
				"properties": {
					"id": {"type": "string", "description": "Watch ID returned by watch_condition"}
				}
			}`),
		},
	}
}
