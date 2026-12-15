// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/derailed/k9s/internal/agent/watch"
)

type stubEventSource struct{}

func (stubEventSource) Subscribe(_ context.Context, _ *watch.Spec) (<-chan watch.K8sEvent, error) {
	return make(chan watch.K8sEvent), nil
}

func TestWatchTools_AddListCancel(t *testing.T) {
	mgr := watch.NewManager(&watch.Options{K8sEvents: stubEventSource{}})
	defer mgr.Close()

	ts := tools.WatchToolSpecs(mgr)
	specs := ts.Specs()
	if len(specs) != 3 {
		t.Fatalf("expected 3 watch tool specs, got %d", len(specs))
	}

	ctx := context.Background()

	// 1. watch_condition
	res := ts.Call(ctx, agent.ToolCall{
		ID:   "c1",
		Name: "watch_condition",
		Args: json.RawMessage(`{
			"label": "api OOM",
			"kind": "k8s_event",
			"cluster": "prod",
			"namespace": "payments",
			"resource": "pods",
			"reason": "OOMKilled",
			"timeout": "5m",
			"on_fire": "triage"
		}`),
	})
	if res.IsError {
		t.Fatalf("watch_condition failed: %s", res.Text)
	}
	var addOut struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		Active int    `json:"active"`
	}
	if err := json.Unmarshal([]byte(res.Text), &addOut); err != nil {
		t.Fatalf("unmarshal add output: %v", err)
	}
	if addOut.ID == "" || addOut.Status != "watching" || addOut.Active != 1 {
		t.Fatalf("unexpected add output: %+v", addOut)
	}

	// Describe check
	act := ts.Describe(agent.ToolCall{
		Name: "watch_condition",
		Args: json.RawMessage(`{"label":"api OOM","cluster":"prod"}`),
	})
	if act.Verb != "watch" || act.Object != "api OOM" || act.Cluster != "prod" {
		t.Fatalf("unexpected Describe: %+v", act)
	}

	// 2. list_watches
	listRes := ts.Call(ctx, agent.ToolCall{
		ID:   "c2",
		Name: "list_watches",
		Args: json.RawMessage(`{}`),
	})
	if listRes.IsError {
		t.Fatalf("list_watches failed: %s", listRes.Text)
	}
	var listOut struct {
		Count   int               `json:"count"`
		Watches []watch.WatchInfo `json:"watches"`
	}
	if err := json.Unmarshal([]byte(listRes.Text), &listOut); err != nil {
		t.Fatalf("unmarshal list output: %v", err)
	}
	if listOut.Count != 1 || len(listOut.Watches) != 1 || listOut.Watches[0].ID != addOut.ID {
		t.Fatalf("unexpected list output: %+v", listOut)
	}

	// 3. cancel_watch
	cancelRes := ts.Call(ctx, agent.ToolCall{
		ID:   "c3",
		Name: "cancel_watch",
		Args: json.RawMessage(`{"id":"` + addOut.ID + `"}`),
	})
	if cancelRes.IsError {
		t.Fatalf("cancel_watch failed: %s", cancelRes.Text)
	}
	var cancelOut struct {
		ID       string `json:"id"`
		Canceled bool   `json:"canceled"`
		Active   int    `json:"active"`
	}
	if err := json.Unmarshal([]byte(cancelRes.Text), &cancelOut); err != nil {
		t.Fatalf("unmarshal cancel output: %v", err)
	}
	if !cancelOut.Canceled || cancelOut.Active != 0 {
		t.Fatalf("unexpected cancel output: %+v", cancelOut)
	}
}

func TestWatchTools_Errors(t *testing.T) {
	ctx := context.Background()

	// Nil manager
	nilTS := tools.WatchToolSpecs(nil)
	if res := nilTS.Call(ctx, agent.ToolCall{ID: "e0", Name: "list_watches"}); !res.IsError {
		t.Fatal("expected error with nil manager")
	}

	mgr := watch.NewManager(&watch.Options{})
	defer mgr.Close()
	ts := tools.WatchToolSpecs(mgr)

	// Invalid duration
	res := ts.Call(ctx, agent.ToolCall{
		ID:   "e1",
		Name: "watch_condition",
		Args: json.RawMessage(`{"kind":"promql","expr":"up","op":"==","value":0,"for":"not-a-dur"}`),
	})
	if !res.IsError {
		t.Fatal("expected error for invalid for duration")
	}

	// Missing cancel ID
	res = ts.Call(ctx, agent.ToolCall{
		ID:   "e2",
		Name: "cancel_watch",
		Args: json.RawMessage(`{}`),
	})
	if !res.IsError {
		t.Fatal("expected error for missing cancel id")
	}

	// Unknown tool
	res = ts.Call(ctx, agent.ToolCall{
		ID:   "e3",
		Name: "unknown_watch_tool",
	})
	if !res.IsError {
		t.Fatal("expected error for unknown tool")
	}
}
