// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func names(specs []agent.ToolSpec) []string {
	out := make([]string, len(specs))
	for i, s := range specs {
		out[i] = s.Name
	}

	return out
}

func TestSpecs(t *testing.T) {
	reads := []string{
		"list_clusters", "list_api_resources", "list_resources", "get_resource", "describe_resource",
		"get_logs", "list_events", "fleet_drift", "drift_diff", "mesh_identity", "prom_query", "fleet_metrics", "check_permissions", "gpu_summary", "inference_metrics",
	}
	writes := []string{"apply_manifest", "delete_resource", "scale", "restart", "patch_resource", "label_resource", "annotate_resource"}

	e := setup(t, nil, []string{"east"})
	assert.Equal(t, reads, names(e.reg.Specs()), "no writes, no exec and no view by default")

	e = setup(t, func(o *tools.Options) {
		o.Writes = true
		o.View = agenttest.ViewFunc(func(context.Context) (agent.ViewSnapshot, error) { return agent.ViewSnapshot{}, nil })
	}, []string{"east"})
	assert.Equal(t, append(append(append([]string{}, reads...), "current_view"), writes...), names(e.reg.Specs()))

	e = setup(t, func(o *tools.Options) { o.Writes, o.AllowExec = true, true }, []string{"east"})
	assert.Contains(t, names(e.reg.Specs()), "exec")

	for _, s := range e.reg.Specs() {
		assert.True(t, json.Valid(s.InputSchema), s.Name)
		assert.NotEmpty(t, s.Description, s.Name)
		assert.Equal(t, !strings.HasPrefix(s.Name, "list_") && !strings.HasPrefix(s.Name, "get_") && !strings.HasPrefix(s.Name, "describe_") &&
			s.Name != "fleet_drift" && s.Name != "drift_diff" && s.Name != "mesh_identity" && s.Name != "prom_query" && s.Name != "fleet_metrics" && s.Name != "check_permissions" && s.Name != "gpu_summary" && s.Name != "inference_metrics" && s.Name != "current_view", s.Mutating, s.Name)
	}
}

func TestListClusters(t *testing.T) {
	e := setup(t, nil, []string{"east", "west", "dead"}, "dead")
	res := e.call("list_clusters", nil)
	require.False(t, res.IsError, res.Text)

	var got []map[string]any
	require.NoError(t, json.Unmarshal([]byte(res.Text), &got))
	require.Len(t, got, 3)
	byName := map[string]map[string]any{}
	for _, c := range got {
		byName[c["cluster"].(string)] = c
	}
	assert.Equal(t, "live", byName["east"]["health"])
	assert.Equal(t, "prod-e", byName["east"]["alias"])
	assert.Equal(t, true, byName["east"]["current"])
	assert.Equal(t, "v1.30.0", byName["east"]["serverVersion"])
	assert.Equal(t, false, byName["east"]["writable"], "writes are off")
	assert.Equal(t, "offline", byName["dead"]["health"])
	assert.NotEmpty(t, byName["dead"]["error"])
}

func TestStrictClusterResolution(t *testing.T) {
	e := setup(t, nil, []string{"east", "west", "dead"}, "dead")
	before := e.requests("east")

	for _, tc := range []struct {
		name    string
		cluster any
		want    []string
	}{
		{"blank", "", []string{"cluster is required", "east", "west"}},
		{"missing", nil, []string{"cluster is required"}},
		{"unknown", "mars", []string{`"mars"`, "not in this session", "east"}},
		{"alias", "prod-e", []string{`"prod-e"`, "alias of", `"east"`}},
		{"unhealthy", "dead", []string{`"dead"`, "unhealthy"}},
	} {
		args := map[string]any{"resource": "pods", "namespace": "default"}
		if tc.cluster != nil {
			args["cluster"] = tc.cluster
		}
		res := e.call("list_resources", args)
		assert.True(t, res.IsError, tc.name)
		for _, w := range tc.want {
			assert.Contains(t, res.Text, w, tc.name)
		}
		last := e.audit.last()
		assert.Equal(t, tools.DecisionRefused, last.Decision, tc.name)
		assert.Equal(t, tools.OutcomeRefused, last.Outcome, tc.name)
	}
	assert.Equal(t, before, e.requests("east"), "the current context was never asked: no fall back")
}

func TestInvalidArguments(t *testing.T) {
	e := setup(t, nil, []string{"east"})
	res := e.call("list_resources", map[string]any{"cluster": "east"})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "invalid arguments")
	assert.Contains(t, res.Text, "resource")

	res = e.call("list_resources", map[string]any{"cluster": "east", "resource": "pods", "bogus": 1})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "bogus")

	res = e.call("nope", nil)
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "unknown tool")
}

func TestReadsHitOnlyTheNamedCluster(t *testing.T) {
	e := setup(t, nil, []string{"east", "west"})
	e.requests("east")
	before := e.requests("east")

	res := e.call("list_resources", map[string]any{"cluster": "west", "resource": "pods", "namespace": "default"})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "web-west")
	assert.NotContains(t, res.Text, "web-east")
	assert.Equal(t, before, e.requests("east"))
}

func TestListResources(t *testing.T) {
	e := setup(t, nil, []string{"east"})
	for i := range 5 {
		e.cl["east"].Add(fakecluster.Pod("default", "extra-"+string(rune('a'+i))))
	}
	e.cl["east"].Add(fakecluster.Pod("other", "elsewhere"))

	res := e.call("list_resources", map[string]any{"cluster": "east", "resource": "po", "namespace": "other"})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "NAME")
	assert.Contains(t, res.Text, "elsewhere")
	assert.NotContains(t, res.Text, "extra-a")

	res = e.call("list_resources", map[string]any{"cluster": "east", "resource": "pods"})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "NAMESPACE", "all namespaces adds the column")
	assert.Contains(t, res.Text, "elsewhere")

	res = e.call("list_resources", map[string]any{"cluster": "east", "resource": "pods", "limit": 2})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "showing 2 of")

	res = e.call("list_resources", map[string]any{"cluster": "east", "resource": "widgets"})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "not served")
	assert.Contains(t, res.Text, `"east"`)

	res = e.call("list_resources", map[string]any{"cluster": "east", "resource": "pods", "namespace": "empty"})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "no resources found")
}

func TestListAPIResources(t *testing.T) {
	e := setup(t, nil, []string{"east"})
	res := e.call("list_api_resources", map[string]any{"cluster": "east", "filter": "DEPLOY"})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "deployments")
	assert.Contains(t, res.Text, "deploy")
	assert.NotContains(t, res.Text, "pods")
}

func TestGetResource(t *testing.T) {
	e := setup(t, nil, []string{"east", "west"})
	res := e.call("get_resource", map[string]any{"cluster": "west", "resource": "deploy", "name": "api", "namespace": "default"})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "kind: Deployment")
	assert.Contains(t, res.Text, "replicas: 2")

	res = e.call("get_resource", map[string]any{"cluster": "west", "resource": "deploy", "name": "api", "namespace": "default", "format": "json"})
	require.False(t, res.IsError, res.Text)
	assert.True(t, json.Valid([]byte(res.Text)))

	res = e.call("get_resource", map[string]any{"cluster": "west", "resource": "deploy", "name": "ghost", "namespace": "default"})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, `cluster "west"`, "failures name the cluster")

	res = e.call("get_resource", map[string]any{"cluster": "west", "resource": "deploy", "name": "api"})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "namespace is required")
}

func TestManagedFieldsAreLeftOut(t *testing.T) {
	e := setup(t, nil, []string{"east"})
	o := deployment("default", "managed", 1, "x:1")
	_ = unstructured.SetNestedSlice(o.Object, []any{map[string]any{"manager": "kubectl"}}, "metadata", "managedFields")
	e.cl["east"].Add(o)

	args := map[string]any{"cluster": "east", "resource": "deploy", "name": "managed", "namespace": "default"}
	assert.NotContains(t, e.call("get_resource", args).Text, "managedFields")
	args["showManaged"] = true
	assert.Contains(t, e.call("get_resource", args).Text, "managedFields")
}

func TestLogs(t *testing.T) {
	e := setup(t, nil, []string{"east"})
	now := time.Now()
	e.cl["east"].AppendLog("default", "web-east", now.Add(-3*time.Second), "starting up")
	e.cl["east"].AppendLog("default", "web-east", now.Add(-2*time.Second), "ERROR: disk full")
	e.cl["east"].AppendLog("default", "web-east", now.Add(-time.Second), "serving")

	res := e.call("get_logs", map[string]any{"cluster": "east", "namespace": "default", "pod": "web-east"})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "starting up")

	res = e.call("get_logs", map[string]any{"cluster": "east", "namespace": "default", "pod": "web-east", "grep": "error"})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "disk full")
	assert.NotContains(t, res.Text, "serving")

	res = e.call("get_logs", map[string]any{"cluster": "east", "namespace": "default", "pod": "web-east", "grep": "nothing like this"})
	require.False(t, res.IsError, res.Text)
	assert.Equal(t, "no log lines", res.Text)
}

func TestLogsKeepTheEnd(t *testing.T) {
	e := setup(t, func(o *tools.Options) { o.MaxResultBytes = 4096 }, []string{"east"})
	now := time.Now()
	for i := range 400 {
		e.cl["east"].AppendLog("default", "web-east", now.Add(time.Duration(i-1000)*time.Millisecond), strings.Repeat("x", 40)+" line "+string(rune('A'+i%26)))
	}
	e.cl["east"].AppendLog("default", "web-east", now, "THE LAST LINE")

	res := e.call("get_logs", map[string]any{"cluster": "east", "namespace": "default", "pod": "web-east", "tailLines": 1000})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "THE LAST LINE")
	assert.Contains(t, res.Text, "earlier lines omitted")
	assert.LessOrEqual(t, len(res.Text), 4096)
}

func TestEvents(t *testing.T) {
	e := setup(t, nil, []string{"east", "west"})
	ev := func(name, typ, reason, kind, obj, msg string, at time.Time) *unstructured.Unstructured {
		o := fakecluster.NewObject("v1", "Event", "default", name)
		o.Object["type"], o.Object["reason"], o.Object["message"] = typ, reason, msg
		o.Object["lastTimestamp"] = at.UTC().Format(time.RFC3339)
		o.Object["involvedObject"] = map[string]any{"kind": kind, "name": obj}

		return o
	}
	now := time.Now()
	e.cl["east"].Add(
		ev("e1", "Normal", "Pulled", "Pod", "web-east", "image pulled", now.Add(-10*time.Minute)),
		ev("e2", "Warning", "BackOff", "Pod", "web-east", "back-off restarting", now.Add(-time.Minute)),
		ev("e3", "Warning", "Failed", "Node", "n1", "node trouble", now.Add(-5*time.Minute)),
	)
	e.cl["west"].Add(ev("w1", "Warning", "Elsewhere", "Pod", "web-west", "not east", now))

	res := e.call("list_events", map[string]any{"cluster": "east", "namespace": "default"})
	require.False(t, res.IsError, res.Text)
	assert.NotContains(t, res.Text, "Elsewhere")
	assert.Less(t, strings.Index(res.Text, "Pulled"), strings.Index(res.Text, "BackOff"), "oldest first")

	res = e.call("list_events", map[string]any{"cluster": "east", "namespace": "default", "kind": "Pod", "name": "web-east", "types": []string{"Warning"}})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "BackOff")
	assert.NotContains(t, res.Text, "Pulled")
	assert.NotContains(t, res.Text, "node trouble")

	res = e.call("list_events", map[string]any{"cluster": "east", "namespace": "default", "sinceSeconds": 120})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "BackOff")
	assert.NotContains(t, res.Text, "Pulled")

	res = e.call("list_events", map[string]any{"cluster": "east", "namespace": "default", "limit": 1})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "BackOff")
	assert.Contains(t, res.Text, "older events left out")
}

func TestDrift(t *testing.T) {
	e := setup(t, nil, []string{"east", "west", "north"})
	e.cl["west"].Update(deployment("default", "api", 2, "api:2.0"))

	res := e.call("fleet_drift", map[string]any{"clusters": []string{"east", "west"}})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "1 of 1 workloads differ")
	assert.Contains(t, res.Text, "default/api")
	assert.Contains(t, res.Text, "image")

	res = e.call("fleet_drift", map[string]any{"clusters": []string{"east", "east"}})
	assert.True(t, res.IsError)

	res = e.call("fleet_drift", map[string]any{"clusters": []string{"east", "mars"}})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, `"mars"`)

	res = e.call("fleet_drift", map[string]any{"clusters": []string{"east"}})
	assert.True(t, res.IsError, "at least two")

	res = e.call("drift_diff", map[string]any{"clusters": []string{"east", "west"}, "kind": "Deployment", "namespace": "default", "name": "api"})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "api:1.0")
	assert.Contains(t, res.Text, "api:2.0")
}

func TestCurrentView(t *testing.T) {
	e := setup(t, func(o *tools.Options) {
		o.View = agenttest.ViewFunc(func(context.Context) (agent.ViewSnapshot, error) {
			return agent.ViewSnapshot{
				Command:   "pods",
				GVR:       "v1/pods",
				Namespace: "default",
				Selected:  &agent.RowRef{Cluster: "west", Namespace: "default", Name: "web-west"},
				Marked: []agent.RowRef{
					{Cluster: "west", Namespace: "default", Name: "web-west"},
					{Cluster: "east", Namespace: "default", Name: "web-east"},
				},
				Excerpt: "line1: crash\ntoken: super-secret-token-value-1234567890",
			}, nil
		})
	}, []string{"east", "west"})
	res := e.call("current_view", nil)
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, `"selected": "west default/web-west"`)
	assert.Contains(t, res.Text, `"command": "pods"`)
	assert.Contains(t, res.Text, `"west default/web-west"`)
	assert.Contains(t, res.Text, `"east default/web-east"`)
	assert.Contains(t, res.Text, `"excerpt"`)
	assert.Contains(t, res.Text, "line1: crash")
	assert.NotContains(t, res.Text, "super-secret-token-value-1234567890")
	var got map[string]any
	require.NoError(t, json.Unmarshal([]byte(res.Text), &got))
	assert.Contains(t, got["excerpt"], "<redacted>")
}

func TestTruncation(t *testing.T) {
	e := setup(t, func(o *tools.Options) { o.MaxResultBytes = 600 }, []string{"east"})
	for i := range 80 {
		e.cl["east"].Add(fakecluster.Pod("default", "bulk-pod-with-a-long-name-"+strings.Repeat("z", i%7)+string(rune('a'+i%26))+string(rune('a'+i/26))))
	}
	res := e.call("list_resources", map[string]any{"cluster": "east", "resource": "pods", "namespace": "default"})
	require.False(t, res.IsError, res.Text)
	assert.True(t, res.Truncated)
	assert.Contains(t, res.Text, "[truncated: showing")
	assert.True(t, e.audit.last().Truncated)
}

func TestDegradedClusterIsSaidSo(t *testing.T) {
	e := setup(t, nil, []string{"east", "west"})
	s, ok := e.fleet.Get("west")
	require.True(t, ok)
	e.cl["west"].SetReachable(false)
	s.Check()
	require.Equal(t, fleet.Degraded, s.Health())

	res := e.call("get_resource", map[string]any{"cluster": "west", "resource": "deploy", "name": "api", "namespace": "default"})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, `cluster "west"`)
	assert.Contains(t, res.Text, "is degraded")
}

// A degraded cluster is still asked: what it cannot tell is named, with the
// warning that it is degraded. A failed one is refused by name: the comparison
// does not go on without it.
func TestDriftWithAnUnhealthyCluster(t *testing.T) {
	e := setup(t, nil, []string{"east", "west", "north"})
	west, ok := e.fleet.Get("west")
	require.True(t, ok)
	clusters := []string{"east", "west", "north"}

	e.cl["west"].SetReachable(false)
	require.Equal(t, fleet.Degraded, west.Check())
	res := e.call("fleet_drift", map[string]any{"clusters": clusters})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "Not read: west")
	assert.Contains(t, res.Text, `cluster "west" is degraded`)

	require.Eventually(t, func() bool { return west.Check() == fleet.Failed }, 30*time.Second, 10*time.Millisecond)
	for tool, a := range map[string]map[string]any{
		"fleet_drift": {"clusters": clusters},
		"drift_diff":  {"clusters": clusters, "kind": "Deployment", "namespace": "default", "name": "api"},
	} {
		res = e.call(tool, a)
		require.True(t, res.IsError, tool)
		assert.Contains(t, res.Text, `cluster "west" is unhealthy`, tool)
	}
}
