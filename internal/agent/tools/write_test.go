// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools_test

import (
	"context"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	deployGVR = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	cmGVR     = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
)

func writable(o *tools.Options) { o.Writes = true }

func TestWriteToolsAbsentUnlessEnabled(t *testing.T) {
	e := setup(t, nil, []string{"east"})
	res := e.call("scale", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 5})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "unknown tool")
	assert.Empty(t, e.writes("east"))
	assert.Equal(t, int64(2), e.liveReplicas("east"))
}

func TestEachWriteReachesOnlyTheNamedCluster(t *testing.T) {
	e := setup(t, writable, []string{"east", "west", "north"})
	e.cl["west"].Add(fakecluster.NewObject("v1", "ConfigMap", "default", "doomed"))
	baseline := map[string]int{"east": e.requests("east"), "north": e.requests("north")}

	for _, tc := range []struct {
		tool string
		args map[string]any
	}{
		{"scale", map[string]any{"resource": "deploy", "name": "api", "namespace": "default", "replicas": 5}},
		{"restart", map[string]any{"resource": "deployments", "name": "api", "namespace": "default"}},
		{"patch_resource", map[string]any{"resource": "deploy", "name": "api", "namespace": "default", "patch": `{"metadata":{"labels":{"patched":"yes"}}}`}},
		{"label_resource", map[string]any{"resource": "deploy", "name": "api", "namespace": "default", "set": map[string]string{"tier": "web"}}},
		{"annotate_resource", map[string]any{"resource": "deploy", "name": "api", "namespace": "default", "set": map[string]string{"note": "hi"}}},
		{"apply_manifest", map[string]any{"manifest": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: made\n  namespace: default\ndata:\n  k: v\n"}},
		{"delete_resource", map[string]any{"resource": "configmaps", "name": "doomed", "namespace": "default"}},
	} {
		args := map[string]any{"cluster": "west"}
		for k, v := range tc.args {
			args[k] = v
		}
		res := e.call(tc.tool, args)
		require.False(t, res.IsError, "%s: %s", tc.tool, res.Text)
		last := e.audit.last()
		assert.Equal(t, tc.tool, last.Tool)
		assert.Equal(t, "west", last.Cluster)
		assert.Equal(t, tools.DecisionApproved, last.Decision)
		assert.Equal(t, tools.OutcomeOK, last.Outcome, tc.tool)
	}

	assert.Equal(t, baseline["east"], e.requests("east"), "east was never asked anything")
	assert.Equal(t, baseline["north"], e.requests("north"), "north was never asked anything")
	assert.NotEmpty(t, e.writes("west"))
	assert.Equal(t, int64(5), e.liveReplicas("west"))
	assert.Equal(t, int64(2), e.liveReplicas("east"))
	assert.Equal(t, int64(2), e.liveReplicas("north"))

	o, ok := e.cl["west"].Get(deployGVR, "default", "api")
	require.True(t, ok)
	assert.Equal(t, "yes", o.GetLabels()["patched"])
	assert.Equal(t, "web", o.GetLabels()["tier"])
	assert.Equal(t, "hi", o.GetAnnotations()["note"])
	restarted, _, _ := unstructured.NestedString(o.Object, "spec", "template", "metadata", "annotations", "kubectl.kubernetes.io/restartedAt")
	assert.NotEmpty(t, restarted)
	_, ok = e.cl["west"].Get(cmGVR, "default", "made")
	assert.True(t, ok)
	_, ok = e.cl["west"].Get(cmGVR, "default", "doomed")
	assert.False(t, ok)
	_, ok = e.cl["east"].Get(cmGVR, "default", "made")
	assert.False(t, ok)
}

func TestWriteNeverFallsBackToTheCurrentContext(t *testing.T) {
	e := setup(t, writable, []string{"east", "west", "dead"}, "dead")
	before := e.requests("east")

	for _, cluster := range []string{"", "mars", "prod-e", "dead"} {
		res := e.call("scale", map[string]any{"cluster": cluster, "resource": "deploy", "name": "api", "namespace": "default", "replicas": 9})
		assert.True(t, res.IsError, cluster)
		assert.Equal(t, tools.OutcomeRefused, e.audit.last().Outcome, cluster)
	}
	assert.Equal(t, before, e.requests("east"), "the current context was not touched")
	assert.Equal(t, int64(2), e.liveReplicas("east"))
	assert.Empty(t, e.asked)
}

func TestReadOnlyContextRefusesWrites(t *testing.T) {
	e := setup(t, func(o *tools.Options) {
		o.Writes = true
		o.ReadOnly = func(c string) bool { return c == "west" }
	}, []string{"east", "west"})
	before := e.requests("west")

	res := e.call("scale", map[string]any{"cluster": "west", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 9})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, `context "west" is read-only`)
	assert.Empty(t, e.asked, "nobody is asked to approve what cannot happen")
	assert.Equal(t, before, e.requests("west"), "not even a dry run")
	assert.Equal(t, tools.DecisionRefused, e.audit.last().Decision)

	res = e.call("list_clusters", nil)
	assert.Contains(t, res.Text, `"readOnly": true`)

	res = e.call("scale", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 3})
	assert.False(t, res.IsError, res.Text)
	assert.Equal(t, int64(3), e.liveReplicas("east"))
}

func TestOnlyAllowedContextsAreWritable(t *testing.T) {
	e := setup(t, func(o *tools.Options) {
		o.Writes = true
		o.AllowedWrites = map[string]bool{"east": true}
	}, []string{"east", "west"})
	before := e.requests("west")

	res := e.call("scale", map[string]any{"cluster": "west", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 9})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, `changes to "west" are not allowed`)
	assert.Contains(t, res.Text, "east")
	assert.Equal(t, before, e.requests("west"))
	assert.Empty(t, e.asked)

	require.Error(t, e.reg.SetAutoApprove("west", true))
	require.NoError(t, e.reg.SetAutoApprove("east", true))
}

func TestDeniedApprovalExecutesNothing(t *testing.T) {
	e := setup(t, writable, []string{"east", "west"})
	e.answer = func(*agent.Approval) agent.Decision { return agent.Deny }

	res := e.call("scale", map[string]any{"cluster": "west", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 9})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "denied")
	assert.Contains(t, res.Text, "Nothing was changed")
	require.Len(t, e.asked, 1)
	assert.Empty(t, e.writes("west"), "the dry run is the only thing the cluster saw")
	assert.Equal(t, int64(2), e.liveReplicas("west"))
	last := e.audit.last()
	assert.Equal(t, tools.DecisionDenied, last.Decision)
	assert.Equal(t, tools.OutcomeDenied, last.Outcome)
}

func TestApprovalIsCanceledWithTheCall(t *testing.T) {
	e := setup(t, writable, []string{"east"})
	started := make(chan struct{})
	e.reg = tools.New(&tools.Options{
		Fleet: e.agentFleet(), Writes: true, Auditor: e.audit,
		Approver: approverFn(func(ctx context.Context, _ *agent.Approval) (agent.Decision, error) {
			close(started)
			<-ctx.Done()

			return agent.Deny, ctx.Err()
		}),
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan agent.ToolResult)
	go func() {
		done <- e.reg.Call(ctx, agent.ToolCall{ID: "x", Name: "scale", Args: []byte(`{"cluster":"east","resource":"deploy","name":"api","namespace":"default","replicas":9}`)})
	}()
	<-started
	cancel()
	res := <-done
	assert.True(t, res.IsError)
	assert.Equal(t, "canceled", res.Text)
	assert.Equal(t, tools.OutcomeCanceled, e.audit.last().Outcome)
	assert.Equal(t, int64(2), e.liveReplicas("east"))
}

type approverFn func(ctx context.Context, a *agent.Approval) (agent.Decision, error)

func (f approverFn) Approve(ctx context.Context, a *agent.Approval) (agent.Decision, error) {
	return f(ctx, a)
}

func TestDryRunFailureStopsBeforeApproval(t *testing.T) {
	e := setup(t, writable, []string{"east"})

	// The fake cluster refuses json patches: the server says no in the dry run.
	res := e.call("patch_resource", map[string]any{
		"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default",
		"type": "json", "patch": `[{"op":"replace","path":"/spec/replicas","value":9}]`,
	})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "dry run")
	assert.Contains(t, res.Text, "nothing was changed")
	assert.Empty(t, e.asked, "the user is not asked about a change the server refuses")
	assert.Empty(t, e.writes("east"))
	assert.Equal(t, tools.OutcomeRefused, e.audit.last().Outcome)

	var dry int
	for _, r := range e.cl["east"].Requests() {
		if r.Method == "PATCH" && strings.Contains(r.RawQuery, "dryRun=All") {
			dry++
		}
	}
	assert.Equal(t, 1, dry, "the dry run was made")

	res = e.call("scale", map[string]any{"cluster": "east", "resource": "deploy", "name": "ghost", "namespace": "default", "replicas": 1})
	assert.True(t, res.IsError)
	assert.Empty(t, e.asked)
}

func TestDryRunDoesNotChangeTheCluster(t *testing.T) {
	e := setup(t, writable, []string{"east"})
	e.answer = func(*agent.Approval) agent.Decision {
		assert.Equal(t, int64(2), e.liveReplicas("east"), "still the old value when the user is asked")
		_, ok := e.cl["east"].Get(cmGVR, "default", "later")
		assert.False(t, ok, "a dry run creates nothing")

		return agent.Deny
	}
	e.call("scale", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 9})
	e.call("apply_manifest", map[string]any{"cluster": "east", "manifest": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: later\n  namespace: default\n"})
	require.Len(t, e.asked, 2)
}

func TestApprovalShowsWhatWillChange(t *testing.T) {
	e := setup(t, writable, []string{"east"})
	res := e.call("scale", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 3})
	require.False(t, res.IsError, res.Text)
	require.Len(t, e.asked, 1)
	a := e.asked[0]
	assert.Equal(t, "scale", a.Tool)
	assert.Equal(t, "east", a.Action.Cluster)
	assert.True(t, a.Action.Mutating)
	assert.Contains(t, a.Summary, "replicas 2 → 3")
	assert.True(t, a.CanTrust)

	res = e.call("patch_resource", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "patch": `{"spec":{"replicas":4}}`})
	require.False(t, res.IsError, res.Text)
	d := e.asked[1].Detail
	assert.Contains(t, d, "-  replicas: 3")
	assert.Contains(t, d, "+  replicas: 4")
}

func TestNoChangeAsksNothing(t *testing.T) {
	e := setup(t, writable, []string{"east"})
	res := e.call("scale", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 2})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "nothing to change")
	assert.Empty(t, e.asked)
	assert.Empty(t, e.writes("east"))

	manifest := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: once\n  namespace: default\ndata:\n  k: v\n"
	require.False(t, e.call("apply_manifest", map[string]any{"cluster": "east", "manifest": manifest}).IsError)
	require.Len(t, e.asked, 1)
	assert.Contains(t, e.asked[0].Detail, "new object")

	res = e.call("apply_manifest", map[string]any{"cluster": "east", "manifest": manifest})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "nothing to change")
	assert.Len(t, e.asked, 1, "the second apply changes nothing and is not asked about")
}

func TestApplyManifest(t *testing.T) {
	e := setup(t, writable, []string{"east"})
	manifest := `apiVersion: v1
kind: ConfigMap
metadata:
  name: one
data:
  k: v
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: api
  namespace: default
spec:
  replicas: 7
`
	res := e.call("apply_manifest", map[string]any{"cluster": "east", "manifest": manifest, "namespace": "default"})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "applied configmap default/one")
	assert.Contains(t, res.Text, "applied deployment default/api")
	assert.Equal(t, int64(7), e.liveReplicas("east"))
	require.Len(t, e.asked, 1)
	assert.Contains(t, e.asked[0].Summary, "2 objects")
	assert.Contains(t, e.asked[0].Detail, "== configmap default/one ==")
	assert.Contains(t, e.asked[0].Detail, "+  replicas: 7")

	for name, m := range map[string]string{
		"no namespace":  "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: x\n",
		"no name":       "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  namespace: default\n",
		"unknown kind":  "apiVersion: v1\nkind: Widget\nmetadata:\n  name: x\n  namespace: default\n",
		"not yaml":      "{{{",
		"empty":         "---\n",
		"wrong version": "apiVersion: v9\nkind: ConfigMap\nmetadata:\n  name: x\n  namespace: default\n",
	} {
		res := e.call("apply_manifest", map[string]any{"cluster": "east", "manifest": m})
		assert.True(t, res.IsError, name)
		assert.Contains(t, res.Text, `cluster "east"`, name)
	}
	assert.Len(t, e.asked, 1, "nothing else was asked")
}

func TestLabelsAndAnnotations(t *testing.T) {
	e := setup(t, writable, []string{"east"})
	require.False(t, e.call("label_resource", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "set": map[string]string{"a": "1", "b": "2"}}).IsError)
	res := e.call("label_resource", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "remove": []string{"a"}, "set": map[string]string{"c": "3"}})
	require.False(t, res.IsError, res.Text)
	o, _ := e.cl["east"].Get(deployGVR, "default", "api")
	assert.Equal(t, map[string]string{"b": "2", "c": "3"}, o.GetLabels())
	assert.Contains(t, e.asked[1].Summary, "label deployment default/api: c=3 a-")

	res = e.call("label_resource", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default"})
	assert.True(t, res.IsError)
	res = e.call("label_resource", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "set": map[string]string{"a": "1"}, "remove": []string{"a"}})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "both set and removed")
}

func TestApproveContextSkipsTheNextPrompt(t *testing.T) {
	var trusted int
	e := setup(t, func(o *tools.Options) {
		o.Writes = true
		o.OnTrust = func() { trusted++ }
	}, []string{"east", "west"})
	e.answer = func(*agent.Approval) agent.Decision { return agent.ApproveContext }

	scale := func(cluster string, n int) agent.ToolResult {
		return e.call("scale", map[string]any{"cluster": cluster, "resource": "deploy", "name": "api", "namespace": "default", "replicas": n})
	}
	require.False(t, scale("east", 3).IsError)
	assert.Equal(t, 1, trusted)
	assert.Equal(t, []string{"east"}, e.reg.AutoApproved())
	require.Len(t, e.asked, 1)

	require.False(t, scale("east", 4).IsError)
	require.Len(t, e.asked, 1, "east is trusted: not asked again")
	assert.Equal(t, tools.DecisionAuto, e.audit.last().Decision)
	assert.Equal(t, int64(4), e.liveReplicas("east"))

	require.False(t, scale("west", 5).IsError)
	require.Len(t, e.asked, 2, "trust is for one context")

	res := e.call("delete_resource", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default"})
	require.False(t, res.IsError, res.Text)
	require.Len(t, e.asked, 3, "a delete always asks")
	assert.False(t, e.asked[2].CanTrust)
	assert.Equal(t, []string{"east", "west"}, e.reg.AutoApproved(), "unchanged by the delete")

	require.NoError(t, e.reg.SetAutoApprove("east", false))
	assert.Equal(t, []string{"west"}, e.reg.AutoApproved())
}

func TestSetAutoApproveRefusals(t *testing.T) {
	e := setup(t, func(o *tools.Options) {
		o.Writes = true
		o.ReadOnly = func(c string) bool { return c == "west" }
	}, []string{"east", "west"})
	require.Error(t, e.reg.SetAutoApprove("west", true))
	require.Error(t, e.reg.SetAutoApprove("mars", true))
	require.NoError(t, e.reg.SetAutoApprove("east", true))

	ro := setup(t, nil, []string{"east"})
	require.Error(t, ro.reg.SetAutoApprove("east", true), "writes are off")
}

func TestDegradedClusterRefusesWrites(t *testing.T) {
	e := setup(t, writable, []string{"east", "west"})
	s, _ := e.fleet.Get("west")
	e.cl["west"].SetReachable(false)
	s.Check()
	require.Equal(t, fleet.Degraded, s.Health())

	res := e.call("scale", map[string]any{"cluster": "west", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 9})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, `cluster "west" is degraded`)
	assert.Empty(t, e.asked)
}

func TestWriteBudget(t *testing.T) {
	e := setup(t, func(o *tools.Options) { o.Writes, o.MaxWrites = true, 2 }, []string{"east"})
	scale := func(n int) agent.ToolResult {
		return e.call("scale", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "replicas": n})
	}
	require.False(t, scale(3).IsError)
	require.False(t, scale(4).IsError)
	res := scale(5)
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "budget of 2 changes")
	assert.Equal(t, int64(4), e.liveReplicas("east"))
	assert.Len(t, e.asked, 2)

	denied := setup(t, func(o *tools.Options) { o.Writes, o.MaxWrites = true, 1 }, []string{"east"})
	denied.answer = func(*agent.Approval) agent.Decision { return agent.Deny }
	for range 3 {
		denied.call("scale", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 3})
	}
	assert.Len(t, denied.asked, 3, "a denied change is not a change: it costs nothing")
}

func TestNoApproverNoWrites(t *testing.T) {
	e := setup(t, func(o *tools.Options) { o.Writes, o.Approver = true, nil }, []string{"east"})
	res := e.call("scale", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 3})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "nobody is available to approve")
	assert.Equal(t, int64(2), e.liveReplicas("east"))
}

func TestPreauthorizedApprover(t *testing.T) {
	e := setup(t, func(o *tools.Options) { o.Writes, o.Approver = true, tools.Preauthorized{} }, []string{"east"})
	res := e.call("scale", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 3})
	require.False(t, res.IsError, res.Text)
	assert.Equal(t, int64(3), e.liveReplicas("east"))
}

func TestDelete(t *testing.T) {
	e := setup(t, writable, []string{"east"})
	res := e.call("delete_resource", map[string]any{"cluster": "east", "resource": "deploy", "name": "ghost", "namespace": "default"})
	assert.True(t, res.IsError)
	assert.Empty(t, e.asked)

	res = e.call("delete_resource", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "propagation": "foreground", "gracePeriodSeconds": 5})
	require.False(t, res.IsError, res.Text)
	require.Len(t, e.asked, 1)
	assert.False(t, e.asked[0].CanTrust)
	assert.Contains(t, e.asked[0].Detail, "propagation: Foreground")
	assert.Contains(t, e.asked[0].Detail, "grace period: 5s")
	_, ok := e.cl["east"].Get(deployGVR, "default", "api")
	assert.False(t, ok)
}

// fakeExec records what it was asked to run.
type fakeExec struct {
	mx   sync.Mutex
	got  [][]string
	pods []string
	code int
	out  string
}

func (f *fakeExec) Exec(_ context.Context, conn client.Connection, ns, pod, _ string, argv []string, out, errOut io.Writer) (int, error) {
	f.mx.Lock()
	defer f.mx.Unlock()
	f.got = append(f.got, argv)
	f.pods = append(f.pods, conn.ActiveContext()+"/"+ns+"/"+pod)
	_, _ = io.WriteString(out, f.out)
	_, _ = io.WriteString(errOut, "warning on stderr")

	return f.code, nil
}

func TestExec(t *testing.T) {
	fx := &fakeExec{code: 3, out: "hello from the pod"}
	e := setup(t, func(o *tools.Options) { o.Writes, o.AllowExec, o.Exec = true, true, fx }, []string{"east", "west"})
	require.NoError(t, e.reg.SetAutoApprove("west", true))

	args := map[string]any{"cluster": "west", "namespace": "default", "pod": "web-west", "command": []string{"sh", "-c", "echo hi"}}
	res := e.call("exec", args)
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "exit code: 3")
	assert.Contains(t, res.Text, "hello from the pod")
	assert.Contains(t, res.Text, "warning on stderr")
	assert.Equal(t, [][]string{{"sh", "-c", "echo hi"}}, fx.got)
	assert.Equal(t, []string{"west/default/web-west"}, fx.pods, "run on the named cluster")
	require.Len(t, e.asked, 1, "exec always asks, even on a trusted context")
	assert.False(t, e.asked[0].CanTrust)
	assert.Contains(t, e.asked[0].Summary, "sh -c 'echo hi'")

	e.answer = func(*agent.Approval) agent.Decision { return agent.Deny }
	res = e.call("exec", args)
	assert.True(t, res.IsError)
	assert.Len(t, fx.got, 1, "a denied command is not run")

	args["pod"] = "ghost"
	res = e.call("exec", args)
	assert.True(t, res.IsError)
	assert.Len(t, e.asked, 2)

	off := setup(t, writable, []string{"east"})
	assert.NotContains(t, names(off.reg.Specs()), "exec")
}

func TestApprovalsAreOneAtATime(t *testing.T) {
	e := setup(t, writable, []string{"east"})
	var (
		mx      sync.Mutex
		inside  int
		maximum int
	)
	e.reg = tools.New(&tools.Options{
		Fleet: e.agentFleet(), Writes: true, Auditor: e.audit,
		Approver: approverFn(func(context.Context, *agent.Approval) (agent.Decision, error) {
			mx.Lock()
			inside++
			maximum = max(maximum, inside)
			mx.Unlock()
			time.Sleep(10 * time.Millisecond)
			mx.Lock()
			inside--
			mx.Unlock()

			return agent.ApproveOnce, nil
		}),
	})
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e.call("label_resource", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "set": map[string]string{"n": string(rune('a' + i))}})
		}()
	}
	wg.Wait()
	assert.Equal(t, 1, maximum)
}

func TestAutoModeApprovesButSensitiveChangesStillAsk(t *testing.T) {
	e := setup(t, func(o *tools.Options) {
		o.Writes = true
		o.ReadOnly = func(c string) bool { return c == "west" }
	}, []string{"east", "west"})
	e.answer = func(*agent.Approval) agent.Decision { return agent.ApproveOnce }

	require.NoError(t, e.reg.SetAutoMode(true))
	assert.True(t, e.reg.AutoMode())

	res := e.call("scale", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 3})
	require.False(t, res.IsError, res.Text)
	assert.Empty(t, e.asked, "auto mode runs ordinary changes without asking")
	assert.Equal(t, tools.DecisionAuto, e.audit.last().Decision)

	res = e.call("apply_manifest", map[string]any{"cluster": "east", "manifest": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: made\n  namespace: default\ndata:\n  k: v\n"})
	require.False(t, res.IsError, res.Text)
	assert.Empty(t, e.asked)

	res = e.call("apply_manifest", map[string]any{"cluster": "east", "manifest": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: two\n  namespace: default\n---\napiVersion: v1\nkind: Secret\nmetadata:\n  name: s\n  namespace: default\nstringData:\n  k: v\n"})
	require.False(t, res.IsError, res.Text)
	require.Len(t, e.asked, 1, "a manifest with a Secret asks")
	assert.False(t, e.asked[0].CanTrust)

	res = e.call("delete_resource", map[string]any{"cluster": "east", "resource": "deploy", "name": "api", "namespace": "default"})
	require.False(t, res.IsError, res.Text)
	require.Len(t, e.asked, 2, "a delete asks")

	res = e.call("scale", map[string]any{"cluster": "west", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 3})
	assert.True(t, res.IsError, "auto mode does not open read-only contexts")

	require.NoError(t, e.reg.SetAutoMode(false))
	res = e.call("apply_manifest", map[string]any{"cluster": "east", "manifest": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: three\n  namespace: default\n"})
	require.False(t, res.IsError, res.Text)
	require.Len(t, e.asked, 3, "off, changes ask again")

	ro := setup(t, nil, []string{"east"})
	require.Error(t, ro.reg.SetAutoMode(true), "writes are off")
	require.NoError(t, ro.reg.SetAutoMode(false))
}
