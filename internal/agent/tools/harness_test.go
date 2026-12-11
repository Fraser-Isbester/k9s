// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// memAudit keeps the records of a registry.
type memAudit struct {
	mx  sync.Mutex
	got []tools.Record
}

func (m *memAudit) Record(r *tools.Record) {
	m.mx.Lock()
	defer m.mx.Unlock()
	m.got = append(m.got, *r)
}

func (m *memAudit) records() []tools.Record {
	m.mx.Lock()
	defer m.mx.Unlock()

	return append([]tools.Record(nil), m.got...)
}

func (m *memAudit) last() tools.Record {
	rr := m.records()
	if len(rr) == 0 {
		return tools.Record{}
	}

	return rr[len(rr)-1]
}

// env is a fleet of fake clusters and a registry over it.
type env struct {
	t     *testing.T
	fleet *fleet.Fleet
	// current is the context the app is on.
	current fleet.ClusterName
	cl      map[string]*fakecluster.Cluster
	audit   *memAudit
	reg     *tools.Registry
	asked   []*agent.Approval
	// answer decides what the approver says; nil approves once.
	answer func(*agent.Approval) agent.Decision
}

var coreEvents = metav1.APIResource{Name: "events", Kind: "Event", Namespaced: true}

func newCluster(t *testing.T, name string) *fakecluster.Cluster {
	t.Helper()

	c := fakecluster.New(t, fakecluster.Options{Name: name})
	c.AddResource(coreEvents, schema.GroupVersion{Version: "v1"})
	c.Add(fakecluster.Pod("default", "web-"+name))
	c.Add(deployment("default", "api", 2, "api:1.0"))

	return c
}

func deployment(ns, name string, replicas int64, image string) *unstructured.Unstructured {
	o := fakecluster.NewObject("apps/v1", "Deployment", ns, name)
	_ = unstructured.SetNestedField(o.Object, replicas, "spec", "replicas")
	_ = unstructured.SetNestedSlice(o.Object, []any{map[string]any{"name": "api", "image": image}}, "spec", "template", "spec", "containers")

	return o
}

// setup dials the named clusters; the first is the current context. Unreachable
// clusters, if any, are the ones named in down.
func setup(t *testing.T, mod func(*tools.Options), names []string, down ...string) *env {
	t.Helper()

	e := &env{t: t, cl: map[string]*fakecluster.Cluster{}, audit: &memAudit{}, current: fleet.ClusterName(names[0])}
	cc := make([]*fakecluster.Cluster, len(names))
	for i, n := range names {
		cc[i] = newCluster(t, n)
		e.cl[n] = cc[i]
	}
	kc := fakecluster.Kubeconfig(t, cc...)
	e.fleet = fleet.New(fakecluster.Config(t, kc, names[0]), fleet.Options{DialTimeout: 5 * time.Second, FailAfter: 3})
	t.Cleanup(e.fleet.Close)
	for _, n := range down {
		e.cl[n].SetReachable(false)
	}
	require.NoError(t, e.fleet.Dial(context.Background(), names...))

	opts := &tools.Options{
		Fleet:   e.agentFleet(),
		Auditor: e.audit,
		Aliases: func() map[string]string { return map[string]string{"east": "prod-e", "west": "prod-w"} },
		Approver: agenttest.ApproverFunc(func(_ context.Context, a *agent.Approval) (agent.Decision, error) {
			e.asked = append(e.asked, a)
			if e.answer != nil {
				return e.answer(a), nil
			}

			return agent.ApproveOnce, nil
		}),
	}
	if mod != nil {
		mod(opts)
	}
	e.reg = tools.New(opts)

	return e
}

func (e *env) call(name string, a map[string]any) agent.ToolResult {
	e.t.Helper()

	if a == nil {
		a = map[string]any{}
	}
	raw, err := json.Marshal(a)
	require.NoError(e.t, err)

	return e.reg.Call(context.Background(), agent.ToolCall{ID: "c1", Name: name, Args: raw})
}

// requests counts what a cluster was asked, whatever it was.
func (e *env) requests(name string) int { return len(e.cl[name].Requests()) }

// writes lists the requests of a cluster that change something, dry runs apart.
func (e *env) writes(name string) []string {
	var out []string
	for _, r := range e.cl[name].Requests() {
		if r.Method != "GET" && !strings.Contains(r.RawQuery, "dryRun=All") && !strings.Contains(r.Path, "selfsubjectaccessreviews") {
			out = append(out, r.Method+" "+r.Path)
		}
	}

	return out
}

func (e *env) liveReplicas(cluster string) int64 {
	e.t.Helper()

	o, ok := e.cl[cluster].Get(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, "default", "api")
	require.True(e.t, ok)
	n, _, _ := unstructured.NestedInt64(o.Object, "spec", "replicas")

	return n
}

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

// agentFleet is the fleet as the registry reads it.
func (e *env) agentFleet() agent.Fleet { return currentFleet{e.fleet, e.current} }

// currentFleet is a fleet whose current context is a given member.
type currentFleet struct {
	*fleet.Fleet
	current fleet.ClusterName
}

func (f currentFleet) Current() *fleet.Session {
	s, _ := f.Get(f.current)

	return s
}
