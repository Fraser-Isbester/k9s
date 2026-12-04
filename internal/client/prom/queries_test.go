// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom_test

import (
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
	"github.com/stretchr/testify/assert"
)

func TestQueriesGolden(t *testing.T) {
	const w = 2 * time.Minute
	ca, rs := prom.DefaultQueries(prom.CAdvisor), prom.DefaultQueries(prom.Resource)
	custom := prom.Queries{PodCPU: `sum(rate(my_cpu{pod!=""${namespace}${matchers}}[${window}]))`}

	uu := map[string]struct{ got, want string }{
		"cadvisor pod cpu": {
			ca.BuildPodCPU("team-a", "", w),
			`max by (namespace, pod, container) (rate(container_cpu_usage_seconds_total{container!="",container!="POD",image!="",namespace="team-a"}[2m]))`,
		},
		"cadvisor pod mem": {
			ca.BuildPodMEM("team-a", ""),
			`max by (namespace, pod, container) (container_memory_working_set_bytes{container!="",container!="POD",image!="",namespace="team-a"})`,
		},
		"cadvisor pod cpu all namespaces": {
			ca.BuildPodCPU("all", "", w),
			`max by (namespace, pod, container) (rate(container_cpu_usage_seconds_total{container!="",container!="POD",image!=""}[2m]))`,
		},
		"cadvisor pod mem blank namespace": {
			ca.BuildPodMEM("", ""),
			`max by (namespace, pod, container) (container_memory_working_set_bytes{container!="",container!="POD",image!=""})`,
		},
		"cadvisor pod cpu matchers": {
			ca.BuildPodCPU("team-a", `cluster="prod-eu"`, w),
			`max by (namespace, pod, container) (rate(container_cpu_usage_seconds_total{container!="",container!="POD",image!="",namespace="team-a",cluster="prod-eu"}[2m]))`,
		},
		"cadvisor node cpu": {
			ca.BuildNodeCPU("", w),
			`max by (node) (rate(container_cpu_usage_seconds_total{id="/"}[2m]))`,
		},
		"cadvisor node mem": {
			ca.BuildNodeMEM(""),
			`max by (node) (container_memory_working_set_bytes{id="/"})`,
		},
		"cadvisor node matchers": {
			ca.BuildNodeMEM(`cluster="prod-eu"`),
			`max by (node) (container_memory_working_set_bytes{id="/",cluster="prod-eu"})`,
		},
		"resource pod cpu": {
			rs.BuildPodCPU("team-a", "", w),
			`max by (namespace, pod, container) (rate(container_cpu_usage_seconds_total{container!="",namespace="team-a"}[2m]))`,
		},
		"resource pod mem": {
			rs.BuildPodMEM("team-a", ""),
			`max by (namespace, pod, container) (container_memory_working_set_bytes{container!="",namespace="team-a"})`,
		},
		"resource node cpu": {
			rs.BuildNodeCPU("", w),
			`max by (node) (rate(node_cpu_usage_seconds_total[2m]))`,
		},
		"resource node mem": {
			rs.BuildNodeMEM(""),
			`max by (node) (node_memory_working_set_bytes)`,
		},
		"resource node cpu matchers": {
			rs.BuildNodeCPU(`cluster="prod-eu"`, w),
			`max by (node) (rate(node_cpu_usage_seconds_total{cluster="prod-eu"}[2m]))`,
		},
		"allocatable cpu": {
			ca.BuildNodeAllocCPU(""),
			`max by (node) (kube_node_status_allocatable{resource="cpu"})`,
		},
		"allocatable mem matchers": {
			ca.BuildNodeAllocMEM(`cluster="x"`),
			`max by (node) (kube_node_status_allocatable{resource="memory",cluster="x"})`,
		},
		"window in seconds": {
			ca.BuildNodeCPU("", 90*time.Second),
			`max by (node) (rate(container_cpu_usage_seconds_total{id="/"}[90s]))`,
		},
		"window in hours": {
			ca.BuildNodeCPU("", time.Hour),
			`max by (node) (rate(container_cpu_usage_seconds_total{id="/"}[1h]))`,
		},
		"namespace is quoted": {
			ca.BuildPodMEM(`a"b`, ""),
			`max by (namespace, pod, container) (container_memory_working_set_bytes{container!="",container!="POD",image!="",namespace="a\"b"})`,
		},
		"user template": {
			custom.BuildPodCPU("x", `c="1"`, time.Minute),
			`sum(rate(my_cpu{pod!="",namespace="x",c="1"}[1m]))`,
		},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, u.got)
		})
	}
}

func TestDefaultLabels(t *testing.T) {
	assert.Equal(t, prom.Labels{Namespace: "namespace", Pod: "pod", Container: "container", Node: "node"}, prom.DefaultLabels())
}

func TestValidMatchers(t *testing.T) {
	uu := map[string]struct {
		m  string
		ok bool
	}{
		"empty":          {"", true},
		"blank":          {"  ", true},
		"one":            {`cluster="prod"`, true},
		"two":            {`cluster="prod", env!="dev"`, true},
		"regex":          {`cluster=~"a|b",x!~"c.*"`, true},
		"escaped quote":  {`a="b\"}c"`, true},
		"brace inside":   {`a="}{"`, true},
		"trailing comma": {`a="b",`, true},
		"closing brace":  {`a="b"}`, false},
		"missing quote":  {`a="b`, false},
		"unquoted":       {`a=b`, false},
		"no operator":    {`a`, false},
		"bad name":       {`1a="b"`, false},
		"selector":       {`{a="b"}`, false},
		"injection":      {`a="b"} or vector(1) {c="d"`, false},
		"missing comma":  {`a="b" c="d"`, false},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			err := prom.ValidMatchers(u.m)
			if u.ok {
				assert.NoError(t, err)
				return
			}
			assert.Error(t, err)
		})
	}
}

func TestQuote(t *testing.T) {
	assert.Equal(t, `"a\"b\\c"`, prom.Quote(`a"b\c`))
}
