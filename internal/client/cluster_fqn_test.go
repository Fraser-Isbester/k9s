// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client_test

import (
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/stretchr/testify/assert"
)

func TestClusterFQN(t *testing.T) {
	uu := map[string]struct {
		cluster, path string
		ns, name      string
	}{
		"namespaced":     {cluster: "prod", path: "ns1/p1", ns: "ns1", name: "p1"},
		"cluster-scoped": {cluster: "prod", path: "node-1", ns: "", name: "node-1"},
		"cluster-scope":  {cluster: "prod", path: "-/node-1", ns: "-", name: "node-1"},
		"arn":            {cluster: "arn:aws:eks:us-east-1:123:cluster/prod", path: "ns1/p1", ns: "ns1", name: "p1"},
		"slash-ctx":      {cluster: "gke_a/b/c", path: "ns/n", ns: "ns", name: "n"},
		"blank":          {cluster: "", path: "ns1/p1", ns: "ns1", name: "p1"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			q := client.ClusterFQN(u.cluster, u.path)
			if u.cluster == "" {
				assert.Equal(t, u.path, q)
			} else {
				assert.NotEqual(t, u.path, q)
			}

			c, p := client.SplitClusterFQN(q)
			assert.Equal(t, u.cluster, c)
			assert.Equal(t, u.path, p)

			ns, n := client.Namespaced(q)
			assert.Equal(t, u.ns, ns)
			assert.Equal(t, u.name, n)
		})
	}
}

func TestSplitClusterFQNUnqualified(t *testing.T) {
	c, p := client.SplitClusterFQN("ns/n")
	assert.Empty(t, c)
	assert.Equal(t, "ns/n", p)
}

func TestPlainPath(t *testing.T) {
	uu := map[string]string{
		"":                                  "",
		"n":                                 "n",
		"ns/n":                              "ns/n",
		client.ClusterFQN("east", "ns/n"):   "ns/n",
		client.ClusterFQN("east", "-/node"): "-/node",
		client.ClusterFQN("east", ""):       "",
	}
	for in, want := range uu {
		assert.Equal(t, want, client.PlainPath(in))
	}
}

func TestScrubClusterSep(t *testing.T) {
	const eks = "arn:aws:eks:us-east-1:123:cluster/prod"

	uu := map[string]struct {
		in, e string
	}{
		"clean":     {in: "Delete default/web", e: "Delete default/web"},
		"path":      {in: client.ClusterFQN("west", "default/web"), e: "default/web@west"},
		"eks":       {in: client.ClusterFQN(eks, "default/web"), e: "default/web@" + eks},
		"sentence":  {in: "Delete pods " + client.ClusterFQN("west", "default/web") + " now", e: "Delete pods default/web@west now"},
		"title":     {in: "Describe(" + client.ClusterFQN(eks, "default/web") + ")", e: "Describe(default/web@" + eks + ")"},
		"two":       {in: client.ClusterFQN("a", "x/y") + ", " + client.ClusterFQN("b", "x/z"), e: "x/y@a, x/z@b"},
		"dangling":  {in: "oops \x1f end", e: "oops @ end"},
		"no-origin": {in: "\x1fdefault/web", e: "@default/web"},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			got := client.ScrubClusterSep(u.in)
			assert.Equal(t, u.e, got)
			assert.NotContains(t, got, client.ClusterSep)
		})
	}
}
