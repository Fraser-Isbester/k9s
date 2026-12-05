// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client_test

import (
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
		client.GroupFQN("ns/n"):             client.GroupFQN("ns/n"),
	}
	for in, want := range uu {
		assert.Equal(t, want, client.PlainPath(in))
	}
}

// A group ID names no object: what is made of it never reads as the path of one.
func TestPlainPathLeavesGroupsAlone(t *testing.T) {
	id := client.GroupFQN("default/api")
	assert.Equal(t, id, client.PlainPath(id))
	assert.NotEqual(t, "default/api", client.PlainPath(id))
	assert.Equal(t, "default/api", client.GroupPath(id))
	assert.Equal(t, "default/api", client.GroupPath("default/api"))
	assert.Equal(t, "default/api", client.GroupPath(client.ClusterFQN("east", "default/api")))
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

func TestGroupFQN(t *testing.T) {
	id := client.GroupFQN("default/web")

	assert.True(t, client.IsGroupFQN(id))
	assert.False(t, client.IsGroupFQN("default/web"))
	assert.False(t, client.IsGroupFQN(client.ClusterFQN("east", "default/web")))

	p, ok := client.SplitGroupFQN(id)
	assert.True(t, ok)
	assert.Equal(t, "default/web", p)

	p, ok = client.SplitGroupFQN("default/web")
	assert.False(t, ok)
	assert.Equal(t, "default/web", p)

	// A group is not a cluster qualified path.
	c, _ := client.SplitClusterFQN(id)
	assert.Empty(t, c)

	assert.Equal(t, id, client.PlainPath(id), "a group is not the path of an object")
	ns, n := client.Namespaced(id)
	assert.Equal(t, "default", ns)
	assert.Equal(t, "web", n)
}

func TestScrubGroupSep(t *testing.T) {
	got := client.ScrubClusterSep("Delete " + client.GroupFQN("default/web") + " now")
	assert.Equal(t, "Delete default/web now", got)
	assert.NotContains(t, got, client.GroupSep)
}

func TestGroupRowError(t *testing.T) {
	err := error(&client.GroupRowError{ID: client.GroupFQN("default/web")})

	require.ErrorIs(t, err, client.ErrGroupRow)
	assert.Contains(t, err.Error(), "default/web")
	assert.NotContains(t, err.Error(), "Shift-G", "the wording is the view's")
	assert.NotContains(t, err.Error(), client.GroupSep)
}
