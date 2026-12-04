// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/istio"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

func ctx5(t *testing.T) context.Context {
	t.Helper()

	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)

	return c
}

// captureLogs collects what is logged for the duration of the test.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()

	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) })

	return &buf
}

const (
	multiName = "istio-remote-secret-multi"
	euw1Name  = "istio-remote-secret-euw1"
)

func TestPeers(t *testing.T) {
	logs := captureLogs(t)
	c := fakecluster.New(t, fakecluster.Options{Name: "primary"})
	c.Add(
		fakecluster.NewObject("v1", "Namespace", "", "istio-system"),
		remoteSecret("istio-system", euw1Name, map[string][]byte{
			"euw1": kubeconfigFor(t, "https://euw1.example.com:6443"),
		}),
		remoteSecret("istio-system", multiName, map[string][]byte{
			"apse2": kubeconfigFor(t, "https://apse2.example.com"),
			"use2":  kubeconfigFor(t, "https://use2.example.com/"),
			"junk":  []byte("this is not a kubeconfig: [unbalanced"),
			"empty": []byte("apiVersion: v1\nkind: Config\n"),
		}),
	)
	unlabeled := remoteSecret("istio-system", "not-remote", map[string][]byte{"nope": kubeconfigFor(t, "https://nope.example.com")})
	unlabeled.SetLabels(nil)
	other := remoteSecret("other-ns", "elsewhere", map[string][]byte{"far": kubeconfigFor(t, "https://far.example.com")})
	c.Add(unlabeled, other)

	ps, err := istio.ListPeers(ctx5(t), newFactory(t, c), "istio-system")
	require.NoError(t, err)

	assert.Equal(t, []istio.Peer{
		{ClusterID: "apse2", Server: "https://apse2.example.com", SecretName: multiName},
		{ClusterID: "euw1", Server: "https://euw1.example.com:6443", SecretName: euw1Name},
		{ClusterID: "use2", Server: "https://use2.example.com/", SecretName: multiName},
	}, ps.Peers)
	assert.Equal(t, []string{
		"secret istio-remote-secret-multi, key empty: not a usable kubeconfig",
		"secret istio-remote-secret-multi, key junk: not a usable kubeconfig",
	}, ps.Skipped, "malformed entries are skipped with a note")

	peers, err := istio.Peers(ctx5(t), newFactory(t, c), "istio-system")
	require.NoError(t, err)
	assert.Equal(t, ps.Peers, peers)

	t.Run("no-credentials", func(t *testing.T) {
		for _, secret := range []string{leakA, leakB, leakC} {
			assert.NotContains(t, fmt.Sprintf("%+v %#v", ps, peers), secret)
			assert.NotContains(t, logs.String(), secret)
		}
		assert.Contains(t, logs.String(), "junk", "the skipped entry is logged, by name only")
	})
}

func TestPeersErrors(t *testing.T) {
	t.Run("no-secrets", func(t *testing.T) {
		c := fakecluster.New(t, fakecluster.Options{Name: "primary"})
		c.Add(fakecluster.NewObject("v1", "Namespace", "", "istio-system"))

		_, err := istio.Peers(ctx5(t), newFactory(t, c), "istio-system")
		require.ErrorIs(t, err, istio.ErrNoPeers)
	})

	t.Run("not-installed", func(t *testing.T) {
		c := fakecluster.New(t, fakecluster.Options{Name: "primary"})

		_, err := istio.Peers(ctx5(t), newFactory(t, c), "istio-system")
		require.ErrorIs(t, err, istio.ErrNotInstalled)
	})

	t.Run("denied", func(t *testing.T) {
		c := fakecluster.New(t, fakecluster.Options{Name: "primary"})
		c.Add(remoteSecret("istio-system", "r", map[string][]byte{"a": kubeconfigFor(t, "https://a.example.com")}))
		c.Deny("list", "secrets")

		_, err := istio.Peers(ctx5(t), newFactory(t, c), "istio-system")
		require.ErrorIs(t, err, istio.ErrDenied)
		assert.Contains(t, err.Error(), `"istio-system"`)
		for _, rq := range c.Requests() {
			assert.NotContains(t, rq.Path, "/secrets", "no secret is read once denied")
		}
	})

	t.Run("only-junk", func(t *testing.T) {
		c := fakecluster.New(t, fakecluster.Options{Name: "primary"})
		c.Add(remoteSecret("istio-system", "r", map[string][]byte{"a": []byte("::")}))

		ps, err := istio.ListPeers(ctx5(t), newFactory(t, c), "istio-system")
		require.ErrorIs(t, err, istio.ErrNoPeers)
		assert.Len(t, ps.Skipped, 1)
	})
}

func TestPeersNeverListsAllSecrets(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "primary"})
	c.Add(remoteSecret("istio-system", "r", map[string][]byte{"a": kubeconfigFor(t, "https://a.example.com")}))

	_, err := istio.Peers(ctx5(t), newFactory(t, c), "istio-system")
	require.NoError(t, err)

	var lists int
	for _, rq := range c.Requests() {
		if rq.Method == "GET" && rq.Path == "/api/v1/namespaces/istio-system/secrets" {
			lists++
			assert.Contains(t, rq.RawQuery, "labelSelector=istio%2FmultiCluster%3Dtrue")
		}
		assert.NotEqual(t, "/api/v1/secrets", rq.Path)
	}
	assert.Equal(t, 1, lists)
}

func TestNormalizeServer(t *testing.T) {
	uu := map[string]struct {
		in, out string
		ok      bool
	}{
		"plain":          {in: "https://a.example.com", out: "https://a.example.com", ok: true},
		"trailing-slash": {in: "https://a.example.com/", out: "https://a.example.com", ok: true},
		"default-port":   {in: "https://a.example.com:443", out: "https://a.example.com", ok: true},
		"http-port":      {in: "http://a.example.com:80/", out: "http://a.example.com", ok: true},
		"other-port":     {in: "https://a.example.com:6443/", out: "https://a.example.com:6443", ok: true},
		"case":           {in: "HTTPS://A.Example.COM:6443", out: "https://a.example.com:6443", ok: true},
		"no-scheme":      {in: "a.example.com:6443", out: "https://a.example.com:6443", ok: true},
		"path":           {in: "https://a.example.com/k8s/clusters/c-1/", out: "https://a.example.com/k8s/clusters/c-1", ok: true},
		"spaces":         {in: "  https://a.example.com  ", out: "https://a.example.com", ok: true},
		"ipv6":           {in: "https://[::1]:6443/", out: "https://[::1]:6443", ok: true},
		"blank":          {in: " "},
		"no-host":        {in: "https://"},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			got, ok := istio.NormalizeServer(u.in)
			assert.Equal(t, u.ok, ok)
			assert.Equal(t, u.out, got)
		})
	}
}

func rawConfig(servers map[string]string, ctxs map[string][2]string, current string) clientcmdapi.Config {
	cfg := clientcmdapi.NewConfig()
	for n, s := range servers {
		cfg.Clusters[n] = &clientcmdapi.Cluster{Server: s}
	}
	for n, ca := range ctxs {
		cfg.Contexts[n] = &clientcmdapi.Context{Cluster: ca[0], AuthInfo: ca[1]}
	}
	cfg.CurrentContext = current

	return *cfg
}

func TestMatch(t *testing.T) {
	raw := rawConfig(
		map[string]string{
			"c-use1":   "https://use1.example.com:443/",
			"c-euw1":   "https://EUW1.example.com:6443",
			"c-shared": "https://shared.example.com:6443",
			"c-blank":  "",
		},
		map[string][2]string{
			"use1":     {"c-use1", "alice"},
			"euw1-ops": {"c-euw1", "bob"},
			"euw1":     {"c-euw1", "alice"},
			"prod-b":   {"c-shared", "bob"},
			"prod-a":   {"c-shared", "alice"},
			"prod-c":   {"c-shared", "carol"},
			"dangling": {"nope", "alice"},
			"blank":    {"c-blank", "alice"},
		},
		"use1",
	)
	peers := []istio.Peer{
		{ClusterID: "use1", Server: "https://use1.example.com"},
		{ClusterID: "euw1", Server: "https://euw1.example.com:6443/"},
		{ClusterID: "shared-x", Server: "https://shared.example.com:6443"},
		{ClusterID: "ghost", Server: "https://ghost.example.com"},
		{ClusterID: "bad", Server: ""},
	}

	matched, unmatched := istio.Match(peers, raw)
	assert.Equal(t, map[string]string{
		"use1":     "use1",
		"euw1":     "euw1",   // named after the cluster ID, though euw1-ops sorts first
		"shared-x": "prod-a", // same user as the current context (alice), though prod-a also sorts first
	}, matched)
	assert.Equal(t, []istio.Peer{peers[3], peers[4]}, unmatched)

	t.Run("detail", func(t *testing.T) {
		cc, _ := istio.MatchDetail(peers, &raw)
		require.Len(t, cc, 3)
		assert.Equal(t, istio.Choice{ClusterID: "use1", Context: "use1", Candidates: []string{"use1"}, Reason: istio.ByOnly}, cc[0])
		assert.Equal(t, istio.Choice{ClusterID: "euw1", Context: "euw1", Candidates: []string{"euw1", "euw1-ops"}, Reason: istio.ByName}, cc[1])
		assert.Equal(t, istio.Choice{ClusterID: "shared-x", Context: "prod-a", Candidates: []string{"prod-a", "prod-b", "prod-c"}, Reason: istio.ByUser}, cc[2])
		assert.True(t, cc[2].Ambiguous())
		assert.False(t, cc[0].Ambiguous())
	})

	t.Run("user-then-first", func(t *testing.T) {
		raw := rawConfig(
			map[string]string{"c": "https://x.example.com"},
			map[string][2]string{"b": {"c", "bob"}, "a": {"c", "alice"}, "cur": {"other", "zed"}},
			"cur",
		)
		m, _ := istio.Match([]istio.Peer{{ClusterID: "x", Server: "https://x.example.com"}}, raw)
		assert.Equal(t, "a", m["x"], "no name or user match: first by name")

		raw.CurrentContext = "b"
		raw.Clusters["other"] = &clientcmdapi.Cluster{Server: "https://o.example.com"}
		raw.Contexts["b"].AuthInfo = "bob"
		m, _ = istio.Match([]istio.Peer{{ClusterID: "x", Server: "https://x.example.com"}}, raw)
		assert.Equal(t, "b", m["x"], "same user as the current context")
	})

	t.Run("empty", func(t *testing.T) {
		m, un := istio.Match(peers[:1], *clientcmdapi.NewConfig())
		assert.Empty(t, m)
		assert.Equal(t, peers[:1], un)
	})
}
