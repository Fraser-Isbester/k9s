// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/cache"
	"k8s.io/apimachinery/pkg/version"
	"k8s.io/cli-runtime/pkg/genericclioptions"
)

const (
	testContext1 = "context1"
	testContext2 = "context2"
)

func newFakeK8sServer(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()

	versionCalls := &atomic.Int32{}
	mux := http.NewServeMux()

	mux.HandleFunc("/version", func(w http.ResponseWriter, _ *http.Request) {
		versionCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(version.Info{
			Major:      "1",
			Minor:      "28",
			GitVersion: "v1.28.0",
		})
	})

	mux.HandleFunc("/api", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
	})

	mux.HandleFunc("/apis", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[]}`))
	})

	return httptest.NewServer(mux), versionCalls
}

func writeSwitchTestKubeconfig(t *testing.T, server1URL, server2URL string) string {
	t.Helper()

	dir := t.TempDir()
	kubeconfig := filepath.Join(dir, "config")
	content := `apiVersion: v1
kind: Config
current-context: context1
contexts:
- context:
    cluster: cluster1
    user: user1
    namespace: default
  name: context1
- context:
    cluster: cluster2
    user: user1
    namespace: kube-system
  name: context2
clusters:
- cluster:
    server: ` + server1URL + `
  name: cluster1
- cluster:
    server: ` + server2URL + `
  name: cluster2
users:
- name: user1
  user:
    token: test-token
`
	require.NoError(t, os.WriteFile(kubeconfig, []byte(content), 0600))

	return kubeconfig
}

func setupSwitchTest(t *testing.T) (*httptest.Server, *atomic.Int32, *APIClient) {
	t.Helper()

	srv, versionCalls := newFakeK8sServer(t)
	t.Cleanup(srv.Close)
	t.Setenv("HOME", t.TempDir())

	kubeconfig := writeSwitchTestKubeconfig(t, srv.URL, srv.URL)
	flags := genericclioptions.NewConfigFlags(false)
	flags.KubeConfig = &kubeconfig
	ctx := testContext1
	flags.Context = &ctx

	a := &APIClient{
		config: NewConfig(flags),
		cache:  cache.NewLRUExpireCache(cacheSize),
		connOK: true,
		log:    slog.Default(),
	}

	return srv, versionCalls, a
}

func newConnectionFor(t *testing.T, a *APIClient) (*APIClient, error) {
	t.Helper()

	cfg, err := a.config.ForContext(testContext2)
	require.NoError(t, err)

	return NewConnection(cfg, slog.Default())
}

func TestNewConnectionSuccess(t *testing.T) {
	_, _, a := setupSwitchTest(t)

	b, err := newConnectionFor(t, a)
	require.NoError(t, err)

	assert.NotSame(t, a, b)
	assert.Equal(t, testContext2, b.ActiveContext())
	assert.Equal(t, testContext1, a.ActiveContext())
	assert.True(t, b.ConnectionOK())
}

func TestNewConnectionReusesConnectivityClient(t *testing.T) {
	_, _, a := setupSwitchTest(t)

	b, err := newConnectionFor(t, a)
	require.NoError(t, err)

	assert.NotNil(t, b.getClient(),
		"NewConnection should store the connectivity-check client for reuse by Dial()")
}

func TestNewConnectionPreWarmsDynDial(t *testing.T) {
	_, _, a := setupSwitchTest(t)

	b, err := newConnectionFor(t, a)
	require.NoError(t, err)

	assert.NotNil(t, b.getDClient(),
		"NewConnection should pre-warm the dynamic client so gotoResource reuses it")
}

func TestNewConnectionDialAfterConnect(t *testing.T) {
	_, _, a := setupSwitchTest(t)

	b, err := newConnectionFor(t, a)
	require.NoError(t, err)

	storedClient := b.getClient()
	require.NotNil(t, storedClient, "NewConnection should store client")

	dialedClient, err := b.Dial()
	require.NoError(t, err)
	assert.Same(t, storedClient, dialedClient,
		"Dial() should return the stored connectivity client, not create a new one")
}

func TestNewConnectionMinimalVersionCalls(t *testing.T) {
	_, versionCalls, a := setupSwitchTest(t)

	_, err := newConnectionFor(t, a)
	require.NoError(t, err)

	assert.LessOrEqual(t, versionCalls.Load(), int32(1),
		"NewConnection should call ServerVersion at most once")
}

func TestNewConnectionInvalidContext(t *testing.T) {
	_, _, a := setupSwitchTest(t)

	_, err := a.config.ForContext("nonexistent")
	assert.Error(t, err)
}

func TestNewConnectionUnreachable(t *testing.T) {
	srv, _, _ := setupSwitchTest(t)
	dead, _ := newFakeK8sServer(t)
	deadURL := dead.URL
	dead.Close()

	kubeconfig := writeSwitchTestKubeconfig(t, srv.URL, deadURL)
	flags := genericclioptions.NewConfigFlags(false)
	flags.KubeConfig = &kubeconfig
	ctx := testContext1
	flags.Context = &ctx
	a, err := InitConnection(NewConfig(flags), slog.Default())
	require.NoError(t, err)

	b, err := newConnectionFor(t, a)
	require.Error(t, err)
	assert.Nil(t, b)
	assert.True(t, a.ConnectionOK(), "the current connection must be left alone")
	assert.Equal(t, testContext1, a.ActiveContext())
}

func TestInitConnectionMetricsUnsupported(t *testing.T) {
	srv, _, _ := setupSwitchTest(t)

	kubeconfig := writeSwitchTestKubeconfig(t, srv.URL, srv.URL)
	flags := genericclioptions.NewConfigFlags(false)
	flags.KubeConfig = &kubeconfig
	ctx := testContext1
	flags.Context = &ctx

	a, err := InitConnection(NewConfig(flags), slog.Default())
	require.NoError(t, err)
	assert.True(t, a.ConnectionOK(),
		"InitConnection should succeed when metrics-server is absent")
}

func TestInitConnectionStoresDialClient(t *testing.T) {
	srv, _, _ := setupSwitchTest(t)

	kubeconfig := writeSwitchTestKubeconfig(t, srv.URL, srv.URL)
	flags := genericclioptions.NewConfigFlags(false)
	flags.KubeConfig = &kubeconfig
	ctx := testContext1
	flags.Context = &ctx

	a, err := InitConnection(NewConfig(flags), slog.Default())
	require.NoError(t, err)

	assert.NotNil(t, a.getClient(),
		"InitConnection should store a Dial client for reuse")
}

func TestAPIClientConcurrentAccess(t *testing.T) {
	_, _, a := setupSwitchTest(t)

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				switch i % 4 {
				case 0:
					a.config.SetProxy(nil)
				case 1:
					a.reset()
				case 2:
					a.CheckConnectivity()
				default:
					_ = a.ConnectionOK()
					_ = a.ActiveContext()
					_ = a.HasMetrics()
					_, _ = a.Dial()
					_, _ = a.DynDial()
				}
			}
		}()
	}
	wg.Wait()
}
