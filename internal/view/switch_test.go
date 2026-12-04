// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/cli-runtime/pkg/genericclioptions"
	"k8s.io/client-go/tools/clientcmd/api"
)

type stubForwarder struct {
	watch.Forwarder
	id      string
	stopped atomic.Bool
}

func (s *stubForwarder) ID() string { return s.id }
func (s *stubForwarder) Stop()      { s.stopped.Store(true) }

// newFakeAPIServer serves just enough of the api server for a connectivity check.
func newFakeAPIServer(t *testing.T) (srv *httptest.Server, hits *atomic.Int32) {
	t.Helper()

	hits = new(atomic.Int32)
	mux := http.NewServeMux()
	mux.HandleFunc("/api", func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
	})
	mux.HandleFunc("/version", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"major":"1","minor":"28","gitVersion":"v1.28.0"}`))
	})
	mux.HandleFunc("/apis", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[]}`))
	})
	srv = httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	return srv, hits
}

func writeSwitchKubeconfig(t *testing.T, server1, server2 string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "config")
	content := `apiVersion: v1
kind: Config
current-context: context1
contexts:
- context: {cluster: cluster1, user: user1, namespace: default}
  name: context1
- context: {cluster: cluster2, user: user1, namespace: kube-system}
  name: context2
clusters:
- cluster: {server: ` + server1 + `}
  name: cluster1
- cluster: {server: ` + server2 + `}
  name: cluster2
users:
- name: user1
  user: {token: test-token}
`
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))

	return path
}

// newSwitchApp returns an app connected to context1, along with its first factory.
func newSwitchApp(t *testing.T, server1, server2 string) (*App, *stubForwarder) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())

	kubeconfig := writeSwitchKubeconfig(t, server1, server2)
	ctx := "context1"
	flags := genericclioptions.NewConfigFlags(false)
	flags.KubeConfig, flags.Context = &kubeconfig, &ctx

	cfg := mock.NewMockConfig(t)
	conn, err := client.InitConnection(client.NewConfig(flags), slog.Default())
	require.NoError(t, err)
	cfg.SetConnection(conn)
	_, err = cfg.ActivateContext("context1")
	require.NoError(t, err)

	app := NewApp(cfg)
	app.factory = watch.NewFactory(conn)
	app.clusterModel = model.NewClusterInfo(app.factory, "v", cfg.K9s)
	pf := &stubForwarder{id: "default/p1|c|8080:80"}
	app.factory.AddForwarder(pf)

	return app, pf
}

func TestSwapConnectionSuccess(t *testing.T) {
	srv, _ := newFakeAPIServer(t)
	app, pf := newSwitchApp(t, srv.URL, srv.URL)
	oldConn, oldFactory := app.Conn(), app.factory

	ct, err := app.swapConnection("context2")
	require.NoError(t, err)
	require.NotNil(t, ct)

	assert.NotSame(t, oldConn, app.Conn())
	assert.NotSame(t, oldFactory, app.factory)
	assert.Same(t, app.Conn(), app.factory.Client(), "new factory must use the new connection")
	assert.Equal(t, "context2", app.Conn().ActiveContext())
	assert.Equal(t, "context2", app.Config.ActiveContextName())
	assert.True(t, app.Conn().ConnectionOK())
	assert.True(t, pf.stopped.Load(), "old factory should be terminated")
	assert.Empty(t, oldFactory.Forwarders())

	// The old connection is still bound to its context.
	assert.Equal(t, "context1", oldConn.ActiveContext())
	assert.Equal(t, "context1", oldFactory.Client().ActiveContext())
}

func TestSwapConnectionRepointsHolders(t *testing.T) {
	srv, _ := newFakeAPIServer(t)
	app, _ := newSwitchApp(t, srv.URL, srv.URL)
	app.command = NewCommand(app)
	oldClusterModel := app.clusterModel

	_, err := app.swapConnection("context2")
	require.NoError(t, err)

	assert.Same(t, oldClusterModel, app.clusterModel, "cluster model is kept and rebound")
	assert.Same(t, app.Conn(), app.Config.GetConnection())
	assert.NotNil(t, app.command.alias, "command aliases are bound to the new factory")
}

func TestSwapConnectionUnknownContext(t *testing.T) {
	srv, _ := newFakeAPIServer(t)
	app, pf := newSwitchApp(t, srv.URL, srv.URL)
	oldConn, oldFactory := app.Conn(), app.factory

	_, err := app.swapConnection("nope")
	require.Error(t, err)

	assertUntouched(t, app, oldConn, oldFactory, pf)
}

func TestSwapConnectionUnreachable(t *testing.T) {
	srv, _ := newFakeAPIServer(t)
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()
	app, pf := newSwitchApp(t, srv.URL, deadURL)
	oldConn, oldFactory := app.Conn(), app.factory

	_, err := app.swapConnection("context2")
	require.Error(t, err)

	assertUntouched(t, app, oldConn, oldFactory, pf)
}

func assertUntouched(t *testing.T, app *App, conn client.Connection, f *watch.Factory, pf *stubForwarder) {
	t.Helper()

	assert.Same(t, conn, app.Conn())
	assert.Same(t, f, app.factory)
	assert.Equal(t, "context1", app.Conn().ActiveContext())
	assert.Equal(t, "context1", app.Config.ActiveContextName())
	assert.True(t, app.Conn().ConnectionOK())
	assert.False(t, pf.stopped.Load(), "old factory must not be terminated")
	assert.Len(t, f.Forwarders(), 1)
}

func TestSwapConnectionAppliesContextProxy(t *testing.T) {
	// context2's api server is unreachable on its own: it can only be
	// reached through the proxy configured for that context.
	srv, _ := newFakeAPIServer(t)
	proxy, proxyHits := newFakeAPIServer(t)
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()

	app, _ := newSwitchApp(t, srv.URL, deadURL)
	oldRC, err := app.Conn().Config().RESTConfig()
	require.NoError(t, err)
	assert.Nil(t, oldRC.Proxy)

	ct := &api.Context{Cluster: "cluster2"}
	path := filepath.Join(config.AppContextsDir, data.SanitizeContextSubpath("cluster2", "context2"), data.MainConfigFile)
	cc := data.NewConfig(ct)
	cc.Context.Proxy = &data.Proxy{Address: proxy.URL}
	require.NoError(t, data.EnsureDirPath(path, data.DefaultDirMod))
	require.NoError(t, data.SaveYAML(path, cc))
	before := proxyHits.Load()

	_, err = app.swapConnection("context2")
	require.NoError(t, err)
	assert.Greater(t, proxyHits.Load(), before, "connectivity must go through the context proxy")

	rc, err := app.Conn().Config().RESTConfig()
	require.NoError(t, err)
	require.NotNil(t, rc.Proxy)
	pu, err := rc.Proxy(nil)
	require.NoError(t, err)
	assert.Equal(t, proxy.URL, pu.String())

	// Switching back to a context without a proxy must not inherit it.
	_, err = app.swapConnection("context1")
	require.NoError(t, err)
	rc, err = app.Conn().Config().RESTConfig()
	require.NoError(t, err)
	assert.Nil(t, rc.Proxy)
}
