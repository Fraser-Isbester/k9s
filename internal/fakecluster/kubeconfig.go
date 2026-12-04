// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"k8s.io/cli-runtime/pkg/genericclioptions"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/clientcmd/api"
)

// Kubeconfig writes a kubeconfig with one context per cluster, named after the
// cluster, and returns its path. The first cluster is the current context.
func Kubeconfig(t testing.TB, cc ...*Cluster) string {
	t.Helper()

	cfg := api.NewConfig()
	cfg.AuthInfos["fake-user"] = &api.AuthInfo{Token: "fake-token"}
	for _, c := range cc {
		cfg.Clusters[c.name] = &api.Cluster{Server: c.URL()}
		cfg.Contexts[c.name] = &api.Context{Cluster: c.name, AuthInfo: "fake-user", Namespace: "default"}
		if cfg.CurrentContext == "" {
			cfg.CurrentContext = c.name
		}
	}
	path := filepath.Join(t.TempDir(), "kubeconfig")
	if err := clientcmd.WriteToFile(*cfg, path); err != nil {
		t.Fatalf("fakecluster: unable to write kubeconfig: %v", err)
	}

	return path
}

// Config returns a client config reading the kubeconfig and pinned to the
// named context. It points the discovery cache at a temporary directory, so it
// can't be used from parallel tests.
func Config(t testing.TB, kubeconfig, context string) *client.Config {
	t.Helper()

	return ConfigWithTimeout(t, kubeconfig, context, 5*time.Second)
}

// ConfigWithTimeout is Config with a custom request timeout. Listing tens of
// thousands of objects takes longer than the default.
func ConfigWithTimeout(t testing.TB, kubeconfig, context string, d time.Duration) *client.Config {
	t.Helper()

	t.Setenv("KUBECACHEDIR", t.TempDir())
	timeout := d.String()
	flags := genericclioptions.NewConfigFlags(false)
	flags.KubeConfig, flags.Context, flags.Timeout = &kubeconfig, &context, &timeout
	cfg, err := client.NewConfig(flags).ForContext(context)
	if err != nil {
		t.Fatalf("fakecluster: %v", err)
	}

	return cfg
}
