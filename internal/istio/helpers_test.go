// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio_test

import (
	"encoding/base64"
	"log/slog"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

// Recognizable credential material: it must never come out of the package.
const (
	leakA = "TOKEN-must-not-leak-7f3a"
	leakB = "CA-must-not-leak-91bc"
	leakC = "KEY-must-not-leak-5d2e"
)

// newFactory returns a factory dialed to a fake cluster.
func newFactory(t *testing.T, c *fakecluster.Cluster) *watch.Factory {
	t.Helper()

	kc := fakecluster.Kubeconfig(t, c)
	conn, err := client.NewConnection(fakecluster.Config(t, kc, c.Name()), slog.Default())
	require.NoError(t, err)

	return watch.NewFactory(conn)
}

// kubeconfigFor writes the kubeconfig of a peer, as istio keeps it in a secret.
func kubeconfigFor(t *testing.T, server string) []byte {
	t.Helper()

	cfg := clientcmdapi.NewConfig()
	cfg.Clusters["remote"] = &clientcmdapi.Cluster{Server: server, CertificateAuthorityData: []byte(leakB)}
	cfg.AuthInfos["istiod"] = &clientcmdapi.AuthInfo{Token: leakA, ClientKeyData: []byte(leakC)}
	cfg.Contexts["remote"] = &clientcmdapi.Context{Cluster: "remote", AuthInfo: "istiod"}
	cfg.CurrentContext = "remote"
	bb, err := clientcmd.Write(*cfg)
	require.NoError(t, err)

	return bb
}

// remoteSecret is a remote secret holding one kubeconfig per cluster ID.
func remoteSecret(ns, name string, data map[string][]byte) *unstructured.Unstructured {
	o := fakecluster.NewObject("v1", "Secret", ns, name)
	o.SetLabels(map[string]string{"istio/multiCluster": "true"})
	enc := make(map[string]any, len(data))
	for k, v := range data {
		enc[k] = base64.StdEncoding.EncodeToString(v)
	}
	o.Object["data"] = enc

	return o
}
