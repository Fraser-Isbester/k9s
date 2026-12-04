// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools_test

import (
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	token      = "SUPERSECRETTOKEN-0123456789abcdef0123456789"
	privateKey = "UFJJVkFURUtFWU1BVEVSSUFM"
)

// remoteKubeconfig is what istiod keeps in a remote secret.
var remoteKubeconfig = `apiVersion: v1
kind: Config
clusters:
- name: remote
  cluster:
    server: https://10.9.8.7:6443
    certificate-authority-data: Q0E=
contexts:
- name: remote
  context: {cluster: remote, user: remote}
current-context: remote
users:
- name: remote
  user:
    token: ` + token + `
    client-key-data: ` + privateKey + `
`

func secret(ns, name string, data map[string]string) *unstructured.Unstructured {
	o := fakecluster.NewObject("v1", "Secret", ns, name)
	m := map[string]any{}
	for k, v := range data {
		m[k] = b64(v)
	}
	o.Object["data"] = m

	return o
}

func TestSecretsAreRedacted(t *testing.T) {
	e := setup(t, nil, []string{"east"})
	s := secret("default", "db", map[string]string{"password": "hunter2"})
	s.Object["stringData"] = map[string]any{"plain": "hunter3"}
	s.SetAnnotations(map[string]string{"kubectl.kubernetes.io/last-applied-configuration": `{"data":{"password":"` + b64("hunter2") + `"}}`})
	e.cl["east"].Add(s)

	res := e.call("get_resource", map[string]any{"cluster": "east", "resource": "secrets", "name": "db", "namespace": "default"})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "password: '<redacted: 7 bytes>'")
	for _, leak := range []string{"hunter2", "hunter3", b64("hunter2"), "last-applied"} {
		assert.NotContains(t, res.Text, leak)
	}

	res = e.call("get_resource", map[string]any{"cluster": "east", "resource": "secrets", "name": "db", "namespace": "default", "format": "json"})
	assert.NotContains(t, res.Text, "hunter2")
}

func TestRevealShowsOrdinarySecrets(t *testing.T) {
	e := setup(t, func(o *tools.Options) { o.RevealSecrets = true }, []string{"east"})
	e.cl["east"].Add(secret("default", "db", map[string]string{"password": "hunter2"}))

	res := e.call("get_resource", map[string]any{"cluster": "east", "resource": "secrets", "name": "db", "namespace": "default"})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, b64("hunter2"), "revealed on purpose")
}

// TestCredentialsNeverReachTheModel is the guarantee that holds even with the
// reveal switch on: the credentials of a cluster found in its objects are
// never part of any result.
func TestCredentialsNeverReachTheModel(t *testing.T) {
	e := setup(t, func(o *tools.Options) { o.RevealSecrets, o.Writes = true, true }, []string{"east", "west"})
	east := e.cl["east"]

	ns := fakecluster.NewObject("v1", "Namespace", "", "istio-system")
	east.Add(ns)
	remote := secret("istio-system", "istio-remote-secret-west", map[string]string{"west": remoteKubeconfig})
	remote.SetLabels(map[string]string{"istio/multiCluster": "true"})
	east.Add(remote)

	renamed := secret("default", "kept-elsewhere", map[string]string{"kubeconfig": remoteKubeconfig})
	east.Add(renamed)
	sa := secret("default", "sa-token", map[string]string{"token": token})
	sa.Object["type"] = "kubernetes.io/service-account-token"
	east.Add(sa)
	cm := fakecluster.NewObject("v1", "ConfigMap", "default", "cfg")
	cm.Object["data"] = map[string]any{"config": remoteKubeconfig, "other": "fine"}
	east.Add(cm)
	pod := fakecluster.Pod("default", "annotated")
	pod.SetAnnotations(map[string]string{"copy": remoteKubeconfig})
	east.Add(pod)
	east.AppendLog("default", "web-east", time.Now(), "using client-key-data: "+privateKey)

	calls := []struct {
		tool string
		args map[string]any
	}{
		{"get_resource", map[string]any{"resource": "secrets", "name": "istio-remote-secret-west", "namespace": "istio-system"}},
		{"get_resource", map[string]any{"resource": "secrets", "name": "istio-remote-secret-west", "namespace": "istio-system", "format": "json", "showManaged": true}},
		{"get_resource", map[string]any{"resource": "secrets", "name": "kept-elsewhere", "namespace": "default"}},
		{"get_resource", map[string]any{"resource": "secrets", "name": "sa-token", "namespace": "default"}},
		{"get_resource", map[string]any{"resource": "configmaps", "name": "cfg", "namespace": "default"}},
		{"get_resource", map[string]any{"resource": "pods", "name": "annotated", "namespace": "default"}},
		{"describe_resource", map[string]any{"resource": "secrets", "name": "istio-remote-secret-west", "namespace": "istio-system"}},
		{"list_resources", map[string]any{"resource": "secrets"}},
		{"list_resources", map[string]any{"resource": "secrets", "namespace": "istio-system"}},
		{"get_logs", map[string]any{"namespace": "default", "pod": "web-east"}},
		{"mesh_identity", map[string]any{}},
		{"apply_manifest", map[string]any{"manifest": "apiVersion: v1\nkind: Secret\nmetadata:\n  name: made\n  namespace: default\nstringData:\n  kubeconfig: |\n" + indent(remoteKubeconfig)}},
		{"patch_resource", map[string]any{"resource": "secrets", "name": "kept-elsewhere", "namespace": "default", "patch": `{"metadata":{"labels":{"x":"y"}}}`}},
	}
	for _, tc := range calls {
		args := map[string]any{"cluster": "east"}
		for k, v := range tc.args {
			args[k] = v
		}
		res := e.call(tc.tool, args)
		for _, leak := range []string{token, privateKey, b64(remoteKubeconfig)} {
			assert.NotContains(t, res.Text, leak, "%s %v", tc.tool, tc.args["name"])
		}
	}
	for _, a := range e.asked {
		for _, leak := range []string{token, privateKey, b64(remoteKubeconfig)} {
			assert.NotContains(t, a.Detail+a.Summary, leak, "the approval prompt")
		}
	}

	res := e.call("get_resource", map[string]any{"cluster": "east", "resource": "secrets", "name": "istio-remote-secret-west", "namespace": "istio-system"})
	assert.Contains(t, res.Text, "<redacted: kubeconfig,")

	res = e.call("mesh_identity", map[string]any{"cluster": "east"})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "https://10.9.8.7:6443", "the API server of a peer is public")
	assert.Contains(t, res.Text, "istio-remote-secret-west")
}

func indent(s string) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	for i, l := range lines {
		lines[i] = "    " + l
	}

	return strings.Join(lines, "\n") + "\n"
}

func TestAuditHoldsNoSecrets(t *testing.T) {
	path := t.TempDir() + "/audit/agent.log"
	fa, err := tools.NewFileAuditor(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = fa.Close() })
	e := setup(t, func(o *tools.Options) { o.Writes, o.Auditor = true, fa }, []string{"east"})
	e.cl["east"].Add(secret("default", "db", map[string]string{"password": "hunter2"}))

	e.call("get_resource", map[string]any{"cluster": "east", "resource": "secrets", "name": "db", "namespace": "default"})
	e.call("scale", map[string]any{"cluster": "mars", "resource": "deploy", "name": "api", "namespace": "default", "replicas": 3})
	e.answer = nil
	e.call("patch_resource", map[string]any{"cluster": "east", "resource": "secrets", "name": "db", "namespace": "default", "patch": `{"stringData":{"password":"hunter9"}}`})

	raw := readFile(t, path)
	for _, leak := range []string{"hunter2", "hunter9", b64("hunter2")} {
		assert.NotContains(t, raw, leak)
	}
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	assert.Len(t, lines, 3, "one line per call, refusals included")
	assert.Contains(t, lines[1], `"outcome":"refused"`)
	assert.Contains(t, lines[2], `"decision":"approved"`)
	assert.Contains(t, lines[0], `"argsDigest"`)
	assert.Equal(t, 0o600, int(statMode(t, path)))
}
