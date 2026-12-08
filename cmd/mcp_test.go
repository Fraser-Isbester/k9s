// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package cmd

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const envRunMain = "K9S_TEST_RUN_MAIN"

// TestMain lets the test binary be the k9s program of the subprocess tests.
func TestMain(m *testing.M) {
	if args := os.Getenv(envRunMain); args != "" {
		os.Args = append([]string{"k9s"}, strings.Split(args, "\n")...)
		Execute()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type mcpProc struct {
	t      *testing.T
	cmd    *exec.Cmd
	in     *json.Encoder
	out    *bufio.Scanner
	stdin  interface{ Close() error }
	stderr *syncBuffer
	audit  string
	id     int
}

// syncBuffer collects what the subprocess writes while the test reads it.
type syncBuffer struct {
	mx  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mx.Lock()
	defer b.mx.Unlock()

	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mx.Lock()
	defer b.mx.Unlock()

	return b.buf.String()
}

func startMCP(t *testing.T, kubeconfig string, extra ...string) *mcpProc {
	t.Helper()

	dir := t.TempDir()
	audit := filepath.Join(dir, "audit.log")
	args := append([]string{"mcp", "--kubeconfig", kubeconfig, "--audit-log", audit}, extra...)
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^$") //nolint:gosec // the test runs its own binary.
	cmd.Env = append(os.Environ(),
		envRunMain+"="+strings.Join(args, "\n"),
		"K9S_CONFIG_DIR="+filepath.Join(dir, "config"),
		"K9S_LOGS_DIR="+filepath.Join(dir, "logs"),
		"KUBECACHEDIR="+filepath.Join(dir, "cache"),
	)
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	p := &mcpProc{t: t, cmd: cmd, in: json.NewEncoder(stdin), out: bufio.NewScanner(stdout), stdin: stdin, stderr: &syncBuffer{}, audit: audit}
	p.out.Buffer(nil, 4<<20)
	cmd.Stderr = p.stderr
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = stdin.Close()
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
	})

	return p
}

// call sends a request and returns its result, failing on any line of stdout
// that is not JSON-RPC.
func (p *mcpProc) call(method string, params any) map[string]any {
	p.t.Helper()

	p.id++
	require.NoError(p.t, p.in.Encode(map[string]any{"jsonrpc": "2.0", "id": p.id, "method": method, "params": params}))
	done := make(chan map[string]any, 1)
	go func() {
		if !p.out.Scan() {
			done <- nil
			return
		}
		var m map[string]any
		if err := json.Unmarshal(p.out.Bytes(), &m); err != nil {
			done <- map[string]any{"notJSON": p.out.Text()}
			return
		}
		done <- m
	}()
	select {
	case m := <-done:
		require.NotNil(p.t, m, "the server closed stdout: %s", p.stderr.String())
		require.NotContains(p.t, m, "notJSON", "stdout carries only the protocol")
		assert.Equal(p.t, "2.0", m["jsonrpc"])
		assert.EqualValues(p.t, p.id, m["id"])

		return m
	case <-time.After(60 * time.Second):
		p.t.Fatalf("no answer to %s: %s", method, p.stderr.String())

		return nil
	}
}

func (p *mcpProc) init() map[string]any {
	p.t.Helper()

	res := p.call("initialize", map[string]any{
		"protocolVersion": "2025-06-18", "capabilities": map[string]any{},
		"clientInfo": map[string]any{"name": "test-client", "version": "1"},
	})
	require.NoError(p.t, p.in.Encode(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"}))

	return res["result"].(map[string]any)
}

func (p *mcpProc) toolNames() []string {
	p.t.Helper()

	res := p.call("tools/list", map[string]any{})["result"].(map[string]any)
	var names []string
	for _, tl := range res["tools"].([]any) {
		names = append(names, tl.(map[string]any)["name"].(string))
	}

	return names
}

// tool calls a tool and returns its text and whether it failed.
func (p *mcpProc) tool(name string, args map[string]any) (string, bool) {
	p.t.Helper()

	m := p.call("tools/call", map[string]any{"name": name, "arguments": args})
	require.NotContains(p.t, m, "error", "%v", m["error"])
	res := m["result"].(map[string]any)
	var sb strings.Builder
	for _, c := range res["content"].([]any) {
		sb.WriteString(c.(map[string]any)["text"].(string))
	}
	failed, _ := res["isError"].(bool)

	return sb.String(), failed
}

func fakeFleet(t *testing.T, names ...string) string {
	t.Helper()

	var cc []*fakecluster.Cluster
	for _, n := range names {
		c := fakecluster.New(t, fakecluster.Options{Name: n})
		c.Add(fakecluster.Pod("default", "web-"+n))
		d := fakecluster.NewObject("apps/v1", "Deployment", "default", "api")
		_ = unstructured.SetNestedField(d.Object, int64(2), "spec", "replicas")
		_ = unstructured.SetNestedSlice(d.Object, []any{map[string]any{"name": "api", "image": "api:1"}}, "spec", "template", "spec", "containers")
		c.Add(d)
		cc = append(cc, c)
	}

	return fakecluster.Kubeconfig(t, cc...)
}

func TestMCPServesReadToolsOverStdio(t *testing.T) {
	p := startMCP(t, fakeFleet(t, "east", "west", "north"), "--contexts", "east,west")

	init := p.init()
	assert.Equal(t, "k9s", init["serverInfo"].(map[string]any)["name"])
	assert.Contains(t, init["instructions"], "list_clusters")

	names := p.toolNames()
	assert.Contains(t, names, "list_clusters")
	assert.Contains(t, names, "list_resources")
	for _, w := range []string{"apply_manifest", "delete_resource", "scale", "restart", "patch_resource", "exec", "current_view"} {
		assert.NotContains(t, names, w, "no change is possible without --allow-writes")
	}

	text, failed := p.tool("list_clusters", map[string]any{})
	require.False(t, failed, text)
	assert.Contains(t, text, "east")
	assert.Contains(t, text, "west")
	assert.NotContains(t, text, "north", "only the clusters asked for are served")

	text, failed = p.tool("list_resources", map[string]any{"cluster": "west", "resource": "pods", "namespace": "default"})
	require.False(t, failed, text)
	assert.Contains(t, text, "web-west")
	assert.NotContains(t, text, "web-east")

	text, failed = p.tool("list_resources", map[string]any{"resource": "pods", "namespace": "default"})
	assert.True(t, failed, "a call without a cluster is refused")
	assert.Contains(t, text, "cluster")

	text, failed = p.tool("list_resources", map[string]any{"cluster": "north", "resource": "pods", "namespace": "default"})
	assert.True(t, failed, "a cluster that is not served is refused")
	assert.Contains(t, text, "north")
}

func TestMCPServesWithoutACurrentContext(t *testing.T) {
	kc := withCurrentContext(t, fakeFleet(t, "east", "west"), "")
	p := startMCP(t, kc, "--contexts", "west,east")
	p.init()

	text, failed := p.tool("list_clusters", map[string]any{})
	require.False(t, failed, text)
	assert.Contains(t, text, "east")
	assert.Contains(t, text, "west")

	text, failed = p.tool("list_resources", map[string]any{"cluster": "west", "resource": "pods", "namespace": "default"})
	require.False(t, failed, text)
	assert.Contains(t, text, "web-west")
}

func TestMCPWritesNeedTheContextToBeNamed(t *testing.T) {
	kc := fakeFleet(t, "east", "west")
	p := startMCP(t, kc, "--contexts", "east,west", "--allow-writes", "east", "--max-writes", "1")
	p.init()

	names := p.toolNames()
	assert.Contains(t, names, "scale")
	assert.Contains(t, names, "apply_manifest")
	assert.NotContains(t, names, "exec", "exec is listed on request only")

	scale := func(cluster string, n int) (string, bool) {
		return p.tool("scale", map[string]any{
			"cluster": cluster, "resource": "deploy", "name": "api", "namespace": "default", "replicas": n,
		})
	}

	text, failed := scale("west", 5)
	assert.True(t, failed, "west is served but not named by --allow-writes")
	assert.Contains(t, text, "west")

	text, failed = scale("east", 4)
	require.False(t, failed, text)

	text, failed = scale("east", 6)
	assert.True(t, failed, "the budget is one change")
	assert.Contains(t, text, "budget")

	raw, err := os.ReadFile(p.audit)
	require.NoError(t, err)
	log := string(raw)
	assert.Contains(t, log, `"source":"mcp:test-client"`)
	assert.Equal(t, 3, strings.Count(log, `"tool":"scale"`), "every attempt is audited, refusals too")
}

func TestMCPRefusesUnknownWriteContexts(t *testing.T) {
	kc := fakeFleet(t, "east", "west")
	for _, tc := range []struct{ flag, want string }{
		{"nowhere", "nowhere"},
		{"*", "patterns"},
		{"north", "north"},
	} {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^$") //nolint:gosec // the test runs its own binary.
		dir := t.TempDir()
		cmd.Env = append(os.Environ(),
			envRunMain+"="+strings.Join([]string{"mcp", "--kubeconfig", kc, "--contexts", "east", "--allow-writes", tc.flag, "--audit-log", filepath.Join(dir, "a.log")}, "\n"),
			"K9S_CONFIG_DIR="+filepath.Join(dir, "config"), "K9S_LOGS_DIR="+filepath.Join(dir, "logs"),
		)
		var stderr, stdout bytes.Buffer
		cmd.Stderr, cmd.Stdout = &stderr, &stdout
		err := cmd.Run()
		require.Error(t, err, "%s must fail at startup", tc.flag)
		assert.Contains(t, stderr.String(), tc.want)
		assert.Empty(t, stdout.String(), "a failed start writes nothing to the protocol stream")
	}
}
