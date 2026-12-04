// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package mcp_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/agent/mcp"
	"github.com/derailed/k9s/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const envServer = "K9S_TEST_MCP_SERVER"

// TestMain lets the test binary act as an MCP server over its own stdio: the
// subprocess tests start it again.
func TestMain(m *testing.M) {
	if os.Getenv(envServer) != "" {
		fmt.Fprintln(os.Stderr, "a line the server writes on stderr")
		ts := &agenttest.ToolSet{
			Tools: []agent.ToolSpec{
				{Name: "env", Description: "Read an environment variable.", InputSchema: json.RawMessage(`{"type":"object"}`)},
				{Name: "bye", Description: "Exit.", InputSchema: json.RawMessage(`{"type":"object"}`), Mutating: true},
			},
			Fn: func(_ context.Context, c agent.ToolCall) agent.ToolResult {
				switch c.Name {
				case "bye":
					os.Exit(3)
				default:
					var a struct{ Name string }
					_ = json.Unmarshal(c.Args, &a)

					return agent.ToolResult{Text: os.Getenv(a.Name)}
				}

				return agent.ToolResult{}
			},
		}
		err := mcp.Serve(context.Background(), ts, mcp.NewStdio(os.Stdin, os.Stdout), mcp.Implementation{Name: "sub", Version: "1"})
		if err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func schema(props string) json.RawMessage {
	return json.RawMessage(`{"type":"object","properties":{` + props + `}}`)
}

func thingTools() *agenttest.ToolSet {
	return &agenttest.ToolSet{
		Tools: []agent.ToolSpec{
			{Name: "look", Description: "Look at a thing.", InputSchema: schema(`"what":{"type":"string"}`)},
			{Name: "change", Description: "Change a thing.", InputSchema: json.RawMessage(`{"type":"object"}`), Mutating: true},
		},
		Fn: func(_ context.Context, c agent.ToolCall) agent.ToolResult {
			if c.Name == "change" {
				return agent.ToolResult{Text: "refused: read-only", IsError: true}
			}
			var a struct{ What string }
			_ = json.Unmarshal(c.Args, &a)

			return agent.ToolResult{Text: "you looked at " + a.What}
		},
	}
}

// serve runs a server over a pipe and returns the client's end.
func serve(t *testing.T, ts agent.ToolSet, mod func(*mcp.Server)) mcp.Transport {
	t.Helper()

	cli, srv := mcp.Pipe()
	s := mcp.NewServer(ts, mcp.Implementation{Name: "k9s", Version: "test"})
	if mod != nil {
		mod(s)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.Serve(ctx, srv)
	}()
	t.Cleanup(func() {
		_ = cli.Close()
		<-done
		cancel()
	})

	return cli
}

// recv reads one message with a deadline.
func recv(t *testing.T, tr mcp.Transport) []byte {
	t.Helper()

	type result struct {
		raw []byte
		err error
	}
	ch := make(chan result, 1)
	go func() {
		raw, err := tr.Read()
		ch <- result{raw, err}
	}()
	select {
	case r := <-ch:
		require.NoError(t, r.err)

		return r.raw
	case <-time.After(5 * time.Second):
		t.Fatal("no message")

		return nil
	}
}

// TestGoldenSession replays a recorded conversation: lines starting with > are
// sent by the client, lines starting with < are what the server must answer.
func TestGoldenSession(t *testing.T) {
	f, err := os.Open("testdata/session.jsonl")
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })

	tr := serve(t, thingTools(), nil)
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<16), 1<<20)
	for n := 1; sc.Scan(); n++ {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "> "):
			require.NoError(t, tr.Write([]byte(line[2:])), "line %d", n)
		case strings.HasPrefix(line, "< "):
			assert.JSONEq(t, line[2:], string(recv(t, tr)), "line %d", n)
		default:
			t.Fatalf("line %d: a transcript line starts with > or <", n)
		}
	}
	require.NoError(t, sc.Err())
}

func TestVersionNegotiation(t *testing.T) {
	for _, tc := range []struct{ asked, want string }{
		{"2024-11-05", "2024-11-05"},
		{"2025-06-18", "2025-06-18"},
		{"2025-11-25", "2025-11-25"},
		{"1999-01-01", "2025-11-25"},
		{"", "2025-11-25"},
	} {
		tr := serve(t, thingTools(), nil)
		req := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":%q,"clientInfo":{"name":"x"}}}`, tc.asked)
		require.NoError(t, tr.Write([]byte(req)))
		var res struct {
			Result struct {
				ProtocolVersion string `json:"protocolVersion"`
			} `json:"result"`
		}
		require.NoError(t, json.Unmarshal(recv(t, tr), &res))
		assert.Equal(t, tc.want, res.Result.ProtocolVersion, tc.asked)
	}
}

func TestServerTellsWhoTheClientIs(t *testing.T) {
	got := make(chan mcp.Implementation, 1)
	tr := serve(t, thingTools(), func(s *mcp.Server) {
		s.OnClient = func(i mcp.Implementation) { got <- i }
		s.Instructions = "start with list_clusters"
	})
	require.NoError(t, tr.Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","clientInfo":{"name":"claude-desktop","version":"9"}}}`)))
	raw := recv(t, tr)
	assert.Equal(t, mcp.Implementation{Name: "claude-desktop", Version: "9"}, <-got)
	assert.Contains(t, string(raw), `"instructions":"start with list_clusters"`)
}

func TestListPages(t *testing.T) {
	ts := &agenttest.ToolSet{}
	for i := range 120 {
		ts.Tools = append(ts.Tools, agent.ToolSpec{Name: fmt.Sprintf("tool-%03d", i)})
	}
	tr := serve(t, ts, nil)

	var names []string
	cursor, pages := "", 0
	for {
		params := "{}"
		if cursor != "" {
			params = fmt.Sprintf(`{"cursor":%q}`, cursor)
		}
		require.NoError(t, tr.Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list","params":`+params+`}`)))
		var res struct {
			Result struct {
				Tools      []struct{ Name string } `json:"tools"`
				NextCursor string                  `json:"nextCursor"`
			} `json:"result"`
		}
		require.NoError(t, json.Unmarshal(recv(t, tr), &res))
		for _, tl := range res.Result.Tools {
			names = append(names, tl.Name)
		}
		pages++
		if cursor = res.Result.NextCursor; cursor == "" {
			break
		}
	}
	assert.Equal(t, 3, pages)
	assert.Len(t, names, 120)
	assert.Equal(t, "tool-119", names[119])
}

func TestCancellation(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	ts := &agenttest.ToolSet{
		Tools: []agent.ToolSpec{{Name: "slow"}},
		Fn: func(ctx context.Context, _ agent.ToolCall) agent.ToolResult {
			close(started)
			<-ctx.Done()
			close(canceled)

			return agent.ToolResult{Text: "late", IsError: true}
		},
	}
	tr := serve(t, ts, nil)

	require.NoError(t, tr.Write([]byte(`{"jsonrpc":"2.0","id":"a","method":"tools/call","params":{"name":"slow"}}`)))
	<-started
	require.NoError(t, tr.Write([]byte(`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"a","reason":"user"}}`))) //nolint:misspell // the name the protocol gives it.
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("the call was not canceled")
	}

	// A canceled request gets no answer: the next message is the ping's.
	require.NoError(t, tr.Write([]byte(`{"jsonrpc":"2.0","id":2,"method":"ping"}`)))
	assert.JSONEq(t, `{"jsonrpc":"2.0","id":2,"result":{}}`, string(recv(t, tr)))
}

func TestPingIsAnsweredDuringACall(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{})
	ts := &agenttest.ToolSet{
		Tools: []agent.ToolSpec{{Name: "slow"}},
		Fn: func(ctx context.Context, _ agent.ToolCall) agent.ToolResult {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
			}

			return agent.ToolResult{Text: "done"}
		},
	}
	tr := serve(t, ts, nil)
	require.NoError(t, tr.Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"slow"}}`)))
	<-started
	require.NoError(t, tr.Write([]byte(`{"jsonrpc":"2.0","id":2,"method":"ping"}`)))
	assert.JSONEq(t, `{"jsonrpc":"2.0","id":2,"result":{}}`, string(recv(t, tr)))
	close(release)
	assert.Contains(t, string(recv(t, tr)), `"text":"done"`)
}

func TestServerEndsWhenTheClientLeaves(t *testing.T) {
	cli, srv := mcp.Pipe()
	done := make(chan error, 1)
	go func() { done <- mcp.Serve(context.Background(), thingTools(), srv, mcp.Implementation{Name: "k9s"}) }()
	require.NoError(t, cli.Close())
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the server did not end")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cli, srv = mcp.Pipe()
	t.Cleanup(func() { _ = cli.Close() })
	go func() { done <- mcp.Serve(ctx, thingTools(), srv, mcp.Implementation{Name: "k9s"}) }()
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("the server did not end")
	}
}

func TestClientAndServerOverAPipe(t *testing.T) {
	cli, srv := mcp.Pipe()
	ts := thingTools()
	go func() { _ = mcp.Serve(context.Background(), ts, srv, mcp.Implementation{Name: "k9s"}) }()

	c, err := mcp.NewClient(context.Background(), "things", cli, time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	specs := c.Specs()
	require.Len(t, specs, 2)
	assert.Equal(t, "look", specs[0].Name)
	assert.False(t, specs[0].Mutating, "readOnlyHint travels")
	assert.Equal(t, "change", specs[1].Name)
	assert.True(t, specs[1].Mutating, "destructive tools are mutating")
	assert.JSONEq(t, `{"type":"object","properties":{"what":{"type":"string"}}}`, string(specs[0].InputSchema))
	assert.True(t, c.Describe(agent.ToolCall{Name: "change"}).Mutating)
	assert.False(t, c.Describe(agent.ToolCall{Name: "look"}).Mutating)

	res := c.Call(context.Background(), agent.ToolCall{Name: "look", Args: json.RawMessage(`{"what":"sea"}`)})
	assert.Equal(t, "you looked at sea", res.Text)
	assert.False(t, res.IsError)

	res = c.Call(context.Background(), agent.ToolCall{Name: "change"})
	assert.True(t, res.IsError)
	assert.Equal(t, "refused: read-only", res.Text)

	res = c.Call(context.Background(), agent.ToolCall{Name: "nope"})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "unknown tool")
	assert.Contains(t, res.Text, "things")
}

func TestClientCancelsAndTimesOut(t *testing.T) {
	var (
		mx       sync.Mutex
		canceled bool
	)
	started := make(chan struct{}, 2)
	ts := &agenttest.ToolSet{
		Tools: []agent.ToolSpec{{Name: "slow"}},
		Fn: func(ctx context.Context, _ agent.ToolCall) agent.ToolResult {
			started <- struct{}{}
			<-ctx.Done()
			mx.Lock()
			canceled = true
			mx.Unlock()

			return agent.ToolResult{}
		},
	}
	cli, srv := mcp.Pipe()
	go func() { _ = mcp.Serve(context.Background(), ts, srv, mcp.Implementation{Name: "k9s"}) }()
	c, err := mcp.NewClient(context.Background(), "slowpoke", cli, 300*time.Millisecond)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan agent.ToolResult, 1)
	go func() { done <- c.Call(ctx, agent.ToolCall{Name: "slow"}) }()
	<-started
	cancel()
	res := <-done
	assert.True(t, res.IsError)
	assert.Equal(t, "canceled", res.Text)
	assert.Eventually(t, func() bool {
		mx.Lock()
		defer mx.Unlock()

		return canceled
	}, 5*time.Second, 10*time.Millisecond, "the server was told to stop")

	res = c.Call(context.Background(), agent.ToolCall{Name: "slow"})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "did not answer within")
	assert.Contains(t, res.Text, "slowpoke")
}

func TestClientNoticesAServerThatGoesAway(t *testing.T) {
	cli, srv := mcp.Pipe()
	ctx, stop := context.WithCancel(context.Background())
	go func() { _ = mcp.Serve(ctx, thingTools(), srv, mcp.Implementation{Name: "k9s"}) }()
	c, err := mcp.NewClient(context.Background(), "mortal", cli, time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.NoError(t, c.Err())

	stop()
	require.Eventually(t, func() bool { return c.Err() != nil }, 5*time.Second, 10*time.Millisecond)
	res := c.Call(context.Background(), agent.ToolCall{Name: "look"})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "mortal")
	assert.Contains(t, res.Text, "not available")
}

func TestClientRejectsAnUnknownProtocol(t *testing.T) {
	cli, srv := mcp.Pipe()
	go func() {
		raw, _ := srv.Read()
		var m struct {
			ID json.RawMessage `json:"id"`
		}
		_ = json.Unmarshal(raw, &m)
		_ = srv.Write([]byte(`{"jsonrpc":"2.0","id":` + string(m.ID) + `,"result":{"protocolVersion":"1999-01-01","capabilities":{},"serverInfo":{"name":"old"}}}`))
	}()
	_, err := mcp.NewClient(context.Background(), "old", cli, time.Second)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not supported")
}

func TestClientAnswersAServersPing(t *testing.T) {
	cli, srv := mcp.Pipe()
	got := make(chan []byte, 3)
	go func() {
		for {
			raw, err := srv.Read()
			if err != nil {
				return
			}
			var m struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			_ = json.Unmarshal(raw, &m)
			switch m.Method {
			case "initialize":
				_ = srv.Write([]byte(`{"jsonrpc":"2.0","id":` + string(m.ID) + `,"result":{"protocolVersion":"2025-06-18","capabilities":{},"serverInfo":{"name":"x"}}}`))
				_ = srv.Write([]byte(`{"jsonrpc":"2.0","id":"p","method":"ping"}`))
				_ = srv.Write([]byte(`{"jsonrpc":"2.0","id":"s","method":"sampling/createMessage"}`))
			case "tools/list":
				_ = srv.Write([]byte(`{"jsonrpc":"2.0","id":` + string(m.ID) + `,"result":{"tools":[]}}`))
			default:
				got <- raw
			}
		}
	}()
	c, err := mcp.NewClient(context.Background(), "x", cli, time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	var all []string
	for range 3 {
		select {
		case raw := <-got:
			all = append(all, string(raw))
		case <-time.After(5 * time.Second):
			t.Fatal("missing message")
		}
	}
	joined := strings.Join(all, "\n")
	assert.Contains(t, joined, `"id":"p","result":{}`)
	assert.Contains(t, joined, `"id":"s","error":{"code":-32601`)
	assert.Contains(t, joined, `notifications/initialized`)
}

func serverConfig(name string) *config.MCPServer {
	return &config.MCPServer{
		Name: name, Command: os.Args[0], Args: []string{"-test.run=^$"},
		Env:     map[string]string{envServer: "1", "FROM_CONFIG": "configured"},
		PassEnv: []string{"PASSED_THROUGH"},
		Timeout: "10s",
	}
}

func TestSpawnRunsAServerWithAMinimalEnvironment(t *testing.T) {
	t.Setenv("LLM_API_KEY", "sk-must-not-leak")
	t.Setenv("PASSED_THROUGH", "yes")

	c, err := mcp.Spawn(context.Background(), serverConfig("sub"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	require.Len(t, c.Specs(), 2)
	read := func(name string) string {
		res := c.Call(context.Background(), agent.ToolCall{Name: "env", Args: json.RawMessage(fmt.Sprintf(`{"Name":%q}`, name))})
		require.False(t, res.IsError, res.Text)

		return res.Text
	}
	assert.Empty(t, read("LLM_API_KEY"), "the key of the model is never handed down")
	assert.Equal(t, "yes", read("PASSED_THROUGH"))
	assert.Equal(t, "configured", read("FROM_CONFIG"))
	assert.NotEmpty(t, read("PATH"))
}

func TestSpawnNoticesAServerThatDies(t *testing.T) {
	c, err := mcp.Spawn(context.Background(), serverConfig("fragile"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	res := c.Call(context.Background(), agent.ToolCall{Name: "bye"})
	assert.True(t, res.IsError)
	require.Eventually(t, func() bool { return c.Err() != nil }, 5*time.Second, 10*time.Millisecond)
	res = c.Call(context.Background(), agent.ToolCall{Name: "env"})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "fragile")
}

func TestSpawnFailures(t *testing.T) {
	_, err := mcp.Spawn(context.Background(), &config.MCPServer{Name: "ghost", Command: "/no/such/program"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ghost")

	_, err = mcp.Spawn(context.Background(), &config.MCPServer{Name: "mute", Command: "cat", Args: []string{"/dev/null"}})
	require.Error(t, err, "a process that never speaks")
}

func TestTransport(t *testing.T) {
	a, b := mcp.Pipe()
	t.Cleanup(func() { _ = a.Close() })

	big := `{"x":"` + strings.Repeat("y", 3<<20) + `"}`
	go func() {
		_ = a.Write([]byte(big))
	}()
	assert.Equal(t, big, string(recv(t, b)), "large messages go through")

	require.Error(t, a.Write([]byte("two\nlines")))

	r := strings.NewReader("\n\n{\"a\":1}\n   \n{\"b\":2}")
	tr := mcp.NewStdio(r, io.Discard)
	first, err := tr.Read()
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":1}`, string(first))
	second, err := tr.Read()
	require.NoError(t, err)
	assert.JSONEq(t, `{"b":2}`, string(second), "the last line needs no newline")
	_, err = tr.Read()
	require.ErrorIs(t, err, io.EOF)

	require.NoError(t, a.Close())
	_, err = b.Read()
	require.ErrorIs(t, err, io.EOF)
	require.Error(t, b.Write([]byte("{}")), "the peer is gone")
}
