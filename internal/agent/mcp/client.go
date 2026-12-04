// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/slogs"
)

const (
	initTimeout = 10 * time.Second
	// maxPages and maxTools bound what a server may list.
	maxPages = 20
	maxTools = 1000
	// stderrLine is the longest line of a server's stderr kept in the log.
	stderrLine = 4096
	closeGrace = 2 * time.Second
)

// baseEnv is what a server process inherits of ours. Notably not the key of the model.
var baseEnv = []string{"PATH", "HOME", "USER", "LANG", "TMPDIR", "SystemRoot", "USERPROFILE"}

// Client uses the tools of a server. It implements agent.ToolSet; the names of
// the tools are the server's own.
type Client struct {
	name    string
	t       Transport
	timeout time.Duration

	nextID atomic.Int64

	mx      sync.Mutex
	pending map[string]chan *message
	specs   []agent.ToolSpec
	err     error
	failed  chan struct{}

	// shutdown ends the process of a spawned server.
	shutdown func()
}

var _ agent.ToolSet = (*Client)(nil)

// NewClient initializes a session over t and lists the tools of the server.
// The name is what to call the server in logs and errors.
func NewClient(ctx context.Context, name string, t Transport, callTimeout time.Duration) (*Client, error) {
	if callTimeout <= 0 {
		callTimeout = config.DefaultMCPServerTimeout
	}
	c := &Client{name: name, t: t, timeout: callTimeout, pending: make(map[string]chan *message), failed: make(chan struct{})}
	go c.read()

	ictx, cancel := context.WithTimeout(ctx, initTimeout)
	defer cancel()
	if err := c.initialize(ictx); err != nil {
		_ = c.Close()

		return nil, err
	}
	specs, err := c.listTools(ictx)
	if err != nil {
		_ = c.Close()

		return nil, err
	}
	c.specs = specs

	return c, nil
}

// Spawn starts the server a configuration describes and uses its tools. The
// process gets a minimal environment, and what it writes on stderr goes to the log.
func Spawn(ctx context.Context, cfg *config.MCPServer) (*Client, error) {
	// The process outlives the call that starts it: only Close ends it.
	pctx, kill := context.WithCancel(context.WithoutCancel(ctx))
	cmd := exec.CommandContext(pctx, cfg.Command, cfg.Args...)
	cmd.Env = serverEnv(cfg)
	cmd.WaitDelay = closeGrace

	stdin, err := cmd.StdinPipe()
	if err != nil {
		kill()
		return nil, fmt.Errorf("server %s: %w", cfg.Name, err)
	}
	// Plain pipes, so that Wait lets the process finish writing before it closes them.
	outR, outW := io.Pipe()
	errR, errW := io.Pipe()
	cmd.Stdout, cmd.Stderr = outW, errW
	if err = cmd.Start(); err != nil {
		kill()
		return nil, fmt.Errorf("server %s: unable to start %s: %w", cfg.Name, cfg.Command, err)
	}
	go logLines(cfg.Name, errR)

	waited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		_ = outW.Close()
		_ = errW.Close()
		close(waited)
	}()

	c, err := NewClient(ctx, cfg.Name, NewStdio(outR, stdin, stdin), cfg.CallTimeout())
	if err != nil {
		kill()
		<-waited

		return nil, err
	}
	c.shutdown = func() {
		select {
		case <-waited:
		case <-time.After(closeGrace):
			kill()
			<-waited
		}
		kill()
	}
	go func() {
		<-waited
		c.fail(fmt.Errorf("the server process exited"))
	}()

	return c, nil
}

// serverEnv is the environment of a server process.
func serverEnv(cfg *config.MCPServer) []string {
	env := make([]string, 0, len(baseEnv)+len(cfg.Env)+len(cfg.PassEnv))
	for _, k := range baseEnv {
		if v, ok := os.LookupEnv(k); ok {
			env = append(env, k+"="+v)
		}
	}
	for _, k := range cfg.PassEnv {
		if v, ok := os.LookupEnv(k); ok {
			env = append(env, k+"="+v)
		}
	}
	for k, v := range cfg.Env {
		env = append(env, k+"="+v)
	}

	return env
}

// logLines sends what a server writes on stderr to the log.
func logLines(server string, r io.Reader) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 4096), stderrLine)
	for sc.Scan() {
		slog.Debug("MCP server output", slogs.Server, server, slogs.Message, sc.Text())
	}
	_, _ = io.Copy(io.Discard, r)
}

// Name returns the name of the server.
func (c *Client) Name() string { return c.name }

// Done is closed once the server can no longer be used.
func (c *Client) Done() <-chan struct{} { return c.failed }

// Err returns why the server can no longer be used, or nil.
func (c *Client) Err() error {
	c.mx.Lock()
	defer c.mx.Unlock()

	return c.err
}

// fail ends the session: pending requests are answered with err.
func (c *Client) fail(err error) {
	c.mx.Lock()
	if c.err != nil {
		c.mx.Unlock()
		return
	}
	c.err = err
	pending := c.pending
	c.pending = make(map[string]chan *message)
	close(c.failed)
	c.mx.Unlock()

	for _, ch := range pending {
		close(ch)
	}
}

// read serves the messages of the server until it goes away.
func (c *Client) read() {
	for {
		raw, err := c.t.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = errors.New("the server closed the connection")
			}
			c.fail(err)

			return
		}
		var m message
		if json.Unmarshal(raw, &m) != nil {
			continue
		}
		switch {
		case m.isResponse():
			c.mx.Lock()
			ch := c.pending[idKey(m.ID)]
			delete(c.pending, idKey(m.ID))
			c.mx.Unlock()
			if ch != nil {
				ch <- &m
			}
		case m.isRequest():
			// Answered on the side: the read loop must never wait on a write.
			go c.serverRequest(&m)
		}
	}
}

// serverRequest answers what a server asks of its client: it can be pinged, nothing else.
func (c *Client) serverRequest(m *message) {
	ans := newError(m.ID, CodeMethodNotFound, "method not found: "+m.Method)
	if m.Method == methodPing {
		ans, _ = newResponse(m.ID, struct{}{})
	}
	if out, err := json.Marshal(ans); err == nil {
		_ = c.t.Write(out)
	}
}

// rpc sends a request and waits for its answer. If ctx ends first, the server
// is told to stop working on it.
func (c *Client) rpc(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := c.nextID.Add(1)
	rawID := json.RawMessage(fmt.Sprint(id))
	rawParams, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	ch := make(chan *message, 1)
	c.mx.Lock()
	if c.err != nil {
		failure := c.err
		c.mx.Unlock()

		return nil, failure
	}
	c.pending[idKey(rawID)] = ch
	c.mx.Unlock()

	out, err := json.Marshal(&message{JSONRPC: jsonrpcVersion, ID: rawID, Method: method, Params: rawParams})
	if err != nil {
		return nil, err
	}
	if err := c.t.Write(out); err != nil {
		c.forget(rawID)

		return nil, err
	}

	select {
	case m, ok := <-ch:
		if !ok {
			return nil, c.Err()
		}
		if m.Error != nil {
			return nil, m.Error
		}

		return m.Result, nil
	case <-ctx.Done():
		c.forget(rawID)
		c.notify(methodCancelled, cancelParams{RequestID: rawID, Reason: ctx.Err().Error()})

		return nil, ctx.Err()
	}
}

func (c *Client) forget(id json.RawMessage) {
	c.mx.Lock()
	delete(c.pending, idKey(id))
	c.mx.Unlock()
}

func (c *Client) notify(method string, params any) {
	raw, err := json.Marshal(params)
	if err != nil {
		return
	}
	out, err := json.Marshal(&message{JSONRPC: jsonrpcVersion, Method: method, Params: raw})
	if err != nil {
		return
	}
	_ = c.t.Write(out)
}

func (c *Client) initialize(ctx context.Context) error {
	raw, err := c.rpc(ctx, methodInitialize, map[string]any{
		"protocolVersion": protocolVersions[0],
		"capabilities":    map[string]any{},
		"clientInfo":      Implementation{Name: "k9s"},
	})
	if err != nil {
		return fmt.Errorf("server %s: initialize: %w", c.name, err)
	}
	var res initializeResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return fmt.Errorf("server %s: initialize: %w", c.name, err)
	}
	if !supported(res.ProtocolVersion) {
		return fmt.Errorf("server %s: speaks protocol version %q, which is not supported", c.name, res.ProtocolVersion)
	}
	c.notify(methodInitialized, struct{}{})

	return nil
}

func (c *Client) listTools(ctx context.Context) ([]agent.ToolSpec, error) {
	var (
		specs  []agent.ToolSpec
		cursor string
	)
	for range maxPages {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		raw, err := c.rpc(ctx, methodToolsList, params)
		if err != nil {
			return nil, fmt.Errorf("server %s: tools/list: %w", c.name, err)
		}
		var page listResult
		if err := json.Unmarshal(raw, &page); err != nil {
			return nil, fmt.Errorf("server %s: tools/list: %w", c.name, err)
		}
		for i := range page.Tools {
			specs = append(specs, specOf(&page.Tools[i]))
		}
		if len(specs) > maxTools {
			return nil, fmt.Errorf("server %s lists more than %d tools", c.name, maxTools)
		}
		if cursor = page.NextCursor; cursor == "" {
			return specs, nil
		}
	}

	return nil, fmt.Errorf("server %s: tools/list does not end", c.name)
}

// specOf maps a tool of a server. A tool that does not say it only reads is
// taken to change something.
func specOf(t *toolDef) agent.ToolSpec {
	readOnly := t.Annotations != nil && t.Annotations.ReadOnlyHint != nil && *t.Annotations.ReadOnlyHint
	schema := t.InputSchema
	if len(schema) == 0 {
		schema = json.RawMessage(`{"type":"object"}`)
	}

	return agent.ToolSpec{Name: t.Name, Description: t.Description, InputSchema: schema, Mutating: !readOnly}
}

// Specs implements agent.ToolSet.
func (c *Client) Specs() []agent.ToolSpec {
	c.mx.Lock()
	defer c.mx.Unlock()

	return append([]agent.ToolSpec(nil), c.specs...)
}

// Describe implements agent.ToolSet.
func (c *Client) Describe(call agent.ToolCall) agent.Action {
	act := agent.Action{Verb: call.Name}
	for _, sp := range c.Specs() {
		if sp.Name == call.Name {
			act.Mutating = sp.Mutating
		}
	}

	return act
}

// Call implements agent.ToolSet.
func (c *Client) Call(ctx context.Context, call agent.ToolCall) agent.ToolResult {
	if err := c.Err(); err != nil {
		return agent.ToolResult{Text: fmt.Sprintf("server %s is not available: %v", c.name, err), IsError: true}
	}
	args := call.Args
	if len(bytes.TrimSpace(args)) == 0 {
		args = json.RawMessage("{}")
	}
	cctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	raw, err := c.rpc(cctx, methodToolsCall, callParams{Name: call.Name, Arguments: args})
	switch {
	case err == nil:
	case ctx.Err() != nil:
		return agent.ToolResult{Text: "canceled", IsError: true}
	case errors.Is(err, context.DeadlineExceeded):
		return agent.ToolResult{Text: fmt.Sprintf("server %s did not answer within %s", c.name, c.timeout), IsError: true}
	default:
		return agent.ToolResult{Text: fmt.Sprintf("server %s: %v", c.name, err), IsError: true}
	}

	var res struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return agent.ToolResult{Text: fmt.Sprintf("server %s sent an unreadable result: %v", c.name, err), IsError: true}
	}
	parts := make([]string, 0, len(res.Content))
	for _, b := range res.Content {
		if b.Type == "text" {
			parts = append(parts, b.Text)
		} else {
			parts = append(parts, fmt.Sprintf("[%s content left out]", b.Type))
		}
	}

	return agent.ToolResult{Text: strings.Join(parts, "\n"), IsError: res.IsError}
}

// Close ends the session and the server process, if we started it.
func (c *Client) Close() error {
	err := c.t.Close()
	c.fail(errors.New("closed"))
	if c.shutdown != nil {
		c.shutdown()
	}

	return err
}
