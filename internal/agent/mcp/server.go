// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/slogs"
)

const (
	// listPage is how many tools a tools/list answer holds.
	listPage = 50
	// maxInFlight bounds the calls served at once.
	maxInFlight = 8
	cursorKey   = "o:"
)

// Server serves a tool set over a transport.
type Server struct {
	tools agent.ToolSet
	info  Implementation

	// Instructions are sent to the client when it initializes.
	Instructions string
	// OnClient, if set, is told who the client is once it initialized.
	OnClient func(Implementation)

	mx       sync.Mutex
	inflight map[string]context.CancelFunc
}

// NewServer returns a server of the tools.
func NewServer(ts agent.ToolSet, info Implementation) *Server {
	return &Server{tools: ts, info: info, inflight: make(map[string]context.CancelFunc)}
}

// Serve serves the tools over t until the client goes away or ctx ends. It
// closes t on its way out.
func Serve(ctx context.Context, ts agent.ToolSet, t Transport, info Implementation) error {
	return NewServer(ts, info).Serve(ctx, t)
}

type incoming struct {
	raw []byte
	err error
}

// Serve serves the tools over t until the client goes away or ctx ends. It
// closes t on its way out. It returns nil once the client closed its side.
func (s *Server) Serve(ctx context.Context, t Transport) error {
	defer func() { _ = t.Close() }()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	in := make(chan incoming)
	go func() {
		defer close(in)
		for {
			raw, err := t.Read()
			select {
			case in <- incoming{raw: raw, err: err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	var (
		wg  sync.WaitGroup
		sem = make(chan struct{}, maxInFlight)
	)
	defer wg.Wait()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case m, ok := <-in:
			if !ok {
				return nil
			}
			if m.err != nil {
				if errors.Is(m.err, io.EOF) {
					return nil
				}

				return m.err
			}
			s.handle(ctx, t, m.raw, &wg, sem)
		}
	}
}

// handle dispatches a message, or a batch of them.
func (s *Server) handle(ctx context.Context, t Transport, raw []byte, wg *sync.WaitGroup, sem chan struct{}) {
	if bytes.HasPrefix(raw, []byte("[")) {
		s.handleBatch(ctx, t, raw)
		return
	}
	var m message
	if err := json.Unmarshal(raw, &m); err != nil {
		s.send(t, newError(nil, CodeParse, "parse error"))
		return
	}
	switch {
	case m.isNotification():
		s.notification(&m)
	case m.isRequest():
		if m.Method == methodToolsCall {
			// Calls run on their own, so that a cancellation or a ping is
			// heard while one is under way.
			rctx, done := s.begin(ctx, m.ID)
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer done()
				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-rctx.Done():
					return
				}
				s.reply(ctx, rctx, t, &m)
			}()

			return
		}
		rctx, done := s.begin(ctx, m.ID)
		s.reply(ctx, rctx, t, &m)
		done()
	case m.isResponse():
		// A server that never asks has no use for answers.
	default:
		s.send(t, newError(m.ID, CodeInvalidRequest, "invalid request"))
	}
}

// handleBatch serves a JSON-RPC batch in order and answers with the batch of answers.
func (s *Server) handleBatch(ctx context.Context, t Transport, raw []byte) {
	var batch []json.RawMessage
	if err := json.Unmarshal(raw, &batch); err != nil || len(batch) == 0 {
		s.send(t, newError(nil, CodeInvalidRequest, "invalid batch"))
		return
	}
	var answers []*message
	for _, item := range batch {
		var m message
		if err := json.Unmarshal(item, &m); err != nil {
			answers = append(answers, newError(nil, CodeInvalidRequest, "invalid request"))
			continue
		}
		switch {
		case m.isNotification():
			s.notification(&m)
		case m.isRequest():
			answers = append(answers, s.answer(ctx, &m))
		}
	}
	if len(answers) == 0 {
		return
	}
	if out, err := json.Marshal(answers); err == nil {
		_ = t.Write(out)
	}
}

func (*Server) send(t Transport, m *message) {
	out, err := json.Marshal(m)
	if err != nil {
		slog.Error("Unable to encode an MCP answer", slogs.Error, err)
		return
	}
	if err := t.Write(out); err != nil {
		slog.Debug("Unable to write an MCP answer", slogs.Error, err)
	}
}

func (s *Server) notification(m *message) {
	if m.Method != methodCancelled {
		return
	}
	var p cancelParams
	if json.Unmarshal(m.Params, &p) != nil {
		return
	}
	s.mx.Lock()
	cancel := s.inflight[idKey(p.RequestID)]
	s.mx.Unlock()
	if cancel != nil {
		cancel()
	}
}

// idKey makes an id comparable: 7 and "7" are different ids.
func idKey(id json.RawMessage) string { return string(bytes.TrimSpace(id)) }

// begin registers a request, so that the client can withdraw it. The function
// it returns forgets the request.
func (s *Server) begin(ctx context.Context, id json.RawMessage) (rctx context.Context, done func()) {
	rctx, cancel := context.WithCancel(ctx)
	key := idKey(id)
	s.mx.Lock()
	s.inflight[key] = cancel
	s.mx.Unlock()

	return rctx, func() {
		s.mx.Lock()
		delete(s.inflight, key)
		s.mx.Unlock()
		cancel()
	}
}

// reply answers a request, unless the client withdrew it meanwhile.
func (s *Server) reply(ctx, rctx context.Context, t Transport, m *message) {
	ans := s.answer(rctx, m)
	if rctx.Err() != nil && ctx.Err() == nil {
		return
	}
	s.send(t, ans)
}

// answer computes the answer to a request.
func (s *Server) answer(ctx context.Context, m *message) *message {
	var (
		result any
		err    *Error
	)
	switch m.Method {
	case methodInitialize:
		result, err = s.initialize(m.Params)
	case methodPing:
		result = struct{}{}
	case methodToolsList:
		result, err = s.list(m.Params)
	case methodToolsCall:
		result, err = s.call(ctx, m.Params)
	default:
		err = &Error{Code: CodeMethodNotFound, Message: "method not found: " + m.Method}
	}
	if err != nil {
		return &message{JSONRPC: jsonrpcVersion, ID: m.ID, Error: err}
	}
	ans, mErr := newResponse(m.ID, result)
	if mErr != nil {
		return newError(m.ID, CodeInternal, "unable to encode the result")
	}

	return ans
}

func (s *Server) initialize(raw json.RawMessage) (any, *Error) {
	var p initializeParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, &Error{Code: CodeInvalidParams, Message: "invalid initialize parameters"}
		}
	}
	version := protocolVersions[0]
	if supported(p.ProtocolVersion) {
		version = p.ProtocolVersion
	}
	if s.OnClient != nil {
		s.OnClient(p.ClientInfo)
	}

	return initializeResult{
		ProtocolVersion: version,
		Capabilities:    map[string]any{"tools": map[string]any{"listChanged": false}},
		ServerInfo:      s.info,
		Instructions:    s.Instructions,
	}, nil
}

func (s *Server) list(raw json.RawMessage) (any, *Error) {
	var p struct {
		Cursor string `json:"cursor"`
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, &Error{Code: CodeInvalidParams, Message: "invalid list parameters"}
		}
	}
	start := 0
	if p.Cursor != "" {
		n, err := strconv.Atoi(strings.TrimPrefix(p.Cursor, cursorKey))
		if err != nil || !strings.HasPrefix(p.Cursor, cursorKey) || n < 0 {
			return nil, &Error{Code: CodeInvalidParams, Message: "invalid cursor"}
		}
		start = n
	}

	specs := s.tools.Specs()
	start = min(start, len(specs))
	end := min(start+listPage, len(specs))
	res := listResult{Tools: make([]toolDef, 0, end-start)}
	for _, sp := range specs[start:end] {
		res.Tools = append(res.Tools, toolOf(&sp))
	}
	if end < len(specs) {
		res.NextCursor = cursorKey + strconv.Itoa(end)
	}

	return res, nil
}

// toolOf describes a tool the way the protocol does. A tool that changes a
// cluster is marked destructive, so that clients ask their user first.
func toolOf(sp *agent.ToolSpec) toolDef {
	yes, no := true, false
	ann := &ToolAnnotations{ReadOnlyHint: &yes, DestructiveHint: &no, OpenWorldHint: &no}
	if sp.Mutating {
		ann.ReadOnlyHint, ann.DestructiveHint = &no, &yes
	}
	schema := sp.InputSchema
	if len(schema) == 0 {
		schema = json.RawMessage(`{"type":"object"}`)
	}

	return toolDef{Name: sp.Name, Description: sp.Description, InputSchema: schema, Annotations: ann}
}

func (s *Server) call(ctx context.Context, raw json.RawMessage) (any, *Error) {
	var p callParams
	if err := json.Unmarshal(raw, &p); err != nil || p.Name == "" {
		return nil, &Error{Code: CodeInvalidParams, Message: "tools/call needs a tool name"}
	}
	known := false
	for _, sp := range s.tools.Specs() {
		if sp.Name == p.Name {
			known = true
			break
		}
	}
	if !known {
		return nil, &Error{Code: CodeInvalidParams, Message: "unknown tool: " + p.Name}
	}
	args := p.Arguments
	if len(bytes.TrimSpace(args)) == 0 {
		args = json.RawMessage("{}")
	}

	res := s.tools.Call(ctx, agent.ToolCall{ID: "mcp", Name: p.Name, Args: args})

	return callResult{Content: []contentBlock{{Type: "text", Text: res.Text}}, IsError: res.IsError}, nil
}
