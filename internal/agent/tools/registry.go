// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package tools gives a language model hands on a fleet of clusters: tools to
// read them and, behind a guard, to change them.
//
// Every call goes through the same pipeline: the arguments are validated
// against the tool's schema, the cluster is resolved strictly (never the
// current context by default), a call that writes must pass the write guard (writes
// on, context not read-only, server-side dry run, approval), and the result is
// redacted, capped and audited.
package tools

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/xeipuuv/gojsonschema"
)

var _ agent.ToolSet = (*Registry)(nil)

// Defaults.
const (
	DefaultMaxResultBytes = 32768
	// DefaultTimeout bounds a read of one cluster.
	DefaultTimeout = 30 * time.Second
	// DefaultMaxWrites is the default write budget of a session without a user at the keyboard.
	DefaultMaxWrites = 25

	maxApprovalDetail = 16 * 1024
	maxManifests      = 20
	maxAuditError     = 300
)

// Executor runs a command in a container, without a shell.
type Executor interface {
	Exec(ctx context.Context, conn client.Connection, ns, pod, container string, argv []string, out, errOut io.Writer) (exitCode int, err error)
}

// Options configures a registry.
type Options struct {
	Fleet    agent.Fleet
	ReadOnly func(contextName string) bool
	Aliases  func() map[string]string
	View     agent.ViewSource
	Approver agent.Approver
	Auditor  Auditor
	// Writes lists the tools that change clusters.
	Writes bool
	// AllowedWrites names the only contexts that may be written to. Nil means every context.
	AllowedWrites map[string]bool
	// AllowExec lists the exec tool.
	AllowExec bool
	// RevealSecrets shows the values of ordinary Secrets to the model.
	// Credentials such as kubeconfigs and service account tokens stay redacted.
	// It sends secrets to the model provider: use it knowingly.
	RevealSecrets bool
	// MaxResultBytes caps what a call returns. DefaultMaxResultBytes if zero.
	MaxResultBytes int
	// MaxWrites caps the changes of the registry's lifetime. Zero means no cap.
	MaxWrites int
	// RootNS is the Istio root namespace.
	RootNS string
	// Source tells who the calls come from in the audit log: panel or mcp.
	Source string
	// Exec runs the exec tool. Nil uses the API server.
	Exec Executor
	// OnTrust is called when the user trusts a context for the session.
	OnTrust func()
	// Now returns the time. Nil uses the clock.
	Now func() time.Time
	// PromClient optionally overrides how a Prometheus client is obtained for a session.
	PromClient func(sess *fleet.Session) (*prom.Client, error)
}

// Registry is the tool set over a fleet. It implements agent.ToolSet.
type Registry struct {
	o       Options
	tools   []*tool
	byName  map[string]*tool
	session string

	mx     sync.Mutex
	source string
	auto   map[string]bool
	// autoAll is auto mode: every context is auto-approved.
	autoAll bool
	writes  int
	ask     chan struct{}
	vers    map[string]versionEntry
}

// New returns the registry of the tools the options allow.
func New(o *Options) *Registry {
	opts := *o
	if opts.MaxResultBytes < 1 {
		opts.MaxResultBytes = DefaultMaxResultBytes
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Auditor == nil {
		opts.Auditor = nopAuditor{}
	}
	if opts.ReadOnly == nil {
		opts.ReadOnly = func(string) bool { return false }
	}
	if opts.Aliases == nil {
		opts.Aliases = func() map[string]string { return nil }
	}
	if opts.Source == "" {
		opts.Source = "panel"
	}
	id := make([]byte, 4)
	_, _ = rand.Read(id)

	r := &Registry{
		o:       opts,
		byName:  make(map[string]*tool),
		session: hex.EncodeToString(id),
		source:  opts.Source,
		auto:    make(map[string]bool),
		ask:     make(chan struct{}, 1),
		vers:    make(map[string]versionEntry),
	}
	for _, t := range allTools() {
		if !r.listed(t) {
			continue
		}
		t.schema = objectSchema(t.required, t.props)
		sc, err := gojsonschema.NewSchema(gojsonschema.NewBytesLoader(t.schema))
		if err != nil {
			panic(fmt.Sprintf("tools: schema of %s: %v", t.name, err))
		}
		t.compiled = sc
		r.tools = append(r.tools, t)
		r.byName[t.name] = t
	}

	return r
}

func (r *Registry) listed(t *tool) bool {
	switch {
	case t.mutating && !r.o.Writes:
		return false
	case t.needsExec && !r.o.AllowExec:
		return false
	case t.needsView && r.o.View == nil:
		return false
	}

	return true
}

// SetSource tells the audit log who is calling, for instance "mcp:some-client".
func (r *Registry) SetSource(s string) {
	r.mx.Lock()
	defer r.mx.Unlock()

	r.source = s
}

func (r *Registry) sourceName() string {
	r.mx.Lock()
	defer r.mx.Unlock()

	return r.source
}

// Specs implements agent.ToolSet.
func (r *Registry) Specs() []agent.ToolSpec {
	out := make([]agent.ToolSpec, 0, len(r.tools))
	for _, t := range r.tools {
		out = append(out, agent.ToolSpec{Name: t.name, Description: t.desc, InputSchema: t.schema, Mutating: t.mutating})
	}

	return out
}

// Describe implements agent.ToolSet.
func (r *Registry) Describe(c agent.ToolCall) agent.Action {
	t, ok := r.byName[c.Name]
	if !ok {
		return agent.Action{Verb: c.Name}
	}
	var a args
	_ = json.Unmarshal(c.Args, &a)
	verb, object := t.describe(&a)

	return agent.Action{Verb: verb, Object: object, Cluster: a.Cluster, Clusters: slices.Clone(a.Clusters), Mutating: t.mutating}
}

// SetAutoApprove lets writes to a context skip the confirmation, but for
// deletes and exec, which always ask.
func (r *Registry) SetAutoApprove(contextName string, on bool) error {
	if !on {
		r.mx.Lock()
		delete(r.auto, contextName)
		r.mx.Unlock()

		return nil
	}
	if !r.o.Writes {
		return errors.New("writes are disabled")
	}
	sess, err := r.sessionOf(contextName)
	if err != nil {
		return err
	}
	if r.o.ReadOnly(sess.Context()) {
		return readOnlyErr(sess.Context())
	}
	if err := r.writable(sess.Context()); err != nil {
		return err
	}
	r.mx.Lock()
	r.auto[sess.Context()] = true
	r.mx.Unlock()

	return nil
}

// AutoApproved lists the contexts whose writes skip the confirmation.
func (r *Registry) AutoApproved() []string {
	r.mx.Lock()
	defer r.mx.Unlock()

	return slices.Sorted(maps.Keys(r.auto))
}

func (r *Registry) isAuto(contextName string) bool {
	r.mx.Lock()
	defer r.mx.Unlock()

	return r.autoAll || r.auto[contextName]
}

// SetAutoMode lets the writes of every context skip the confirmation, but for
// the changes that always ask.
func (r *Registry) SetAutoMode(on bool) error {
	if on && !r.o.Writes {
		return errors.New("writes are disabled")
	}
	r.mx.Lock()
	r.autoAll = on
	r.mx.Unlock()

	return nil
}

// AutoMode tells whether auto mode is on.
func (r *Registry) AutoMode() bool {
	r.mx.Lock()
	defer r.mx.Unlock()

	return r.autoAll
}

// callCtx is what a handler works with.
type callCtx struct {
	ctx   context.Context
	r     *Registry
	a     args
	sess  *fleet.Session
	notes []string
}

// output is what a handler returns.
type output struct {
	text string
	note string
}

// Call implements agent.ToolSet. It never panics: failures are results.
func (r *Registry) Call(ctx context.Context, c agent.ToolCall) (res agent.ToolResult) {
	start := r.o.Now()
	rec := &Record{At: start, Source: r.sourceName(), Session: r.session, Tool: c.Name, Decision: DecisionNA, ArgsDigest: digest(c.Args)}
	defer func() {
		if p := recover(); p != nil {
			res = agent.ToolResult{Text: fmt.Sprintf("internal error in %s: %v", c.Name, p), IsError: true}
		}
		res.CallID = c.ID
		r.finish(rec, &res, start)
	}()

	t, ok := r.byName[c.Name]
	if !ok {
		return errResult(fmt.Sprintf("unknown tool %q", c.Name))
	}
	act := r.Describe(c)
	rec.Verb, rec.Object, rec.Cluster, rec.Mutating = act.Verb, act.Object, act.Cluster, t.mutating

	if err := validate(t.compiled, c.Args); err != nil {
		return r.refuse(ctx, rec, err.Error())
	}
	cc := &callCtx{ctx: ctx, r: r}
	if err := json.Unmarshal(c.Args, &cc.a); err != nil {
		return r.refuse(ctx, rec, "invalid arguments: "+err.Error())
	}
	if res, ok := r.resolveFor(t, cc, rec); !ok {
		return res
	}
	if t.mutating {
		return r.write(t, cc, rec)
	}

	return r.read(t, cc, rec)
}

// resolveFor resolves the clusters a call names. It returns false with the
// refusal if it cannot.
func (r *Registry) resolveFor(t *tool, cc *callCtx, rec *Record) (agent.ToolResult, bool) {
	switch {
	case t.cross:
		for _, name := range cc.a.Clusters {
			_, notes, err := r.resolve(name, false)
			if err != nil {
				return r.refuse(cc.ctx, rec, err.Error()), false
			}
			cc.notes = append(cc.notes, notes...)
		}
	case t.clusterArg:
		sess, notes, err := r.resolve(cc.a.Cluster, t.mutating)
		if err != nil {
			return r.refuse(cc.ctx, rec, err.Error()), false
		}
		cc.sess, cc.notes = sess, notes
		rec.Cluster = sess.Context()
	}

	return agent.ToolResult{}, true
}

func (r *Registry) read(t *tool, cc *callCtx, rec *Record) agent.ToolResult {
	ctx, cancel := context.WithTimeout(cc.ctx, DefaultTimeout)
	defer cancel()
	cc.ctx = ctx

	out, err := t.read(cc)
	if err != nil {
		return r.failure(cc, err)
	}
	text := out.text
	for _, n := range cc.notes {
		text += "\nnote: " + n
	}
	res := r.result(text)
	agent.Report(cc.ctx, agent.ToolDone, out.note)
	rec.Outcome = OutcomeOK

	return res
}

// failure turns an error of a handler into a result that names the cluster.
func (*Registry) failure(cc *callCtx, err error) agent.ToolResult {
	if cc.ctx.Err() != nil && errors.Is(err, cc.ctx.Err()) {
		return errResult("canceled")
	}
	msg := err.Error()
	if cc.sess != nil && !strings.Contains(msg, cc.sess.Context()) {
		msg = fmt.Sprintf("cluster %q: %s", cc.sess.Context(), msg)
	}
	for _, n := range cc.notes {
		msg += "\nnote: " + n
	}

	return errResult(scrubText(msg))
}

// result redacts and caps text.
func (r *Registry) result(text string) agent.ToolResult {
	text = scrubText(text)
	text, cut := capText(text, r.o.MaxResultBytes)

	return agent.ToolResult{Text: text, Truncated: cut}
}

func errResult(msg string) agent.ToolResult {
	return agent.ToolResult{Text: msg, IsError: true}
}

// refuse ends a call the guard stopped.
func (*Registry) refuse(ctx context.Context, rec *Record, reason string) agent.ToolResult {
	rec.Decision, rec.Reason, rec.Outcome = DecisionRefused, firstLine(reason), OutcomeRefused
	agent.Report(ctx, agent.ToolRefused, firstLine(reason))

	return errResult(reason)
}

// finish completes the audit record and writes it.
func (r *Registry) finish(rec *Record, res *agent.ToolResult, start time.Time) {
	rec.Elapsed = r.o.Now().Sub(start)
	rec.ResultBytes, rec.Truncated = len(res.Text), res.Truncated
	if rec.Outcome == "" {
		rec.Outcome = OutcomeError
	}
	if res.IsError {
		rec.Error = limit(scrubText(firstLine(res.Text)), maxAuditError)
	}
	r.o.Auditor.Record(rec)
}

func digest(raw []byte) string {
	sum := sha256.Sum256(raw)

	return hex.EncodeToString(sum[:8])
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")

	return line
}

func limit(s string, n int) string {
	if len(s) <= n {
		return s
	}

	return s[:n] + "…"
}
