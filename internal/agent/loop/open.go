// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package loop

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/mcp"
	"github.com/derailed/k9s/internal/agent/provider"
	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/slogs"
)

// viewTimeout bounds how long the current view is asked for.
const viewTimeout = 2 * time.Second

var _ agent.Opener = Open

// Open builds the conversation of a host: the provider the configuration
// names, the fleet tools behind their guard, and an audit log.
func Open(_ context.Context, d agent.Deps) (agent.Conversation, error) { //nolint:gocritic // the signature is agent.Opener's.
	cfg := d.Config
	if cfg == nil {
		return nil, errors.New("no agent configuration")
	}
	prov, err := provider.New(cfg, nil)
	if err != nil {
		return nil, err
	}

	writes := cfg.WritesEnabled()
	auditor, err := openAudit(cfg.AuditLog, writes)
	if err != nil {
		return nil, err
	}

	var aud tools.Auditor
	if auditor != nil {
		aud = auditor
	}
	var conv *Conversation
	reg := tools.New(&tools.Options{
		Fleet:          d.Fleet,
		ReadOnly:       d.ReadOnly,
		Aliases:        d.Aliases,
		RootNS:         d.RootNS,
		View:           d.View,
		Approver:       d.Approver,
		Auditor:        aud,
		Writes:         writes,
		RevealSecrets:  cfg.RevealSecrets,
		MaxResultBytes: cfg.MaxResultBytes,
		Source:         d.Source,
		OnTrust:        func() { conv.NotifyInfo() },
	})

	endpoint := cfg.BaseURL
	if u, perr := url.Parse(cfg.BaseURL); perr == nil && u.Host != "" {
		endpoint = u.Host
	}

	ext := newExternals(cfg.MCPServers, reg)
	extra := slices.Clone(d.ExtraTools)
	if d.Navigator != nil {
		extra = append(extra, agent.Named{Set: tools.NewNavigateTools(d.Navigator)})
	}
	set, err := ext.join(reg, extra...)
	if err != nil {
		return nil, err
	}
	conv = New(&Options{
		Provider:      prov,
		Tools:         set,
		Auto:          reg,
		System:        SystemPrompt(cfg.SystemPrompt),
		MaxSteps:      cfg.MaxSteps,
		MaxTokens:     cfg.MaxTokens,
		ContextBudget: cfg.ContextBudget,
		Context:       func(ctx context.Context) string { return clusterContext(ctx, &d) },
		Info:          agent.Info{Provider: prov.Name(), Model: prov.Model(), Endpoint: endpoint, WritesEnabled: writes},
		Servers:       ext.info,
		OnClose: func() error {
			ext.close()
			if auditor == nil {
				return nil
			}

			return auditor.Close()
		},
	})
	ext.start(conv.NotifyInfo)

	return conv, nil
}

// openAudit opens the audit log. Without one, nothing is recorded, which is
// only acceptable while nothing can be changed.
func openAudit(path string, writes bool) (*tools.FileAuditor, error) {
	if path == "" {
		if writes {
			return nil, errors.New("changes are enabled but there is no audit log: set agent.auditLog")
		}

		return nil, nil
	}
	a, err := tools.NewFileAuditor(path)
	if err != nil {
		if writes {
			return nil, fmt.Errorf("changes are enabled but the audit log cannot be opened: %w", err)
		}
		slog.Warn("Agent audit log is unavailable: reads are not recorded", slogs.Error, err)

		return nil, nil //nolint:nilnil // no log, no auditor: reads go unrecorded.
	}

	return a, nil
}

// clusterContext describes the fleet and the view for the model, to be
// prepended to the user's message. It names every cluster the way the tools
// expect it.
func clusterContext(ctx context.Context, d *agent.Deps) string {
	var b strings.Builder
	b.WriteString("<k9s>\n")
	if d.Fleet != nil {
		aliases := map[string]string{}
		if d.Aliases != nil {
			aliases = d.Aliases()
		}
		current := d.Fleet.Current()
		sessions := slices.Clone(d.Fleet.Sessions())
		slices.SortFunc(sessions, func(x, y *fleet.Session) int { return strings.Compare(x.Context(), y.Context()) })
		b.WriteString("clusters (pass the context name as \"cluster\"):\n")
		for _, s := range sessions {
			fmt.Fprintf(&b, "- %s", s.Context())
			if a := aliases[s.Context()]; a != "" {
				fmt.Fprintf(&b, " (alias %s)", a)
			}
			fmt.Fprintf(&b, ": %s", s.Health())
			if current != nil && current.Name() == s.Name() {
				b.WriteString(", current context")
			}
			if d.ReadOnly != nil && d.ReadOnly(s.Context()) {
				b.WriteString(", read-only")
			}
			b.WriteString("\n")
		}
	}
	if d.View != nil {
		vctx, cancel := context.WithTimeout(ctx, viewTimeout)
		defer cancel()
		if v, err := d.View.Snapshot(vctx); err == nil {
			writeView(&b, &v)
		}
	}
	b.WriteString("</k9s>")

	return b.String()
}

func writeView(b *strings.Builder, v *agent.ViewSnapshot) {
	if v.Command == "" && v.GVR == "" {
		return
	}
	fmt.Fprintf(b, "the user is looking at: %s", v.Command)
	if v.Namespace != "" {
		fmt.Fprintf(b, " in namespace %s", v.Namespace)
	}
	if v.Cluster != "" {
		fmt.Fprintf(b, " of cluster %s", v.Cluster)
	}
	if v.Filter != "" {
		fmt.Fprintf(b, ", filter %q", v.Filter)
	}
	if v.Labels != "" {
		fmt.Fprintf(b, ", labels %s", v.Labels)
	}
	b.WriteString("\n")
	if v.Selected != nil {
		fmt.Fprintf(b, "selected row: %s\n", rowText(v.Selected))
	}
	if n := len(v.Marked); n > 0 {
		marked := make([]string, 0, n)
		for i := range v.Marked {
			marked = append(marked, rowText(&v.Marked[i]))
		}
		fmt.Fprintf(b, "marked rows (%d): %s\n", n, strings.Join(marked, ", "))
	}
}

func rowText(r *agent.RowRef) string { return r.Text() }

// externals are the tool servers of the configuration, started in the
// background: a server that is slow or broken must not hold up the panel.
type externals struct {
	reg     *tools.Registry
	servers []*external
	cancel  context.CancelFunc
	ctx     context.Context
	wg      sync.WaitGroup
}

type external struct {
	cfg  config.MCPServer
	late *lateSet

	mx     sync.Mutex
	client *mcp.Client
	err    error
}

func newExternals(servers []config.MCPServer, reg *tools.Registry) *externals {
	ctx, cancel := context.WithCancel(context.Background())
	e := &externals{reg: reg, ctx: ctx, cancel: cancel}
	for i := range servers {
		if servers[i].Disabled {
			continue
		}
		e.servers = append(e.servers, &external{cfg: servers[i], late: &lateSet{}})
	}

	return e
}

// join returns the tools of the registry, any extra tool sets, and, once they are up, those of the servers.
func (e *externals) join(reg *tools.Registry, extra ...agent.Named) (agent.ToolSet, error) {
	if len(e.servers) == 0 && len(extra) == 0 {
		return reg, nil
	}
	base := []agent.ToolSet{reg}
	var prefixed []agent.Named
	for _, ts := range extra {
		if ts.Set == nil {
			continue
		}
		// Merge unprefixed extra sets and built-in WatchTools directly into the
		// unprefixed built-in set so watch_condition, list_watches, and
		// cancel_watch are never double-prefixed as watch_watch_condition.
		if ts.Prefix == "" || isWatchToolSet(ts.Set) {
			base = append(base, ts.Set)
			continue
		}
		prefixed = append(prefixed, ts)
	}
	var baseSet agent.ToolSet = reg
	if len(base) > 1 {
		baseSet = &mergedToolSet{sets: base}
	}
	if len(e.servers) == 0 && len(prefixed) == 0 {
		return baseSet, nil
	}
	sets := make([]agent.Named, 0, 1+len(prefixed)+len(e.servers))
	sets = append(sets, agent.Named{Set: baseSet})
	sets = append(sets, prefixed...)
	for _, s := range e.servers {
		sets = append(sets, agent.Named{Prefix: s.cfg.Name, Set: s.late})
	}

	return agent.Join(sets...)
}

func isWatchToolSet(s agent.ToolSet) bool {
	_, ok := s.(*tools.WatchTools)
	return ok
}

// mergedToolSet combines multiple unprefixed built-in ToolSets, preserving
// first-set-wins precedence without adding a name prefix.
type mergedToolSet struct {
	sets []agent.ToolSet
}

func (m *mergedToolSet) Specs() []agent.ToolSpec {
	seen := make(map[string]bool)
	var out []agent.ToolSpec
	for _, s := range m.sets {
		for _, sp := range s.Specs() {
			if seen[sp.Name] {
				continue
			}
			seen[sp.Name] = true
			out = append(out, sp)
		}
	}
	return out
}

func (m *mergedToolSet) owner(name string) agent.ToolSet {
	for _, s := range m.sets {
		for _, sp := range s.Specs() {
			if sp.Name == name {
				return s
			}
		}
	}
	return nil
}

func (m *mergedToolSet) Describe(c agent.ToolCall) agent.Action {
	if s := m.owner(c.Name); s != nil {
		return s.Describe(c)
	}
	return agent.Action{Verb: c.Name}
}

func (m *mergedToolSet) Call(ctx context.Context, c agent.ToolCall) agent.ToolResult {
	if s := m.owner(c.Name); s != nil {
		return s.Call(ctx, c)
	}
	return agent.ToolResult{CallID: c.ID, Text: fmt.Sprintf("unknown tool %q", strings.TrimSpace(c.Name)), IsError: true}
}

// start launches the servers. changed is called whenever one of them comes up or goes down.
func (e *externals) start(changed func()) {
	for _, s := range e.servers {
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			c, err := mcp.Spawn(e.ctx, &s.cfg)
			s.mx.Lock()
			s.client, s.err = c, err
			s.mx.Unlock()
			if err != nil {
				slog.Warn("Unable to start the tool server", slogs.Server, s.cfg.Name, slogs.Error, err)
				changed()

				return
			}
			s.late.set(e.reg.Guard(s.cfg.Name, s.cfg.Confirm, c))
			changed()
			select {
			case <-c.Done():
				changed()
			case <-e.ctx.Done():
			}
		}()
	}
}

func (e *externals) info() []agent.ServerInfo {
	out := make([]agent.ServerInfo, 0, len(e.servers))
	for _, s := range e.servers {
		s.mx.Lock()
		info := agent.ServerInfo{Name: s.cfg.Name, Err: s.err}
		if s.client != nil {
			info.Tools = len(s.client.Specs())
			if err := s.client.Err(); err != nil {
				info.Err = err
			}
		}
		s.mx.Unlock()
		out = append(out, info)
	}

	return out
}

func (e *externals) close() {
	e.cancel()
	e.wg.Wait()
	for _, s := range e.servers {
		s.mx.Lock()
		c := s.client
		s.mx.Unlock()
		if c != nil {
			_ = c.Close()
		}
	}
}

// lateSet is the tool set of a server that is still starting: it has no tools until it is set.
type lateSet struct {
	mx    sync.Mutex
	inner agent.ToolSet
}

func (l *lateSet) set(s agent.ToolSet) {
	l.mx.Lock()
	l.inner = s
	l.mx.Unlock()
}

func (l *lateSet) current() agent.ToolSet {
	l.mx.Lock()
	defer l.mx.Unlock()

	return l.inner
}

func (l *lateSet) Specs() []agent.ToolSpec {
	if s := l.current(); s != nil {
		return s.Specs()
	}

	return nil
}

func (l *lateSet) Describe(c agent.ToolCall) agent.Action {
	if s := l.current(); s != nil {
		return s.Describe(c)
	}

	return agent.Action{Verb: c.Name}
}

func (l *lateSet) Call(ctx context.Context, c agent.ToolCall) agent.ToolResult {
	if s := l.current(); s != nil {
		return s.Call(ctx, c)
	}

	return agent.ToolResult{CallID: c.ID, Text: "the tool server is not running", IsError: true}
}
