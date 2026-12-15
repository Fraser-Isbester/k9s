// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/client"
)

const (
	defaultLogContextLines     = 40
	defaultDetailsContextLines = 60
	maxContextExcerptBytes     = 4096
)

// ContextSnapshot captures what the user is currently looking at across any
// k9s view (tables, logs, YAML/describe, GPU, Drift, Flow).
type ContextSnapshot struct {
	Kind      string // "table", "logs", "yaml", "text", "gpu", "drift", "flow"
	Command   string // e.g. "pods", "logs", "yaml", "describe", "gpu", "drift", "flow"
	GVR       string
	Namespace string
	Cluster   string
	Subject   string // resource path, service ref, or title subject
	Filter    string
	Labels    string
	Selected  *agent.RowRef
	Marked    []agent.RowRef
	Metadata  []string // view-specific key=value hints (e.g. GPU mode, Drift stats, Flow split)
	Excerpt   string   // visible log tail or YAML/describe snippet
}

// ContextProvider is implemented by views that can describe their current
// state to the agent.
type ContextProvider interface {
	AgentContext() ContextSnapshot
}

// ViewSnapshot converts a rich ContextSnapshot into the agent.ViewSnapshot
// consumed by the current_view tool.
func (s *ContextSnapshot) ViewSnapshot() agent.ViewSnapshot {
	return agent.ViewSnapshot{
		Command:   s.Command,
		GVR:       s.GVR,
		Namespace: s.Namespace,
		Cluster:   s.Cluster,
		Filter:    s.Filter,
		Labels:    s.Labels,
		Selected:  s.Selected,
		Marked:    s.Marked,
		Excerpt:   s.Excerpt,
	}
}

// SeedPrompt returns a short, human-readable prefix to pre-fill the agent
// input box when the user triggers "Ask About This".
func (s *ContextSnapshot) SeedPrompt() string {
	if len(s.Marked) > 0 {
		names := make([]string, 0, len(s.Marked))
		for i := range s.Marked {
			names = append(names, s.Marked[i].Text())
		}
		noun := s.Command
		if noun == "" {
			noun = "items"
		}
		return fmt.Sprintf("Regarding %d marked %s (%s): ", len(s.Marked), noun, strings.Join(names, ", "))
	}
	if s.Selected != nil {
		noun := s.Command
		if noun == "" {
			noun = "resource"
		}
		return fmt.Sprintf("Regarding %s %s: ", noun, s.Selected.Text())
	}
	if s.Subject != "" {
		noun := s.Command
		if noun == "" {
			noun = s.Kind
		}
		if noun != "" {
			return fmt.Sprintf("Regarding %s %s: ", noun, s.Subject)
		}
		return fmt.Sprintf("Regarding %s: ", s.Subject)
	}
	if s.Command != "" {
		return fmt.Sprintf("Regarding %s: ", s.Command)
	}

	return ""
}

// PromptContext formats the non-trivial view details (metadata, marked rows,
// log/YAML excerpt) to attach to a seeded question.
func (s *ContextSnapshot) PromptContext() string {
	var b strings.Builder
	if s.Cluster != "" {
		fmt.Fprintf(&b, "Cluster: %s\n", s.Cluster)
	}
	if s.Namespace != "" {
		fmt.Fprintf(&b, "Namespace: %s\n", s.Namespace)
	}
	if s.Subject != "" {
		fmt.Fprintf(&b, "Subject: %s\n", s.Subject)
	}
	if s.Filter != "" {
		fmt.Fprintf(&b, "Filter: %s\n", s.Filter)
	}
	if s.Labels != "" {
		fmt.Fprintf(&b, "Labels: %s\n", s.Labels)
	}
	if len(s.Metadata) > 0 {
		fmt.Fprintf(&b, "View state: %s\n", strings.Join(s.Metadata, ", "))
	}
	if s.Excerpt != "" {
		fmt.Fprintf(&b, "\n```\n%s\n```", s.Excerpt)
	}

	return strings.TrimSpace(b.String())
}

// contextSnapshot builds a ContextSnapshot for the currently active view.
func (a *App) contextSnapshot() ContextSnapshot {
	top := a.Content.Top()
	if top == nil {
		return ContextSnapshot{}
	}
	if cp, ok := top.(ContextProvider); ok {
		snap := cp.AgentContext()
		if snap.Cluster == "" {
			snap.Cluster = a.currentName()
		}
		return snap
	}
	if rv, ok := top.(ResourceViewer); ok {
		return a.tableContextSnapshot(rv, "table")
	}

	return ContextSnapshot{
		Kind:    "view",
		Command: top.Name(),
		Cluster: a.currentName(),
	}
}

func (a *App) tableContextSnapshot(rv ResourceViewer, kind string) ContextSnapshot {
	tbl := rv.GetTable()
	if tbl == nil {
		return ContextSnapshot{
			Kind:    kind,
			Command: rv.Name(),
			GVR:     rv.GVR().String(),
			Cluster: a.currentName(),
		}
	}
	cluster := tbl.Pin()
	if cluster == "" {
		cluster = a.currentName()
	}
	snap := ContextSnapshot{
		Kind:      kind,
		Command:   rv.Name(),
		GVR:       rv.GVR().String(),
		Namespace: tbl.GetNamespace(),
		Cluster:   cluster,
	}
	if c := tbl.CmdBuff(); c != nil && !c.Empty() {
		snap.Filter = c.GetText()
	}
	if l := tbl.GetModel().GetLabelSelector(); l != nil && !l.Empty() {
		snap.Labels = l.String()
	}
	if sel := tbl.GetSelectedItem(); sel != "" {
		r := a.rowRefOf(tbl, sel)
		snap.Selected = &r
	}
	pin := tbl.Pin()
	for _, m := range tbl.MarkedItems() {
		if pin != "" && !client.IsGroupFQN(m) {
			if c, _ := client.SplitClusterFQN(m); c == "" {
				m = client.ClusterFQN(pin, m)
			}
		}
		snap.Marked = append(snap.Marked, a.rowRefOf(tbl, m))
	}

	return snap
}

// AgentContext implements ContextProvider for Log views.
func (l *Log) AgentContext() ContextSnapshot {
	snap := ContextSnapshot{
		Kind:    "logs",
		Command: logTitle,
		Cluster: l.cluster,
	}
	if l.model != nil {
		if path := l.model.GetPath(); path != "" {
			snap.Subject = path
		}
		if co := l.model.GetContainer(); co != "" {
			if snap.Subject != "" {
				snap.Subject += " (" + co + ")"
			} else {
				snap.Subject = co
			}
		}
	}
	if l.titlePath != "" {
		snap.Subject = l.titlePath
	}
	if l.logs != nil {
		snap.Excerpt = tailLines(scrubContextExcerpt(l.logs.GetText(true)), defaultLogContextLines, maxContextExcerptBytes)
	}

	return snap
}

// AgentContext implements ContextProvider for LiveView (YAML / Describe) views.
func (v *LiveView) AgentContext() ContextSnapshot {
	cmdName := strings.ToLower(strings.TrimSpace(v.title))
	kind := "text"
	if cmdName == "yaml" {
		kind = "yaml"
	} else if cmdName == "" {
		cmdName = kind
	}
	snap := ContextSnapshot{
		Kind:    kind,
		Command: cmdName,
	}
	isSecret := strings.Contains(cmdName, "secret")
	if v.model != nil {
		if gvr := v.model.GVR(); gvr != nil {
			snap.GVR = gvr.String()
			if gvr.String() == client.SecGVR.String() {
				isSecret = true
			}
		}
		if path := v.model.GetPath(); path != "" {
			if cluster, rest := client.SplitClusterFQN(path); cluster != "" {
				snap.Cluster = cluster
				snap.Subject = rest
			} else {
				snap.Subject = path
			}
		}
	}
	if v.cmdBuff != nil && !v.cmdBuff.Empty() {
		snap.Filter = v.cmdBuff.GetText()
	}
	revealSecrets := v.app != nil && v.app.Config != nil && v.app.Config.K9s.Agent.RevealSecrets
	if v.text != nil {
		if isSecret && !revealSecrets {
			snap.Excerpt = "[redacted: secret content]"
		} else {
			snap.Excerpt = headLines(scrubContextExcerpt(v.text.GetText(true)), defaultDetailsContextLines, maxContextExcerptBytes)
		}
	}

	return snap
}

// AgentContext implements ContextProvider for Details views.
func (d *Details) AgentContext() ContextSnapshot {
	kind := d.contentType
	if kind == "" {
		kind = contentTXT
	}
	cmdName := strings.ToLower(strings.TrimSpace(d.title))
	if cmdName == "" {
		cmdName = kind
	}
	snap := ContextSnapshot{
		Kind:    kind,
		Command: cmdName,
		Subject: d.subject,
	}
	if d.cmdBuff != nil && !d.cmdBuff.Empty() {
		snap.Filter = d.cmdBuff.GetText()
	}
	isSecret := strings.Contains(cmdName, "secret") || strings.Contains(cmdName, "decoder")
	revealSecrets := d.app != nil && d.app.Config != nil && d.app.Config.K9s.Agent.RevealSecrets
	if d.text != nil {
		if isSecret && !revealSecrets {
			snap.Excerpt = "[redacted: secret content]"
		} else {
			snap.Excerpt = headLines(scrubContextExcerpt(d.text.GetText(true)), defaultDetailsContextLines, maxContextExcerptBytes)
		}
	}

	return snap
}

// AgentContext implements ContextProvider for GPU views.
func (g *GPU) AgentContext() ContextSnapshot {
	var snap ContextSnapshot
	if g.App() != nil {
		snap = g.App().tableContextSnapshot(g, "gpu")
	} else {
		snap = ContextSnapshot{Kind: "gpu", Command: g.Name(), GVR: g.GVR().String()}
	}
	if g.byNode.Load() {
		snap.Metadata = append(snap.Metadata, "grouped=by-node")
	}
	if g.idleOnly.Load() {
		snap.Metadata = append(snap.Metadata, "filter=idle-only")
	}

	return snap
}

// AgentContext implements ContextProvider for Drift views.
func (d *Drift) AgentContext() ContextSnapshot {
	var snap ContextSnapshot
	if d.App() != nil {
		snap = d.App().tableContextSnapshot(d, "drift")
	} else {
		snap = ContextSnapshot{Kind: "drift", Command: d.Name(), GVR: d.GVR().String()}
	}
	if d.onlyDrifted.Load() {
		snap.Metadata = append(snap.Metadata, "filter=drifted-only")
	}
	if len(d.kinds) > 0 {
		snap.Metadata = append(snap.Metadata, "kinds="+strings.Join(d.kinds, ","))
	}

	return snap
}

// AgentContext implements ContextProvider for Flow views.
func (f *Flow) AgentContext() ContextSnapshot {
	snap := ContextSnapshot{
		Kind:      "flow",
		Command:   "flow",
		Namespace: f.svc.Namespace,
	}
	if f.gvr != nil {
		snap.GVR = f.gvr.String()
	}
	if f.svc.Name != "" {
		if f.svc.Namespace != "" {
			snap.Subject = f.svc.Namespace + "/" + f.svc.Name
		} else {
			snap.Subject = f.svc.Name
		}
	}
	if f.split {
		snap.Metadata = append(snap.Metadata, "mode=split")
	}
	if f.barsOnly {
		snap.Metadata = append(snap.Metadata, "layout=compact")
	}
	if f.snap != nil && len(f.snap.Lanes) > 0 {
		snap.Metadata = append(snap.Metadata, fmt.Sprintf("clusters=%d", len(f.snap.Lanes)))
		if f.cur.Lane >= 0 && f.cur.Lane < len(f.snap.Lanes) {
			lane := f.snap.Lanes[f.cur.Lane]
			snap.Cluster = lane.Cluster.Name
			if f.cur.Pod >= 0 && f.cur.Pod < len(lane.Pods) {
				p := lane.Pods[f.cur.Pod]
				snap.GVR = client.PodGVR.String()
				snap.Selected = &agent.RowRef{
					Cluster:   lane.Cluster.Name,
					Namespace: f.svc.Namespace,
					Name:      p.Name,
				}
			}
		}
	}

	return snap
}

var (
	reBearerToken          = regexp.MustCompile(`(?i)(bearer\s+)[A-Za-z0-9\-._~+/]+=*`)
	rePrivateKey           = regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`)
	reUnfinishedPrivateKey = regexp.MustCompile(`(?s)-{5}BEGIN [A-Z0-9 ]*PRIVATE KEY-{5}.*$`)
	reAuthHeader           = regexp.MustCompile(
		`(?i)("?(?:authorization|x-api-key|api[_-]?key|token|password|secret|client-certificate-data|client-key-data|certificate-authority-data|kubeconfig)"?\s*[:=]\s*)` +
			`("(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|[^\s"',;}\]]+)`,
	)
)

func scrubContextExcerpt(text string) string {
	if text == "" {
		return ""
	}
	text = rePrivateKey.ReplaceAllString(text, "[REDACTED PRIVATE KEY]")
	text = reUnfinishedPrivateKey.ReplaceAllString(text, "[REDACTED PRIVATE KEY]")
	text = reBearerToken.ReplaceAllString(text, "${1}[REDACTED]")
	text = reAuthHeader.ReplaceAllString(text, "${1}[REDACTED]")
	return text
}

func tailLines(text string, maxLines, maxBytes int) string {
	text = strings.TrimRight(text, "\r\n")
	if text == "" {
		return ""
	}
	lines := strings.Split(text, "\n")
	if len(lines) > maxLines {
		lines = lines[len(lines)-maxLines:]
	}
	out := strings.Join(lines, "\n")
	if len(out) > maxBytes {
		out = out[len(out)-maxBytes:]
	}
	return out
}

func headLines(text string, maxLines, maxBytes int) string {
	text = strings.TrimRight(text, "\r\n")
	if text == "" {
		return ""
	}
	lines := strings.Split(text, "\n")
	if len(lines) > maxLines {
		lines = lines[:maxLines]
	}
	out := strings.Join(lines, "\n")
	if len(out) > maxBytes {
		out = out[:maxBytes]
	}
	return out
}
