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
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/provider"
	"github.com/derailed/k9s/internal/agent/tools"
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
	if u, err := url.Parse(cfg.BaseURL); err == nil && u.Host != "" {
		endpoint = u.Host
	}
	conv = New(&Options{
		Provider:      prov,
		Tools:         reg,
		Auto:          reg,
		System:        SystemPrompt(cfg.SystemPrompt),
		MaxSteps:      cfg.MaxSteps,
		MaxTokens:     cfg.MaxTokens,
		ContextBudget: cfg.ContextBudget,
		Context:       func(ctx context.Context) string { return clusterContext(ctx, &d) },
		Info:          agent.Info{Provider: prov.Name(), Model: prov.Model(), Endpoint: endpoint, WritesEnabled: writes},
		OnClose: func() error {
			if auditor == nil {
				return nil
			}

			return auditor.Close()
		},
	})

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
		primary := d.Fleet.Primary()
		sessions := slices.Clone(d.Fleet.Sessions())
		slices.SortFunc(sessions, func(x, y *fleet.Session) int { return strings.Compare(x.Context(), y.Context()) })
		b.WriteString("clusters (pass the context name as \"cluster\"):\n")
		for _, s := range sessions {
			fmt.Fprintf(&b, "- %s", s.Context())
			if a := aliases[s.Context()]; a != "" {
				fmt.Fprintf(&b, " (alias %s)", a)
			}
			fmt.Fprintf(&b, ": %s", s.Health())
			if primary != nil && primary.Name() == s.Name() {
				b.WriteString(", primary")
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
		fmt.Fprintf(b, "marked rows: %d\n", n)
	}
}

func rowText(r *agent.RowRef) string {
	name := r.Name
	if r.Namespace != "" {
		name = r.Namespace + "/" + name
	}
	if r.Cluster != "" {
		return r.Cluster + " " + name
	}

	return name
}
