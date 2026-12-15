// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui"
)

const permsCheckTimeout = 5 * time.Second

// Perms presents cluster RBAC and telemetry permissions as a first-class table view.
type Perms struct {
	ResourceViewer
}

// NewPerms returns a new permissions viewer.
func NewPerms(gvr *client.GVR) ResourceViewer {
	p := Perms{ResourceViewer: NewBrowser(gvr)}
	p.SetContextFn(p.permContext)
	p.AddBindKeysFn(p.bindKeys)
	p.GetTable().SetSortCol("CLUSTER", true)

	return &p
}

func (p *Perms) bindKeys(aa *ui.KeyActions) {
	aa.Delete(ui.KeyShiftA)
}

func (p *Perms) permContext(ctx context.Context) context.Context {
	return render.WithPermCatalog(ctx, p.listEntries)
}

func (p *Perms) listEntries(ctx context.Context) []*render.PermEntry {
	app := p.App()
	if app == nil {
		return nil
	}
	fl := app.Fleet()
	if fl == nil {
		return nil
	}

	checkCtx, cancel := context.WithTimeout(ctx, permsCheckTimeout)
	defer cancel()

	report := fleet.CheckPermissions(checkCtx, fl, &fleet.PermOptions{
		Timeout: permsCheckTimeout,
	})

	entries := make([]*render.PermEntry, 0, len(report.Clusters))
	for i := range report.Clusters {
		cp := &report.Clusters[i]
		entries = append(entries, &render.PermEntry{
			Cluster:   string(cp.Cluster),
			Tier:      cp.TierLabel(),
			Read:      formatPermTier(cp.Read),
			Debug:     formatPermTier(cp.Debug),
			Remediate: formatPermTier(cp.Remediate),
			Telemetry: formatPermTier(cp.Telemetry),
			Missing:   strings.Join(cp.Missing, ", "),
			Error:     cp.Error,
		})
	}

	return entries
}

func formatPermTier(t *fleet.PermTier) string {
	if t == nil {
		return "-"
	}
	if t.Allowed {
		return "yes"
	}
	return "no"
}
