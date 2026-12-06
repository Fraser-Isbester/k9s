// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
)

// HelmChart represents a helm chart view.
type HelmChart struct {
	ResourceViewer
}

// NewHelmChart returns a new helm-chart view. Helm releases are read through
// the session of each cluster: with a fleet the view lists those of every cluster.
func NewHelmChart(gvr *client.GVR) ResourceViewer {
	c := HelmChart{
		ResourceViewer: NewValueExtender(NewBrowser(gvr)),
	}
	c.GetTable().SetBorderFocusColor(tcell.ColorMediumSpringGreen)
	c.GetTable().SetSelectedStyle(tcell.StyleDefault.
		Foreground(tcell.ColorWhite).
		Background(tcell.ColorMediumSpringGreen).Attributes(tcell.AttrNone))
	c.AddBindKeysFn(c.bindKeys)
	c.GetTable().SetEnterFn(c.viewReleases)
	c.SetContextFn(c.chartContext)

	return &c
}

func (*HelmChart) chartContext(ctx context.Context) context.Context {
	return ctx
}

func (c *HelmChart) bindKeys(aa *ui.KeyActions) {
	aa.Delete(tcell.KeyCtrlS)
	aa.Bulk(ui.KeyMap{
		ui.KeyR: ui.NewKeyAction("Releases", c.historyCmd, true),
	})
}

func (*HelmChart) viewReleases(app *App, _ ui.Tabular, _ *client.GVR, path string) {
	v := NewHistory(client.HmhGVR)
	cluster, _ := clusterOf(path)
	v.SetContextFn(pinned(cluster, func(ctx context.Context) context.Context {
		return helmPathCtx(ctx, path)
	}))
	if err := app.inject(v, false); err != nil {
		app.Flash().Err(err)
	}
}

func (c *HelmChart) historyCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := c.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}
	c.viewReleases(c.App(), c.GetTable().GetModel(), c.GVR(), path)

	return nil
}

// helmPathCtx names the release a history is about. The path is that of the
// cluster the release lives on: what lists it is the session of that cluster.
func helmPathCtx(ctx context.Context, path string) context.Context {
	if path == "" {
		return ctx
	}
	path = client.PlainPath(path)
	ctx = context.WithValue(ctx, internal.KeyFQN, path)

	return context.WithValue(ctx, internal.KeyPath, path)
}
