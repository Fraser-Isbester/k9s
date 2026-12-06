// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/perf"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/ui/dialog"
	"github.com/derailed/tcell/v2"
)

// PortForward presents active portforward viewer.
type PortForward struct {
	ResourceViewer

	bench *perf.Benchmark
}

// NewPortForward returns a new viewer. Port forwards are local to this k9s,
// each held by the session of the cluster it was made against: with a fleet the
// view lists those of every cluster.
func NewPortForward(gvr *client.GVR) ResourceViewer {
	p := PortForward{
		ResourceViewer: NewBrowser(gvr),
	}
	p.GetTable().SetBorderFocusColor(tcell.ColorDodgerBlue)
	p.GetTable().SetSelectedStyle(tcell.StyleDefault.Foreground(tcell.ColorWhite).Background(tcell.ColorDodgerBlue).Attributes(tcell.AttrNone))
	p.GetTable().SetSortCol(ageCol, true)
	p.SetContextFn(p.portForwardContext)
	p.AddBindKeysFn(p.bindKeys)

	return &p
}

func (p *PortForward) portForwardContext(ctx context.Context) context.Context {
	if bc := p.App().BenchFile; bc != "" {
		return context.WithValue(ctx, internal.KeyBenchCfg, p.App().BenchFile)
	}

	return ctx
}

func (p *PortForward) bindKeys(aa *ui.KeyActions) {
	aa.Delete(ui.KeyShiftS)
	aa.Bulk(ui.KeyMap{
		tcell.KeyEnter: ui.NewKeyAction("View Benchmarks", p.showBenchCmd, true),
		ui.KeyB:        ui.NewKeyAction("Benchmark Run/Stop", p.toggleBenchCmd, true),
		tcell.KeyCtrlD: ui.NewKeyAction("Delete", p.deleteCmd, true),
		ui.KeyShiftP:   ui.NewKeyAction("Sort Ports", p.GetTable().SortColCmd("PORTS", true), false),
		ui.KeyShiftU:   ui.NewKeyAction("Sort URL", p.GetTable().SortColCmd("URL", true), false),
	})
}

func (p *PortForward) showBenchCmd(*tcell.EventKey) *tcell.EventKey {
	b := NewBenchmark(client.BeGVR)
	cluster, _ := clusterOf(p.GetTable().GetSelectedItem())
	b.SetContextFn(pinned(cluster, p.getContext))
	if err := p.App().inject(b, false); err != nil {
		p.App().Flash().Err(err)
	}

	return nil
}

func (p *PortForward) getContext(ctx context.Context) context.Context {
	path := p.GetTable().GetSelectedItem()
	bs, err := p.App().benchFor(path)
	if err != nil {
		return unavailable(ctx, err)
	}
	ctx = context.WithValue(ctx, internal.KeyDir, bs.Dir)
	if path == "" {
		return ctx
	}

	return context.WithValue(ctx, internal.KeyPath, client.PlainPath(path))
}

func (p *PortForward) toggleBenchCmd(*tcell.EventKey) *tcell.EventKey {
	if p.bench != nil {
		p.App().Status(model.FlashErr, "Benchmark Canceled!")
		p.bench.Cancel()
		p.App().ClearStatus(true)
		return nil
	}

	path := p.GetTable().GetSelectedItem()
	if path == "" {
		return nil
	}
	bs, err := p.App().benchFor(path)
	if err != nil {
		p.App().Flash().Err(err)
		return nil
	}
	plain := client.PlainPath(path)
	cfg := dao.BenchConfigFor(bs.File, plain)
	cfg.Name = plain

	slog.Debug("Port forward namespace", slogs.Namespace, p.GetTable().GetModel().GetNamespace())
	base, err := p.urlOf(path)
	if err != nil {
		p.App().Flash().Err(err)
		return nil
	}
	p.bench, err = perf.NewBenchmark(base, p.App().version, &cfg)
	if err != nil {
		p.App().Flash().Errf("Bench failed %v", err)
		p.App().ClearStatus(false)
		return nil
	}

	p.App().Status(model.FlashWarn, "Benchmark in progress...")
	go func() {
		p.runBenchmark(&bs)
	}()

	return nil
}

// urlOf returns the URL a forward serves, as the view shows it.
func (p *PortForward) urlOf(path string) (string, error) {
	data := p.GetTable().GetModel().Peek()
	idx, ok := data.IndexOfHeader("URL")
	if !ok {
		return "", errors.New("no URL column in the port-forwards")
	}
	row, ok := data.FindRow(path)
	if !ok {
		row, ok = data.FindRow(client.PlainPath(path))
	}
	if !ok || idx >= len(row.Row.Fields) {
		return "", fmt.Errorf("port-forward %s is gone", p.App().displayPath(path))
	}

	return row.Row.Fields[idx], nil
}

func (p *PortForward) runBenchmark(bs *benchSet) {
	slog.Debug("Bench starting...")

	name := bs.Context
	p.bench.Run(bs.Cluster, name, func() {
		slog.Debug("Benchmark Completed!", slogs.Name, name)
		p.App().QueueUpdate(func() {
			if p.bench.Canceled() {
				p.App().Status(model.FlashInfo, "Benchmark canceled")
			} else {
				p.App().Status(model.FlashInfo, "Benchmark Completed!")
				p.bench.Cancel()
			}
			p.bench = nil
			go func() {
				<-time.After(2 * time.Second)
				p.App().QueueUpdate(func() { p.App().ClearStatus(true) })
			}()
		})
	})
}

func (p *PortForward) deleteCmd(evt *tcell.EventKey) *tcell.EventKey {
	if !p.GetTable().CmdBuff().Empty() {
		p.GetTable().CmdBuff().Reset()
		return nil
	}

	selections := p.GetTable().GetSelectedItems()
	if len(selections) == 0 {
		return evt
	}

	p.Stop()
	defer p.Start()
	var msg string
	if len(selections) > 1 {
		msg = fmt.Sprintf("Delete %d marked %s?", len(selections), p.GVR())
	} else if h, err := pfToHuman(client.PlainPath(selections[0])); err == nil {
		msg = fmt.Sprintf("Delete %s %s?", p.GVR().R(), h)
	} else {
		p.App().Flash().Err(err)
		return nil
	}

	d := p.App().Styles.Dialog()
	dialog.ShowConfirm(&d, p.App().Content.Pages, "Delete", msg, func() {
		if err := p.deleteForwards(selections); err != nil {
			p.App().Flash().Err(err)
			return
		}
		p.App().Flash().Infof("Successfully deleted %d PortForward!", len(selections))
		p.GetTable().Refresh()
	}, func() {})

	return nil
}

// deleteForwards stops forwards, each through the factory of the cluster that
// holds it. A forward of a cluster that can't be resolved is not touched.
func (p *PortForward) deleteForwards(paths []string) error {
	var errs []error
	for _, s := range paths {
		r, err := p.App().ref(s)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", p.App().displayPath(s), err))
			continue
		}
		var pf dao.PortForward
		pf.Init(r.Factory, client.PfGVR)
		if err := pf.Delete(context.Background(), s, nil, dao.DefaultGrace); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", p.App().displayPath(s), err))
		}
	}

	return errors.Join(errs...)
}

// ----------------------------------------------------------------------------
// Helpers...

var selRx = regexp.MustCompile(`\A([\w-]+)/([\w-]+)\|([\w-]+)?\|(\d+):(\d+)`)

func pfToHuman(s string) (string, error) {
	mm := selRx.FindStringSubmatch(s)
	if len(mm) < 6 {
		return "", fmt.Errorf("unable to parse selection %s", s)
	}

	return fmt.Sprintf("%s::%s %s->%s", mm[2], mm[3], mm[4], mm[5]), nil
}
