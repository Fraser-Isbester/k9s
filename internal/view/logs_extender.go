// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"slices"
	"strings"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// LogsExtender adds log actions to a given viewer.
type LogsExtender struct {
	ResourceViewer

	optionsFn LogOptionsFunc
}

// NewLogsExtender returns a new extender.
func NewLogsExtender(v ResourceViewer, f LogOptionsFunc) ResourceViewer {
	l := LogsExtender{
		ResourceViewer: v,
		optionsFn:      f,
	}
	l.AddBindKeysFn(l.bindKeys)

	return &l
}

// BindKeys injects new menu actions.
func (l *LogsExtender) bindKeys(aa *ui.KeyActions) {
	// What can be tailed on every cluster is tailed on all that have a row of.
	// Do not gate Groups on isFleet() at bind time since ephemeral fleets can
	// add clusters dynamically after bindKeys() runs.
	groups := ui.GroupRefuse
	if fleetLoggable(l.GVR()) {
		groups = ui.GroupFleet
	}
	aa.Bulk(ui.KeyMap{
		ui.KeyL: ui.NewKeyActionWithOpts("Logs", l.logsCmd(false), ui.ActionOpts{Visible: true, Groups: groups}),
		ui.KeyP: ui.NewKeyActionWithOpts("Logs Previous", l.logsCmd(true), ui.ActionOpts{Visible: true, Groups: groups}),
	})
	if l.fleetLogs() {
		aa.Add(ui.KeyShiftM, ui.NewKeyActionWithOpts("Logs Fleet", l.fleetLogsCmd, ui.ActionOpts{Visible: true, Groups: ui.GroupFleet}))
	}
}

func (l *LogsExtender) logsCmd(prev bool) func(evt *tcell.EventKey) *tcell.EventKey {
	return func(evt *tcell.EventKey) *tcell.EventKey {
		// Several marked rows are tailed together, one that stands for several
		// clusters on each of them.
		if marked := l.GetTable().GetSelectedItems(); len(marked) > 1 {
			if pp := l.memberPaths(marked); len(pp) > 0 && allResources(pp) {
				l.showMultiLogs(pp, prev)
				return nil
			}
		}
		if id := l.GetTable().GetSelectedItem(); client.IsGroupFQN(id) {
			// A row of every cluster is tailed on every cluster.
			return l.tailFleet(prev)(evt)
		}
		path := l.GetTable().GetSelectedItem()
		if path == "" {
			return nil
		}
		if !isResourcePath(path) {
			path = l.GetTable().QualifiedPath()
		}
		l.showLogs(path, prev)

		return nil
	}
}

func isResourcePath(p string) bool {
	ns, n := client.Namespaced(p)
	return ns != "" && n != ""
}

func (l *LogsExtender) showLogs(path string, prev bool) {
	lv, err := l.newLog(path, prev)
	if err != nil {
		l.App().Flash().Err(err)
		return
	}
	if err := l.App().inject(lv, false); err != nil {
		l.App().Flash().Err(err)
	}
}

// newLog returns the log viewer of a resource. It reads the logs of the cluster
// the resource lives in, with the plain path.
func (l *LogsExtender) newLog(path string, prev bool) (*Log, error) {
	src, ref, err := l.logSource(path, prev)
	if err != nil {
		return nil, err
	}
	lv := NewLog(l.GVR(), src.Opts)
	lv.cluster = ref.Cluster

	return lv, nil
}

// logSource returns what to read the logs of a resource from. Across clusters,
// the lines are told apart by the cluster they come from.
func (l *LogsExtender) logSource(path string, prev bool) (model.LogSource, rowRef, error) {
	ref, err := l.App().ref(path)
	if err != nil {
		return model.LogSource{}, ref, err
	}
	ns, _ := client.Namespaced(ref.Path)
	if _, err = ref.Factory.CanForResource(ns, client.PodGVR, client.ListAccess); err != nil {
		return model.LogSource{}, ref, err
	}
	opts := l.buildLogOpts(ref.Path, "", prev)
	if l.optionsFn != nil {
		if opts, err = l.optionsFn(path, prev); err != nil {
			return model.LogSource{}, ref, err
		}
	}
	if l.App().isFleet() {
		opts.Cluster = l.App().clusterLabel(ref.Cluster)
		opts.ClusterColor = l.App().clusterColor(ref.Cluster)
	}

	return model.LogSource{Factory: ref.Factory, Opts: opts}, ref, nil
}

// memberPaths returns the paths of rows with those that stand for several
// clusters replaced by the path of the object on each cluster that may have it.
func (l *LogsExtender) memberPaths(paths []string) []string {
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		if !client.IsGroupFQN(p) {
			out = append(out, p)
			continue
		}
		// Every cluster that may have it: one that can't be read says so in
		// the log, and is in its tally.
		g, _ := groupTargetOf(l.GetTable().GetModel(), p)
		for _, m := range g.Members {
			out = append(out, m.Path)
		}
	}

	return out
}

func allResources(paths []string) bool {
	for _, p := range paths {
		if !isResourcePath(client.PlainPath(p)) {
			return false
		}
	}

	return true
}

// showMultiLogs shows the logs of several rows, which may live in different
// clusters, in one viewer.
func (l *LogsExtender) showMultiLogs(paths []string, prev bool) {
	lv, err := l.newMultiLog(paths, prev)
	if err != nil {
		l.App().Flash().Err(err)
		return
	}
	if err := l.App().inject(lv, false); err != nil {
		l.App().Flash().Err(err)
	}
}

// newMultiLog returns a log viewer with a source per row. A row that can't be
// read is reported by a line of the log, and does not fail the others.
func (l *LogsExtender) newMultiLog(paths []string, prev bool) (*Log, error) {
	var (
		ss      = make([]model.LogSource, 0, len(paths))
		plains  = make([]string, 0, len(paths))
		tailed  int
		firstEr error
	)
	for _, p := range paths {
		src, ref, err := l.logSource(p, prev)
		if err != nil {
			if firstEr == nil {
				firstEr = err
			}
			ss = append(ss, l.App().errSource(ref.Cluster, ref.Path, err))
			continue
		}
		tailed++
		ss = append(ss, src)
		if plain := client.PlainPath(p); !slices.Contains(plains, plain) {
			plains = append(plains, plain)
		}
	}
	if tailed == 0 {
		return nil, firstEr
	}
	lv := NewLogSources(l.GVR(), ss)
	lv.titlePath, lv.tally = strings.Join(plains, ","), tallyOf(tailed, len(paths), 0)

	return lv, nil
}

// buildLogOpts(path, co, prev, false, config.DefaultLoggerTailCount),.
func (l *LogsExtender) buildLogOpts(path, co string, prevLogs bool) *dao.LogOptions {
	cfg := l.App().Config.K9s.Logger
	opts := dao.LogOptions{
		Path:          path,
		Container:     co,
		Lines:         cfg.TailCount,
		Previous:      prevLogs,
		ShowTimestamp: cfg.ShowTime,
		LogBufferSize: cfg.LogBufferSize,
	}
	if opts.Container == "" {
		opts.AllContainers = true
	}

	return &opts
}

func podLogOptions(app *App, fqn string, prev bool, m *metav1.ObjectMeta, spec *v1.PodSpec) *dao.LogOptions {
	var (
		cc   = fetchContainers(m, spec, true)
		cfg  = app.Config.K9s.Logger
		opts = dao.LogOptions{
			Path:            fqn,
			Lines:           cfg.TailCount,
			SinceSeconds:    cfg.SinceSeconds,
			SingleContainer: len(cc) == 1,
			ShowTimestamp:   cfg.ShowTime,
			Previous:        prev,
			LogBufferSize:   cfg.LogBufferSize,
		}
	)
	if c, ok := dao.GetDefaultContainer(m, spec); ok {
		opts.Container, opts.DefaultContainer = c, c
	} else if len(cc) == 1 {
		opts.Container = cc[0]
	} else {
		opts.AllContainers = true
	}

	return &opts
}
