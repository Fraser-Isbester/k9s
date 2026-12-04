// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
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
	aa.Bulk(ui.KeyMap{
		ui.KeyL: ui.NewKeyAction("Logs", l.logsCmd(false), true),
		ui.KeyP: ui.NewKeyAction("Logs Previous", l.logsCmd(true), true),
	})
}

func (l *LogsExtender) logsCmd(prev bool) func(evt *tcell.EventKey) *tcell.EventKey {
	return func(*tcell.EventKey) *tcell.EventKey {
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
	ref, err := l.App().ref(path)
	if err != nil {
		return nil, err
	}
	ns, _ := client.Namespaced(ref.Path)
	if _, err = ref.Factory.CanForResource(ns, client.PodGVR, client.ListAccess); err != nil {
		return nil, err
	}
	opts := l.buildLogOpts(ref.Path, "", prev)
	if l.optionsFn != nil {
		if opts, err = l.optionsFn(prev); err != nil {
			return nil, err
		}
	}
	lv := NewLog(l.GVR(), opts)
	lv.cluster = ref.Cluster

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
