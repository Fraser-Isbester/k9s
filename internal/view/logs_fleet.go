// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
)

// clusterLabel returns the name a cluster is shown with: its alias, if it has
// one. A blank cluster is the current context's.
func (a *App) clusterLabel(cluster string) string {
	if cluster == "" {
		cluster = a.currentName()
	}
	if alias := a.Config.FleetSelection().Aliases[cluster]; alias != "" {
		return alias
	}

	return cluster
}

// clusterColor returns the color a cluster is shown in, as a tview color. It is
// blank if the cluster has none, or one that is not a color.
func (a *App) clusterColor(cluster string) string {
	if cluster == "" {
		cluster = a.currentName()
	}
	c := a.Config.FleetSelection().Colors[cluster]
	if c == "" || config.NewColor(c).Color() == tcell.ColorDefault {
		return ""
	}

	return config.NewColor(c).String()
}

// errSource is the source of a row whose logs can't be read: it tells why.
func (a *App) errSource(cluster, path string, err error) model.LogSource {
	label := a.clusterLabel(cluster)
	opts := &dao.LogOptions{Path: path, Cluster: label}
	note := dao.NewErrLogItem(fmt.Errorf("%s: %s", label, tview.Escape(err.Error())))

	return model.LogSource{Opts: opts, Note: note}
}

// infoSource is the source of a cluster that is left out of a log: it tells why.
func (a *App) infoSource(cluster, path, msg string) model.LogSource {
	label := a.clusterLabel(cluster)
	opts := &dao.LogOptions{Path: path, Cluster: label}

	return model.LogSource{Opts: opts, Note: dao.NewInfoLogItem(tview.Escape(label + ": " + msg))}
}

// tallyOf renders how many of the clusters that have what is tailed are tailed,
// and how many clusters do not have it, which is no fault of theirs.
func tallyOf(ok, total, na int) string {
	if na == 0 {
		return fmt.Sprintf("⎈%d/%d", ok, total)
	}

	return fmt.Sprintf("⎈%d/%d +%dn/a", ok, total, na)
}

// fleetLoggable returns true for the resources whose logs can be tailed in
// every cluster of a fleet.
func fleetLoggable(gvr *client.GVR) bool {
	switch gvr {
	case client.PodGVR, client.DpGVR, client.StsGVR, client.DsGVR, client.JobGVR, client.SvcGVR:
		return true
	default:
		return false
	}
}

// fleetLogs returns true if the viewer lets logs be tailed in every cluster.
func (l *LogsExtender) fleetLogs() bool {
	return fleetLoggable(l.GVR()) && l.App().isFleet()
}

func (l *LogsExtender) fleetLogsCmd(evt *tcell.EventKey) *tcell.EventKey {
	return l.tailFleet(false)(evt)
}

// tailFleet tails the selected row, or the previous logs of it, on every cluster.
func (l *LogsExtender) tailFleet(prev bool) func(*tcell.EventKey) *tcell.EventKey {
	return func(evt *tcell.EventKey) *tcell.EventKey {
		if !l.fleetLogs() {
			return evt
		}
		// A row of an object on several clusters has its plain path tailed.
		plain := client.GroupPath(l.GetTable().GetSelectedItem())
		if !isResourcePath(plain) {
			return nil
		}
		lv, err := l.newFleetLogOf(plain, prev)
		if err != nil {
			l.App().Flash().Err(err)
			return nil
		}
		if err := l.App().inject(lv, false); err != nil {
			l.App().Flash().Err(err)
		}

		return nil
	}
}

// newFleetLog returns a log viewer that tails a resource, by its plain path,
// in every ready cluster. A cluster that does not have the resource is left
// out, and says so. A cluster that can't be read is reported by a line of the
// log, and does not fail the others.
func (l *LogsExtender) newFleetLog(plain string) (*Log, error) {
	return l.newFleetLogOf(plain, false)
}

// newFleetLogOf is newFleetLog, of the previous logs if prev.
func (l *LogsExtender) newFleetLogOf(plain string, prev bool) (*Log, error) {
	app := l.App()
	sessions := app.fleet.Sessions()
	if len(sessions) == 0 {
		return nil, fmt.Errorf("no ready cluster to tail %s on", plain)
	}

	type logEntry struct {
		src     model.LogSource
		tailed  bool
		missing bool
	}

	summary := fleet.NewCollector[logEntry](0, 0).Collect(
		context.Background(),
		sessions,
		func(_ context.Context, s *fleet.Session) (logEntry, error) {
			name := string(s.Name())
			if s.Health() != fleet.Ready {
				msg := "not ready, skipped"
				if err := s.Err(); err != nil {
					msg += ": " + shorten(err.Error())
				}

				return logEntry{src: app.infoSource(name, plain, msg)}, nil
			}
			if l.optionsFn == nil && l.GVR() == client.SvcGVR {
				if _, err := s.Factory().Get(client.SvcGVR, plain, true, labels.Everything()); err != nil {
					if isNotFound(err) {
						return logEntry{
							src:     app.infoSource(name, plain, fmt.Sprintf("%s not found, skipped", plain)),
							missing: true,
						}, nil
					}

					return logEntry{src: app.errSource(name, plain, err)}, nil
				}
			}
			src, ref, err := l.logSource(client.ClusterFQN(name, plain), prev)
			switch {
			case err == nil:
				return logEntry{src: src, tailed: true}, nil
			case isNotFound(err):
				return logEntry{
					src:     app.infoSource(name, plain, fmt.Sprintf("%s not found, skipped", plain)),
					missing: true,
				}, nil
			default:
				return logEntry{src: app.errSource(ref.Cluster, ref.Path, err)}, nil
			}
		},
	)

	var (
		ss      = make([]model.LogSource, 0, len(summary.Results))
		tailed  int
		missing int
	)
	for _, r := range summary.Results {
		if r.Err != nil {
			ss = append(ss, app.errSource(string(r.Cluster), plain, r.Err))
			continue
		}
		if r.Value.tailed {
			tailed++
		}
		if r.Value.missing {
			missing++
		}
		ss = append(ss, r.Value.src)
	}
	if tailed == 0 {
		return nil, fmt.Errorf("no ready cluster to tail %s on", plain)
	}
	lv := NewLogSources(l.GVR(), ss)
	lv.titlePath, lv.tally = plain, tallyOf(tailed, len(sessions)-missing, missing)

	return lv, nil
}

// isNotFound returns true if the error says the resource does not exist.
func isNotFound(err error) bool {
	var st kerrors.APIStatus
	if errors.As(err, &st) {
		return kerrors.IsNotFound(err)
	}

	return strings.Contains(err.Error(), "not found")
}
