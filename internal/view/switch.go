// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"errors"
	"fmt"
	"log/slog"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/watch"
)

// swapConnection switches the app to the named context.
// A connection is bound to a single context for its whole life, so switching
// builds a brand new connection and factory and swaps them in. If the new
// connection can't be built or reached, the current connection, factory and
// views are left untouched and an error is returned.
func (a *App) swapConnection(name string) (*data.Context, error) {
	return a.swapConnectionTo(name, nil)
}

// swapConnectionTo is swapConnection for a selection: the fleet is not
// collapsed to the new current context but made to hold the selected contexts (see
// replaceFleet).
func (a *App) swapConnectionTo(name string, sel *config.FleetSelection) (*data.Context, error) {
	oldConn := a.Conn()
	if oldConn == nil || oldConn.Config() == nil {
		return nil, errors.New("no active connection to switch from")
	}
	slog.Debug("Switching context", slogs.Context, name)

	newCfg, err := oldConn.Config().ForContext(name)
	if err != nil {
		return nil, err
	}
	// The proxy is a per context setting: don't leak the previous context's one.
	newCfg.SetProxy(nil)
	proxy, err := a.Config.K9s.ContextProxy(name)
	if err != nil {
		return nil, err
	}
	if proxy != nil {
		newCfg.SetProxy(proxy)
	}
	fleetName := ""
	if sel != nil {
		fleetName = sel.Name
	}
	newCfg.SetMetricsSpec(a.Config.K9s.MetricsSpecFor(name, fleetName))
	newConn, err := client.NewConnection(newCfg, slog.Default())
	if err != nil {
		return nil, fmt.Errorf("unable to switch to context %q: %w", name, err)
	}

	// From here on the new connection is good: swap it in.
	oldName := a.Config.ActiveContextName()
	a.Config.SetConnection(newConn)
	a.Config.Reset()
	ct, err := a.Config.ActivateContext(name)
	if err != nil {
		// Roll back to the connection we were using.
		a.Config.SetConnection(oldConn)
		a.Config.Reset()
		if oldName != "" {
			if _, e := a.Config.ActivateContext(oldName); e != nil {
				slog.Error("Unable to restore context", slogs.Context, oldName, slogs.Error, e)
			}
		}
		return nil, err
	}

	oldFactory := a.factory
	a.setFactory(watch.NewFactory(newConn))
	a.replaceFleet(oldFactory, newConn, name, sel)
	if a.clusterModel == nil {
		a.clusterModel = model.NewClusterInfo(a.factory, a.version, a.Config.K9s)
		a.clusterModel.SetFleetSource(a.headerFleetView)
		a.clusterModel.AddListener(a.clusterInfo())
		a.clusterModel.AddListener(a.statusIndicator())
	} else {
		a.clusterModel.Rebind(a.factory)
	}
	if a.command != nil {
		a.command.rebind(a.factory)
	}

	return ct, nil
}
