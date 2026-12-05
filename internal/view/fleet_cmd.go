// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui/dialog"
	"github.com/derailed/k9s/internal/view/cmd"
)

// fleetCmd runs `fleet save <name>` and `fleet rm <name>`.
func (a *App) fleetCmd(p *cmd.Interpreter) error {
	sub, args, _ := p.FleetArgs()
	switch sub {
	case "save":
		if len(args) != 1 {
			return errors.New("invalid command. Use `fleet save <name>`")
		}
		return a.saveFleet(args[0])
	case "mode":
		return a.fleetMode(args)
	case "rm":
		if len(args) != 1 {
			return errors.New("invalid command. Use `fleet rm <name>`")
		}
		return a.removeFleet(args[0])
	default:
		return fmt.Errorf("unknown fleet command %q. Use `fleet`, `fleet save <name>`, `fleet rm <name>` or `fleet mode on|off`", sub)
	}
}

// confirm asks the user to agree before something is overwritten or deleted.
func (a *App) confirm(title, msg string, ok func()) {
	if a.confirmFn != nil {
		a.confirmFn(title, msg, ok)
		return
	}
	d := a.Styles.Dialog()
	dialog.ShowConfirm(&d, a.Content.Pages, title, msg, ok, func() {})
}

// saveFleet writes the fleet the session runs to the config under a name. A
// fleet already saved under it is only replaced once the user agrees.
func (a *App) saveFleet(name string) error {
	if err := config.ValidateFleetName(name); err != nil {
		return err
	}
	sel := a.currentSelection()
	if !sel.IsFleet() {
		return errors.New("nothing to save: this is a single cluster. Add members with `ctx +<name>` first")
	}
	save := func() {
		if err := a.Config.SaveFleet(name, sel); err != nil {
			a.Flash().Err(err)
			return
		}
		sel.Name = name
		a.Config.SetFleetSelection(sel)
		a.applyMetricsSpecs()
		a.refreshHeader()
		a.refreshViews()
		a.Flash().Infof("Fleet %s saved: %d contexts", name, len(sel.Contexts))
	}

	old, ok := a.Config.FleetDef(name)
	switch {
	case !ok:
		save()
	case slices.Equal(old.Contexts, sel.Contexts) &&
		maps.Equal(old.Aliases, restrictKeys(sel.Aliases, sel.Contexts)) &&
		maps.Equal(old.Colors, restrictKeys(sel.Colors, sel.Contexts)):
		sel.Name = name
		a.Config.SetFleetSelection(sel)
		a.applyMetricsSpecs()
		a.refreshHeader()
		a.Flash().Infof("Fleet %s is already saved as it is", name)
	default:
		a.confirm("Overwrite", fmt.Sprintf("Fleet %q is already saved with %d contexts. Replace it with these %d?", name, len(old.Contexts), len(sel.Contexts)), save)
	}

	return nil
}

// removeFleet deletes a fleet from the config once the user agrees. A fleet
// that is running keeps running, as an ad-hoc one.
func (a *App) removeFleet(name string) error {
	if !a.Config.HasFleet(name) {
		return fmt.Errorf("fleet %q not found in config, available fleets: %s", name, availableList(a.Config.FleetNames()))
	}
	a.confirm("Delete", fmt.Sprintf("Delete fleet %q from the config?", name), func() {
		if err := a.Config.DeleteFleet(name); err != nil {
			a.Flash().Err(err)
			return
		}
		if sel := a.Config.FleetSelection(); sel.Name == name {
			sel.Name = ""
			a.Config.SetFleetSelection(sel)
			a.applyMetricsSpecs()
			a.refreshHeader()
		}
		a.refreshViews()
		a.Flash().Infof("Fleet %s deleted", name)
	})

	return nil
}

func availableList(names []string) string {
	if len(names) == 0 {
		return "none"
	}

	return strings.Join(names, ", ")
}

// fleetCatalog lists the fleets of the config for the fleets view.
func (a *App) fleetCatalog() []*render.FleetEntry {
	known, err := a.kubeContexts()
	if err != nil {
		known = nil
	}
	active := a.Config.FleetSelection()
	names := a.Config.FleetNames()
	out := make([]*render.FleetEntry, 0, len(names))
	for _, n := range names {
		f, ok := a.Config.FleetDef(n)
		if !ok {
			continue
		}
		e := &render.FleetEntry{
			Name:     n,
			Contexts: f.Contexts,
			Aliases:  f.Aliases,
			Active:   active.IsFleet() && active.Name == n,
		}
		if known != nil {
			for _, c := range f.Contexts {
				if !slices.Contains(known, c) {
					e.Missing = append(e.Missing, c)
				}
			}
		}
		out = append(out, e)
	}

	return out
}
