// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"strconv"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
)

const agentStatusIdle = "idle"

// agentSessionProvider is an optional interface that App may implement to
// manage multiple concurrent agent sessions. When absent, Agents falls back
// to the single active agent panel session.
type agentSessionProvider interface {
	listAgentSessions() []*render.AgentEntry
	focusAgentSession(id string) error
	closeAgentSession(id string) error
	newAgentSession()
}

// Agents presents active agent sessions as a first-class table view.
type Agents struct {
	ResourceViewer
}

// NewAgents returns a new agent sessions viewer.
func NewAgents(gvr *client.GVR) ResourceViewer {
	a := Agents{ResourceViewer: NewBrowser(gvr)}
	a.GetTable().SetEnterFn(a.focusSession)
	a.SetContextFn(a.agentContext)
	a.AddBindKeysFn(a.bindKeys)
	a.GetTable().SetSortCol("SESSION", true)

	return &a
}

func (a *Agents) bindKeys(aa *ui.KeyActions) {
	aa.Delete(ui.KeyShiftA)
	hintEnter(aa, "Focus")
	aa.Add(ui.KeyN, ui.NewKeyAction("New", a.newCmd, true))
	aa.Add(tcell.KeyCtrlD, ui.NewKeyAction("Kill", a.closeCmd, true))
}

func (a *Agents) agentContext(ctx context.Context) context.Context {
	return render.WithAgentCatalog(ctx, a.listEntries)
}

func (a *Agents) listEntries() []*render.AgentEntry {
	app := a.App()
	if app == nil {
		return nil
	}
	if p, ok := any(app).(agentSessionProvider); ok {
		return p.listAgentSessions()
	}
	if app.agentPanel == nil {
		return nil
	}

	modelName := "-"
	status := agentStatusIdle
	if conv := app.agentPanel.Conversation(); conv != nil {
		info := conv.Info()
		if info.Model != "" {
			modelName = info.Model
		}
	}
	watches := "0"
	if app.agentWatch != nil {
		watches = strconv.Itoa(app.agentWatch.Count())
	}

	return []*render.AgentEntry{
		{
			Session:  "default",
			Status:   status,
			Model:    modelName,
			Tools:    "-",
			Watches:  watches,
			Activity: "-",
			Active:   true,
		},
	}
}

func (a *Agents) focusSession(app *App, _ ui.Tabular, _ *client.GVR, id string) {
	if id == "" || app == nil {
		return
	}
	if p, ok := any(app).(agentSessionProvider); ok {
		if err := p.focusAgentSession(id); err != nil {
			app.Flash().Err(err)
			return
		}
		a.Refresh()
		return
	}
	app.showAgent(true)
}

func (a *Agents) closeCmd(evt *tcell.EventKey) *tcell.EventKey {
	id := a.GetTable().GetSelectedItem()
	if id == "" {
		return evt
	}
	app := a.App()
	if app == nil {
		return nil
	}

	var err error
	if p, ok := any(app).(agentSessionProvider); ok {
		err = p.closeAgentSession(id)
	} else if app.agentPanel != nil {
		app.hideAgent()
	} else {
		err = fmt.Errorf("no active agent session %q", id)
	}
	if err != nil {
		app.Flash().Err(err)
		return nil
	}
	app.Flash().Infof("Killed agent session %s", id)
	a.Refresh()

	return nil
}

func (a *Agents) newCmd(*tcell.EventKey) *tcell.EventKey {
	app := a.App()
	if app == nil {
		return nil
	}
	if p, ok := any(app).(agentSessionProvider); ok {
		p.newAgentSession()
	} else {
		app.showAgent(true)
	}
	a.Refresh()

	return nil
}
