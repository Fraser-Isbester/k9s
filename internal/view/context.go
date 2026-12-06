// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/ui/dialog"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
)

const (
	renamePage = "rename"
	inputField = "New name:"
)

// Context presents a context viewer.
type Context struct {
	ResourceViewer
}

// NewContext returns a new viewer.
func NewContext(gvr *client.GVR) ResourceViewer {
	c := Context{
		ResourceViewer: NewBrowser(gvr),
	}
	c.GetTable().SetEnterFn(c.useCtx)
	c.SetContextFn(c.fleetContext)
	c.AddBindKeysFn(c.bindKeys)

	return &c
}

// fleetContext tells the model how contexts relate to the fleet.
func (c *Context) fleetContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, internal.KeyFleetInfo, render.FleetLookup(c.App().fleetRole))
}

func (c *Context) bindKeys(aa *ui.KeyActions) {
	aa.Delete(ui.KeyShiftA)
	// A mark is what makes a fleet of contexts.
	aa.Add(ui.KeySpace, ui.NewKeyAction("Mark", c.GetTable().markCmd, true))
	aa.Add(ui.KeyU, ui.NewKeyAction("Use as Fleet", c.useFleetCmd, true))
	aa.Add(ui.KeyP, ui.NewKeyAction("Make Primary", c.makePrimaryCmd, true))
	if !c.App().Config.IsReadOnly() {
		c.bindDangerousKeys(aa)
	}
}

func (c *Context) bindDangerousKeys(aa *ui.KeyActions) {
	aa.Add(ui.KeyR, ui.NewKeyAction("Rename", c.renameCmd, true))
	aa.Add(tcell.KeyCtrlD, ui.NewKeyAction("Delete", c.deleteCmd, true))
}

func (c *Context) renameCmd(evt *tcell.EventKey) *tcell.EventKey {
	contextName := c.GetTable().GetSelectedItem()
	if contextName == "" {
		return evt
	}
	if err := c.App().checkNotMember(contextName, "rename"); err != nil {
		c.App().Flash().Err(err)
		return nil
	}

	c.showRenameModal(contextName, c.renameDialogCallback)

	return nil
}

func (c *Context) deleteCmd(evt *tcell.EventKey) *tcell.EventKey {
	contextName := c.GetTable().GetSelectedItem()
	if contextName == "" {
		return evt
	}
	if err := c.App().checkNotMember(contextName, "delete"); err != nil {
		c.App().Flash().Err(err)
		return nil
	}

	d := c.App().Styles.Dialog()
	dialog.ShowConfirm(&d, c.App().Content.Pages, "Delete", fmt.Sprintf("Delete context %q?", contextName), func() {
		if err := c.App().factory.Client().Config().DelContext(contextName); err != nil {
			c.App().Flash().Err(err)
			return
		}
		c.Refresh()
	}, func() {})

	return nil
}

func (c *Context) renameDialogCallback(form *tview.Form, contextName string) error {
	app := c.App()
	if err := app.checkNotMember(contextName, "rename"); err != nil {
		return err
	}
	input := form.GetFormItemByLabel(inputField).(*tview.InputField)
	if err := app.factory.Client().Config().RenameContext(contextName, input.GetText()); err != nil {
		c.App().Flash().Err(err)
		return nil
	}
	c.Refresh()
	return nil
}

func (c *Context) showRenameModal(name string, ok func(form *tview.Form, contextName string) error) {
	app := c.App()
	styles := app.Styles.Dialog()

	f := tview.NewForm().
		SetItemPadding(0).
		SetButtonsAlign(tview.AlignCenter).
		SetButtonBackgroundColor(styles.ButtonBgColor.Color()).
		SetButtonTextColor(styles.ButtonFgColor.Color()).
		SetLabelColor(styles.LabelFgColor.Color()).
		SetFieldTextColor(styles.FieldFgColor.Color())
	f.AddInputField(inputField, name, 0, nil, nil).
		AddButton("OK", func() {
			if err := ok(f, name); err != nil {
				app.Flash().Err(err)
				return
			}
			app.Content.Pages.RemovePage(renamePage)
		}).
		AddButton("Cancel", func() {
			app.Content.RemovePage(renamePage)
		})

	m := tview.NewModalForm("<Rename>", f)
	m.SetText(fmt.Sprintf("Rename context %q?", name))
	m.SetDoneFunc(func(int, string) {
		app.Content.RemovePage(renamePage)
	})
	app.Content.AddPage(renamePage, m, false, false)
	app.Content.ShowPage(renamePage)

	for i := range f.GetButtonCount() {
		f.GetButton(i).
			SetBackgroundColorActivated(styles.ButtonFocusBgColor.Color()).
			SetLabelColorActivated(styles.ButtonFocusFgColor.Color())
	}
}

// makePrimaryCmd makes the context under the cursor the primary of the fleet.
// The members stay as they are: nothing is dialed or rebuilt.
func (c *Context) makePrimaryCmd(evt *tcell.EventKey) *tcell.EventKey {
	app := c.App()
	name := c.GetTable().GetSelectedItem()
	if name == "" {
		return evt
	}
	if !app.multiCluster() {
		app.Flash().Warn("Not in a fleet: mark contexts and press u, or use `ctx +<name>`")
		return nil
	}
	if err := app.adjustFleet(&cmd.ContextSelector{Kind: cmd.SelectPrimary, Contexts: []string{name}}); err != nil {
		app.Flash().Err(err)
		return nil
	}
	c.Refresh()

	return nil
}

// useFleetCmd makes the marked contexts the fleet.
func (c *Context) useFleetCmd(*tcell.EventKey) *tcell.EventKey {
	app := c.App()
	marked := c.GetTable().MarkedItems()
	if len(marked) == 0 {
		app.Flash().Warn("Mark the contexts to use as a fleet first")
		return nil
	}
	sel := app.fleetFromMarks(marked, c.GetTable().GetSelectedItem())
	if err := useFleet(app, sel); err != nil {
		app.Flash().Err(err)
		return nil
	}
	app.clearHistory()
	c.GetTable().ClearMarks()
	c.Refresh()
	c.GetTable().Select(1, 0)

	return nil
}

func (c *Context) useCtx(app *App, _ ui.Tabular, gvr *client.GVR, path string) {
	slog.Debug("Using context",
		slogs.GVR, gvr,
		slogs.FQN, path,
	)
	if err := useContext(app, path); err != nil {
		app.Flash().Err(err)
		return
	}
	c.App().clearHistory()
	c.Refresh()
	c.GetTable().Select(1, 0)
}

// useContext switches to the context, or sets the fleet, the argument names.
func useContext(app *App, arg string) error {
	s, err := cmd.ParseContextSelector(arg)
	if err != nil {
		return err
	}
	if s.Kind == cmd.SelectAdjust || s.Kind == cmd.SelectPrimary {
		return app.adjustFleet(&s)
	}
	sel, err := app.resolveSelector(&s)
	if err != nil {
		return err
	}

	return useFleet(app, sel)
}

// useFleet makes the selection the fleet. A single context is a plain, forced
// context switch.
func useFleet(app *App, sel config.FleetSelection) (err error) {
	if e := checkSwitchable(app, sel.Primary); e != nil {
		return e
	}
	force := !sel.IsFleet()
	if top := app.Content.Top(); top != nil && (force || sel.Primary != app.Config.ActiveContextName()) {
		top.Stop()
		// A failed switch leaves the current views untouched.
		defer func() {
			if err != nil {
				top.Start()
			}
		}()
	}

	app.Config.K9s.ToggleContextSwitch(true)
	defer app.Config.K9s.ToggleContextSwitch(false)

	// Save config prior to context switch...
	if err := app.Config.Save(true); err != nil {
		slog.Error("Fail to save config to disk", slogs.Subsys, "config", slogs.Error, err)
	}

	if err := app.applyFleet(sel, cmd.NewInterpreter(""), force); err != nil {
		slog.Error("Context switch failed during use command", slogs.Error, err)
		return err
	}

	return nil
}

// checkSwitchable verifies a context can be switched to. The actual switch is
// orchestrated by App.switchContext.
func checkSwitchable(app *App, name string) error {
	res, err := dao.AccessorFor(app.factory, client.CtGVR)
	if err != nil {
		return err
	}
	switcher, ok := res.(dao.Switchable)
	if !ok {
		return errors.New("expecting a switchable resource")
	}

	return switcher.CanSwitch(name)
}
