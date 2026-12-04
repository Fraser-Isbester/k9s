// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var pulseTagRX = regexp.MustCompile(`\[[#a-zA-Z0-9:\-]*\]`)

func plainPulseTitle(p *Pulse) string {
	return pulseTagRX.ReplaceAllString(p.GetTitle(), "")
}

// pulse returns an initialized pulse of all namespaces, and stops it when the
// test is over.
func (r *routeEnv) pulse(t *testing.T, command string) *Pulse {
	t.Helper()

	return r.pulseIn(t, client.NamespaceAll, command)
}

func (r *routeEnv) pulseIn(t *testing.T, ns, command string) *Pulse {
	t.Helper()

	require.NoError(t, r.app.Config.SetActiveNamespace(ns))
	require.NoError(t, r.app.command.Init(r.app.Config.ContextAliasesPath()))
	p := NewPulse(client.PuGVR).(*Pulse)
	p.SetCommand(cmd.NewInterpreter(command))
	require.NoError(t, p.Init(r.ctx()))
	t.Cleanup(p.Stop)

	return p
}

func statuses(ss ...model.ClusterState) []model.ClusterStatus {
	names := []string{cA, cB, "gamma", "delta"}
	out := make([]model.ClusterStatus, len(ss))
	for i, s := range ss {
		out[i] = model.ClusterStatus{Cluster: names[i], State: s}
		if s != model.ClusterOK {
			out[i].Err = errors.New("pulse timed out")
		}
	}

	return out
}

func TestPulseFleetTitle(t *testing.T) {
	e := newRouteEnv(t)
	p := e.pulse(t, "pulse")

	assert.Equal(t, " Pulses(fleet) ⎈… ", plainPulseTitle(p), "until the fleet is read")

	p.ClustersChanged(statuses(model.ClusterOK, model.ClusterOK))
	assert.Equal(t, " Pulses(fleet) ⎈2/2 ", plainPulseTitle(p))

	p.ClustersChanged(statuses(model.ClusterOK, model.ClusterFailed))
	assert.Equal(t, " Pulses(fleet) ⎈1/2 ✗ "+cB+" ", plainPulseTitle(p), "names what is left out")
}

func TestPulseFleetTitleNamesTheFleetAndItsAliases(t *testing.T) {
	e := newRouteEnv(t)
	sel := e.app.Config.FleetSelection()
	sel.Name, sel.Aliases = "prod", map[string]string{cB: "bee"}
	e.app.Config.SetFleetSelection(sel)
	p := e.pulse(t, "pulse")

	p.ClustersChanged(statuses(model.ClusterOK, model.ClusterFailed))
	assert.Equal(t, " Pulses(fleet prod) ⎈1/2 ✗ bee ", plainPulseTitle(p))
}

func TestPulseFleetTitleNamesFewClusters(t *testing.T) {
	e := newRouteEnv(t)
	p := e.pulse(t, "pulse")

	p.ClustersChanged(statuses(model.ClusterOK, model.ClusterFailed, model.ClusterFailed, model.ClusterFailed))
	assert.Equal(t, " Pulses(fleet) ⎈1/4 ✗ "+cB+",gamma,+1 ", plainPulseTitle(p))
}

func TestPulseFleetTitleKeepsTheNamespace(t *testing.T) {
	e := newRouteEnv(t)
	p := e.pulseIn(t, "kube-system", "pulse")

	p.ClustersChanged(statuses(model.ClusterOK, model.ClusterOK))
	assert.Equal(t, " Pulses(fleet) [kube-system] ⎈2/2 ", plainPulseTitle(p))
}

func TestPulseScopeCyclesFleetThenEachMemberThenFleet(t *testing.T) {
	e := newRouteEnv(t)
	p := e.pulse(t, "pulse")

	a, ok := p.actions.Get(ui.KeyC)
	require.True(t, ok, "the scope has a key")
	assert.Equal(t, "Cluster", a.Description)
	assert.Empty(t, p.scope)

	scopes := []string{cA, cB, ""}
	for _, want := range scopes {
		require.Nil(t, a.Action(nil))
		assert.Equal(t, want, p.scope)
		ctx := p.defaultContext()
		pin, _ := ctx.Value(internal.KeyClusterPin).(string)
		assert.Equal(t, want, pin)
		assert.Same(t, e.app.fleet, ctx.Value(internal.KeyFleet))
		if want == "" {
			assert.Equal(t, " Pulses(fleet) ⎈… ", plainPulseTitle(p))
		} else {
			assert.Equal(t, " Pulses("+want+") ⎈… ", plainPulseTitle(p), "nothing is known of the member yet")
		}
	}
}

func TestPulseScopeTitleOfAMember(t *testing.T) {
	e := newRouteEnv(t)
	p := e.pulse(t, "pulse @"+cB)
	require.Equal(t, cB, p.scope)

	p.ClustersChanged(statuses(model.ClusterOK)[:1])
	assert.Equal(t, " Pulses("+cB+") ", plainPulseTitle(p), "a member that is in says nothing more")

	p.ClustersChanged(statuses(model.ClusterFailed))
	assert.Equal(t, " Pulses("+cB+") ⎈0/1 ", plainPulseTitle(p), "one that is out is told")
}

func TestPulseCommandOpensScopedToAMember(t *testing.T) {
	e := newRouteEnv(t)
	a := e.app
	require.NoError(t, a.command.Init(a.Config.ContextAliasesPath()))
	sel := a.Config.FleetSelection()
	sel.Aliases = map[string]string{cB: "bee"}
	a.Config.SetFleetSelection(sel)

	for _, arg := range []string{cB, "bee"} {
		require.NoError(t, a.command.run(cmd.NewInterpreter("pulse @"+arg), "", true, true))

		p, ok := a.Content.Top().(*Pulse)
		require.True(t, ok, arg)
		assert.Equal(t, cB, p.scope, arg)
		assert.Equal(t, []string{cA, cB}, a.Config.FleetSelection().Contexts, "the fleet is left as it is")
		assert.Equal(t, cA, a.Config.ActiveContextName())
		p.Stop()
	}

	require.NoError(t, a.command.run(cmd.NewInterpreter("pulse"), "", true, true))
	p, ok := a.Content.Top().(*Pulse)
	require.True(t, ok)
	assert.Empty(t, p.scope)
	p.Stop()
}

func TestPulseScopesOnlyAMember(t *testing.T) {
	e := newRouteEnv(t)
	a := e.app

	uu := map[string]struct {
		gvr  *client.GVR
		line string
		want bool
	}{
		"member":         {gvr: client.PuGVR, line: "pulse @" + cB, want: true},
		"no-argument":    {gvr: client.PuGVR, line: "pulse"},
		"not-a-member":   {gvr: client.PuGVR, line: "pulse @elsewhere"},
		"several":        {gvr: client.PuGVR, line: "pulse @" + cA + "," + cB},
		"another-view":   {gvr: client.PodGVR, line: "pods @" + cB},
		"whole-selector": {gvr: client.PuGVR, line: "pulse @all"},
	}
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, a.scopesPulse(u.gvr, cmd.NewInterpreter(u.line)))
		})
	}
}

// drill focuses a gauge of the pulse, goes to its table and returns the context
// the table lists with.
func drill(t *testing.T, e *routeEnv, p *Pulse, gvr *client.GVR) (ResourceViewer, context.Context) {
	t.Helper()

	e.app.SetFocus(p.charts[gvr])
	require.Nil(t, p.enterCmd(tcell.NewEventKey(tcell.KeyEnter, 0, tcell.ModNone)))
	v, ok := e.app.Content.Top().(ResourceViewer)
	require.True(t, ok, "%T", e.app.Content.Top())
	v.Start()
	t.Cleanup(v.Stop)

	return v, v.GetTable().GetContext()
}

func TestPulseDrillsIntoTheMergedTable(t *testing.T) {
	e := newRouteEnv(t)
	p := e.pulse(t, "pulse")

	v, ctx := drill(t, e, p, client.PodGVR)

	assert.Equal(t, client.PodGVR, v.GVR())
	assert.Empty(t, v.GetTable().Pin(), "merged across the fleet")
	assert.Nil(t, ctx.Value(internal.KeyClusterPin))
	assert.Same(t, e.app.fleet, ctx.Value(internal.KeyFleet))
}

func TestPulseDrillsIntoTheTableOfTheMember(t *testing.T) {
	e := newRouteEnv(t)
	p := e.pulse(t, "pulse @"+cB)

	v, ctx := drill(t, e, p, client.PodGVR)

	assert.Equal(t, client.PodGVR, v.GVR())
	assert.Equal(t, cB, v.GetTable().Pin(), "pinned to the member")
	assert.Equal(t, cB, ctx.Value(internal.KeyClusterPin))
	sb, _ := e.app.fleet.Get(cB)
	assert.Same(t, sb.Factory(), ctx.Value(internal.KeyFactory))
}

func TestPulseDrillOfTheLoadGoesToPods(t *testing.T) {
	e := newRouteEnv(t)
	p := e.pulse(t, "pulse @"+cB)
	p.metrics = true
	p.build(0)

	v, _ := drill(t, e, p, client.CpuGVR)

	assert.Equal(t, client.PodGVR, v.GVR())
	assert.Equal(t, cB, v.GetTable().Pin())
}

func TestPulseSingleClusterHasNoScope(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	p := NewPulse(client.PuGVR).(*Pulse)
	require.NoError(t, p.Init(context.WithValue(context.Background(), internal.KeyApp, e.app)))
	t.Cleanup(p.Stop)

	_, ok := p.actions.Get(ui.KeyC)
	assert.False(t, ok, "nothing to cycle")
	assert.Equal(t, " Pulses(default) ", plainPulseTitle(p))
	assert.Nil(t, p.defaultContext().Value(internal.KeyFleet))
	assert.Nil(t, p.defaultContext().Value(internal.KeyClusterPin))
}

func TestPulseLoadLegendTellsWhoDoesNotReport(t *testing.T) {
	e := newRouteEnv(t)
	p := e.pulse(t, "pulse")

	tags := func(rep, cov string) map[string]string {
		return map[string]string{model.TagReport: rep, model.TagCovered: cov}
	}
	assert.Empty(t, p.coverage(nil), "a single cluster")
	assert.Empty(t, p.coverage(tags("3", "3")))
	assert.Contains(t, p.coverage(tags("2", "3")), "⎈2/3")
}
