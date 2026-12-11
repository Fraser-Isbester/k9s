// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/istio"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/watch"
)

// istioTimeout bounds the discovery of the clusters of a mesh.
const istioTimeout = 15 * time.Second

// meshState holds what the app keeps for the Istio features.
type meshState struct {
	mx sync.Mutex
	// cache keeps the mesh identity of the clusters, for the life of their sessions.
	cache istio.Cache
	// note is the summary of the last mesh discovery, to be flashed once the
	// fleet it asked for is up. It only goes with the contexts it was made for.
	note    string
	noteFor []string
}

// istioRootNS returns the namespace Istio is installed in.
func (a *App) istioRootNS() string {
	if a.Config == nil || a.Config.K9s == nil {
		return config.DefaultIstioRootNamespace
	}

	return a.Config.K9s.IstioRootNamespace()
}

// currentFactory returns the factory of the current context's cluster.
func (a *App) currentFactory() dao.Factory {
	if s := a.currentSession(); s != nil && s.Factory() != nil {
		return s.Factory()
	}
	if a.factory != nil {
		return a.factory
	}

	return nil
}

// istioSelection builds the selection of `@istio`: the current context, and every cluster its Istio holds a remote secret for that has
// a context in the kubeconfig. It changes nothing, and returns the summary of
// what it found: it is up to the caller to apply the selection and to tell of
// it with announceMesh.
//
// A context that is itself named after the keyword is the one that is meant.
func (a *App) istioSelection(known []string, active string) (config.FleetSelection, string, error) {
	cur := a.Config.FleetSelection()
	if slices.Contains(known, "istio") {
		return config.FleetSelection{
			Contexts: []string{"istio"},
			Current:  "istio",
			Aliases:  keepKey(cur.Aliases, "istio"),
			Colors:   keepKey(cur.Colors, "istio"),
		}, "", nil
	}

	f := a.currentFactory()
	if f == nil || f.Client() == nil {
		return config.FleetSelection{}, "", errNoSession
	}
	raw, err := f.Client().Config().RawConfig()
	if err != nil {
		return config.FleetSelection{}, "", err
	}

	ctx, cancel := context.WithTimeout(context.Background(), istioTimeout)
	defer cancel()
	ps, err := istio.ListPeers(ctx, f, a.istioRootNS())
	if err != nil {
		return config.FleetSelection{}, "", fmt.Errorf("@istio on %s: %w", active, err)
	}
	choices, unmatched := istio.MatchDetail(ps.Peers, &raw)

	ctxs := []string{active}
	for i := range choices {
		if !slices.Contains(ctxs, choices[i].Context) {
			ctxs = append(ctxs, choices[i].Context)
		}
	}
	if len(ctxs) == 1 {
		return config.FleetSelection{}, "", fmt.Errorf("@istio on %s: none of the %d remote clusters has a context in your kubeconfig: %s",
			active, len(ps.Peers), describePeers(unmatched))
	}
	sel := config.FleetSelection{
		Contexts: ctxs,
		Current:  active,
		Aliases:  restrictKeys(cur.Aliases, ctxs),
		Colors:   restrictKeys(cur.Colors, ctxs),
	}
	if err := config.ValidateSelection(sel, known); err != nil {
		return config.FleetSelection{}, "", err
	}

	return sel, meshSummary(ctxs, choices, unmatched, len(ps.Skipped)), nil
}

// announceMesh tells what a mesh discovery found, for the selection about to
// be applied.
func (a *App) announceMesh(sel config.FleetSelection, note string) {
	if note == "" {
		return
	}
	if sameSelection(a.Config.FleetSelection(), sel) {
		// Applying it is a no-op, with nothing to say about it.
		a.flashLater(model.FlashInfo, note)
		return
	}
	a.setMeshNote(note, sel.Contexts)
}

func describePeers(pp []istio.Peer) string {
	ss := make([]string, len(pp))
	for i, p := range pp {
		ss[i] = fmt.Sprintf("%s (%s)", p.ClusterID, p.Server)
	}

	return strings.Join(ss, ", ")
}

// meshSummary words what a mesh discovery found, on one line.
func meshSummary(ctxs []string, choices []istio.Choice, unmatched []istio.Peer, skipped int) string {
	msg := fmt.Sprintf("Istio mesh: %d clusters (%s)", len(ctxs), strings.Join(ctxs, ", "))
	if n := len(unmatched); n > 0 {
		verb := "has"
		noun := "peer"
		if n > 1 {
			verb, noun = "have", "peers"
		}
		msg += fmt.Sprintf("; %d %s %s no matching context: %s", n, noun, verb, describePeers(unmatched))
	}
	for i := range choices {
		c := &choices[i]
		if c.Ambiguous() {
			msg += fmt.Sprintf("; %s uses context %s among %s (%s)", c.ClusterID, c.Context, strings.Join(c.Candidates, ", "), c.Reason)
		}
	}
	if skipped > 0 {
		msg += fmt.Sprintf("; %d unusable remote secret entries skipped", skipped)
	}

	return msg
}

func (a *App) setMeshNote(note string, ctxs []string) {
	a.mesh.mx.Lock()
	defer a.mesh.mx.Unlock()

	a.mesh.note, a.mesh.noteFor = note, slices.Clone(ctxs)
}

// takeMeshNote returns the note made for these contexts, once.
func (a *App) takeMeshNote(ctxs []string) string {
	a.mesh.mx.Lock()
	defer a.mesh.mx.Unlock()

	note := a.mesh.note
	if note == "" || !slices.Equal(a.mesh.noteFor, ctxs) {
		return ""
	}
	a.mesh.note, a.mesh.noteFor = "", nil

	return note
}

// fleetSummary words how the fleet is doing. What a mesh discovery found goes
// first, once, when the fleet is the one it asked for.
func (a *App) fleetSummary(sel config.FleetSelection) (lvl model.FlashLevel, msg string) {
	lvl, msg = a.plainFleetSummary(sel)
	note := a.takeMeshNote(sel.Contexts)
	switch {
	case note == "":
		return lvl, msg
	case lvl == model.FlashInfo:
		return lvl, note
	default:
		return lvl, note + " | " + msg
	}
}

// setFactory replaces the factory of the current context. It is called on the screen's
// thread, which reads the factory as it is.
func (a *App) setFactory(f *watch.Factory) {
	a.factoryMx.Lock()
	defer a.factoryMx.Unlock()

	a.factory = f
}

// sharedFactory is the factory of the current context, for who reads it off the
// screen's thread, such as the models of the Istio and flow views.
func (a *App) sharedFactory() *watch.Factory {
	a.factoryMx.RLock()
	defer a.factoryMx.RUnlock()

	return a.factory
}

// meshMembers describes the clusters of the fleet to the Istio views, the
// current context first. Without a fleet, it is the one cluster the app talks to. It is
// read from the goroutines of their models: the fleet is made once, at start,
// and the factory is read through its lock.
func (a *App) meshMembers() []istio.Member {
	sel := a.Config.FleetSelection()
	display := func(ctx string) string {
		if al := sel.Aliases[ctx]; al != "" {
			return al
		}

		return ctx
	}

	var ss []*fleet.Session
	if a.fleet != nil {
		ss = a.fleet.Sessions()
	}
	if len(ss) == 0 {
		f := a.sharedFactory()
		if f == nil {
			return nil
		}
		// The context is the one the factory talks to: the active one may
		// have been switched since the factory was read.
		var ctx string
		if c := f.Client(); c != nil {
			ctx = c.ActiveContext()
		}
		if ctx == "" {
			ctx = a.Config.ActiveContextName()
		}

		return []istio.Member{{
			Name: ctx, Context: ctx, Display: display(ctx), Health: fleet.Ready.String(),
			Ready: true, Current: true, Factory: f,
		}}
	}

	current := a.currentSession()
	slices.SortStableFunc(ss, func(x, y *fleet.Session) int {
		switch {
		case x == current && y != current:
			return -1
		case y == current && x != current:
			return 1
		default:
			return 0
		}
	})
	mm := make([]istio.Member, 0, len(ss))
	for _, s := range ss {
		m := istio.Member{
			Name:    string(s.Name()),
			Context: s.Context(),
			Display: display(s.Context()),
			Health:  s.Health().String(),
			Why:     strings.TrimPrefix(reasonOf(s), ": "),
			Ready:   s.Health() == fleet.Ready && s.Factory() != nil,
			Current: s == current,
		}
		if s.Factory() != nil {
			m.Factory = s.Factory()
		}
		mm = append(mm, m)
	}

	return mm
}

// istioEnv is what the Istio models read the clusters from.
func (a *App) istioEnv() *istio.Env {
	return &istio.Env{
		Members: a.meshMembers,
		RootNS:  a.istioRootNS(),
		Cache:   &a.mesh.cache,
	}
}

// flowEnv is what the flow model reads the clusters from.
func (a *App) flowEnv() *model.FlowEnv {
	return &model.FlowEnv{
		Members:  a.flowClusters,
		Settings: a.Config.K9s.TrafficSettings(),
	}
}

// flowClusters describes the clusters of the fleet to the flow model, the
// current context first, with the name and the color each is shown in.
func (a *App) flowClusters() []model.FlowCluster {
	mm := a.meshMembers()
	out := make([]model.FlowCluster, len(mm))
	for i := range mm {
		ref := flow.ClusterRef{Name: mm[i].Name, Display: mm[i].Display, Color: a.clusterColor(mm[i].Name)}
		out[i] = newMeshFlowCluster(&mm[i], ref, a.istioRootNS(), &a.mesh.cache)
	}

	return out
}

// flowCluster is the cluster to pin a view of what lives on a member to: blank
// without a fleet, where there is only the one.
func (a *App) flowCluster(name string) string {
	if !a.isFleet() {
		return ""
	}

	return name
}
