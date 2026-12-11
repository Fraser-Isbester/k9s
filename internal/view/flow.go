// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/drift"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/draw"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"k8s.io/apimachinery/pkg/labels"
)

const flowTitle = "Flow"

var errFlowNeedsFleet = errors.New("inbound flow follows a service across a fleet: start k9s with several contexts")

var errFlowNeedsService = errors.New("flow needs a service: :flow <ns>/<name>, or Shift-I on a service")

// Flow presents where the traffic of a service comes in, cluster by cluster. It
// owns no goroutine: the model it starts and stops does, and tells it of what
// it assembled.
type Flow struct {
	*tview.Box

	app     *App
	gvr     *client.GVR
	svc     flow.ServiceRef
	model   *model.Flow
	actions *ui.KeyActions

	snap *flow.Snapshot
	cur  draw.Cursor
	// barsOnly asks for the compact layout on a screen that fits more.
	barsOnly bool
	// through shows the lanes through time in place of the picture of now, and
	// perLane scales each lane of it to its own largest value.
	through, perLane bool
	pal              draw.Palette
	// gen tells the watch the changes come from: what a model that was stopped
	// had in flight is not for the view that restarted it.
	gen  int
	sink *flowSink
}

// NewFlow returns a viewer that is given its service by the command.
func NewFlow(gvr *client.GVR) ResourceViewer {
	return NewFlowOf(gvr, flow.ServiceRef{})
}

// NewFlowOf returns a viewer of the traffic of a service.
func NewFlowOf(gvr *client.GVR, svc flow.ServiceRef) ResourceViewer {
	return &Flow{
		Box:     tview.NewBox(),
		gvr:     gvr,
		svc:     svc,
		actions: ui.NewKeyActions(),
		cur:     draw.Cursor{Pod: -1},
	}
}

// Init initializes the view.
func (f *Flow) Init(ctx context.Context) error {
	var err error
	if f.app, err = extractApp(ctx); err != nil {
		return err
	}
	// Every way into the view, the keys and the commands, ends up here. A fleet
	// whose members are still being dialed, as at startup, is one: the model
	// follows them as they come.
	if !f.app.isFleet() && !f.app.Config.FleetSelection().IsFleet() {
		f.app.Flash().Err(errFlowNeedsFleet)
		return errFlowNeedsFleet
	}
	if f.svc.Name == "" {
		f.app.Flash().Err(errFlowNeedsService)
		return errFlowNeedsService
	}

	f.model = model.NewFlow(f.app.flowEnv(), f.svc)
	f.bindKeys()
	f.SetInputCapture(f.keyboard)
	f.StylesChanged(f.app.Styles)

	return nil
}

func (f *Flow) bindKeys() {
	f.actions.Bulk(ui.KeyMap{
		tcell.KeyEscape: ui.NewKeyAction("Back", f.app.PrevCmd, false),
		tcell.KeyEnter:  ui.NewKeyAction("Pods", f.enterCmd, true),
		tcell.KeyUp:     ui.NewKeyAction("Up", f.laneCmd(-1), false),
		tcell.KeyDown:   ui.NewKeyAction("Down", f.laneCmd(1), false),
		tcell.KeyLeft:   ui.NewKeyAction("Left", f.podCmd(-1), false),
		tcell.KeyRight:  ui.NewKeyAction("Right", f.podCmd(1), false),
		ui.KeyK:         ui.NewKeyAction("Up", f.laneCmd(-1), false),
		ui.KeyJ:         ui.NewKeyAction("Down", f.laneCmd(1), false),
		ui.KeyH:         ui.NewKeyAction("Left", f.podCmd(-1), false),
		ui.KeyL:         ui.NewKeyAction("Right", f.podCmd(1), false),
		ui.KeyB:         ui.NewKeyAction("Bars Only", f.barsCmd, true),
		ui.KeyT:         ui.NewKeyAction("Through Time", f.throughCmd, true),
		ui.KeyS:         ui.NewKeyAction("Scale Per Lane", f.scaleCmd, true),
		ui.KeyR:         ui.NewKeyAction("Poll Now", f.pollCmd, true),
		ui.KeyD:         ui.NewKeyAction("Traffic", f.trafficCmd, true),
		ui.KeyShiftD:    ui.NewKeyAction("Drift", f.driftCmd, true),
	})
}

func (f *Flow) keyboard(evt *tcell.EventKey) *tcell.EventKey {
	if a, ok := f.actions.Get(ui.AsKey(evt)); ok {
		return a.Action(evt)
	}

	return evt
}

// StylesChanged notifies the skin changed.
func (f *Flow) StylesChanged(s *config.Styles) {
	colors := map[string]string{}
	for _, m := range f.app.meshMembers() {
		colors[m.Name] = f.app.clusterColor(m.Name)
	}
	f.pal = paletteFrom(s, colors)
	f.SetBackgroundColor(f.pal.Bg)
}

// Draw paints what the model assembled.
func (f *Flow) Draw(screen tcell.Screen) {
	f.Box.DrawForSubclass(screen, f)
	x, y, w, h := f.GetInnerRect()
	if w <= 0 || h <= 0 {
		return
	}

	s := f.snap
	if s == nil {
		s = &flow.Snapshot{Service: f.svc}
	}
	if f.through {
		c, _ := draw.RenderThrough(s, f.cur, w, h, f.pal, draw.SplitOptions{PerLane: f.perLane})
		paintCanvas(screen, x, y, c)

		return
	}
	mode := draw.LayoutFor(s, w, h)
	if f.barsOnly {
		mode = draw.Compact
	}
	c, _ := draw.RenderAs(s, f.cur, w, h, f.pal, mode)
	paintCanvas(screen, x, y, c)
}

// unpaintable stands for a cluster the screen can't be trusted with.
const unpaintable = '?'

// paintCanvas puts a canvas on the screen at x, y. The screen measures a cell
// by its first rune alone, and the canvas by the whole cluster: where the two
// disagree (a flag is two cells, of two runes that are one each) the terminal
// would end up a cell off for the rest of the row. Such a cluster is not
// handed over: a mark takes its place, over the cells the canvas gave it. Both
// are measured by the rule of the canvas: a locale that has the glyphs of the
// frame and the bars take two cells (East Asian ambiguous width) changes how
// the terminal shows them, as it does every border, not what is painted.
func paintCanvas(screen tcell.Screen, x, y int, c *draw.Canvas) {
	for cy := range c.H {
		for cx := 0; cx < c.W; {
			cell := c.At(cx, cy)
			w := cell.Width()
			switch {
			case w == 0:
				// Covered by the wide cluster before it: the screen has it already.
				w = 1
			case cell.Paintable():
				screen.SetContent(x+cx, y+cy, cell.R, []rune(cell.Comb), cell.S)
			default:
				screen.SetContent(x+cx, y+cy, unpaintable, nil, cell.S)
				for i := 1; i < w; i++ {
					screen.SetContent(x+cx+i, y+cy, ' ', nil, cell.S)
				}
			}
			cx += w
		}
	}
}

// ----------------------------------------------------------------------------
// What the model tells

// flowSink hands what the model tells to the view, on its thread, unless the
// model it came from has since been stopped.
type flowSink struct {
	v   *Flow
	gen int
}

// FlowChanged implements model.FlowListener.
func (s *flowSink) FlowChanged(snap flow.Snapshot) { //nolint:gocritic // the listener is told by value.
	s.v.app.QueueUpdateDraw(func() {
		if s.gen == s.v.gen {
			s.v.setSnapshot(&snap)
		}
	})
}

// FlowFailed implements model.FlowListener.
func (s *flowSink) FlowFailed(err error) {
	s.v.app.QueueUpdateDraw(func() {
		if s.gen == s.v.gen {
			s.v.app.Flash().Err(err)
		}
	})
}

// setSnapshot shows a snapshot, unless a newer one was shown: the changes are
// queued from the goroutines of the model, and may arrive out of order.
func (f *Flow) setSnapshot(s *flow.Snapshot) {
	if f.snap != nil && s.Seq != 0 && s.Seq <= f.snap.Seq {
		return
	}
	f.snap = s
	f.cur = clampCursor(f.cur, s)
}

func clampCursor(c draw.Cursor, s *flow.Snapshot) draw.Cursor {
	if len(s.Lanes) == 0 {
		return draw.Cursor{Pod: -1}
	}
	c.Lane = min(max(c.Lane, 0), len(s.Lanes)-1)
	c.Pod = min(max(c.Pod, -1), len(s.Lanes[c.Lane].Pods)-1)

	return c
}

// ----------------------------------------------------------------------------
// Keys

func (f *Flow) laneCmd(d int) ui.ActionHandler {
	return func(*tcell.EventKey) *tcell.EventKey {
		if f.snap != nil {
			f.cur.Lane += d
			f.cur.Pod = -1
			f.cur = clampCursor(f.cur, f.snap)
		}

		return nil
	}
}

func (f *Flow) podCmd(d int) ui.ActionHandler {
	return func(*tcell.EventKey) *tcell.EventKey {
		if f.snap != nil && !f.through && !f.compact() {
			f.cur.Pod += d
			f.cur = clampCursor(f.cur, f.snap)
		}

		return nil
	}
}

// compact tells whether the pods are on screen at all.
func (f *Flow) compact() bool {
	if f.barsOnly {
		return true
	}
	_, _, w, h := f.GetInnerRect()

	return f.snap != nil && draw.LayoutFor(f.snap, w, h) == draw.Compact
}

func (f *Flow) barsCmd(*tcell.EventKey) *tcell.EventKey {
	f.barsOnly = !f.barsOnly
	if f.barsOnly {
		f.cur.Pod = -1
		f.app.Flash().Info("Showing bars only")
	} else {
		f.app.Flash().Info("Showing all columns")
	}

	return nil
}

// throughCmd shows the lanes through time, or the picture of now again. The
// pods are not in the chart, so none is selected in it.
func (f *Flow) throughCmd(*tcell.EventKey) *tcell.EventKey {
	f.through = !f.through
	if f.through {
		f.cur.Pod = -1
		f.app.Flash().Info("Showing the clusters through time")
	} else {
		f.app.Flash().Info("Showing the clusters now")
	}

	return nil
}

// scaleCmd scales each lane of the chart to its own largest value, or all to
// one scale again. It is a choice of the chart: the picture of now keeps it.
func (f *Flow) scaleCmd(*tcell.EventKey) *tcell.EventKey {
	f.perLane = !f.perLane
	switch {
	case f.perLane && f.through:
		f.app.Flash().Info("Each lane to its own scale")
	case f.through:
		f.app.Flash().Info("All lanes to one scale")
	case f.perLane:
		f.app.Flash().Info("Each lane will be scaled to its own largest value in the chart (t)")
	default:
		f.app.Flash().Info("All lanes will share one scale in the chart (t)")
	}

	return nil
}

func (f *Flow) pollCmd(*tcell.EventKey) *tcell.EventKey {
	f.model.Poke()
	f.app.Flash().Info("Polling now")

	return nil
}

// selected returns the lane under the cursor.
func (f *Flow) selected() (*flow.Lane, bool) {
	if f.snap == nil || len(f.snap.Lanes) == 0 {
		return nil, false
	}

	return &f.snap.Lanes[min(f.cur.Lane, len(f.snap.Lanes)-1)], true
}

// enterCmd shows the pod under the cursor, or the pods of the service on the
// cluster of the lane.
func (f *Flow) enterCmd(evt *tcell.EventKey) *tcell.EventKey {
	l, ok := f.selected()
	if !ok {
		return evt
	}
	cluster := f.app.flowCluster(l.Cluster.Name)
	if cluster != "" {
		if _, err := f.app.ref(client.ClusterFQN(cluster, "-")); err != nil {
			f.app.Flash().Err(err)
			return nil
		}
	}

	// The view is not stopped here: the page stack does it when something is
	// pushed over it, and what is shown may be nothing but a flash.
	if f.cur.Pod >= 0 && f.cur.Pod < len(l.Pods) {
		f.showPod(cluster, l.Pods[f.cur.Pod].Name)
		return nil
	}

	showServicePods(f.app, client.SvcGVR, f.servicePath(cluster))
	return nil
}

// servicePath is the path of the service on a cluster.
func (f *Flow) servicePath(cluster string) string {
	p := client.FQN(f.svc.Namespace, f.svc.Name)
	if cluster == "" {
		return p
	}

	return client.ClusterFQN(cluster, p)
}

// showPod shows a pod of the service on its own, as the GPU view does: the
// pods of its cluster, filtered to it.
func (f *Flow) showPod(cluster, pod string) {
	v := NewPod(client.PodGVR)
	v.SetContextFn(pinned(cluster, nil))
	// The service's own namespace: the active one is not necessarily its.
	v.SetOwnNamespace(f.svc.Namespace)
	v.SetFilter(exactFilter(pod), true)
	if err := f.app.inject(v, false); err != nil {
		f.app.Flash().Err(err)
	}
}

// exactFilter is the filter that keeps the rows that name one thing.
func exactFilter(name string) string {
	return fmt.Sprintf("(^|\\s)%s(\\s|$)", regexp.QuoteMeta(name))
}

// trafficCmd shows the static configuration of the service in every cluster.
func (f *Flow) trafficCmd(*tcell.EventKey) *tcell.EventKey {
	f.app.gotoResource(fmt.Sprintf("%s %s", client.TrafficGVR, trafficFilter(client.FQN(f.svc.Namespace, f.svc.Name))), "", false, true)

	return nil
}

// driftCmd shows whether the workload of the pod under the cursor is the same
// in every cluster. The workload is the pod's owner as the caches told it: one
// that is not known, or that drift does not compare, is said so.
func (f *Flow) driftCmd(evt *tcell.EventKey) *tcell.EventKey {
	l, ok := f.selected()
	if !ok || f.cur.Pod < 0 || f.cur.Pod >= len(l.Pods) {
		f.app.Flash().Info("Select a pod to see how its workload drifts")
		return evt
	}
	p := l.Pods[f.cur.Pod]
	switch w := p.Workload; {
	case w.Kind == "":
		f.app.Flash().Warnf("The workload of %s is not known yet", p.Name)
		return nil
	case w.Kind == "Pod":
		f.app.Flash().Infof("%s is not run by a workload", p.Name)
		return nil
	case !slices.Contains(drift.Kinds, w.Kind):
		f.app.Flash().Infof("%s is run by %s %s: drift compares deployments, stateful sets and daemon sets", p.Name, w.Kind, w.Name)
		return nil
	}
	d := newDrift(client.DriftGVR, []string{p.Workload.Kind})
	d.SetFilter(exactFilter(p.Workload.Name), true)

	if err := f.app.inject(d, false); err != nil {
		f.app.Flash().Err(err)
	}

	return nil
}

// ----------------------------------------------------------------------------
// Component

// Start starts following the service.
func (f *Flow) Start() {
	f.Stop()

	f.gen++
	f.sink = &flowSink{v: f, gen: f.gen}
	f.model.AddListener(f.sink)
	f.app.Styles.AddListener(f)
	f.model.Start(context.Background())
}

// Stop ends the model. It does not wait for its goroutines: it is called on
// the thread of the screen.
func (f *Flow) Stop() {
	if f.sink == nil {
		return
	}
	f.gen++
	f.model.RemoveListener(f.sink)
	f.sink = nil
	f.app.Styles.RemoveListener(f)
	f.model.Stop()
}

// Name returns the component name.
func (*Flow) Name() string { return flowTitle }

// GVR returns a resource descriptor.
func (f *Flow) GVR() *client.GVR { return f.gvr }

// App returns the current app handle.
func (f *Flow) App() *App { return f.app }

// Actions returns active menu bindings.
func (f *Flow) Actions() *ui.KeyActions { return f.actions }

// Hints returns the view hints.
func (f *Flow) Hints() model.MenuHints { return f.actions.Hints() }

// ExtraHints returns additional hints.
func (*Flow) ExtraHints() map[string]string { return nil }

// InCmdMode checks if prompt is active.
func (*Flow) InCmdMode() bool { return false }

// Refresh updates the view.
func (*Flow) Refresh() {}

// GetTable returns nil: the view has no table.
func (*Flow) GetTable() *Table { return nil }

// SetFilter is not supported.
func (*Flow) SetFilter(string, bool) {}

// SetLabelSelector is not supported.
func (*Flow) SetLabelSelector(labels.Selector, bool) {}

// SetCommand is not needed: the command made the view of its service.
func (*Flow) SetCommand(*cmd.Interpreter) {}

// SetInstance is not supported.
func (*Flow) SetInstance(string) {}

// SetOwnNamespace is not supported.
func (*Flow) SetOwnNamespace(string) {}

// SetEnvFn is not supported.
func (*Flow) SetEnvFn(EnvFunc) {}

// AddBindKeysFn is not supported.
func (*Flow) AddBindKeysFn(BindKeysFunc) {}

// SetContextFn is not supported.
func (*Flow) SetContextFn(ContextFunc) {}

// GetContextFn is not supported.
func (*Flow) GetContextFn() ContextFunc { return nil }
