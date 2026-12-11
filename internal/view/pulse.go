package view

import (
	"context"
	"fmt"
	"image"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/tchart"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/ui/dialog"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"
	"k8s.io/apimachinery/pkg/labels"
)

const (
	cpuFmt     = " %s [%s::b]%s[white::-]([%s::]%sm[white::]/[%s::]%sm[-::])"
	memFmt     = " %s [%s::b]%s[white::-]([%s::]%sMi[white::]/[%s::]%sMi[-::])"
	pulseTitle = "Pulses"
	NSTitleFmt = "[fg:bg:b] %s([hilite:bg:b]%s[fg:bg:-])[fg:bg:-] "
	dirLeft    = 1
	dirRight   = -dirLeft
	dirDown    = 4
	dirUp      = -dirDown
	grayC      = "gray"

	// pulseNSFmt is the namespace of the pulse of a fleet, which names the
	// scope in place of it.
	pulseNSFmt = "[[count:bg:b]%s[fg:bg:-]][fg:bg:-] "
	// pulseGatherFmt is what the title says until the fleet has been read.
	pulseGatherFmt = "[gray:bg:-]⎈…[fg:bg:-] "
	// pulseOutFmt names the clusters that are left out of the pulse.
	pulseOutFmt = "[%s::]✗ %s[-::-] "
	// pulseNamed is the number of clusters the title names.
	pulseNamed = 2
)

var corpusGVRs = append(model.PulseGVRs, client.CpuGVR, client.MemGVR)

type Charts map[*client.GVR]Graphable

// Graphable represents a graphic component.
type Graphable interface {
	tview.Primitive

	// ID returns the graph id.
	ID() string

	// Add adds a metric
	Add(ok, fault int)

	AddMetric(time.Time, float64)

	// SetLegend sets the graph legend
	SetLegend(string)

	SetColorIndex(int)

	SetMax(float64)
	GetMax() float64

	// SetSeriesColors sets charts series colors.
	SetSeriesColors(...tcell.Color)

	// GetSeriesColorNames returns the series color names.
	GetSeriesColorNames() []string

	// SetFocusColorNames sets the focus color names.
	SetFocusColorNames(fg, bg string)

	// SetBackgroundColor sets chart bg color.
	SetBackgroundColor(tcell.Color)

	SetBorderColor(tcell.Color) *tview.Box

	// IsDial returns true if chart is a dial
	IsDial() bool
}

// Pulse represents a command health view.
type Pulse struct {
	*tview.Grid

	app            *App
	gvr            *client.GVR
	model          *model.Pulse
	cancelFn       context.CancelFunc
	actions        *ui.KeyActions
	charts         Charts
	prevFocusIndex int
	chartGVRs      client.GVRs

	// fleetMode is true if the pulse is of a fleet, or of one of its members.
	fleetMode bool
	// scope is the member the pulse is about, blank for the whole fleet.
	scope string
	// ctxArg is the context argument of the command that opened the view.
	ctxArg string
	// metrics is true if the charts of the load are shown.
	metrics bool
	// statuses tells how the clusters of the fleet contribute to the pulse. It
	// is nil until the first round is read.
	statuses []model.ClusterStatus
	// gen tells the watch the events come from: what a watch that was stopped
	// had in flight is not for the charts that replaced it.
	gen int
}

// NewPulse returns a new alias view.
func NewPulse(gvr *client.GVR) ResourceViewer {
	return &Pulse{
		Grid:           tview.NewGrid(),
		model:          model.NewPulse(gvr),
		actions:        ui.NewKeyActions(),
		prevFocusIndex: -1,
	}
}

// Init initializes the view.
func (p *Pulse) Init(ctx context.Context) error {
	p.SetBorder(true)
	p.SetGap(0, 0)
	p.SetBorderPadding(0, 0, 1, 1)
	var err error
	if p.app, err = extractApp(ctx); err != nil {
		return err
	}

	ns := p.app.Config.ActiveNamespace()
	p.fleetMode = p.app.isFleet()
	if p.fleetMode {
		p.scope, _ = p.app.pulseScopeOf(p.ctxArg)
	}
	p.SetTitle(p.title())

	index := 4
	if client.IsAllNamespace(ns) {
		index = 0
	}
	p.chartGVRs = corpusGVRs[index:]
	p.metrics = p.hasMetrics()
	p.build(0)

	p.bindKeys()
	p.app.Styles.AddListener(p)
	p.StylesChanged(p.app.Styles)
	p.model.SetNamespace(ns)

	return nil
}

// build lays the charts out: a grid of gauges, with the load of the cluster
// under it if it has metrics. The chart at the index is the one to focus.
func (p *Pulse) build(focus int) {
	p.Clear()
	p.charts = make(Charts, len(p.chartGVRs))
	chartRow := (len(p.chartGVRs) - 2) / 2
	var x, y, col int
	for _, gvr := range p.chartGVRs[:len(p.chartGVRs)-2] {
		p.charts[gvr] = p.makeGA(image.Point{X: x, Y: y}, image.Point{X: 2, Y: 2}, gvr)
		col, y = col+1, y+2
		if y > 6 {
			y = 0
		}
		if col >= 4 {
			col, x = 0, x+2
		}
	}
	if p.metrics {
		p.charts[client.CpuGVR] = p.makeSP(image.Point{X: chartRow, Y: 0}, image.Point{X: 2, Y: 4}, client.CpuGVR, "c")
		p.charts[client.MemGVR] = p.makeSP(image.Point{X: chartRow, Y: 4}, image.Point{X: 2, Y: 4}, client.MemGVR, "Gi")
	}
	focus = max(min(focus, len(p.charts)-1), 0)
	p.GetItem(focus).Focus = true
	p.app.SetFocus(p.charts[p.chartGVRs[focus]])
}

// hasMetrics tells if the load is charted. A fleet has some if any of the
// clusters in the scope has.
func (p *Pulse) hasMetrics() bool {
	if !p.fleetMode {
		return p.app.Conn().HasMetrics()
	}
	for _, s := range p.scopeSessions() {
		if c := s.Conn(); c != nil && c.HasMetrics() {
			return true
		}
	}

	return false
}

// scopeSessions returns the sessions the pulse is about.
func (p *Pulse) scopeSessions() []*fleet.Session {
	if p.app.fleet == nil {
		return nil
	}
	if p.scope == "" {
		return p.app.fleet.Sessions()
	}
	if s, ok := p.app.fleet.Get(fleet.ClusterName(p.scope)); ok {
		return []*fleet.Session{s}
	}

	return nil
}

// title names the pulse: its namespace, or with a fleet the cluster or fleet
// it is about, and how much of the fleet it covers.
func (p *Pulse) title() string {
	frame := p.app.Styles.Frame()
	ns := p.app.Config.ActiveNamespace()
	if !p.fleetMode {
		title := ui.SkinTitle(fmt.Sprintf(NSTitleFmt, pulseTitle, ns), &frame)
		if tag := p.app.currentTag(); tag != "" {
			title += ui.ClusterTag(tag, &frame)
		}

		return title
	}

	title := ui.SkinTitle(fmt.Sprintf(NSTitleFmt, pulseTitle, p.scopeLabel()), &frame)
	if !client.IsAllNamespace(ns) {
		title += ui.SkinTitle(fmt.Sprintf(pulseNSFmt, ns), &frame)
	}

	return title + p.tallyTitle(&frame)
}

// scopeLabel names what the pulse is about.
func (p *Pulse) scopeLabel() string {
	if p.scope != "" {
		return p.app.clusterLabel(p.scope)
	}
	name := p.app.Config.FleetSelection().Name

	return strings.TrimSpace("fleet " + name)
}

// tallyTitle tells how many of the clusters in the scope are in the pulse, and
// names the ones that are left out. A cluster that is about, and is in, shows
// nothing: it is the sums of a part of the fleet that need to be told.
func (p *Pulse) tallyTitle(frame *config.Frame) string {
	if p.statuses == nil {
		return ui.SkinTitle(pulseGatherFmt, frame)
	}
	var ok int
	var out []string
	for i := range p.statuses {
		if p.statuses[i].State == model.ClusterOK {
			ok++
		} else {
			out = append(out, p.app.clusterLabel(p.statuses[i].Cluster))
		}
	}
	total := len(p.statuses)
	if len(out) == 0 {
		if p.scope != "" {
			return ""
		}

		return ui.SkinTitle(fmt.Sprintf(ui.TallyFmt, "count", ok, total), frame)
	}

	warn := p.app.Styles.Body().LogoColorWarn.String()
	title := fmt.Sprintf(ui.TallyWarnFmt, warn, ok, total)
	if p.scope != "" {
		return title
	}
	if len(out) > pulseNamed {
		out = append(out[:pulseNamed], fmt.Sprintf("+%d", len(out)-pulseNamed))
	}

	return title + fmt.Sprintf(pulseOutFmt, warn, strings.Join(out, ","))
}

// ClustersChanged tells how the clusters of the fleet contribute to the pulse.
func (p *Pulse) ClustersChanged(statuses []model.ClusterStatus) {
	p.statuses = statuses
	if m := p.hasMetrics(); m != p.metrics {
		p.metrics = m
		p.rebuild()
	}
	p.SetTitle(p.title())

	for _, st := range p.app.newFaults("pulse", statuses) {
		p.app.flashLater(model.FlashWarn, fmt.Sprintf("%s: left out of the pulse: %s", p.app.clusterLabel(st.Cluster), shorten(st.Err.Error())))
	}
}

// rebuild lays the charts out again, and keeps the focus where it is.
func (p *Pulse) rebuild() {
	focus := 0
	if g, ok := p.app.GetFocus().(Graphable); ok {
		focus = p.findIndex(g)
	}
	p.build(focus)
	p.StylesChanged(p.app.Styles)
}

// scopeCmd moves on to the next cluster of the fleet, then back to the fleet.
func (p *Pulse) scopeCmd(*tcell.EventKey) *tcell.EventKey {
	scopes := p.app.pulseScopes()
	if len(scopes) == 0 {
		return nil
	}
	next := ""
	if p.scope == "" {
		next = scopes[0]
	} else if i := slices.Index(scopes, p.scope); i >= 0 && i+1 < len(scopes) {
		next = scopes[i+1]
	}
	p.Stop()
	p.scope, p.statuses = next, nil
	p.metrics = p.hasMetrics()
	p.SetTitle(p.title())
	p.rebuild()
	p.Start()

	return nil
}

// Draw draws the charts. With a fleet, the dials give way to a line when the
// screen is too short for them, and the borders with them when it is shorter.
func (p *Pulse) Draw(screen tcell.Screen) {
	if p.fleetMode {
		p.fitGauges()
	}
	p.Grid.Draw(screen)
}

// fitGauges has all the gauges look alike: dials if the shortest cell holds
// one, else lines, with a border if the shortest cell holds one around a line.
// A cell is at least as high as two rows of the grid.
func (p *Pulse) fitGauges() {
	rows := (len(p.chartGVRs) - 2) / 2
	if p.metrics {
		rows += 2
	}
	_, _, _, h := p.GetInnerRect()
	var compact, bare bool
	if rows > 0 {
		cell := h / rows * 2
		compact, bare = cell-2 < tchart.DialRows, cell < 3
	}
	for _, gvr := range p.chartGVRs[:len(p.chartGVRs)-2] {
		if g, ok := p.charts[gvr].(*tchart.Gauge); ok {
			g.SetCompact(compact)
			g.SetBare(bare)
		}
	}
}

// InCmdMode checks if prompt is active.
func (*Pulse) InCmdMode() bool {
	return false
}

func (*Pulse) SetFilter(string, bool)                 {}
func (*Pulse) SetLabelSelector(labels.Selector, bool) {}

// SetCommand keeps the context argument of the command: with a fleet, it
// names the member to show the pulse of.
func (p *Pulse) SetCommand(c *cmd.Interpreter) {
	p.ctxArg = ""
	if c != nil {
		p.ctxArg, _ = c.HasContext()
	}
}

// StylesChanged notifies the skin changed.
func (p *Pulse) StylesChanged(s *config.Styles) {
	p.SetBackgroundColor(s.Charts().BgColor.Color())
	for _, c := range p.charts {
		c.SetFocusColorNames(s.Charts().FocusFgColor.String(), s.Charts().FocusBgColor.String())
		if c.IsDial() {
			c.SetBackgroundColor(s.Charts().DialBgColor.Color())
			c.SetSeriesColors(s.Charts().DefaultDialColors.Colors()...)
		} else {
			c.SetBackgroundColor(s.Charts().ChartBgColor.Color())
			c.SetSeriesColors(s.Charts().DefaultChartColors.Colors()...)
		}
		if ss, ok := s.Charts().ResourceColors[c.ID()]; ok {
			c.SetSeriesColors(ss.Colors()...)
		}
	}
}

// SeriesChanged update cluster time series.
func (p *Pulse) SeriesChanged(tt dao.TimeSeries) {
	if len(tt) == 0 {
		return
	}

	cpu, ok := p.charts[client.CpuGVR]
	if !ok {
		return
	}
	mem, ok := p.charts[client.MemGVR]
	if !ok {
		return
	}

	for i := range tt {
		t := tt[i]
		cpu.SetMax(float64(t.Value.AllocatableCPU))
		mem.SetMax(float64(t.Value.AllocatableMEM))
		cpu.AddMetric(t.Time, float64(t.Value.CurrentCPU))
		mem.AddMetric(t.Time, float64(t.Value.CurrentMEM))
	}

	last := tt[len(tt)-1]
	perc := client.ToPercentage(last.Value.CurrentCPU, int64(cpu.GetMax()))
	index := int(p.app.Config.K9s.Thresholds.LevelFor("cpu", perc))
	cpu.SetColorIndex(int(p.app.Config.K9s.Thresholds.LevelFor("cpu", perc)))
	nn := cpu.GetSeriesColorNames()
	if last.Value.CurrentCPU == 0 {
		nn[0] = grayC
	}
	if last.Value.AllocatableCPU == 0 {
		nn[1] = grayC
	}
	cov := p.coverage(last.Tags)
	cpu.SetLegend(fmt.Sprintf(cpuFmt+"%s",
		cases.Title(language.English).String(client.CpuGVR.R()),
		p.app.Config.K9s.Thresholds.SeverityColor("cpu", perc),
		render.PrintPerc(perc),
		nn[index],
		render.AsThousands(last.Value.CurrentCPU),
		"white",
		render.AsThousands(int64(cpu.GetMax())),
		cov,
	))

	nn = mem.GetSeriesColorNames()
	if last.Value.CurrentMEM == 0 {
		nn[0] = grayC
	}
	if last.Value.AllocatableMEM == 0 {
		nn[1] = grayC
	}
	perc = client.ToPercentage(last.Value.CurrentMEM, int64(mem.GetMax()))
	index = int(p.app.Config.K9s.Thresholds.LevelFor("memory", perc))
	mem.SetColorIndex(index)
	mem.SetLegend(fmt.Sprintf(memFmt+"%s",
		cases.Title(language.English).String(client.MemGVR.R()),
		p.app.Config.K9s.Thresholds.SeverityColor("memory", perc),
		render.PrintPerc(perc),
		nn[index],
		render.AsThousands(last.Value.CurrentMEM),
		"white",
		render.AsThousands(int64(mem.GetMax())),
		cov,
	))
}

// coverage tells, in the legend of the load, that some clusters of a fleet
// do not report it: the load is then of the ones that do. It is blank for a
// single cluster, and for a fleet whose clusters all report.
func (p *Pulse) coverage(tags map[string]string) string {
	rep, err1 := strconv.Atoi(tags[model.TagReport])
	cov, err2 := strconv.Atoi(tags[model.TagCovered])
	if err1 != nil || err2 != nil || rep >= cov {
		return ""
	}

	return fmt.Sprintf(" [%s::b]⎈%d/%d[-::-]", p.app.Styles.Body().LogoColorWarn.String(), rep, cov)
}

// PulseChanged notifies the model data changed.
func (p *Pulse) PulseChanged(pt model.HealthPoint) {
	v, ok := p.charts[pt.GVR]
	if !ok {
		return
	}

	nn := v.GetSeriesColorNames()
	if pt.Total == 0 {
		nn[0] = grayC
	}
	if pt.Faults == 0 {
		nn[1] = grayC
	}

	v.SetLegend(cases.Title(language.English).String(pt.GVR.R()))
	if pt.Faults > 0 {
		v.SetBorderColor(tcell.ColorDarkRed)
	} else {
		v.SetBorderColor(tcell.ColorDarkOliveGreen)
	}
	v.Add(pt.Total, pt.Faults)
}

// PulseFailed notifies the load failed.
func (p *Pulse) PulseFailed(err error) {
	p.app.Flash().Err(err)
}

func (p *Pulse) bindKeys() {
	p.actions.Merge(ui.NewKeyActionsFromMap(ui.KeyMap{
		tcell.KeyEnter:   ui.NewKeyAction("Goto", p.enterCmd, true),
		tcell.KeyTab:     ui.NewKeyAction("Next", p.nextFocusCmd(dirLeft), true),
		tcell.KeyBacktab: ui.NewKeyAction("Prev", p.nextFocusCmd(dirRight), true),
		tcell.KeyDown:    ui.NewKeyAction("Down", p.nextFocusCmd(dirDown), false),
		tcell.KeyUp:      ui.NewKeyAction("Up", p.nextFocusCmd(dirUp), false),
		tcell.KeyRight:   ui.NewKeyAction("Next", p.nextFocusCmd(dirLeft), false),
		tcell.KeyLeft:    ui.NewKeyAction("Prev", p.nextFocusCmd(dirRight), false),
		ui.KeyH:          ui.NewKeyAction("Prev", p.nextFocusCmd(dirRight), false),
		ui.KeyJ:          ui.NewKeyAction("Down", p.nextFocusCmd(dirDown), false),
		ui.KeyK:          ui.NewKeyAction("Up", p.nextFocusCmd(dirUp), false),
		ui.KeyL:          ui.NewKeyAction("Next", p.nextFocusCmd(dirLeft), false),
	}))
	if p.fleetMode {
		p.actions.Add(ui.KeyC, ui.NewKeyAction("Cluster", p.scopeCmd, true))
	}
}

func (p *Pulse) keyboard(evt *tcell.EventKey) *tcell.EventKey {
	key := evt.Key()
	if key == tcell.KeyRune {
		key = tcell.Key(evt.Rune())
	}
	if a, ok := p.actions.Get(key); ok {
		return a.Action(evt)
	}

	return evt
}

// defaultContext builds the model context. A pulse reads the current context's
// cluster, unless it is of a fleet: then it carries it, and the member it is
// pinned to.
func (p *Pulse) defaultContext() context.Context {
	ctx := context.WithValue(context.Background(), internal.KeyFactory, p.app.factory)
	if !p.fleetMode {
		return ctx
	}
	ctx = p.app.fleetCtx(ctx)
	if p.scope != "" {
		ctx = context.WithValue(ctx, internal.KeyClusterPin, p.scope)
	}

	return ctx
}

func (*Pulse) Restart() {}

// Start initializes resource watch loop.
func (p *Pulse) Start() {
	p.Stop()

	ctx := p.defaultContext()
	ctx, p.cancelFn = context.WithCancel(ctx)
	gaugeChan, metricsChan, clustersChan, err := p.model.Watch(ctx)
	if err != nil {
		slog.Error("Pulse watch failed", slogs.Error, err)
		p.app.Flash().Err(err)
		return
	}

	p.gen++
	gen := p.gen
	// What comes from a watch that was replaced is not for the charts.
	update := func(f func()) {
		p.app.QueueUpdateDraw(func() {
			if gen == p.gen {
				f()
			}
		})
	}
	go func() {
		for {
			select {
			case check, ok := <-gaugeChan:
				if !ok {
					return
				}
				update(func() { p.PulseChanged(check) })
			case mx, ok := <-metricsChan:
				if !ok {
					return
				}
				update(func() { p.SeriesChanged(mx) })
			case st, ok := <-clustersChan:
				if !ok {
					return
				}
				update(func() { p.ClustersChanged(st) })
			}
		}
	}()
}

// Stop terminates watch loop.
func (p *Pulse) Stop() {
	if p.cancelFn == nil {
		return
	}
	p.cancelFn()
	p.cancelFn = nil
}

// Refresh updates the view
func (*Pulse) Refresh() {}

// GVR returns a resource descriptor.
func (p *Pulse) GVR() *client.GVR {
	return p.gvr
}

// Name returns the component name.
func (*Pulse) Name() string {
	return pulseTitle
}

// App returns the current app handle.
func (p *Pulse) App() *App {
	return p.app
}

// SetInstance sets specific resource instance.
func (*Pulse) SetInstance(string) {}

// SetOwnNamespace is not supported.
func (*Pulse) SetOwnNamespace(string) {}

// SetEnvFn sets the custom environment function.
func (*Pulse) SetEnvFn(EnvFunc) {}

// AddBindKeysFn sets up extra key bindings.
func (*Pulse) AddBindKeysFn(BindKeysFunc) {}

// SetContextFn sets custom context.
func (*Pulse) SetContextFn(ContextFunc) {}

func (*Pulse) GetContextFn() ContextFunc { return nil }

// GetTable return the view table if any.
func (*Pulse) GetTable() *Table {
	return nil
}

// Actions returns active menu bindings.
func (p *Pulse) Actions() *ui.KeyActions {
	return p.actions
}

// Hints returns the view hints.
func (p *Pulse) Hints() model.MenuHints {
	return p.actions.Hints()
}

// ExtraHints returns additional hints.
func (*Pulse) ExtraHints() map[string]string {
	return nil
}

func (p *Pulse) enterCmd(*tcell.EventKey) *tcell.EventKey {
	v := p.App().GetFocus()
	s, ok := v.(Graphable)
	if !ok {
		return nil
	}
	g, ok := v.(Graphable)
	if !ok {
		return nil
	}
	p.prevFocusIndex = p.findIndex(g)
	for i := range len(p.charts) {
		gi := p.GetItem(i)
		if i == p.prevFocusIndex {
			gi.Focus = true
		} else {
			gi.Focus = false
		}
	}

	p.Stop()
	res := client.NewGVR(s.ID()).R()
	if res == "cpu" || res == "memory" {
		res = client.PodGVR.String()
	}
	p.App().SetFocus(p.App().Main)
	// The table of a fleet is merged, the one of a member lists it alone.
	p.App().gotoResourceIn(p.scope, res+" "+p.model.GetNamespace())

	return nil
}

func (p *Pulse) nextFocusCmd(direction int) func(evt *tcell.EventKey) *tcell.EventKey {
	return func(*tcell.EventKey) *tcell.EventKey {
		v := p.app.GetFocus()
		g, ok := v.(Graphable)
		if !ok {
			return nil
		}

		currentIndex := p.findIndex(g)
		nextIndex, total := currentIndex+direction, len(p.charts)

		switch direction {
		case dirLeft:
			if nextIndex >= total {
				nextIndex = 0
			}
			p.prevFocusIndex = -1
		case dirRight:
			if nextIndex < 0 {
				nextIndex = total - 1
			}
			p.prevFocusIndex = -1
		case dirUp:
			if p.metrics {
				if currentIndex >= total-2 {
					if p.prevFocusIndex >= 0 && p.prevFocusIndex != currentIndex {
						nextIndex = p.prevFocusIndex
					} else if currentIndex == p.chartGVRs.Len()-1 {
						nextIndex += 1
					}
				} else {
					p.prevFocusIndex = currentIndex
				}
			}
		case dirDown:
			if p.metrics {
				if currentIndex >= total-6 && currentIndex < total-2 {
					switch {
					case (currentIndex % 4) <= 1:
						p.prevFocusIndex, nextIndex = currentIndex, total-2
					case (currentIndex % 4) <= 3:
						p.prevFocusIndex, nextIndex = currentIndex, total-1
					}
				} else if currentIndex >= total-2 {
					return nil
				}
			}
		}
		if nextIndex < 0 {
			nextIndex = 0
		} else if nextIndex > total-1 {
			nextIndex = currentIndex
		}
		p.GetItem(nextIndex).Focus = false
		p.GetItem(nextIndex).Item.Blur()
		i, v := p.nextFocus(nextIndex)
		p.GetItem(i).Focus = true
		p.app.SetFocus(v)

		return nil
	}
}

func (p *Pulse) makeSP(loc, span image.Point, gvr *client.GVR, unit string) *tchart.SparkLine {
	s := tchart.NewSparkLine(gvr.String(), unit)
	s.SetBackgroundColor(p.app.Styles.Charts().BgColor.Color())
	if cc, ok := p.app.Styles.Charts().ResourceColors[gvr.String()]; ok {
		s.SetSeriesColors(cc.Colors()...)
	} else {
		s.SetSeriesColors(p.app.Styles.Charts().DefaultChartColors.Colors()...)
	}
	s.SetLegend(fmt.Sprintf(" %s ", cases.Title(language.English).String(gvr.R())))
	s.SetInputCapture(p.keyboard)
	p.AddItem(s, loc.X, loc.Y, span.X, span.Y, 0, 0, false)

	return s
}

func (p *Pulse) makeGA(loc, span image.Point, gvr *client.GVR) *tchart.Gauge {
	g := tchart.NewGauge(gvr.String())
	g.SetBorder(true)
	g.SetBackgroundColor(p.app.Styles.Charts().BgColor.Color())
	if cc, ok := p.app.Styles.Charts().ResourceColors[gvr.String()]; ok {
		g.SetSeriesColors(cc.Colors()...)
	} else {
		g.SetSeriesColors(p.app.Styles.Charts().DefaultDialColors.Colors()...)
	}
	g.SetLegend(fmt.Sprintf(" %s ", cases.Title(language.English).String(gvr.R())))
	g.SetInputCapture(p.keyboard)
	p.AddItem(g, loc.X, loc.Y, span.X, span.Y, 0, 0, false)

	return g
}

// ----------------------------------------------------------------------------
// Helpers

func (p *Pulse) nextFocus(index int) (int, tview.Primitive) {
	if index >= len(p.chartGVRs) {
		return 0, p.charts[p.chartGVRs[0]]
	}

	if index < 0 {
		return len(p.chartGVRs) - 1, p.charts[p.chartGVRs[len(p.chartGVRs)-1]]
	}

	return index, p.charts[p.chartGVRs[index]]
}

func (p *Pulse) findIndex(g Graphable) int {
	for i, gvr := range p.chartGVRs {
		if gvr.String() == g.ID() {
			return i
		}
	}
	return 0
}

// ----------------------------------------------------------------------------
// Fleet scope

// pulseScopes returns the clusters a pulse of a fleet can be scoped to: the
// current context first, then the others.
func (a *App) pulseScopes() []string {
	if !a.isFleet() {
		return nil
	}
	ss := a.fleet.Sessions()
	names := make([]string, 0, len(ss))
	for _, s := range ss {
		names = append(names, string(s.Name()))
	}
	if i := slices.Index(names, a.currentName()); i > 0 {
		names = slices.Concat([]string{names[i]}, slices.Delete(names, i, i+1))
	}

	return names
}

// pulseScopeOf resolves the context argument of a pulse command to a member of
// the fleet, by its name or its alias. Anything else is not a scope: it is
// the selection the command applies.
func (a *App) pulseScopeOf(arg string) (string, bool) {
	if arg == "" || !a.isFleet() {
		return "", false
	}
	sel, err := cmd.ParseContextSelector(arg)
	if err != nil || sel.Kind != cmd.SelectOne {
		return "", false
	}
	name := sel.Contexts[0]
	for ctx, alias := range a.Config.FleetSelection().Aliases {
		if alias == name {
			name = ctx
			break
		}
	}
	if _, ok := a.fleet.Get(fleet.ClusterName(name)); !ok {
		return "", false
	}

	return name, true
}

// scopesPulse returns true if the command is a pulse of one cluster of the
// fleet: the context argument is then its scope, not a selection to apply.
func (a *App) scopesPulse(gvr *client.GVR, p *cmd.Interpreter) bool {
	if gvr != client.PuGVR {
		return false
	}
	arg, ok := p.HasContext()
	if !ok {
		return false
	}
	_, ok = a.pulseScopeOf(arg)

	return ok
}

// gotoResourceIn shows a resource, merged across the fleet unless the cluster
// is not blank: the view then lists the cluster alone.
func (a *App) gotoResourceIn(cluster, c string) {
	if cluster == "" {
		a.gotoResource(c, "", false, true)
		return
	}
	if err := a.command.runPinned(cmd.NewInterpreter(c), "", cluster, false, true); err != nil {
		d := a.Styles.Dialog()
		dialog.ShowError(&d, a.Content.Pages, err.Error())
	}
}
