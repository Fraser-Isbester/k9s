// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"k8s.io/apimachinery/pkg/labels"
)

const (
	gpuDetailName  = "GPU Detail"
	gpuBarWidth    = 20
	gpuTitleFormat = "[fg:bg:b] %s([hilite:bg:b]%s[fg:bg:-])[fg:bg:-] "

	gpuDetailNA    = "n/a"
	gpuColorGreen  = "green"
	gpuColorYellow = "yellow"
	gpuColorRed    = "red"
	gpuColorAqua   = "aqua"
)

var _ model.Component = (*GPUDetail)(nil)

// GPUDetail is a dedicated inspection view for a single physical GPU device.
// It shows profiling efficiency gauges, 0-token bottleneck diagnosis, hardware
// health & interconnect telemetry, an interactive list of all pods sharing the
// physical GPU, and a topology domain peers comparison strip.
type GPUDetail struct {
	*tview.Flex

	app     *App
	entry   *render.GPUEntry
	peers   []*render.GPUEntry
	pods    []string
	selIdx  int
	text    *tview.TextView
	actions *ui.KeyActions
}

// NewGPUDetail returns a new GPU detail view for entry and its topology domain peers.
func NewGPUDetail(app *App, entry *render.GPUEntry, peers []*render.GPUEntry) *GPUDetail {
	d := &GPUDetail{
		Flex:    tview.NewFlex(),
		app:     app,
		entry:   entry,
		peers:   peers,
		pods:    detailPods(entry),
		text:    tview.NewTextView(),
		actions: ui.NewKeyActions(),
	}
	d.AddItem(d.text, 0, 1, true)

	return d
}

// Init initializes the GPU detail view.
func (d *GPUDetail) Init(_ context.Context) error {
	d.SetBorder(true)
	d.SetBorderPadding(0, 0, 1, 1)
	d.SetTitleColor(tcell.ColorAqua)

	d.text.SetDynamicColors(true)
	d.text.SetScrollable(true)
	d.text.SetWrap(true)

	d.bindKeys()
	d.SetInputCapture(d.keyboard)

	if d.app != nil && d.app.Styles != nil {
		d.app.Styles.AddListener(d)
		d.StylesChanged(d.app.Styles)
	} else {
		d.updateTitle()
		d.renderContent()
	}

	return nil
}

// SetCommand is a no-op for GPUDetail.
func (*GPUDetail) SetCommand(*cmd.Interpreter) {}

// SetFilter is a no-op for GPUDetail.
func (*GPUDetail) SetFilter(string, bool) {}

// SetLabelSelector is a no-op for GPUDetail.
func (*GPUDetail) SetLabelSelector(labels.Selector, bool) {}

// InCmdMode reports whether command mode is active.
func (*GPUDetail) InCmdMode() bool { return false }

// Name returns the component name.
func (*GPUDetail) Name() string { return gpuDetailName }

// Start starts the view.
func (*GPUDetail) Start() {}

// Stop cleans up listeners when the view is popped.
func (d *GPUDetail) Stop() {
	if d.app != nil && d.app.Styles != nil {
		d.app.Styles.RemoveListener(d)
	}
}

// Hints returns menu hints.
func (d *GPUDetail) Hints() model.MenuHints {
	return d.actions.Hints()
}

// ExtraHints returns additional menu hints.
func (*GPUDetail) ExtraHints() map[string]string { return nil }

// Actions returns the key actions.
func (d *GPUDetail) Actions() *ui.KeyActions { return d.actions }

// StylesChanged updates colors when the active skin changes.
func (d *GPUDetail) StylesChanged(s *config.Styles) {
	if s != nil {
		d.SetBackgroundColor(s.BgColor())
		d.text.SetBackgroundColor(s.BgColor())
		d.text.SetTextColor(s.FgColor())
		d.SetBorderFocusColor(s.Frame().Border.FocusColor.Color())
	}
	d.updateTitle()
	d.renderContent()
}

// SelectedPod returns the currently highlighted pod ("ns/name"), or empty if none.
func (d *GPUDetail) SelectedPod() string {
	if len(d.pods) == 0 || d.selIdx < 0 || d.selIdx >= len(d.pods) {
		return ""
	}

	return d.pods[d.selIdx]
}

// RenderedText returns the current plain text rendered by the detail view.
func (d *GPUDetail) RenderedText() string {
	return d.text.GetText(true)
}

func (d *GPUDetail) bindKeys() {
	d.actions.Bulk(ui.KeyMap{
		tcell.KeyDown:   ui.NewKeyAction("Next Pod", d.nextPodCmd, false),
		ui.KeyJ:         ui.NewKeyAction("Next Pod", d.nextPodCmd, false),
		tcell.KeyUp:     ui.NewKeyAction("Prev Pod", d.prevPodCmd, false),
		ui.KeyK:         ui.NewKeyAction("Prev Pod", d.prevPodCmd, false),
		tcell.KeyEnter:  ui.NewKeyAction("Show Pod", d.showPodCmd, true),
		ui.KeyL:         ui.NewKeyAction("Pod Logs", d.showLogsCmd, true),
		ui.KeyN:         ui.NewKeyAction("Show Node", d.showNodeCmd, true),
		tcell.KeyEscape: ui.NewKeyAction("Back", d.backCmd, true),
		ui.KeyQ:         ui.NewKeyAction("Back", d.backCmd, false),
	})
}

func (d *GPUDetail) keyboard(evt *tcell.EventKey) *tcell.EventKey {
	if a, ok := d.actions.Get(ui.AsKey(evt)); ok {
		return a.Action(evt)
	}

	return evt
}

func (d *GPUDetail) nextPodCmd(*tcell.EventKey) *tcell.EventKey {
	if len(d.pods) == 0 {
		return nil
	}
	d.selIdx = (d.selIdx + 1) % len(d.pods)
	d.renderContent()

	return nil
}

func (d *GPUDetail) prevPodCmd(*tcell.EventKey) *tcell.EventKey {
	if len(d.pods) == 0 {
		return nil
	}
	d.selIdx = (d.selIdx - 1 + len(d.pods)) % len(d.pods)
	d.renderContent()

	return nil
}

func (d *GPUDetail) clusterKey() string {
	if d.entry != nil && d.entry.Fleet {
		return d.entry.Name
	}

	return ""
}

func (d *GPUDetail) deviceLabel() string {
	if d.entry == nil {
		return ""
	}
	idx := d.entry.Index
	if idx == "" {
		idx = "-"
	}

	return d.entry.Node + "/" + idx
}

func (d *GPUDetail) showPodCmd(*tcell.EventKey) *tcell.EventKey {
	if d.app == nil {
		return nil
	}
	podFQN := d.SelectedPod()
	if podFQN == "" {
		d.app.Flash().Warnf("GPU %s is not allocated to any pod", d.deviceLabel())
		return nil
	}
	cluster := d.clusterKey()
	if _, err := d.app.ref(client.ClusterFQN(cluster, "-")); err != nil {
		d.app.Flash().Err(err)
		return nil
	}
	ns, name := client.Namespaced(podFQN)
	v := NewPod(client.PodGVR)
	v.SetContextFn(pinned(cluster, nil))
	v.SetOwnNamespace(ns)
	v.SetFilter(fmt.Sprintf("(^|\\s)%s(\\s|$)", regexp.QuoteMeta(name)), true)
	if err := d.app.inject(v, false); err != nil {
		d.app.Flash().Err(err)
	}

	return nil
}

func (d *GPUDetail) showLogsCmd(*tcell.EventKey) *tcell.EventKey {
	if d.app == nil {
		return nil
	}
	podFQN := d.SelectedPod()
	if podFQN == "" {
		d.app.Flash().Warnf("GPU %s is not allocated to any pod", d.deviceLabel())
		return nil
	}
	fqn := client.ClusterFQN(d.clusterKey(), podFQN)
	ref, err := d.app.ref(fqn)
	if err != nil {
		d.app.Flash().Err(err)
		return nil
	}
	pod, err := fetchPod(ref.Factory, ref.Path)
	if err != nil {
		d.app.Flash().Err(err)
		return nil
	}
	opts := podLogOptions(d.app, ref.Path, false, &pod.ObjectMeta, &pod.Spec)
	if d.app.isFleet() {
		opts.Cluster = d.app.clusterLabel(ref.Cluster)
		opts.ClusterColor = d.app.clusterColor(ref.Cluster)
	}
	lv := NewLog(client.PodGVR, opts)
	lv.cluster = ref.Cluster
	if err := d.app.inject(lv, false); err != nil {
		d.app.Flash().Err(err)
	}

	return nil
}

func (d *GPUDetail) showNodeCmd(*tcell.EventKey) *tcell.EventKey {
	if d.app == nil || d.entry == nil || d.entry.Node == "" {
		return nil
	}
	cluster := d.clusterKey()
	if _, err := d.app.ref(client.ClusterFQN(cluster, "-")); err != nil {
		d.app.Flash().Err(err)
		return nil
	}
	no := NewNode(client.NodeGVR)
	no.SetInstance(client.ClusterFQN(cluster, d.entry.Node))
	if err := d.app.inject(no, false); err != nil {
		d.app.Flash().Err(err)
	}

	return nil
}

func (d *GPUDetail) backCmd(evt *tcell.EventKey) *tcell.EventKey {
	if d.app == nil {
		return nil
	}

	return d.app.PrevCmd(evt)
}

func (d *GPUDetail) updateTitle() {
	subj := d.deviceLabel()
	if d.entry != nil {
		var parts []string
		if subj != "" {
			parts = append(parts, subj)
		}
		if d.entry.Model != "" {
			parts = append(parts, d.entry.Model)
		}
		if d.entry.Fleet && d.entry.Cluster != "" {
			parts = append(parts, d.entry.Cluster)
		}
		subj = strings.Join(parts, " · ")
	}
	if d.app != nil && d.app.Styles != nil {
		styles := d.app.Styles.Frame()
		d.SetTitle(ui.SkinTitle(fmt.Sprintf(gpuTitleFormat, gpuDetailName, subj), &styles))
		return
	}
	d.SetTitle(fmt.Sprintf(" %s(%s) ", gpuDetailName, subj))
}

func (d *GPUDetail) renderContent() {
	d.text.SetText(d.formatBody())
}

func (d *GPUDetail) formatBody() string {
	e := d.entry
	if e == nil {
		return "No GPU device selected."
	}

	var b strings.Builder
	d.writeOverview(&b, e)
	d.writeEfficiency(&b, e)
	d.writeHardwareHealth(&b, e)
	d.writeSharingPods(&b, e)
	d.writeDomainPeers(&b, e)

	return b.String()
}

func (*GPUDetail) writeOverview(b *strings.Builder, e *render.GPUEntry) {
	var meta []string
	meta = append(meta, fmt.Sprintf("[aqua::b]Node:[-:-:-] %s", e.Node))
	idx := e.Index
	if idx == "" {
		idx = "-"
	}
	meta = append(meta, fmt.Sprintf("[aqua::b]GPU:[-:-:-] %s", idx))
	if e.Model != "" {
		meta = append(meta, fmt.Sprintf("[aqua::b]Model:[-:-:-] %s", e.Model))
	}
	if e.Topology != "" {
		meta = append(meta, fmt.Sprintf("[aqua::b]Topology:[-:-:-] %s", e.Topology))
	}
	if e.SharingMode != "" {
		meta = append(meta, fmt.Sprintf("[aqua::b]Sharing:[-:-:-] %s", e.SharingMode))
	}
	if e.Fleet && e.Cluster != "" {
		meta = append(meta, fmt.Sprintf("[aqua::b]Cluster:[-:-:-] %s", e.Cluster))
	}
	b.WriteString(strings.Join(meta, "   "))
	b.WriteString("\n\n")
}

func (*GPUDetail) writeEfficiency(b *strings.Builder, e *render.GPUEntry) {
	b.WriteString("[yellow::b]Efficiency & Diagnosis[-:-:-]\n")
	b.WriteString(formatGaugeLine("SM Active", e.HasSM, e.SMActive, "", "profiling off"))
	b.WriteString(formatGaugeLine("Tensor Core", e.HasTensor, e.TensorActive, "", "profiling off"))
	b.WriteString(formatGaugeLine("HBM Bandwidth", e.HasDRAM, e.DRAMActive, "", "profiling off"))

	hbmOK := e.Have&client.GPUMemUsed != 0 && e.Have&client.GPUMemTotal != 0 && e.MemTotal > 0
	hbmPct := 0.0
	hbmExtra := ""
	if hbmOK {
		hbmPct = 100 * float64(e.MemUsed) / float64(e.MemTotal)
		hbmExtra = fmt.Sprintf(" (%s/%s)", formatGiB(e.MemUsed), formatGiB(e.MemTotal))
	}
	b.WriteString(formatGaugeLine("HBM Capacity", hbmOK, hbmPct, hbmExtra, ""))
	b.WriteString(formatGaugeLine("Kernel Active", e.Have&client.GPUUtil != 0, e.Util, " (coarse GPU_UTIL)", ""))

	diag := e.Diagnosis
	if diag == "" {
		diag = fallbackDiagnosis(e)
	}
	fmt.Fprintf(b, "  %-15s [%s::b]%s[-:-:-]\n\n", "Diagnosis:", diagnosisColor(e, diag), tview.Escape(diag))
}

func (*GPUDetail) writeHardwareHealth(b *strings.Builder, e *render.GPUEntry) {
	b.WriteString("[yellow::b]Hardware Health & Interconnect[-:-:-]\n")
	if e.XIDError > 0 {
		desc := e.XIDDesc
		if desc == "" {
			desc = "Hardware error"
		}
		fmt.Fprintf(b, "  %-15s [red::b]XID:%d — %s[-:-:-]\n", "XID:", e.XIDError, tview.Escape(desc))
	} else {
		fmt.Fprintf(b, "  %-15s [green::]None[-:-:-]\n", "XID:")
	}

	if e.ECCDBE > 0 {
		fmt.Fprintf(b, "  %-15s [red::b]%d uncorrectable[-:-:-]\n", "ECC DBE:", e.ECCDBE)
	} else {
		fmt.Fprintf(b, "  %-15s [green::]0[-:-:-]\n", "ECC DBE:")
	}

	hasNVLink := e.Have&client.GPUNVLinkBW != 0 || e.NVLinkRxGBs > 0 || e.NVLinkTxGBs > 0
	nvlinkStr := "[gray::]" + gpuDetailNA + "[-:-:-]"
	if hasNVLink {
		nvlinkStr = fmt.Sprintf("Rx %.1f GB/s · Tx %.1f GB/s", e.NVLinkRxGBs, e.NVLinkTxGBs)
	}
	if e.NVLinkErr > 0 {
		nvlinkStr += fmt.Sprintf("  [red::b](%d errors)[-:-:-]", e.NVLinkErr)
	}
	fmt.Fprintf(b, "  %-15s %s\n", "NVLink:", nvlinkStr)

	hasPCIe := e.Have&client.GPUPCIeBW != 0 || e.PCIeRxGBs > 0 || e.PCIeTxGBs > 0
	pcieStr := "[gray::]" + gpuDetailNA + "[-:-:-]"
	if hasPCIe {
		pcieStr = fmt.Sprintf("Rx %.1f GB/s · Tx %.1f GB/s", e.PCIeRxGBs, e.PCIeTxGBs)
	}
	fmt.Fprintf(b, "  %-15s %s\n", "PCIe:", pcieStr)

	powerStr := gpuDetailNA
	if e.Have&client.GPUPower != 0 {
		powerStr = fmt.Sprintf("%.0fW", e.PowerW)
	}
	tempStr := gpuDetailNA
	if e.Have&client.GPUTemp != 0 {
		tempStr = fmt.Sprintf("%.0f°C", e.TempC)
	}
	fmt.Fprintf(b, "  %-15s %s / %s\n", "Power / Temp:", powerStr, tempStr)

	if isThrottled(e) {
		fmt.Fprintf(b, "  %-15s [yellow::b]THROTTLED[-:-:-]\n\n", "Throttle:")
	} else {
		fmt.Fprintf(b, "  %-15s [green::]None[-:-:-]\n\n", "Throttle:")
	}
}

func (d *GPUDetail) writeSharingPods(b *strings.Builder, e *render.GPUEntry) {
	modeLabel := e.SharingMode
	if modeLabel == "" {
		switch len(d.pods) {
		case 0:
			modeLabel = "free"
		case 1:
			modeLabel = "exclusive"
		default:
			modeLabel = "time-sliced"
		}
	}
	hints := tview.Escape("[j/k: Select · Enter: Pod · l: Logs · n: Node · Esc: Back]")
	fmt.Fprintf(b, "[yellow::b]Sharing Pods[-:-:-] (%d · %s)   [gray::]%s[-:-:-]\n", len(d.pods), modeLabel, hints)
	if len(d.pods) == 0 {
		b.WriteString("  [gray::](no pods allocated — GPU is free)[-:-:-]\n")
	} else {
		for i, p := range d.pods {
			if i == d.selIdx {
				fmt.Fprintf(b, "  [black:aqua:b] ▶ %s [-:-:-]\n", tview.Escape(p))
			} else {
				fmt.Fprintf(b, "    %s\n", tview.Escape(p))
			}
		}
	}
	b.WriteString("\n")
}

func (d *GPUDetail) writeDomainPeers(b *strings.Builder, e *render.GPUEntry) {
	if e.Topology != "" && len(d.peers) > 0 {
		fmt.Fprintf(b, "[yellow::b]Domain Peers[-:-:-] (%s)\n  ", tview.Escape(e.Topology))
		items := make([]string, 0, len(d.peers))
		selfID := e.RowID()
		for _, p := range d.peers {
			items = append(items, formatPeerCell(p, p.RowID() == selfID))
		}
		b.WriteString(strings.Join(items, "  |  "))
		b.WriteString("\n")

		return
	}
	b.WriteString("[yellow::b]Domain Peers[-:-:-]\n  [gray::]No topology domain peers detected[-:-:-]\n")
}

func detailPods(e *render.GPUEntry) []string {
	if e == nil {
		return nil
	}
	if len(e.Pods) > 0 {
		return slices.Clone(e.Pods)
	}
	if e.Pod != "" {
		if e.Namespace != "" {
			return []string{e.Namespace + "/" + e.Pod}
		}

		return []string{e.Pod}
	}

	return nil
}

func formatGaugeLine(label string, ok bool, pct float64, extra, missing string) string {
	if !ok {
		na := gpuDetailNA
		if missing != "" {
			na = fmt.Sprintf("%s (%s)", gpuDetailNA, missing)
		}

		return fmt.Sprintf("  %-15s [gray::]%s  %s[-:-:-]\n", label+":", strings.Repeat("░", gpuBarWidth), na)
	}
	clamped := math.Max(0, math.Min(100, pct))
	filled := int(math.Round(clamped / 100.0 * gpuBarWidth))
	bar := strings.Repeat("█", filled) + strings.Repeat("░", gpuBarWidth-filled)
	color := gaugeColor(clamped)

	return fmt.Sprintf("  %-15s [%s::]%s[-:-:-] %3.0f%%%s\n", label+":", color, bar, clamped, extra)
}

func gaugeColor(pct float64) string {
	switch {
	case pct >= 70:
		return gpuColorGreen
	case pct >= 30:
		return gpuColorYellow
	default:
		return gpuColorAqua
	}
}

func formatGiB(bytes int64) string {
	gib := float64(bytes) / float64(1<<30)
	if gib >= 100 {
		return fmt.Sprintf("%.0fG", gib)
	}

	return strings.TrimSuffix(fmt.Sprintf("%.1f", gib), ".0") + "G"
}

func isThrottled(e *render.GPUEntry) bool {
	return slices.Contains(e.Faults, "THROTTLE")
}

func fallbackDiagnosis(e *render.GPUEntry) string {
	switch {
	case e.XIDError > 0:
		return fmt.Sprintf("Hardware fault (XID:%d)", e.XIDError)
	case e.ECCDBE > 0:
		return "Hardware fault (ECC DBE)"
	case e.NVLinkErr > 0:
		return "Hardware fault (NVLink errors)"
	case isThrottled(e):
		return "Throttled (thermal/power)"
	case e.Zombie:
		return "Zombie GPU (allocated but idle)"
	case e.Straggler:
		return "Domain straggler"
	case len(detailPods(e)) == 0:
		return "Idle (unallocated)"
	default:
		return "Active"
	}
}

func diagnosisColor(e *render.GPUEntry, diag string) string {
	lower := strings.ToLower(diag)
	switch {
	case e.XIDError > 0 || e.ECCDBE > 0 || e.NVLinkErr > 0 || strings.Contains(lower, "fault"):
		return gpuColorRed
	case e.Zombie || e.Straggler || isThrottled(e),
		strings.Contains(lower, "zombie") || strings.Contains(lower, "straggler"),
		strings.Contains(lower, "small-batch") || strings.Contains(lower, "throttl"):
		return gpuColorYellow
	case strings.Contains(lower, "memory-bw") || strings.Contains(lower, "decode"):
		return gpuColorAqua
	case strings.Contains(lower, "compute-bound") || strings.Contains(lower, "healthy"):
		return gpuColorGreen
	default:
		return "white"
	}
}

func formatPeerCell(p *render.GPUEntry, isSelf bool) string {
	idx := p.Index
	if idx == "" {
		idx = "-"
	}
	name := p.Node + "/" + idx
	if isSelf {
		name = "*" + name
	}

	sm := gpuDetailNA
	switch {
	case p.HasSM:
		sm = fmt.Sprintf("%.0f%%", p.SMActive)
	case p.Have&client.GPUUtil != 0:
		sm = fmt.Sprintf("~%.0f%%", p.Util)
	}

	badge := "OK"
	color := gpuColorGreen
	switch {
	case len(p.Faults) > 0:
		badge = strings.Join(p.Faults, ",")
		color = gpuColorRed
		if badge == "THROTTLE" {
			color = gpuColorYellow
		}
	case p.Straggler:
		badge = "STRAGGLER"
		color = gpuColorYellow
	case p.Zombie:
		badge = "ZOMBIE"
		color = gpuColorYellow
	}

	if isSelf {
		return fmt.Sprintf("[white::b]%s[-:-:-] SM:%s [%s::b](%s)[-:-:-]", tview.Escape(name), sm, color, badge)
	}

	return fmt.Sprintf("%s SM:%s [%s::](%s)[-:-:-]", tview.Escape(name), sm, color, badge)
}
