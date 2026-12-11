// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/vul"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"k8s.io/apimachinery/pkg/util/sets"
)

const (
	maxTruncate = 50
	// maxClusterCell is how much of a cluster's alias a cell of the traffic
	// view holds.
	maxClusterCell = 12
)

type (
	// ColorerFunc represents a row colorer.
	ColorerFunc func(ns string, evt model1.RowEvent) tcell.Color

	// DecorateFunc represents a row decorator.
	DecorateFunc func(*model1.TableData)

	// SelectedRowFunc a table selection callback.
	SelectedRowFunc func(r int)
)

// Table represents tabular data.
type Table struct {
	*SelectTable
	gvr            *client.GVR
	sortCol        model1.SortColumn
	selectedColIdx int
	manualSort     bool
	Path           string
	Extras         string
	actions        *KeyActions
	cmdBuff        *model.FishBuff
	// shownFilter is the filter the rows were last narrowed by, and
	// filterShown that they were.
	shownFilter   string
	filterShown   bool
	styles        *config.Styles
	viewSetting   *config.ViewSetting
	colorerFn     model1.ColorerFunc
	decorateFn    DecorateFunc
	fitFn         DecorateFunc
	wide          bool
	toast         bool
	hasMetrics    bool
	ctx           context.Context
	mx            sync.RWMutex
	readOnly      bool
	noIcon        bool
	fullGVR       bool
	tally         fleetTally
	syncStatus    SyncStatus
	staleClusters map[string]bool
	clusterTagFn  func() string
	countFn       func(rows int64) string
	aliases       map[string]string
	colors        map[string]tcell.Color
	// view is what the table shows, see tableView.
	view tableView
}

// fleetTally counts the clusters of a fleet that contribute to the table: ok
// of the total that have the resource are healthy. The clusters that do not
// have the resource are counted apart, they are not unhealthy, and so are those
// that have not been listed yet.
type fleetTally struct {
	ok, total, na, pending int
}

// NewTable returns a new table view.
func NewTable(gvr *client.GVR) *Table {
	t := &Table{
		SelectTable: &SelectTable{
			Table: tview.NewTable(),
			model: model.NewTable(gvr),
			marks: sets.New[string](),
		},
		ctx:     context.Background(),
		gvr:     gvr,
		actions: NewKeyActions(),
		cmdBuff: model.NewFishBuff('/', model.FilterBuffer),
		sortCol: model1.SortColumn{ASC: true},
		view:    tableView{holder: tview.NewTableCell(""), gen: 1},
	}
	t.rowID = t.rowIDAt
	t.ensureRow = func(r int) { t.build(r, r+1) }

	return t
}

// rowIDAt returns the id of the row shown at a given position.
func (t *Table) rowIDAt(r int) (string, bool) {
	ids := t.view.order.ids
	if r < 1 || r > len(ids) {
		return "", false
	}

	return ids[r-1], true
}

// SetFullGVR toggles full GVR title display.
func (t *Table) SetFullGVR(b bool) {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.fullGVR = b
}

// SetFleetTally records how many of the clusters merged in the table that have
// the resource are healthy, and how many clusters do not have it. A blank
// total and none missing clears the tally.
func (t *Table) SetFleetTally(ok, total, na int) {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.tally = fleetTally{ok: ok, total: total, na: na, pending: t.tally.pending}
}

// SetFleetPending records how many clusters of the fleet have not been listed
// yet. They are in no other count.
func (t *Table) SetFleetPending(n int) {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.tally.pending = n
}

// FleetPending returns how many clusters have not been listed yet.
func (t *Table) FleetPending() int {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.tally.pending
}

// SetClusterTag sets a function that names the cluster the table is about, to
// show in its title. A blank name shows nothing.
func (t *Table) SetClusterTag(f func() string) {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.clusterTagFn = f
}

func (t *Table) clusterTag(styles *config.Frame) string {
	t.mx.RLock()
	f := t.clusterTagFn
	t.mx.RUnlock()
	if f == nil {
		return ""
	}
	if label := f(); label != "" {
		return ClusterTag(label, styles)
	}

	return ""
}

// FleetNA returns how many clusters do not have the resource of the table.
func (t *Table) FleetNA() int {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.tally.na
}

// FleetTally returns how many clusters are healthy out of how many are merged
// in the table. The total is blank if the table is not merged.
func (t *Table) FleetTally() (ok, total int) {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.tally.ok, t.tally.total
}

// SetClusterAliases sets the names the cluster column of a merged table shows
// in place of cluster names.
func (t *Table) SetClusterAliases(aa map[string]string) {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.aliases = aa
}

// SetClusterColors sets the colors the cluster cell of a merged table is shown
// in, by cluster. A color that can't be made sense of is left out.
func (t *Table) SetClusterColors(cc map[string]string) {
	colors := make(map[string]tcell.Color, len(cc))
	for k, v := range cc {
		if c := config.NewColor(v).Color(); c != tcell.ColorDefault {
			colors[k] = c
		}
	}

	t.mx.Lock()
	defer t.mx.Unlock()

	t.colors = colors
}

// clusterColor returns the color of a cluster, if it has one.
func (t *Table) clusterColor(cluster string) (tcell.Color, bool) {
	t.mx.RLock()
	defer t.mx.RUnlock()

	c, ok := t.colors[cluster]

	return c, ok
}

// colorClusters shows the clusters a cell names in their colors. What is not a
// cluster with a color, or comes after its name in brackets, is left as it is.
func (t *Table) colorClusters(field string) string {
	t.mx.RLock()
	colors, aliases := t.colors, t.aliases
	t.mx.RUnlock()
	if len(colors) == 0 {
		return field
	}

	byName := make(map[string]tcell.Color, len(colors))
	for name, c := range colors {
		byName[name] = c
		shown, ok := aliases[name]
		if !ok {
			continue
		}
		byName[shown] = c
		// A cell can hold no more of a long alias than this.
		if r := []rune(shown); len(r) > maxClusterCell {
			byName[string(r[:maxClusterCell-1])+"…"] = c
		}
	}

	parts := strings.Split(field, "|")
	for i, p := range parts {
		core := strings.TrimSpace(p)
		name, rest, _ := strings.Cut(core, "(")
		c, ok := byName[name]
		if !ok || core == "" {
			continue
		}
		if rest != "" {
			rest = "(" + rest
		}
		lead, tail, _ := strings.Cut(p, core)
		parts[i] = fmt.Sprintf("%s[#%06x::]%s[-::-]%s%s", lead, c.Hex(), tview.Escape(name), tview.Escape(rest), tail)
	}

	return strings.Join(parts, "|")
}

func (t *Table) clusterAliases() map[string]string {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.aliases
}

// applyClusterAliases swaps cluster names for their alias in the cluster column.
func (t *Table) applyClusterAliases(data *model1.TableData) {
	aa := t.clusterAliases()
	if len(aa) == 0 {
		return
	}
	idx, ok := data.IndexOfHeader(model1.ClusterColName)
	if !ok {
		return
	}
	data.RowsRange(func(i int, re model1.RowEvent) bool {
		if alias, ok := aa[re.Row.Cluster]; ok {
			data.SetField(i, idx, alias)
		}

		return true
	})
}

// SetNoIcon toggles no icon mode.
func (t *Table) SetNoIcon(b bool) {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.noIcon = b
}

// SetReadOnly toggles read-only mode.
func (t *Table) SetReadOnly(ro bool) {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.readOnly = ro
}

func (t *Table) setSortCol(sc model1.SortColumn) {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.sortCol = sc
}

func (t *Table) toggleSortCol() {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.sortCol.ASC = !t.sortCol.ASC
}

func (t *Table) getSortCol() model1.SortColumn {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.sortCol
}

func (t *Table) setMSort(b bool) {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.manualSort = b
}

func (t *Table) getMSort() bool {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.manualSort
}

func (t *Table) getSelectedColIdx() int {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.selectedColIdx
}

// initSelectedColumn initializes the selected column index based on current sort column.
func (t *Table) initSelectedColumn() {
	header := t.modelHeader()
	if len(header) == 0 {
		return
	}

	sc := t.getSortCol()
	if sc.Name == "" {
		t.mx.Lock()
		t.selectedColIdx = 0
		t.mx.Unlock()
		return
	}

	// Find the visual column index for the current sort column
	visibleCol := 0
	for _, h := range header {
		if t.shouldExcludeColumn(h) {
			continue
		}
		if h.Name == sc.Name {
			t.mx.Lock()
			t.selectedColIdx = visibleCol
			t.mx.Unlock()
			return
		}
		visibleCol++
	}

	// If sort column not found in visible columns, default to 0
	t.mx.Lock()
	t.selectedColIdx = 0
	t.mx.Unlock()
}

// moveSelectedColumn moves the column selection by delta (-1 for left, +1 for right).
func (t *Table) moveSelectedColumn(delta int) {
	header := t.modelHeader()
	if len(header) == 0 {
		return
	}

	// Count visible columns
	visibleCount := 0
	for _, h := range header {
		if !t.shouldExcludeColumn(h) {
			visibleCount++
		}
	}

	if visibleCount == 0 {
		return
	}

	t.mx.Lock()
	t.selectedColIdx += delta
	// Wrap around
	if t.selectedColIdx >= visibleCount {
		t.selectedColIdx = 0
	} else if t.selectedColIdx < 0 {
		t.selectedColIdx = visibleCount - 1
	}
	t.mx.Unlock()

	t.refreshHeaders(header)
}

// SelectNextColumn moves the column selection to the right.
func (t *Table) SelectNextColumn() {
	t.moveSelectedColumn(1)
}

// SelectPrevColumn moves the column selection to the left.
func (t *Table) SelectPrevColumn() {
	t.moveSelectedColumn(-1)
}

// SortSelectedColumn sorts by the currently selected column.
func (t *Table) SortSelectedColumn() {
	header := t.modelHeader()
	if len(header) == 0 {
		return
	}

	idx := t.getSelectedColIdx()
	if idx < 0 {
		return
	}

	// Map visual column index to actual header column name
	// (accounting for hidden columns)
	visibleCol := 0
	var colName string
	for _, h := range header {
		if t.shouldExcludeColumn(h) {
			continue
		}
		if visibleCol == idx {
			colName = h.Name
			break
		}
		visibleCol++
	}

	if colName == "" {
		return
	}

	sc := t.getSortCol()

	// Toggle direction if same column, otherwise default to ascending
	asc := true
	if sc.Name == colName {
		asc = !sc.ASC
	}

	t.SetSortCol(colName, asc)
	t.setMSort(true)
	t.Refresh()
}

// SetViewSetting sets custom view config is present.
func (t *Table) SetViewSetting(vs *config.ViewSetting) bool {
	t.mx.Lock()
	if t.viewSetting.Equals(vs) {
		t.mx.Unlock()
		return false
	}
	t.viewSetting = vs
	ctx := t.ctx
	t.mx.Unlock()

	slog.Debug("Updating custom view setting", slogs.GVR, t.gvr, slogs.ViewSetting, vs)
	t.model.SetViewSetting(ctx, vs)

	return true
}

// GetViewSetting return current view settings if any.
func (t *Table) GetViewSetting() *config.ViewSetting {
	t.mx.RLock()
	defer t.mx.RUnlock()

	return t.viewSetting
}

func (t *Table) GetContext() context.Context {
	return t.ctx
}

func (t *Table) SetContext(ctx context.Context) {
	t.ctx = ctx
}

// Init initializes the component.
func (t *Table) Init(ctx context.Context) {
	t.SetFixed(1, 0)
	t.SetBorder(true)
	t.SetBorderAttributes(tcell.AttrBold)
	t.SetBorderPadding(0, 0, 1, 1)
	t.SetSelectable(true, false)
	t.SetSelectionChangedFunc(t.selectionChanged)
	t.SetBackgroundColor(tcell.ColorDefault)
	t.Select(1, 0)
	t.styles = mustExtractStyles(ctx)
	t.StylesChanged(t.styles)
}

// GVR returns a resource descriptor.
func (t *Table) GVR() *client.GVR { return t.gvr }

// ViewSettingsChanged notifies listener the view configuration changed.
func (t *Table) ViewSettingsChanged(vs *config.ViewSetting) {
	if t.SetViewSetting(vs) {
		if vs == nil {
			if !t.getMSort() && !t.sortCol.IsSet() {
				t.setSortCol(model1.SortColumn{})
			}
		} else {
			t.setMSort(false)
		}
		t.Refresh()
	}
}

// StylesChanged notifies the skin changed.
func (t *Table) StylesChanged(s *config.Styles) {
	t.SetBackgroundColor(s.Table().BgColor.Color())
	t.SetBorderColor(s.Frame().Border.FgColor.Color())
	t.SetBorderFocusColor(s.Frame().Border.FocusColor.Color())
	t.SetSelectedStyle(
		tcell.StyleDefault.Foreground(t.styles.Table().CursorFgColor.Color()).
			Background(t.styles.Table().CursorBgColor.Color()).Attributes(tcell.AttrBold))
	t.selFgColor = s.Table().CursorFgColor.Color()
	t.selBgColor = s.Table().CursorBgColor.Color()
	t.Refresh()
}

// ResetToast resets toast flag.
func (t *Table) ResetToast() {
	t.toast = false
	t.Refresh()
}

// ToggleToast toggles to show toast resources.
func (t *Table) ToggleToast() {
	t.toast = !t.toast
	t.Refresh()
}

// ToggleWide toggles wide col display.
func (t *Table) ToggleWide() {
	t.wide = !t.wide
	t.Refresh()
}

// Actions returns active menu bindings.
func (t *Table) Actions() *KeyActions {
	return t.actions
}

// Styles returns styling configurator.
func (t *Table) Styles() *config.Styles {
	return t.styles
}

// FilterInput filters user commands.
func (t *Table) FilterInput(r rune) bool {
	if !t.cmdBuff.IsActive() {
		return false
	}
	t.cmdBuff.Add(r)
	t.ClearSelection()
	t.doUpdate(t.filtered(t.GetModel().Peek()))
	t.UpdateTitle()
	t.SelectFirstRow()
	t.shownFilter, t.filterShown = t.cmdBuff.GetText(), true

	return true
}

// Filter filters out table data.
//
// The buffer tells of a filter a moment after it was typed, when the rows are
// already narrowed by it: the cursor has been where the user put it since, and
// is left there.
//
// The rows are narrowed by what the buffer holds now, whatever text it tells
// of: one told late, of what was typed on the way, changes nothing either.
func (t *Table) Filter(string) {
	text := t.cmdBuff.GetText()
	same := t.filterShown && text == t.shownFilter
	t.shownFilter, t.filterShown = text, true
	if !same {
		t.ClearSelection()
	}
	data := t.GetModel().Peek()
	t.doUpdate(t.filtered(data))
	if t.view.data != nil {
		t.Decorate(data, t.hasMetrics)
		t.rebuild(data)
	}
	t.UpdateTitle()
	if !same {
		t.SelectFirstRow()
	}
}

// Hints returns the view hints.
func (t *Table) Hints() model.MenuHints {
	return t.actions.Hints()
}

// ExtraHints returns additional hints.
func (*Table) ExtraHints() map[string]string {
	return nil
}

// modelHeader returns the header of the model data. It does not copy the rows
// when the model can hand out its header alone.
func (t *Table) modelHeader() model1.Header {
	if h, ok := t.GetModel().(interface{ Header() model1.Header }); ok {
		return h.Header()
	}

	return t.GetModel().Peek().Header()
}

// GetFilteredData fetch filtered tabular data.
func (t *Table) GetFilteredData() *model1.TableData {
	return t.filtered(t.GetModel().Peek())
}

// SetDecorateFn specifies the default row decorator.
func (t *Table) SetDecorateFn(f DecorateFunc) {
	t.decorateFn = f
}

// SetFitFn specifies what leaves out of the data the columns that the screen
// has no room for. It is run by Decorate, so that whatever shows data gets
// it fit, and before the view's own decorator.
func (t *Table) SetFitFn(f DecorateFunc) {
	t.fitFn = f
}

// SetColorerFn specifies the default colorer.
func (t *Table) SetColorerFn(f model1.ColorerFunc) {
	t.colorerFn = f
}

// SetSortCol sets in sort column index and order.
func (t *Table) SetSortCol(name string, asc bool) {
	t.setSortCol(model1.SortColumn{Name: name, ASC: asc})
}

// Decorate prepares data to be shown: it is given the cluster aliases and
// what the view decorates rows with, and the table finds its sort column.
func (t *Table) Decorate(data *model1.TableData, hasMetrics bool) {
	if t.fitFn != nil {
		t.fitFn(data)
	}
	t.applyClusterAliases(data)
	if t.decorateFn != nil {
		t.decorateFn(data)
	}
	t.hasMetrics = hasMetrics
	t.doUpdate(data)
}

// noteFilter keeps what the rows about to be shown are narrowed by, which is
// what the buffer holds now: a filter cleared and typed again is then one
// that changed.
func (t *Table) noteFilter() {
	t.shownFilter, t.filterShown = t.cmdBuff.GetText(), true
}

// Update table content.
func (t *Table) Update(data *model1.TableData, hasMetrics bool) *model1.TableData {
	t.Decorate(data, hasMetrics)
	t.noteFilter()

	return t.filtered(data)
}

func (t *Table) GetNamespace() string {
	if t.GetModel() != nil {
		return t.GetModel().GetNamespace()
	}

	return client.NamespaceAll
}

func (t *Table) doUpdate(data *model1.TableData) {
	if client.IsAllNamespaces(data.GetNamespace()) {
		t.actions.Add(
			KeyShiftP,
			NewKeyAction("Sort Namespace", t.SortColCmd("NAMESPACE", true), false),
		)
	} else {
		t.actions.Delete(KeyShiftP)
	}

	oldSortCol := t.getSortCol()
	t.setSortCol(data.ComputeSortCol(t.GetViewSetting(), t.getSortCol(), t.getMSort()))

	// Initialize selected column index to match the current sort column
	// This ensures the highlight starts at the sorted column
	newSortCol := t.getSortCol()
	if oldSortCol.Name != newSortCol.Name {
		t.initSelectedColumn()
	}
}

func (t *Table) shouldExcludeColumn(h model1.HeaderColumn) bool {
	return (h.Hide || (!t.wide && h.Wide)) ||
		(h.Name == "NAMESPACE" && !t.GetModel().ClusterWide()) ||
		(h.MX && !t.hasMetrics) ||
		(h.VS && vul.ImgScanner == nil)
}

// UpdateUI shows rows: cdata holds the rows of data to show. The table shows them
// as they are ordered by the sort column.
func (t *Table) UpdateUI(cdata, data *model1.TableData) {
	t.prepare(data)
	sel := t.rememberSelection()
	cdata.Sort(t.getSortCol())

	v := &t.view
	v.order = rowOrder{ids: make([]string, 0, cdata.RowCount())}
	cdata.RowsRange(func(_ int, re model1.RowEvent) bool {
		v.order.ids = append(v.order.ids, re.Row.ID)
		return true
	})
	v.data = data
	t.countWidths(cdata.Header())
	t.show(data, cdata.Header(), sel)
}

// prepare forgets the marks of rows that are gone. A row a filter hides still is.
func (t *Table) prepare(data *model1.TableData) {
	t.PruneMarks(func(id string) bool {
		_, ok := data.FindRow(id)
		return ok
	})
}

// ShowData shows data, which has been decorated. chg tells what changed since
// the data the table shows: the table follows the changes if it can, else it
// shows data as a whole.
func (t *Table) ShowData(data *model1.TableData, chg model.TableChange) {
	t.noteFilter()
	v := &t.view
	sc, f := t.getSortCol(), t.filterOpts()
	hdr := data.Header()
	if chg.Reset || v.data == nil || !v.order.fits(sc, f) || !slices.Equal(t.signature(hdr), v.sig) || data.GetNamespace() != v.ns {
		t.rebuild(data)
		return
	}

	changed, deleted := chg.Changed, chg.Deleted
	if t.decorateFn != nil {
		// What decorates rows does not tell what it changed.
		changed, deleted = data.ChangesFrom(v.data)
	}
	if len(changed) == 0 && len(deleted) == 0 {
		// Snapshot has no row changes: avoid rebuilding cells or bumping gen.
		v.data = data
		t.UpdateTitle()
		return
	}
	t.prepare(data)
	sel := t.rememberSelection()
	prev := v.data
	if !v.order.apply(data, changed, deleted) {
		t.rebuild(data)
		return
	}
	t.followWidths(prev, data)
	t.show(data, hdr, sel)
}

// rebuild shows data, arranging its rows from scratch.
func (t *Table) rebuild(data *model1.TableData) {
	t.prepare(data)
	sel := t.rememberSelection()
	v := &t.view
	v.rebuilds++
	v.order.reset(data, t.getSortCol(), t.filterOpts())
	v.data = data
	t.countWidths(data.Header())
	t.show(data, data.Header(), sel)
}

// selection is what to restore of the selection once the rows changed.
type selection struct {
	id       string
	row      int
	offset   int
	followed bool
}

// rememberSelection notes which row is selected and where on screen.
func (t *Table) rememberSelection() selection {
	row, _ := t.GetSelection()
	off, _ := t.GetOffset()
	sel := selection{row: row, offset: off}
	if id, ok := t.rowIDAt(row); ok {
		sel.id, sel.followed = id, true
	}

	return sel
}

// restoreSelection has the selection stay on its row, where on screen it was.
// A row that is gone leaves the selection where it was.
func (t *Table) restoreSelection(sel selection) {
	if !sel.followed {
		return
	}
	i := t.view.order.indexOf(sel.id)
	if i < 0 || i+1 == sel.row {
		return
	}
	_, col := t.GetSelection()
	t.Select(i+1, col)
	t.SetOffset(max(0, sel.offset+i+1-sel.row), 0)
}

// show makes the table show the rows of v.order, which are rows of data.
func (t *Table) show(data *model1.TableData, hdr model1.Header, sel selection) {
	v := &t.view
	v.data, v.ns = data, data.GetNamespace()
	v.sig = t.signature(hdr)
	v.pads = t.computePads(hdr)
	v.gen++
	if !slices.Equal(v.sig, v.cellSig) || v.rows == 0 && len(v.built) == 0 {
		v.cellSig = v.sig
		t.resetCells()
	} else {
		t.refreshHeaders(hdr)
	}
	t.fitRows()
	t.restoreSelection(sel)
	t.materialize()
	t.updateSelection(true)
	t.UpdateTitle()
}

// countWidths counts the widths of the fields of all the rows of v.order.
func (t *Table) countWidths(hdr model1.Header) {
	v := &t.view
	v.widths = make(widths, len(hdr))
	for _, id := range v.order.ids {
		if re, ok := v.data.FindRow(id); ok {
			v.widths.count(&re, 1)
		}
	}
}

// followWidths accounts for the rows that left and entered the order, prev
// being the data the rows that left were of.
func (t *Table) followWidths(prev, data *model1.TableData) {
	v := &t.view
	for _, id := range v.order.dropped {
		if re, ok := prev.FindRow(id); ok {
			v.widths.count(&re, -1)
		}
	}
	for _, id := range v.order.added {
		if re, ok := data.FindRow(id); ok {
			v.widths.count(&re, 1)
		}
	}
}

// computePads figures out how wide columns are.
func (t *Table) computePads(hdr model1.Header) MaxyPad {
	pads := make(MaxyPad, len(hdr))
	sortName := t.getSortCol().Name
	for i := range hdr {
		pads[i] = len(hdr[i].Name)
		if hdr[i].Name == sortName {
			pads[i] += 2
		}
		pads[i] = max(pads[i], t.view.widths.max(i))
	}

	return pads
}

// filterOpts returns what rows are filtered by.
func (t *Table) filterOpts() model1.FilterOpts {
	return model1.FilterOpts{Toast: t.toast, Filter: t.cmdBuff.GetText()}
}

// SortColCmd designates a sorted column.
func (t *Table) SortColCmd(name string, asc bool) func(evt *tcell.EventKey) *tcell.EventKey {
	return func(*tcell.EventKey) *tcell.EventKey {
		sc := t.getSortCol()
		sc.ASC = !sc.ASC
		if sc.Name != name {
			sc.ASC = asc
		}
		sc.Name = name
		t.setSortCol(sc)
		t.setMSort(true)

		// Sync selected column index with the new sort column
		t.initSelectedColumn()

		t.Refresh()
		return nil
	}
}

// SortInvertCmd reverses sorting order.
func (t *Table) SortInvertCmd(*tcell.EventKey) *tcell.EventKey {
	t.toggleSortCol()
	t.Refresh()

	return nil
}

// ClearMarks clear out marked items.
func (t *Table) ClearMarks() {
	t.SelectTable.ClearMarks()
	t.Restyle()
}

// Refresh update the table data.
func (t *Table) Refresh() {
	data := t.model.Peek()
	if data.HeaderCount() == 0 {
		return
	}
	t.Decorate(data, t.hasMetrics)
	t.ShowData(data, model.TableChange{Reset: true})
}

// Restyle builds the cells of the rows again, for what they are shown as
// changed but not the rows, like marks.
func (t *Table) Restyle() {
	if t.view.data == nil {
		t.Refresh()
		return
	}
	t.view.gen++
	t.materialize()
	t.updateSelection(true)
}

// GetSelectedRow returns the entire selected row or nil if nothing selected.
func (t *Table) GetSelectedRow(path string) *model1.Row {
	var (
		re model1.RowEvent
		ok bool
	)
	if f, can := t.model.(interface {
		FindRow(string) (model1.RowEvent, bool)
	}); can {
		re, ok = f.FindRow(path)
	} else {
		re, ok = t.model.Peek().FindRow(path)
	}
	if !ok {
		return nil
	}

	return &re.Row
}

// NameColIndex returns the index of the resource name column.
func (t *Table) NameColIndex() int {
	col := 0
	if client.IsClusterScoped(t.GetModel().GetNamespace()) {
		return col
	}
	if t.GetModel().ClusterWide() {
		col++
	}

	return col
}

// AddHeaderCell configures a table cell header.
func (t *Table) AddHeaderCell(col int, h model1.HeaderColumn) {
	sc := t.getSortCol()
	sortCol := h.Name == sc.Name
	selectedCol := col == t.getSelectedColIdx()
	styles := t.styles.Table()
	c := tview.NewTableCell(columnIndicator(sortCol, selectedCol, sc.ASC, &styles, h.Name))
	c.SetExpansion(1)
	c.SetSelectable(false)
	c.SetAlign(h.Align)
	t.SetCell(0, col, c)
}

// refreshHeaders updates only the header row cells without rebuilding the entire table.
func (t *Table) refreshHeaders(header model1.Header) {
	if len(header) == 0 {
		return
	}
	fg := t.styles.Table().Header.FgColor.Color()
	bg := t.styles.Table().Header.BgColor.Color()
	var col int
	for _, h := range header {
		if t.shouldExcludeColumn(h) {
			continue
		}
		t.AddHeaderCell(col, h)
		c := t.GetCell(0, col)
		c.SetBackgroundColor(bg)
		c.SetTextColor(fg)
		col++
	}
}

func (t *Table) filtered(data *model1.TableData) *model1.TableData {
	return data.Filter(t.filterOpts())
}

// CmdBuff returns the associated command buffer.
func (t *Table) CmdBuff() *model.FishBuff {
	return t.cmdBuff
}

// ShowDeleted marks row as deleted.
func (t *Table) ShowDeleted() {
	r, _ := t.GetSelection()
	cols := t.GetColumnCount()
	for x := range cols {
		t.GetCell(r, x).SetAttributes(tcell.AttrDim)
	}
}

// UpdateTitle refreshes the table title.
func (t *Table) UpdateTitle() {
	t.SetTitle(t.styleTitle())
}

func (t *Table) styleTitle() string {
	rc := int64(t.GetRowCount())
	if rc > 0 {
		rc--
	}

	ns := t.GetModel().GetNamespace()
	if client.IsClusterWide(ns) || ns == client.NotNamespaced {
		ns = client.NamespaceAll
	}
	path := t.Path
	if path != "" {
		cns, n := client.Namespaced(path)
		if cns == client.ClusterScope {
			ns = n
		} else {
			ns = path
		}
	}
	if t.Extras != "" {
		ns = t.Extras
	}

	resource := t.gvr.R()
	if t.fullGVR {
		resource = t.gvr.String()
	}

	var (
		title  string
		styles = t.styles.Frame()
	)
	if ns == client.ClusterScope {
		title = SkinTitle(fmt.Sprintf(TitleFmt, resource, t.countText(rc)), &styles)
	} else {
		title = SkinTitle(fmt.Sprintf(NSTitleFmt, resource, ns, t.countText(rc)), &styles)
	}

	if st := t.syncTitle(&styles); st != "" {
		title += st
	} else {
		title += t.tallyTitle(&styles)
	}
	title += t.clusterTag(&styles)

	buff := t.cmdBuff.GetText()
	if internal.IsLabelSelector(buff) {
		if sel, err := ExtractLabelSelector(buff); err == nil {
			buff = render.Truncate(sel.String(), maxTruncate)
		}
	} else if l := t.GetModel().GetLabelSelector(); l != nil && !l.Empty() {
		buff = render.Truncate(l.String(), maxTruncate)
	} else if buff != "" {
		buff = render.Truncate(buff, maxTruncate)
	}
	if buff == "" {
		return title
	}

	return title + SkinTitle(fmt.Sprintf(SearchFmt, buff), &styles)
}

// tallyTitle renders how many of the merged clusters are healthy, in the
// warning color if some are not. Clusters still to be listed follow, and do not
// warn. It is blank for a table that is not merged.
func (t *Table) tallyTitle(styles *config.Frame) string {
	ok, total := t.FleetTally()
	na, pending := t.FleetNA(), t.FleetPending()
	if total == 0 && na == 0 && pending == 0 {
		return ""
	}

	// The clusters that lack the resource don't count for or against the fleet.
	var title string
	if ok >= total {
		title = SkinTitle(fmt.Sprintf(TallyFmt, "count", ok, total), styles)
	} else {
		title = fmt.Sprintf(TallyWarnFmt, t.styles.Body().LogoColorWarn.String(), ok, total)
	}
	if na > 0 {
		title += SkinTitle(fmt.Sprintf(TallyNAFmt, na), styles)
	}
	if pending > 0 {
		title += SkinTitle(fmt.Sprintf(TallyPendingFmt, pending), styles)
	}

	return title
}

// ROIndicator returns an icon showing whether the session is in readonly mode or not.
func ROIndicator(ro, noIC bool) string {
	switch {
	case noIC:
		return ""
	case ro:
		return lockedIC
	default:
		return unlockedIC
	}
}
