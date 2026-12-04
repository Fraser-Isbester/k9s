// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/color"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/tview"
)

// LogsListener represents a log model listener.
type LogsListener interface {
	// LogChanged notifies the model changed.
	LogChanged([][]byte)

	// LogCleared indicates logs are cleared.
	LogCleared()

	// LogFailed indicates a log failure.
	LogFailed(error)

	// LogStop indicates logging was canceled.
	LogStop()

	// LogResume indicates logging has resumed.
	LogResume()

	// LogCanceled indicates no more logs will come.
	LogCanceled()
}

// LogSource is one place logs are read from. The path of its options is the
// plain path of the resource in the cluster the factory is for. Its options
// name the cluster, for a log that spans several.
type LogSource struct {
	Factory dao.Factory
	Opts    *dao.LogOptions
	// Note is a line to show in place of the logs of a source the view could
	// not set up, or has no use for. Nothing is tailed for it.
	Note *dao.LogItem
}

// Log represents a resource logger. It tails one source, or several at once
// into a single buffer.
type Log struct {
	factory      dao.Factory
	sources      []LogSource
	resume       *dao.Resume
	wg           sync.WaitGroup
	lines        *dao.LogItems
	listeners    []LogsListener
	gvr          *client.GVR
	logOptions   *dao.LogOptions
	cancelFn     context.CancelFunc
	mx           sync.RWMutex
	filter       string
	lastSent     int
	flushTimeout time.Duration
}

// NewLog returns a new model.
func NewLog(gvr *client.GVR, opts *dao.LogOptions, flushTimeout time.Duration) *Log {
	return &Log{
		gvr:          gvr,
		logOptions:   opts,
		resume:       dao.NewResume(),
		lines:        dao.NewLogItems(),
		flushTimeout: flushTimeout,
	}
}

func (l *Log) GVR() *client.GVR {
	return l.gvr
}

func (l *Log) LogOptions() *dao.LogOptions {
	return l.logOptions
}

// SinceSeconds returns since seconds option.
func (l *Log) SinceSeconds() int64 {
	l.mx.RLock()
	defer l.mx.RUnlock()

	return l.logOptions.SinceSeconds
}

// IsHead returns log head option.
func (l *Log) IsHead() bool {
	l.mx.RLock()
	defer l.mx.RUnlock()

	return l.logOptions.Head
}

// SetSources makes the model tail several sources at once, instead of the one
// it was made for. The options of the first one speak for the model. Call it
// before the model starts.
func (l *Log) SetSources(ss []LogSource) {
	l.mx.Lock()
	defer l.mx.Unlock()

	l.sources = slices.Clone(ss)
	for _, s := range ss {
		if s.Note == nil {
			l.logOptions = s.Opts
			return
		}
	}
	if len(ss) > 0 {
		l.logOptions = ss[0].Opts
	}
}

// Sources returns the sources the model tails.
func (l *Log) Sources() []LogSource {
	ss, _ := l.sourceList()

	return ss
}

// sourceList returns the sources to tail, and if they were set as sources.
func (l *Log) sourceList() (ss []LogSource, multi bool) {
	l.mx.RLock()
	defer l.mx.RUnlock()

	if len(l.sources) > 0 {
		return slices.Clone(l.sources), true
	}

	return []LogSource{{Factory: l.factory, Opts: l.logOptions}}, false
}

// eachOpts applies a change to the options of every source.
func (l *Log) eachOpts(f func(*dao.LogOptions)) {
	ss, _ := l.sourceList()
	l.mx.Lock()
	defer l.mx.Unlock()

	for i := range ss {
		if ss[i].Opts != nil {
			f(ss[i].Opts)
		}
	}
}

// ToggleShowTimestamp toggles to logs timestamps.
func (l *Log) ToggleShowTimestamp(b bool) {
	l.eachOpts(func(o *dao.LogOptions) { o.ShowTimestamp = b })
	l.Refresh()
}

func (l *Log) Head(ctx context.Context) {
	l.eachOpts(func(o *dao.LogOptions) { o.Head = true })
	l.Restart(ctx)
}

// SetSinceSeconds sets the logs retrieval time.
func (l *Log) SetSinceSeconds(ctx context.Context, i int64) {
	l.eachOpts(func(o *dao.LogOptions) { o.SinceSeconds, o.Head = i, false })
	l.Restart(ctx)
}

// Configure sets logger configuration.
func (l *Log) Configure(opts config.Logger) {
	l.eachOpts(func(o *dao.LogOptions) {
		o.Lines = opts.TailCount
		o.SinceSeconds = opts.SinceSeconds
		o.LogBufferSize = opts.LogBufferSize
	})
}

// GetPath returns resource path.
func (l *Log) GetPath() string {
	return l.logOptions.Path
}

// GetContainer returns the resource container if any or "" otherwise.
func (l *Log) GetContainer() string {
	return l.logOptions.Container
}

// HasDefaultContainer returns true if the pod has a default container, false otherwise.
func (l *Log) HasDefaultContainer() bool {
	return l.logOptions.DefaultContainer != ""
}

// Init initializes the model.
func (l *Log) Init(f dao.Factory) {
	l.mx.Lock()
	defer l.mx.Unlock()

	l.factory = f
}

// Clear the logs.
func (l *Log) Clear() {
	l.mx.Lock()
	l.lines.Clear()
	l.lastSent = 0
	l.mx.Unlock()

	l.fireLogCleared()
}

// Refresh refreshes the logs.
func (l *Log) Refresh() {
	l.fireLogCleared()
	ll := make([][]byte, l.lines.Len())
	l.lines.Render(0, l.logOptions.ShowTimestamp, ll)
	l.fireLogChanged(ll)
}

// Restart restarts the logger.
func (l *Log) Restart(ctx context.Context) {
	l.Stop()
	l.Clear()
	l.fireLogResume()
	l.Start(ctx)
}

// Start starts logging.
func (l *Log) Start(ctx context.Context) {
	if err := l.load(ctx); err != nil {
		slog.Error("Tail logs failed!", slogs.Error, err)
		l.fireLogError(err)
	}
}

// Stop terminates logging. It returns once every stream is done.
func (l *Log) Stop() {
	l.cancel()
	l.wg.Wait()
}

// Set sets the log lines (for testing only!)
func (l *Log) Set(lines *dao.LogItems) {
	l.mx.Lock()
	l.lines.Merge(lines)
	l.mx.Unlock()

	l.fireLogCleared()
	ll := make([][]byte, l.lines.Len())
	l.lines.Render(0, l.logOptions.ShowTimestamp, ll)
	l.fireLogChanged(ll)
}

// ClearFilter resets the log filter if any.
func (l *Log) ClearFilter() {
	l.mx.Lock()
	l.filter = ""
	l.mx.Unlock()

	l.fireLogCleared()
	ll := make([][]byte, l.lines.Len())
	l.lines.Render(0, l.logOptions.ShowTimestamp, ll)
	l.fireLogChanged(ll)
}

// Filter filters the model using either fuzzy or regexp.
func (l *Log) Filter(q string) {
	l.mx.Lock()
	l.filter = q
	l.mx.Unlock()

	l.fireLogCleared()
	l.fireLogBuffChanged(0)
}

func (l *Log) cancel() {
	l.mx.Lock()
	defer l.mx.Unlock()
	if l.cancelFn != nil {
		l.cancelFn()
		l.cancelFn = nil
	}
}

func (l *Log) load(ctx context.Context) error {
	ss, multi := l.sourceList()
	if !multi {
		return l.loadOne(ctx, ss[0])
	}

	l.cancel()
	ctx = l.newRun(ctx)
	for _, src := range ss {
		if src.Note != nil {
			l.Append(src.Note)
			l.Notify()
			continue
		}
		l.wg.Add(1)
		go func() {
			defer l.wg.Done()
			l.tailSource(ctx, src)
		}()
	}

	return nil
}

// newRun returns the context of a run of the streams, which Stop ends.
func (l *Log) newRun(ctx context.Context) context.Context {
	ctx, cancel := context.WithCancel(ctx)
	l.mx.Lock()
	l.cancelFn = cancel
	l.mx.Unlock()

	return ctx
}

// open starts the streams of a source.
func (l *Log) open(ctx context.Context, src LogSource) ([]dao.LogChan, error) {
	accessor, err := dao.AccessorFor(src.Factory, l.gvr)
	if err != nil {
		return nil, err
	}
	loggable, ok := accessor.(dao.Loggable)
	if !ok {
		return nil, fmt.Errorf("resource %s is not Loggable", l.gvr)
	}
	src.Opts.Resume = l.resume

	return loggable.TailLogs(context.WithValue(ctx, internal.KeyFactory, src.Factory), src.Opts)
}

func (l *Log) drain(ctx context.Context, cc []dao.LogChan) {
	for _, c := range cc {
		l.wg.Add(1)
		go func() {
			defer l.wg.Done()
			l.updateLogs(ctx, c)
		}()
	}
}

// loadOne tails the only source of the model.
func (l *Log) loadOne(ctx context.Context, src LogSource) error {
	accessor, err := dao.AccessorFor(src.Factory, l.gvr)
	if err != nil {
		return err
	}
	if _, ok := accessor.(dao.Loggable); !ok {
		return fmt.Errorf("resource %s is not Loggable", l.gvr)
	}

	l.cancel()
	ctx = l.newRun(ctx)
	cc, err := l.open(ctx, src)
	if err != nil {
		slog.Error("Tail logs failed", slogs.Error, err)
		l.cancel()
		l.fireLogError(err)
	}
	l.drain(ctx, cc)

	return nil
}

// tailSource tails one of several sources. A source that can't be opened is
// reported once, then opened again on the schedule streams are picked up on,
// which gives up in the end. It never holds up the other sources.
func (l *Log) tailSource(ctx context.Context, src LogSource) {
	name := src.Opts.Cluster
	if name == "" {
		name = src.Opts.Path
	}
	bf := backoff.WithContext(dao.NewLogBackoff(), ctx)
	var reported bool
	for range dao.LogRetries {
		cc, err := l.open(ctx, src)
		if err == nil {
			l.drain(ctx, cc)
			return
		}
		if ctx.Err() != nil {
			return
		}
		slog.Warn("Tail logs failed",
			slogs.Cluster, name,
			slogs.Error, err,
		)
		if !reported {
			reported = true
			l.Append(dao.NewErrLogItem(fmt.Errorf("%s: %s", name, tview.Escape(err.Error()))))
			l.Notify()
		}
		delay := bf.NextBackOff()
		if delay == backoff.Stop {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// Append adds a log line.
func (l *Log) Append(line *dao.LogItem) {
	if line == nil || line.IsEmpty() {
		return
	}
	l.mx.Lock()
	defer l.mx.Unlock()
	if ts := line.GetTimestamp(); ts != "" && !line.IsError {
		l.resume.Set(line.Stream(), ts)
	}
	if l.lines.Len() < l.capacity() {
		l.lines.Add(line)
		return
	}
	l.lines.Shift(line)
	l.lastSent--
	if l.lastSent < 0 {
		l.lastSent = 0
	}
}

// Notify fires of notifications to the listeners.
func (l *Log) Notify() {
	l.mx.Lock()
	defer l.mx.Unlock()

	if l.lastSent < l.lines.Len() {
		l.fireLogBuffChanged(l.lastSent)
		l.lastSent = l.lines.Len()
	}
}

// ToggleAllContainers toggles to show all containers logs.
func (l *Log) ToggleAllContainers(ctx context.Context) {
	l.eachOpts((*dao.LogOptions).ToggleAllContainers)
	l.Restart(ctx)
}

func (l *Log) updateLogs(ctx context.Context, c dao.LogChan) {
	for {
		select {
		case item, ok := <-c:
			if !ok {
				l.Append(item)
				l.Notify()
				return
			}
			if item == dao.ItemEOF {
				l.fireCanceled()
				return
			}
			l.Append(item)
			var overflow bool
			l.mx.RLock()
			overflow = l.lines.Len()-l.lastSent > l.capacity()
			l.mx.RUnlock()
			if overflow {
				l.Notify()
			}
		case <-time.After(l.flushTimeout):
			l.Notify()
		case <-ctx.Done():
			// The stream ends once it sees the context is done: wait for it.
			discard(c)
			return
		}
	}
}

// discard reads a stream until it is closed.
func discard(c dao.LogChan) {
	for {
		if _, ok := <-c; !ok {
			return
		}
	}
}

// capacity returns how many lines the buffer holds: the tail of each source.
// The caller holds the lock.
func (l *Log) capacity() int {
	var n int
	for _, s := range l.sources {
		if s.Note == nil {
			n++
		}
	}

	return int(l.logOptions.Lines) * max(n, 1)
}

// AddListener adds a new model listener.
func (l *Log) AddListener(listener LogsListener) {
	l.mx.Lock()
	defer l.mx.Unlock()

	l.listeners = append(l.listeners, listener)
}

// RemoveListener delete a listener from the list.
func (l *Log) RemoveListener(listener LogsListener) {
	l.mx.Lock()
	defer l.mx.Unlock()

	victim := -1
	for i, lis := range l.listeners {
		if lis == listener {
			victim = i
			break
		}
	}

	if victim >= 0 {
		l.listeners = append(l.listeners[:victim], l.listeners[victim+1:]...)
	}
}

func (l *Log) applyFilter(index int, q string) ([][]byte, error) {
	if q == "" {
		return nil, nil
	}
	matches, indices, err := l.lines.Filter(index, q, l.logOptions.ShowTimestamp)
	if err != nil {
		return nil, err
	}

	// No filter!
	if matches == nil {
		ll := make([][]byte, l.lines.Len())
		l.lines.Render(index, l.logOptions.ShowTimestamp, ll)
		return ll, nil
	}
	// Blank filter
	if len(matches) == 0 {
		return nil, nil
	}
	filtered := make([][]byte, 0, len(matches))
	ll := make([][]byte, l.lines.Len())
	l.lines.Lines(index, l.logOptions.ShowTimestamp, ll)
	for i, idx := range matches {
		filtered = append(filtered, color.Highlight(ll[idx], indices[i], 209))
	}

	return filtered, nil
}

func (l *Log) fireLogBuffChanged(index int) {
	ll := make([][]byte, l.lines.Len()-index)
	if l.filter == "" {
		l.lines.Render(index, l.logOptions.ShowTimestamp, ll)
	} else {
		ff, err := l.applyFilter(index, l.filter)
		if err != nil {
			l.fireLogError(err)
			return
		}
		ll = ff
	}

	if len(ll) > 0 {
		l.fireLogChanged(ll)
	}
}

func (l *Log) fireLogResume() {
	for _, lis := range l.listeners {
		lis.LogResume()
	}
}

func (l *Log) fireCanceled() {
	for _, lis := range l.listeners {
		lis.LogCanceled()
	}
}

func (l *Log) fireLogError(err error) {
	for _, lis := range l.listeners {
		lis.LogFailed(err)
	}
}

func (l *Log) fireLogChanged(lines [][]byte) {
	for _, lis := range l.listeners {
		lis.LogChanged(lines)
	}
}

func (l *Log) fireLogCleared() {
	var ll []LogsListener
	l.mx.RLock()
	ll = l.listeners
	l.mx.RUnlock()
	for _, lis := range ll {
		lis.LogCleared()
	}
}
