// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

// flakyFactory fails List while failing is set.
type flakyFactory struct {
	tableFactory
	failing *atomic.Bool
}

func (f flakyFactory) List(g *client.GVR, ns string, w bool, s labels.Selector) ([]runtime.Object, error) {
	if f.failing.Load() {
		return nil, errors.New("boom")
	}
	return f.tableFactory.List(g, ns, w, s)
}

type syncListener struct {
	data, errs atomic.Int32
}

func (*syncListener) TableNoData(*model1.TableData) {}

func (l *syncListener) TableDataChanged(*model1.TableData) {
	l.data.Add(1)
}

func (l *syncListener) TableLoadFailed(error) {
	l.errs.Add(1)
}

func updaterCtx(f flakyFactory) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), internal.KeyFactory, f))
	ctx = context.WithValue(ctx, internal.KeyFields, "")
	ctx = context.WithValue(ctx, internal.KeyWithMetrics, false)

	return ctx, cancel
}

func TestTableUpdaterSurvivesFailure(t *testing.T) {
	ta := model.NewTable(client.PodGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetRefreshRate(10 * time.Millisecond)
	ta.SetRetryBound(30 * time.Millisecond)

	l := &syncListener{}
	ta.AddListener(l)

	failing := &atomic.Bool{}
	failing.Store(true)
	ctx, cancel := updaterCtx(flakyFactory{
		tableFactory: tableFactory{rows: []runtime.Object{mustLoad("p1")}},
		failing:      failing,
	})
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		ta.RunUpdater(ctx)
	}()

	require.Eventually(t, func() bool { return l.errs.Load() >= 2 }, 10*time.Second, 10*time.Millisecond, "failure not reported repeatedly")
	assert.Zero(t, l.data.Load())
	select {
	case <-done:
		t.Fatal("updater exited after failure")
	default:
	}

	failing.Store(false)
	require.Eventually(t, func() bool { return l.data.Load() > 0 }, 10*time.Second, 10*time.Millisecond, "no data after recovery")
	assert.Equal(t, 1, ta.Peek().RowCount())

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("updater did not stop on cancel")
	}
}

func TestTableUpdaterCancelDuringFailure(t *testing.T) {
	ta := model.NewTable(client.PodGVR)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetRefreshRate(10 * time.Millisecond)
	// Default 2m retry bound: cancellation must still stop the updater promptly.

	failing := &atomic.Bool{}
	failing.Store(true)
	ctx, cancel := updaterCtx(flakyFactory{failing: failing})

	done := make(chan struct{})
	go func() {
		defer close(done)
		ta.RunUpdater(ctx)
	}()
	time.Sleep(700 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("updater did not stop on cancel")
	}
}
