// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package watch_test

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent/watch"
)

type fakeEventSource struct {
	ch chan watch.K8sEvent
}

func (f *fakeEventSource) Subscribe(_ context.Context, _ *watch.Spec) (<-chan watch.K8sEvent, error) {
	return f.ch, nil
}

type fakeCondChecker struct {
	fn func(ctx context.Context, spec *watch.Spec) (bool, string, error)
}

func (f *fakeCondChecker) CheckCondition(ctx context.Context, spec *watch.Spec) (matched bool, details string, err error) {
	return f.fn(ctx, spec)
}

type fakePromEval struct {
	fn func(ctx context.Context, cluster, expr string) (float64, bool, error)
}

func (f *fakePromEval) EvalScalar(ctx context.Context, cluster, expr string) (val float64, ok bool, err error) {
	return f.fn(ctx, cluster, expr)
}

func waitEvent(t *testing.T, ch <-chan watch.FireEvent) watch.FireEvent {
	t.Helper()
	select {
	case ev := <-ch:
		return ev
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for FireEvent")
		return watch.FireEvent{}
	}
}

func TestManager_K8sEventFiring(t *testing.T) {
	src := &fakeEventSource{ch: make(chan watch.K8sEvent, 4)}
	var cbEvent watch.FireEvent
	cbDone := make(chan struct{}, 1)

	mgr := watch.NewManager(&watch.Options{
		K8sEvents: src,
		OnFire: func(ev watch.FireEvent) {
			cbEvent = ev
			cbDone <- struct{}{}
		},
	})
	defer mgr.Close()

	id, err := mgr.Add(&watch.Spec{
		Kind:      watch.KindK8sEvent,
		Cluster:   "prod",
		Namespace: "payments",
		Resource:  "pods",
		Reason:    "OOMKilled",
		OnFire:    watch.ActionTriage,
	})
	if err != nil {
		t.Fatalf("Add failed: %v", err)
	}
	if mgr.Count() != 1 {
		t.Fatalf("expected Count=1, got %d", mgr.Count())
	}

	// Non-matching event should be ignored.
	src.ch <- watch.K8sEvent{
		Cluster:   "prod",
		Namespace: "payments",
		Resource:  "pods",
		Name:      "api-1",
		Reason:    "Pulled",
		Message:   "Container image pulled",
	}

	// Matching event should fire.
	src.ch <- watch.K8sEvent{
		Cluster:   "prod",
		Namespace: "payments",
		Resource:  "pods",
		Name:      "api-1",
		Reason:    "OOMKilled",
		Message:   "Exit code 137",
	}

	ev := waitEvent(t, mgr.Events())
	<-cbDone

	if ev.ID != id || cbEvent.ID != id {
		t.Fatalf("expected ID %q, got ev=%q cb=%q", id, ev.ID, cbEvent.ID)
	}
	if ev.TimedOut {
		t.Fatalf("expected TimedOut=false")
	}
	if ev.Action != watch.ActionTriage {
		t.Fatalf("expected ActionTriage, got %q", ev.Action)
	}
	if ev.Details != "Exit code 137" {
		t.Fatalf("unexpected details: %q", ev.Details)
	}
	if mgr.Count() != 0 {
		t.Fatalf("expected Count=0 after firing, got %d", mgr.Count())
	}
}

func TestManager_K8sConditionAndRestarts(t *testing.T) {
	var calls atomic.Int32
	checker := &fakeCondChecker{
		fn: func(_ context.Context, _ *watch.Spec) (bool, string, error) {
			n := calls.Add(1)
			if n < 2 {
				return false, "", nil
			}
			return true, "pod ready", nil
		},
	}

	mgr := watch.NewManager(&watch.Options{
		K8sConditions:   checker,
		DefaultInterval: 10 * time.Millisecond,
	})
	defer mgr.Close()

	id, err := mgr.Add(&watch.Spec{
		Kind:      watch.KindK8sCondition,
		Namespace: "default",
		Resource:  "deployments",
		Name:      "web",
		Condition: "Ready",
		OnFire:    watch.ActionNotify,
	})
	if err != nil {
		t.Fatalf("Add failed: %v", err)
	}

	ev := waitEvent(t, mgr.Events())
	if ev.ID != id || ev.TimedOut || ev.Action != watch.ActionNotify {
		t.Fatalf("unexpected event: %+v", ev)
	}

	// Test restarts threshold.
	restarts := 3
	id2, err := mgr.Add(&watch.Spec{
		Kind:      watch.KindK8sCondition,
		Namespace: "default",
		Resource:  "pods",
		Name:      "worker-0",
		Restarts:  &restarts,
	})
	if err != nil {
		t.Fatalf("Add restarts failed: %v", err)
	}
	ev2 := waitEvent(t, mgr.Events())
	if ev2.ID != id2 || ev2.TimedOut {
		t.Fatalf("unexpected restarts event: %+v", ev2)
	}
}

func TestManager_PromQLThresholdAndForDuration(t *testing.T) {
	// Sequence: 0.9 (>0.8), then 0.5 (resets For), then 0.9, then 0.95 (holds for >= 30ms -> fires).
	values := []float64{0.9, 0.5, 0.9, 0.95, 0.95, 0.95}
	var idx atomic.Int32

	prom := &fakePromEval{
		fn: func(_ context.Context, _, _ string) (float64, bool, error) {
			i := int(idx.Add(1)) - 1
			if i >= len(values) {
				i = len(values) - 1
			}
			return values[i], true, nil
		},
	}

	mgr := watch.NewManager(&watch.Options{
		Prom:            prom,
		DefaultInterval: 15 * time.Millisecond,
	})
	defer mgr.Close()

	id, err := mgr.Add(&watch.Spec{
		Kind:     watch.KindPromQL,
		Cluster:  "prod",
		Expr:     `rate(http_errors_total[5m])`,
		Op:       watch.OpGT,
		Value:    0.8,
		For:      25 * time.Millisecond,
		Interval: 15 * time.Millisecond,
		OnFire:   watch.ActionTriage,
	})
	if err != nil {
		t.Fatalf("Add failed: %v", err)
	}

	ev := waitEvent(t, mgr.Events())
	if ev.ID != id || ev.TimedOut || ev.Action != watch.ActionTriage {
		t.Fatalf("unexpected promql event: %+v", ev)
	}
	if idx.Load() < 4 {
		t.Fatalf("expected For duration to require >=4 evaluations after drop, got %d", idx.Load())
	}
}

func TestManager_TimeoutFiring(t *testing.T) {
	src := &fakeEventSource{ch: make(chan watch.K8sEvent)}
	mgr := watch.NewManager(&watch.Options{K8sEvents: src})
	defer mgr.Close()

	id, err := mgr.Add(&watch.Spec{
		Kind:    watch.KindK8sEvent,
		Reason:  "OOMKilled",
		Timeout: 30 * time.Millisecond,
		OnFire:  watch.ActionTriage,
	})
	if err != nil {
		t.Fatalf("Add failed: %v", err)
	}

	ev := waitEvent(t, mgr.Events())
	if ev.ID != id {
		t.Fatalf("expected ID %q, got %q", id, ev.ID)
	}
	if !ev.TimedOut {
		t.Fatalf("expected TimedOut=true, got false")
	}
	if ev.Action != watch.ActionTriage {
		t.Fatalf("expected ActionTriage, got %q", ev.Action)
	}
	if mgr.Count() != 0 {
		t.Fatalf("expected Count=0 after timeout, got %d", mgr.Count())
	}
}

func TestManager_ListCountCancelAndCloseNoLeaks(t *testing.T) {
	// Stabilize goroutine count before starting.
	runtime.GC()
	time.Sleep(10 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	src := &fakeEventSource{ch: make(chan watch.K8sEvent)}
	checker := &fakeCondChecker{
		fn: func(_ context.Context, _ *watch.Spec) (bool, string, error) { return false, "", nil },
	}
	prom := &fakePromEval{
		fn: func(_ context.Context, _, _ string) (float64, bool, error) { return 1, true, nil },
	}

	mgr := watch.NewManager(&watch.Options{
		K8sEvents:       src,
		K8sConditions:   checker,
		Prom:            prom,
		DefaultInterval: 20 * time.Millisecond,
		MaxWatches:      10,
	})

	var ids []string
	for i := range 3 {
		id, err := mgr.Add(&watch.Spec{Kind: watch.KindK8sEvent, Reason: "OOMKilled"})
		if err != nil {
			t.Fatalf("Add k8s_event %d: %v", i, err)
		}
		ids = append(ids, id)
	}
	idCond, err := mgr.Add(&watch.Spec{Kind: watch.KindK8sCondition, Condition: "Ready"})
	if err != nil {
		t.Fatalf("Add k8s_condition: %v", err)
	}
	idProm, err := mgr.Add(&watch.Spec{Kind: watch.KindPromQL, Expr: "up", Op: watch.OpEQ, Value: 0})
	if err != nil {
		t.Fatalf("Add promql: %v", err)
	}
	ids = append(ids, idCond, idProm)

	if mgr.Count() != 5 {
		t.Fatalf("expected Count=5, got %d", mgr.Count())
	}
	list := mgr.List()
	if len(list) != 5 {
		t.Fatalf("expected List len=5, got %d", len(list))
	}

	// Cancel two watches concurrently.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if !mgr.Cancel(ids[0]) {
			t.Errorf("expected Cancel(%s)=true", ids[0])
		}
	}()
	go func() {
		defer wg.Done()
		if !mgr.Cancel(ids[1]) {
			t.Errorf("expected Cancel(%s)=true", ids[1])
		}
	}()
	wg.Wait()

	if mgr.Cancel("nonexistent") {
		t.Fatal("expected Cancel(nonexistent)=false")
	}
	if mgr.Count() != 3 {
		t.Fatalf("expected Count=3 after 2 cancels, got %d", mgr.Count())
	}

	// Close should stop all remaining watches and wait for goroutines to exit.
	mgr.Close()
	mgr.Close() // idempotent

	if mgr.Count() != 0 {
		t.Fatalf("expected Count=0 after Close, got %d", mgr.Count())
	}
	if len(mgr.List()) != 0 {
		t.Fatalf("expected empty List after Close")
	}
	if _, err := mgr.Add(&watch.Spec{Kind: watch.KindK8sEvent, Reason: "OOMKilled"}); err == nil {
		t.Fatal("expected error adding to closed manager")
	}

	// Allow runtime scheduler to reap exited goroutines.
	time.Sleep(20 * time.Millisecond)
	afterGoroutines := runtime.NumGoroutine()
	if afterGoroutines > baseGoroutines+2 {
		t.Fatalf("potential goroutine leak: before=%d after=%d", baseGoroutines, afterGoroutines)
	}
}

func TestManager_ValidationAndMaxWatches(t *testing.T) {
	src := &fakeEventSource{ch: make(chan watch.K8sEvent)}
	mgr := watch.NewManager(&watch.Options{K8sEvents: src, MaxWatches: 1})
	defer mgr.Close()

	badSpecs := []watch.Spec{
		{Kind: "unknown"},
		{Kind: watch.KindK8sEvent},
		{Kind: watch.KindK8sCondition},
		{Kind: watch.KindPromQL, Expr: "up", Op: "invalid"},
		{Kind: watch.KindK8sEvent, Reason: "OOMKilled", OnFire: "invalid"},
		{Kind: watch.KindK8sEvent, Reason: "OOMKilled", Timeout: -time.Second},
	}
	for i := range badSpecs {
		if _, err := mgr.Add(&badSpecs[i]); err == nil {
			t.Errorf("case %d: expected validation error for %+v", i, badSpecs[i])
		}
	}

	if _, err := mgr.Add(&watch.Spec{Kind: watch.KindK8sEvent, Reason: "OOMKilled"}); err != nil {
		t.Fatalf("first valid Add failed: %v", err)
	}
	if _, err := mgr.Add(&watch.Spec{Kind: watch.KindK8sEvent, Reason: "BackOff"}); err == nil {
		t.Fatal("expected MaxWatches error on second Add")
	}
}
