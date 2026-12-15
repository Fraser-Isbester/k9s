// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package watch

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/fleet"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestExtractK8sEvent_EventsV1(t *testing.T) {
	ev := &eventsv1.Event{
		ObjectMeta: metav1.ObjectMeta{Namespace: "payments"},
		Reason:     "OOMKilled",
		Note:       "container api exceeded memory limit",
		Regarding: corev1.ObjectReference{
			Kind:      "Pod",
			Namespace: "payments",
			Name:      "api-0",
		},
	}

	got, ok := extractK8sEvent("prod", ev)
	if !ok {
		t.Fatal("expected extractK8sEvent to succeed")
	}
	if got.Cluster != "prod" || got.Namespace != "payments" || got.Resource != "pods" || got.Name != "api-0" || got.Reason != "OOMKilled" {
		t.Fatalf("unexpected K8sEvent: %+v", got)
	}
	if !strings.Contains(got.Message, "memory limit") {
		t.Fatalf("unexpected message: %q", got.Message)
	}
}

func TestExtractK8sEvent_CoreV1(t *testing.T) {
	ev := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default"},
		Reason:     "BackOff",
		Message:    "Back-off restarting failed container",
		InvolvedObject: corev1.ObjectReference{
			Kind:      "Pod",
			Namespace: "default",
			Name:      "worker-1",
		},
	}

	got, ok := extractK8sEvent("staging", ev)
	if !ok {
		t.Fatal("expected extractK8sEvent to succeed")
	}
	if got.Cluster != "staging" || got.Namespace != "default" || got.Resource != "pods" || got.Name != "worker-1" || got.Reason != "BackOff" {
		t.Fatalf("unexpected K8sEvent: %+v", got)
	}
}

func TestExtractK8sEvent_Unstructured(t *testing.T) {
	u := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "events.k8s.io/v1",
			"kind":       "Event",
			"metadata": map[string]any{
				"namespace": "prod-ns",
				"name":      "ev-1",
			},
			"reason": "Killing",
			"note":   "Stopping container web",
			"regarding": map[string]any{
				"kind":      "Pod",
				"namespace": "prod-ns",
				"name":      "web-abc",
			},
		},
	}

	got, ok := extractK8sEvent("us-east", u)
	if !ok {
		t.Fatal("expected extractK8sEvent to succeed for unstructured")
	}
	if got.Cluster != "us-east" || got.Namespace != "prod-ns" || got.Resource != "pods" || got.Name != "web-abc" || got.Reason != "Killing" {
		t.Fatalf("unexpected K8sEvent: %+v", got)
	}
}

func TestCheckObjectCondition_ReadyAndPhaseAndRestarts(t *testing.T) {
	pod := &unstructured.Unstructured{
		Object: map[string]any{
			"metadata": map[string]any{
				"namespace": "payments",
				"name":      "api-0",
			},
			"status": map[string]any{
				"phase": "Running",
				"conditions": []any{
					map[string]any{
						"type":   "Ready",
						"status": "True",
					},
					map[string]any{
						"type":   "ContainersReady",
						"status": "False",
					},
				},
				"containerStatuses": []any{
					map[string]any{"name": "api", "restartCount": int64(3)},
				},
				"initContainerStatuses": []any{
					map[string]any{"name": "init", "restartCount": int64(2)},
				},
			},
		},
	}

	// Ready=True matches.
	if ok, details := checkObjectCondition(pod, &Spec{Condition: "Ready"}, "prod"); !ok || !strings.Contains(details, "Ready=True") {
		t.Fatalf("expected Ready=True match, got ok=%v details=%q", ok, details)
	}

	// ContainersReady=False does not match.
	if ok, _ := checkObjectCondition(pod, &Spec{Condition: "ContainersReady"}, "prod"); ok {
		t.Fatal("expected ContainersReady=False not to match")
	}

	// Phase=Running matches.
	if ok, details := checkObjectCondition(pod, &Spec{Condition: "Running"}, "prod"); !ok || !strings.Contains(details, "phase=Running") {
		t.Fatalf("expected phase=Running match, got ok=%v details=%q", ok, details)
	}

	// Restarts >= 5 matches (3 + 2 = 5).
	five := 5
	if ok, details := checkObjectCondition(pod, &Spec{Restarts: &five}, "prod"); !ok || !strings.Contains(details, "restarts=5") {
		t.Fatalf("expected restarts>=5 match, got ok=%v details=%q", ok, details)
	}

	// Restarts >= 6 does not match.
	six := 6
	if ok, _ := checkObjectCondition(pod, &Spec{Restarts: &six}, "prod"); ok {
		t.Fatal("expected restarts>=6 not to match")
	}
}

func TestResolveWatchGVR(t *testing.T) {
	cases := map[string]*client.GVR{
		"":            client.PodGVR,
		"pods":        client.PodGVR,
		"pod":         client.PodGVR,
		"deployments": client.DpGVR,
		"deploy":      client.DpGVR,
		"nodes":       client.NodeGVR,
		"statefulset": client.StsGVR,
		"jobs":        client.JobGVR,
	}
	for in, want := range cases {
		if got := resolveWatchGVR(in); got != want {
			t.Errorf("resolveWatchGVR(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestFleetAdapters_NilFleetReturnsErrors(t *testing.T) {
	ctx := context.Background()

	evSrc := NewFleetK8sEventSource(nil)
	if _, err := evSrc.Subscribe(ctx, &Spec{Kind: KindK8sEvent, Reason: "OOMKilled"}); err == nil {
		t.Fatal("expected error from NewFleetK8sEventSource(nil).Subscribe")
	}

	cond := NewFleetK8sConditionChecker(nil)
	if _, _, err := cond.CheckCondition(ctx, &Spec{Kind: KindK8sCondition, Condition: "Ready"}); err == nil {
		t.Fatal("expected error from NewFleetK8sConditionChecker(nil).CheckCondition")
	}

	promEval := NewFleetPromEvaluator(nil)
	if _, _, err := promEval.EvalScalar(ctx, "", "up"); err == nil {
		t.Fatal("expected error from NewFleetPromEvaluator(nil).EvalScalar")
	}
}

func TestFleetPromEvaluator_EmptyExprAndCanceledCtx(t *testing.T) {
	p := &fleetPromEvaluator{
		fleet: nil,
		queryFn: func(_ context.Context, _ *fleet.Session, _ string) (prom.Vector, error) {
			return prom.Vector{{Value: 42}}, nil
		},
	}

	if _, _, err := p.EvalScalar(context.Background(), "", "   "); err == nil {
		t.Fatal("expected error for empty expr")
	}

	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := p.EvalScalar(cctx, "", "up"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
