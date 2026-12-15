// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package watch

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/fleet"
	k9swatch "github.com/derailed/k9s/internal/watch"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	resPods         = "pods"
	resDeployments  = "deployments"
	resStatefulSets = "statefulsets"
	resDaemonSets   = "daemonsets"
	resReplicaSets  = "replicasets"
	resNodes        = "nodes"
	resJobs         = "jobs"
	resCronJobs     = "cronjobs"
)

var coreEvGVR = client.NewGVR("v1/events")

// resolveSessions returns the target fleet sessions for cluster.
// Empty cluster or "*" fans out across all sessions in the fleet.
func resolveSessions(f *fleet.Fleet, cluster string) []*fleet.Session {
	if f == nil {
		return nil
	}
	c := strings.TrimSpace(cluster)
	if c == "" || c == "*" {
		return f.Sessions()
	}
	if s, ok := f.Get(fleet.ClusterName(c)); ok && s != nil {
		return []*fleet.Session{s}
	}
	for _, s := range f.Sessions() {
		if s != nil && (s.Context() == c || string(s.Name()) == c) {
			return []*fleet.Session{s}
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Fleet K8s Event Source
// ---------------------------------------------------------------------------

type fleetK8sEventSource struct {
	fleet *fleet.Fleet
}

// NewFleetK8sEventSource returns a K8sEventSource backed by fleet informer
// subscriptions on Kubernetes Events and Pod deletions with zero polling.
func NewFleetK8sEventSource(f *fleet.Fleet) K8sEventSource {
	return &fleetK8sEventSource{fleet: f}
}

func (s *fleetK8sEventSource) Subscribe(ctx context.Context, spec *Spec) (<-chan K8sEvent, error) {
	if spec == nil {
		return nil, errors.New("watch spec is required")
	}
	sessions := resolveSessions(s.fleet, spec.Cluster)
	out := make(chan K8sEvent, eventBufferSize)

	var (
		mu      sync.Mutex
		closed  bool
		cancels []func()
	)

	send := func(ev K8sEvent) {
		mu.Lock()
		defer mu.Unlock()
		if closed {
			return
		}
		select {
		case out <- ev:
		default:
		}
	}

	ns := spec.Namespace
	if ns == "" {
		ns = client.NamespaceAll
	}

	subscribed := 0
	for _, sess := range sessions {
		if err := ctx.Err(); err != nil {
			for _, cancel := range cancels {
				cancel()
			}
			close(out)
			return out, err
		}
		if sess == nil || sess.Health() == fleet.Failed {
			continue
		}
		fac := sess.Factory()
		if fac == nil {
			continue
		}
		clusterName := sess.Context()

		// Subscribe to Kubernetes Events (events.k8s.io/v1, falling back to core v1/events).
		evCancel, err := fac.SubscribeEvents(client.EvGVR, ns, func(oe k9swatch.ObjectEvent) {
			if oe.Type == k9swatch.EventDelete {
				return
			}
			if kev, ok := extractK8sEvent(clusterName, oe.Object); ok {
				send(kev)
			}
		})
		if err != nil {
			evCancel, err = fac.SubscribeEvents(coreEvGVR, ns, func(oe k9swatch.ObjectEvent) {
				if oe.Type == k9swatch.EventDelete {
					return
				}
				if kev, ok := extractK8sEvent(clusterName, oe.Object); ok {
					send(kev)
				}
			})
		}
		if err == nil && evCancel != nil {
			cancels = append(cancels, evCancel)
			subscribed++
		}

		// Subscribe to Pod deletions so Pod EventDeletes emit immediately with zero polling.
		podCancel, err := fac.SubscribeEvents(client.PodGVR, ns, func(oe k9swatch.ObjectEvent) {
			if oe.Type != k9swatch.EventDelete {
				return
			}
			podNS, podName := splitKey(oe.Key)
			if podNS == "" || podName == "" {
				objNS, objName := extractMeta(oe.Object)
				if podNS == "" {
					podNS = objNS
				}
				if podName == "" {
					podName = objName
				}
			}
			send(K8sEvent{
				Cluster:   clusterName,
				Namespace: podNS,
				Resource:  resPods,
				Name:      podName,
				Reason:    "Deleted",
				Message:   fmt.Sprintf("pod %s/%s deleted", podNS, podName),
				At:        time.Now(),
			})
		})
		if err == nil && podCancel != nil {
			cancels = append(cancels, podCancel)
			subscribed++
		}
	}

	if subscribed == 0 {
		close(out)
		return out, errors.New("no connected cluster informers available for event subscription")
	}

	go func() {
		<-ctx.Done()
		for _, cancel := range cancels {
			cancel()
		}
		mu.Lock()
		closed = true
		close(out)
		mu.Unlock()
	}()

	return out, nil
}

func extractK8sEvent(cluster string, obj runtime.Object) (K8sEvent, bool) {
	if obj == nil {
		return K8sEvent{}, false
	}

	switch e := obj.(type) {
	case *eventsv1.Event:
		if e.Reason == "" {
			return K8sEvent{}, false
		}
		ns := e.Regarding.Namespace
		if ns == "" {
			ns = e.Namespace
		}
		at := e.EventTime.Time
		if at.IsZero() {
			at = e.CreationTimestamp.Time
		}
		if at.IsZero() {
			at = time.Now()
		}
		return K8sEvent{
			Cluster:   cluster,
			Namespace: ns,
			Resource:  normalizeKindToResource(e.Regarding.Kind),
			Name:      e.Regarding.Name,
			Reason:    e.Reason,
			Message:   e.Note,
			At:        at,
		}, true

	case *corev1.Event:
		if e.Reason == "" {
			return K8sEvent{}, false
		}
		ns := e.InvolvedObject.Namespace
		if ns == "" {
			ns = e.Namespace
		}
		at := e.LastTimestamp.Time
		if at.IsZero() {
			at = e.EventTime.Time
		}
		if at.IsZero() {
			at = e.CreationTimestamp.Time
		}
		if at.IsZero() {
			at = time.Now()
		}
		return K8sEvent{
			Cluster:   cluster,
			Namespace: ns,
			Resource:  normalizeKindToResource(e.InvolvedObject.Kind),
			Name:      e.InvolvedObject.Name,
			Reason:    e.Reason,
			Message:   e.Message,
			At:        at,
		}, true

	case *unstructured.Unstructured:
		m := e.Object
		reason, _, _ := unstructured.NestedString(m, "reason")
		if reason == "" {
			return K8sEvent{}, false
		}
		msg, _, _ := unstructured.NestedString(m, "note")
		if msg == "" {
			msg, _, _ = unstructured.NestedString(m, "message")
		}
		// events.k8s.io/v1 uses "regarding", core/v1 uses "involvedObject".
		refKey := "regarding"
		if _, found, _ := unstructured.NestedMap(m, refKey); !found {
			refKey = "involvedObject"
		}
		kind, _, _ := unstructured.NestedString(m, refKey, "kind")
		name, _, _ := unstructured.NestedString(m, refKey, "name")
		ns, _, _ := unstructured.NestedString(m, refKey, "namespace")
		if ns == "" {
			ns = e.GetNamespace()
		}
		at := e.GetCreationTimestamp().Time
		if at.IsZero() {
			at = time.Now()
		}
		return K8sEvent{
			Cluster:   cluster,
			Namespace: ns,
			Resource:  normalizeKindToResource(kind),
			Name:      name,
			Reason:    reason,
			Message:   msg,
			At:        at,
		}, true
	}

	return K8sEvent{}, false
}

func normalizeKindToResource(kind string) string {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "pod", resPods:
		return resPods
	case "deployment", resDeployments:
		return resDeployments
	case "statefulset", resStatefulSets:
		return resStatefulSets
	case "daemonset", resDaemonSets:
		return resDaemonSets
	case "replicaset", resReplicaSets:
		return resReplicaSets
	case "node", resNodes:
		return resNodes
	case "job", resJobs:
		return resJobs
	case "cronjob", resCronJobs:
		return resCronJobs
	case "service", "services":
		return "services"
	default:
		return strings.ToLower(strings.TrimSpace(kind))
	}
}

func splitKey(key string) (ns, name string) {
	if i := strings.IndexByte(key, '/'); i >= 0 {
		return key[:i], key[i+1:]
	}
	return "", key
}

func extractMeta(obj runtime.Object) (ns, name string) {
	if u, ok := obj.(*unstructured.Unstructured); ok && u != nil {
		return u.GetNamespace(), u.GetName()
	}
	if p, ok := obj.(*corev1.Pod); ok && p != nil {
		return p.Namespace, p.Name
	}
	return "", ""
}

// ---------------------------------------------------------------------------
// Fleet K8s Condition Checker
// ---------------------------------------------------------------------------

type fleetK8sConditionChecker struct {
	fleet *fleet.Fleet
}

// NewFleetK8sConditionChecker returns a K8sConditionChecker that reads from the
// warm informer cache (Factory.Get / Factory.List) without API server polling.
func NewFleetK8sConditionChecker(f *fleet.Fleet) K8sConditionChecker {
	return &fleetK8sConditionChecker{fleet: f}
}

func (c *fleetK8sConditionChecker) CheckCondition(ctx context.Context, spec *Spec) (matched bool, details string, err error) {
	if err := ctx.Err(); err != nil {
		return false, "", err
	}
	if spec == nil {
		return false, "", errors.New("watch spec is required")
	}
	sessions := resolveSessions(c.fleet, spec.Cluster)
	gvr := resolveWatchGVR(spec.Resource)

	checked := 0
	var lastErr error
	for _, sess := range sessions {
		if err := ctx.Err(); err != nil {
			return false, "", err
		}
		if sess == nil || sess.Health() == fleet.Failed {
			continue
		}
		fac := sess.Factory()
		if fac == nil {
			continue
		}
		checked++
		clusterName := sess.Context()

		if spec.Name != "" {
			fqn := spec.Name
			if spec.Namespace != "" {
				fqn = spec.Namespace + "/" + spec.Name
			}
			obj, err := fac.Get(gvr, fqn, false, labels.Everything())
			if err != nil {
				lastErr = err
				continue
			}
			if matched, details := checkObjectCondition(obj, spec, clusterName); matched {
				return true, details, nil
			}
			continue
		}

		ns := spec.Namespace
		if ns == "" {
			ns = client.NamespaceAll
		}
		objs, err := fac.List(gvr, ns, false, labels.Everything())
		if err != nil {
			lastErr = err
			continue
		}
		for _, obj := range objs {
			if matched, details := checkObjectCondition(obj, spec, clusterName); matched {
				return true, details, nil
			}
		}
	}

	if checked == 0 {
		return false, "", errors.New("no connected cluster informers available")
	}
	return false, "", lastErr
}

func resolveWatchGVR(resource string) *client.GVR {
	switch strings.ToLower(strings.TrimSpace(resource)) {
	case "", "pod", resPods, "po":
		return client.PodGVR
	case "deployment", resDeployments, "deploy", "dp":
		return client.DpGVR
	case "statefulset", resStatefulSets, "sts":
		return client.StsGVR
	case "daemonset", resDaemonSets, "ds":
		return client.DsGVR
	case "replicaset", resReplicaSets, "rs":
		return client.RsGVR
	case "node", resNodes, "no":
		return client.NodeGVR
	case "job", resJobs:
		return client.JobGVR
	case "cronjob", resCronJobs, "cj":
		return client.CjGVR
	case "pvc", "persistentvolumeclaim", "persistentvolumeclaims":
		return client.PvcGVR
	default:
		if strings.Contains(resource, "/") {
			return client.NewGVR(resource)
		}
		return client.PodGVR
	}
}

func checkObjectCondition(obj runtime.Object, spec *Spec, cluster string) (matched bool, details string) {
	if obj == nil {
		return false, ""
	}
	var m map[string]any
	switch o := obj.(type) {
	case *unstructured.Unstructured:
		m = o.Object
	default:
		converted, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
		if err != nil {
			return false, ""
		}
		m = converted
	}

	ns, _, _ := unstructured.NestedString(m, "metadata", "namespace")
	name, _, _ := unstructured.NestedString(m, "metadata", "name")
	target := name
	if ns != "" {
		target = ns + "/" + name
	}
	if cluster != "" {
		target = cluster + " " + target
	}

	// Check container restart count threshold if specified.
	if spec.Restarts != nil {
		total := countContainerRestarts(m)
		if total >= *spec.Restarts {
			return true, fmt.Sprintf("%s restarts=%d (>= %d)", target, total, *spec.Restarts)
		}
	}

	// Check status.conditions[] and status.phase if condition is specified.
	if cond := strings.TrimSpace(spec.Condition); cond != "" {
		if conds, found, _ := unstructured.NestedSlice(m, "status", "conditions"); found {
			for _, raw := range conds {
				cm, ok := raw.(map[string]any)
				if !ok {
					continue
				}
				cType, _, _ := unstructured.NestedString(cm, "type")
				cStatus, _, _ := unstructured.NestedString(cm, "status")
				if strings.EqualFold(cType, cond) && strings.EqualFold(cStatus, "True") {
					reason, _, _ := unstructured.NestedString(cm, "reason")
					if reason != "" {
						return true, fmt.Sprintf("%s condition %s=True (%s)", target, cType, reason)
					}
					return true, fmt.Sprintf("%s condition %s=True", target, cType)
				}
			}
		}

		if phase, found, _ := unstructured.NestedString(m, "status", "phase"); found && strings.EqualFold(phase, cond) {
			return true, fmt.Sprintf("%s phase=%s", target, phase)
		}
	}

	return false, ""
}

func countContainerRestarts(m map[string]any) int {
	total := 0
	for _, field := range []string{"containerStatuses", "initContainerStatuses"} {
		statuses, found, _ := unstructured.NestedSlice(m, "status", field)
		if !found {
			continue
		}
		for _, raw := range statuses {
			sm, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			if rc, ok, _ := unstructured.NestedInt64(sm, "restartCount"); ok {
				total += int(rc)
			}
		}
	}
	return total
}

// ---------------------------------------------------------------------------
// Fleet PromQL Evaluator
// ---------------------------------------------------------------------------

type fleetPromEvaluator struct {
	fleet   *fleet.Fleet
	queryFn func(ctx context.Context, s *fleet.Session, expr string) (prom.Vector, error)
}

// NewFleetPromEvaluator returns a PromEvaluator backed by the fleet session's
// metrics/Prometheus query backend.
func NewFleetPromEvaluator(f *fleet.Fleet) PromEvaluator {
	return &fleetPromEvaluator{
		fleet: f,
		queryFn: func(ctx context.Context, s *fleet.Session, expr string) (prom.Vector, error) {
			ms := client.DialMetrics(s.Conn())
			if spec := ms.Spec(); spec != nil {
				if scope := strings.TrimSpace(spec.Matchers); scope != "" {
					if err := prom.Scoped(expr, scope); err != nil {
						return nil, fmt.Errorf("shared metrics source requires cluster scope: %w", err)
					}
				}
			}
			ans, err := ms.QueryAnswer(ctx, expr, 0)
			if err != nil {
				return nil, err
			}
			if ans.Stale != nil {
				return nil, fmt.Errorf("stale metrics result: %w", ans.Stale)
			}
			if st := ms.Status(); st.State == client.MetricsStale {
				if st.Err != nil {
					return nil, fmt.Errorf("stale metrics result: %w", st.Err)
				}
				return nil, errors.New("stale metrics result")
			}
			return ans.Vec, nil
		},
	}
}

func (p *fleetPromEvaluator) EvalScalar(ctx context.Context, cluster, expr string) (val float64, ok bool, err error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	q := strings.TrimSpace(expr)
	if q == "" {
		return 0, false, errors.New("promql expression is required")
	}

	sessions := resolveSessions(p.fleet, cluster)
	queried := 0
	var lastErr error

	for _, sess := range sessions {
		if sess == nil || sess.Health() == fleet.Failed || sess.Conn() == nil {
			continue
		}
		queried++
		vec, err := p.queryFn(ctx, sess, q)
		if err != nil {
			lastErr = err
			continue
		}
		if len(vec) > 0 {
			return vec[0].Value, true, nil
		}
	}

	if queried == 0 {
		return 0, false, errors.New("no connected cluster session available for promql query")
	}
	if lastErr != nil {
		return 0, false, lastErr
	}
	return 0, false, nil
}
