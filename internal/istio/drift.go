// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/drift"
	"github.com/derailed/k9s/internal/render"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

// ErrNeedsFleet indicates drift can't be told with a single cluster.
var ErrNeedsFleet = errors.New("drift needs more than one cluster")

var (
	_ dao.Accessor = (*Drift)(nil)

	hpaGVR = client.NewGVR("autoscaling/v2/horizontalpodautoscalers")

	// workloadGVRs maps the kind of a workload to its resource.
	workloadGVRs = map[string]*client.GVR{
		drift.KindDeployment:  client.DpGVR,
		drift.KindStatefulSet: client.StsGVR,
		drift.KindDaemonSet:   client.DsGVR,
	}
)

// GVROf returns the resource of a workload kind.
func GVROf(kind string) (*client.GVR, bool) {
	gvr, ok := workloadGVRs[kind]

	return gvr, ok
}

// Drift lists the workloads of the fleet and where they differ. It reads each
// cluster itself, in parallel and within a deadline: a cluster that can't be
// read is left out and reported, and the others still count.
type Drift struct {
	dao.NonResource
}

// List returns a row per workload across the ready clusters, the ones that
// drift first. The namespace is the one to look at: blank for all of them.
func (*Drift) List(ctx context.Context, ns string) ([]runtime.Object, error) {
	env, ok := EnvFrom(ctx)
	if !ok {
		return nil, errors.New("no cluster available to the drift view")
	}
	var opts DriftOpts
	if o, ok := ctx.Value(KeyDrift).(*DriftOpts); ok && o != nil {
		opts = *o
	}
	kinds := opts.Kinds
	if len(kinds) == 0 {
		kinds = drift.Kinds
	}

	var ready []Member
	var names []string
	for _, m := range env.Members() {
		if m.Ready && m.Factory != nil {
			ready = append(ready, m)
		} else {
			// A cluster that is down is left out of the comparison, and said so.
			names = append(names, m.Display)
		}
	}
	if len(ready) < 2 {
		return nil, ErrNeedsFleet
	}

	objs, failed := env.listWorkloads(ctx, ready, kinds, ns)
	order := make([]string, 0, len(ready))
	for _, m := range ready {
		if _, bad := failed[m.Name]; bad {
			names = append(names, m.Display)
			continue
		}
		order = append(order, m.Name)
	}
	slices.Sort(names)
	if len(order) == 0 {
		if opts.Stats != nil {
			opts.Stats.Set(0, 0, names)
		}
		return nil, fmt.Errorf("no cluster could be read: %w", errors.Join(failedErrs(failed)...))
	}

	res := drift.Compute(order, objs, drift.Options{Kinds: kinds})
	if opts.Stats != nil {
		opts.Stats.Set(res.Drifted, res.Total, names)
	}

	oo := make([]runtime.Object, 0, len(res.Rows))
	for i := range res.Rows {
		r := &res.Rows[i]
		if opts.OnlyDrifted && !r.Drifted() {
			continue
		}
		gvr, _ := GVROf(r.Kind)
		oo = append(oo, &render.DriftEntry{
			GVR:       gvr.String(),
			Kind:      r.Kind,
			Namespace: r.Namespace,
			Name:      r.Name,
			Clusters:  r.ClustersText(),
			Images:    r.ImagesText(),
			Replicas:  r.ReplicasText(),
			Ready:     r.ReadyText(),
			Rev:       r.RevText(),
			Drift:     r.DriftText(),
		})
	}

	return oo, nil
}

func failedErrs(failed map[string]error) []error {
	names := make([]string, 0, len(failed))
	for n := range failed {
		names = append(names, n)
	}
	slices.Sort(names)
	out := make([]error, 0, len(names))
	for _, n := range names {
		out = append(out, fmt.Errorf("%s: %w", n, failed[n]))
	}

	return out
}

// listWorkloads lists what drift needs of every cluster, in parallel. It
// returns the objects of the clusters it could read, and the failures of the
// ones it could not.
func (e *Env) listWorkloads(ctx context.Context, members []Member, kinds []string, ns string) (objs map[string][]*unstructured.Unstructured, failed map[string]error) {
	var (
		mx sync.Mutex
		wg sync.WaitGroup
	)
	objs, failed = make(map[string][]*unstructured.Unstructured, len(members)), make(map[string]error)
	for i := range members {
		m := &members[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			oo, err := e.listCluster(ctx, m, kinds, ns)
			mx.Lock()
			defer mx.Unlock()
			if err != nil {
				failed[m.Name] = err
				return
			}
			objs[m.Name] = oo
		}()
	}
	wg.Wait()

	return objs, failed
}

// listCluster lists the workloads of the kinds, the namespaces they live in
// and the autoscalers that target them, within the timeout. A listing that
// outlives the deadline is left to finish on its own and its result dropped.
func (e *Env) listCluster(ctx context.Context, m *Member, kinds []string, ns string) ([]*unstructured.Unstructured, error) {
	cctx, cancel := context.WithTimeout(ctx, e.timeout())
	defer cancel()

	type result struct {
		oo  []*unstructured.Unstructured
		err error
	}
	done := make(chan result, 1)
	go func() {
		var r result
		r.oo, r.err = listFrom(cctx, m.Factory, kinds, ns)
		done <- r
	}()

	select {
	case r := <-done:
		return r.oo, r.err
	case <-cctx.Done():
		return nil, fmt.Errorf("listing timed out: %w", cctx.Err())
	}
}

func listFrom(ctx context.Context, f dao.Factory, kinds []string, ns string) ([]*unstructured.Unstructured, error) {
	var out []*unstructured.Unstructured
	for _, k := range kinds {
		gvr, ok := GVROf(k)
		if !ok {
			continue
		}
		oo, err := f.List(gvr, ns, true, labels.Everything())
		if err != nil {
			return nil, err
		}
		// A cache that is not up to date yet would have workloads look missing.
		if hs, ok := f.(interface {
			HasSynced(*client.GVR, string) (bool, error)
		}); ok {
			if synced, err := hs.HasSynced(gvr, ns); err != nil || !synced {
				return nil, fmt.Errorf("%s are not synchronized yet", gvr.R())
			}
		}
		out = appendUnstructured(out, oo)
	}
	// What the workloads are compared with is best effort: an autoscaler or
	// a namespace that can't be read is no reason to give up on the rest.
	out = append(out, listHPAs(ctx, f, ns)...)
	if oo, err := f.List(client.NsGVR, client.BlankNamespace, true, labels.Everything()); err == nil {
		out = appendUnstructured(out, oo)
	}

	return out, nil
}

// listHPAs lists the autoscalers straight from the api server: a cluster that
// does not serve them says so at once, where an informer would wait on them.
func listHPAs(ctx context.Context, f dao.Factory, ns string) []*unstructured.Unstructured {
	if client.IsAllNamespace(ns) {
		ns = client.BlankNamespace
	}
	dial, err := f.Client().DynDial()
	if err != nil {
		return nil
	}
	ll, err := dial.Resource(hpaGVR.GVR()).Namespace(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil
	}
	out := make([]*unstructured.Unstructured, len(ll.Items))
	for i := range ll.Items {
		out[i] = &ll.Items[i]
	}

	return out
}

func appendUnstructured(out []*unstructured.Unstructured, oo []runtime.Object) []*unstructured.Unstructured {
	for _, o := range oo {
		switch t := o.(type) {
		case *unstructured.Unstructured:
			out = append(out, t)
		default:
			if m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(o); err == nil {
				out = append(out, &unstructured.Unstructured{Object: m})
			}
		}
	}

	return out
}

// DiffOf returns the diff of one workload between the clusters of the fleet. It
// reads the workload from each cluster that is ready, in parallel and within
// the deadline. The first cluster to hold it is the one the others are
// compared with: the current context's, if it does.
func DiffOf(ctx context.Context, e *Env, gvr *client.GVR, fqn string) (string, error) {
	var ready []Member
	for _, m := range e.Members() {
		if m.Ready && m.Factory != nil {
			ready = append(ready, m)
		}
	}
	if len(ready) < 2 {
		return "", ErrNeedsFleet
	}

	var (
		mx    sync.Mutex
		wg    sync.WaitGroup
		objs  = make(map[string]*unstructured.Unstructured, len(ready))
		names = make(map[string]string, len(ready))
		order = make([]string, 0, len(ready))
		errs  []error
	)
	for i := range ready {
		m := &ready[i]
		order = append(order, m.Name)
		names[m.Name] = m.Display
		wg.Add(1)
		go func() {
			defer wg.Done()
			o, err := e.getFrom(ctx, m, gvr, fqn)
			mx.Lock()
			defer mx.Unlock()
			switch {
			case err != nil:
				errs = append(errs, fmt.Errorf("%s: %w", m.Display, err))
			case o != nil:
				objs[m.Name] = o
			}
		}()
	}
	wg.Wait()

	if len(objs) == 0 {
		return "", errors.Join(append(errs, fmt.Errorf("%s not found in any cluster", fqn))...)
	}
	out := drift.Diff(order, names, objs)
	if len(errs) > 0 {
		slices.SortFunc(errs, func(a, b error) int { return strings.Compare(a.Error(), b.Error()) })
		out += fmt.Sprintf("\nNot read: %v\n", errors.Join(errs...))
	}
	if out == "" {
		out = "No difference: the pod templates are the same in every cluster.\n"
	}

	return out, nil
}

// getFrom reads a workload of a cluster, within the timeout. A workload the
// cluster does not hold is no error: it yields nil.
func (e *Env) getFrom(ctx context.Context, m *Member, gvr *client.GVR, fqn string) (*unstructured.Unstructured, error) {
	cctx, cancel := context.WithTimeout(ctx, e.timeout())
	defer cancel()

	type result struct {
		o   *unstructured.Unstructured
		err error
	}
	done := make(chan result, 1)
	go func() {
		oo, err := m.Factory.List(gvr, nsOf(fqn), true, labels.Everything())
		if err != nil {
			done <- result{err: err}
			return
		}
		_, name := client.Namespaced(fqn)
		for _, o := range oo {
			if u, ok := o.(*unstructured.Unstructured); ok && u.GetName() == name {
				done <- result{o: u}
				return
			}
		}
		done <- result{}
	}()

	select {
	case r := <-done:
		return r.o, r.err
	case <-cctx.Done():
		return nil, fmt.Errorf("reading timed out: %w", cctx.Err())
	}
}

func nsOf(fqn string) string {
	ns, _ := client.Namespaced(fqn)

	return ns
}
