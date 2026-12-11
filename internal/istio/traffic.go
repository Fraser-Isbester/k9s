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

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/drift"
	"github.com/derailed/k9s/internal/render"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"sigs.k8s.io/yaml"
)

// KeyTraffic is the context key of the TrafficOpts of the traffic model.
const KeyTraffic internal.ContextKey = "istioTraffic"

// ErrTrafficNeedsFleet indicates traffic can't be told with a single cluster.
var ErrTrafficNeedsFleet = errors.New("traffic needs more than one cluster")

var (
	_ dao.Accessor = (*Traffic)(nil)

	nodeGVR = client.NodeGVR.GVR()
	// istioVersions are the versions the networking resources are served in,
	// the newest first.
	istioVersions = []string{"v1", "v1beta1", "v1alpha3"}
)

// TrafficOpts tunes the traffic model.
type TrafficOpts struct {
	// OnlyFlagged hides the services that have nothing flagged.
	OnlyFlagged bool
	// Stats, if set, is told what the last listing found.
	Stats *TrafficStats
}

// WithTraffic adds traffic options to a model context.
func WithTraffic(ctx context.Context, o *TrafficOpts) context.Context {
	return context.WithValue(ctx, KeyTraffic, o)
}

// TrafficStats is what the last traffic listing found, for the view's title.
type TrafficStats struct {
	mx      sync.Mutex
	flagged int
	total   int
	failed  []string
}

// Set records a listing.
func (s *TrafficStats) Set(flagged, total int, failed []string) {
	s.mx.Lock()
	defer s.mx.Unlock()

	s.flagged, s.total, s.failed = flagged, total, failed
}

// Snapshot returns the last listing: the services flagged, all the services,
// and the clusters that could not be read or are only partly, as to show them.
func (s *TrafficStats) Snapshot() (flagged, total int, failed []string) {
	s.mx.Lock()
	defer s.mx.Unlock()

	return s.flagged, s.total, append([]string(nil), s.failed...)
}

// Traffic lists the services of the fleet and where traffic to them can go.
// It reads each cluster itself, in parallel and within a deadline: a cluster
// that can't be read is left out and reported, and the others still count.
type Traffic struct {
	dao.NonResource
}

// List returns a row per service of the clusters, the flagged ones first.
func (*Traffic) List(ctx context.Context, ns string) ([]runtime.Object, error) {
	env, ok := EnvFrom(ctx)
	if !ok {
		return nil, errors.New("no cluster available to the traffic view")
	}
	var opts TrafficOpts
	if o, ok := ctx.Value(KeyTraffic).(*TrafficOpts); ok && o != nil {
		opts = *o
	}
	members := env.Members()
	if len(members) < 2 {
		return nil, ErrTrafficNeedsFleet
	}

	cc := env.readClusters(ctx, members, ns)
	var failed []string
	var errs []error
	for _, c := range cc {
		switch {
		case c.Err != nil:
			failed = append(failed, c.alias())
			errs = append(errs, fmt.Errorf("%s: %w", c.alias(), c.Err))
		case c.NoIstio:
			failed = append(failed, c.alias()+"(no istio)")
		}
	}
	slices.Sort(failed)
	if len(errs) == len(cc) {
		if opts.Stats != nil {
			opts.Stats.Set(0, 0, failed)
		}
		return nil, fmt.Errorf("no cluster could be read: %w", errors.Join(errs...))
	}

	res := ComputeTraffic(cc)
	if opts.Stats != nil {
		opts.Stats.Set(res.Flagged, res.Total, failed)
	}

	oo := make([]runtime.Object, 0, len(res.Rows))
	for i := range res.Rows {
		r := &res.Rows[i]
		if opts.OnlyFlagged && !r.Flagged() {
			continue
		}
		oo = append(oo, &render.TrafficEntry{
			Namespace:  r.Namespace,
			Name:       r.Name,
			Clusters:   r.Clusters,
			Endpoints:  r.Endpoints,
			Localities: r.Localities,
			Failover:   r.Failover,
			VS:         r.VS,
			Flags:      r.FlagsText(),
		})
	}

	return oo, nil
}

// readClusters reads every member in parallel. A member that is not ready
// is returned with the reason. The views are in the order of the members.
func (e *Env) readClusters(ctx context.Context, members []Member, ns string) []*clusterView {
	summary := collectMembers(ctx, e.timeout(), members, func(cctx context.Context, m *Member) (*clusterView, error) {
		cv := e.readCluster(cctx, m, ns)
		return cv, cv.Err
	})
	cc := make([]*clusterView, len(summary.Results))
	for i, r := range summary.Results {
		if r.Value != nil {
			cc[i] = r.Value
			continue
		}
		cc[i] = &clusterView{Name: members[i].Name, Display: members[i].Display, RootNS: e.rootNS(), Err: r.Err}
	}

	return cc
}

// readCluster reads what traffic needs of a cluster, within the timeout. The
// Istio resources are read in every namespace: a rule applies to a service
// of another namespace by naming its full host.
func (e *Env) readCluster(ctx context.Context, m *Member, ns string) *clusterView {
	cv := &clusterView{Name: m.Name, Display: m.Display, RootNS: e.rootNS()}
	if !m.Ready || m.Factory == nil {
		cv.Err = fmt.Errorf("cluster is %s", m.Health)
		return cv
	}
	dial, err := m.Factory.Client().DynDial()
	if err != nil {
		cv.Err = err
		return cv
	}
	if client.IsAllNamespace(ns) {
		ns = client.BlankNamespace
	}

	var (
		wg                   sync.WaitGroup
		svcs, slcs, nodes    []*unstructured.Unstructured
		drs, vss             []*unstructured.Unstructured
		svcErr, sliceErr     error
		drErr, vsErr         error
		nodeErr              error
		ew                   bool
		ewErr                error
		network              string
		drVersion, vsVersion string
		nodeLabels           = map[string]map[string]string{}
		listInto             = func(dst *[]*unstructured.Unstructured, err *error, gvr schema.GroupVersionResource, ns string) {
			defer wg.Done()
			*dst, *err = listAll(ctx, dial, gvr, ns)
		}
	)
	wg.Add(7)
	go listInto(&svcs, &svcErr, svcGVR, ns)
	go listInto(&slcs, &sliceErr, sliceGVR, ns)
	go listInto(&nodes, &nodeErr, nodeGVR, client.BlankNamespace)
	go func() {
		defer wg.Done()
		drs, drVersion, drErr = listIstio(ctx, dial, "destinationrules")
	}()
	go func() {
		defer wg.Done()
		vss, vsVersion, vsErr = listIstio(ctx, dial, "virtualservices")
	}()
	go func() {
		defer wg.Done()
		ew, ewErr = eastWest(ctx, dial, e.rootNS())
	}()
	go func() {
		defer wg.Done()
		// A cluster whose root namespace can't be read tells no network.
		if o, err := dial.Resource(client.NsGVR.GVR()).Get(ctx, e.rootNS(), metav1.GetOptions{}); err == nil {
			network = o.GetLabels()[networkLabel]
		}
	}()
	wg.Wait()

	if err := errors.Join(
		wrap("services", svcErr), wrap("endpointslices", sliceErr),
		wrap("destinationrules", nonMissing(drErr)), wrap("virtualservices", nonMissing(vsErr)),
	); err != nil {
		cv.Err = err
		return cv
	}
	// Where the nodes can't be read, endpoints tell their own zone.
	if nodeErr == nil {
		for _, n := range nodes {
			nodeLabels[n.GetName()] = n.GetLabels()
		}
	}
	cv.NoIstio = drVersion == "" && vsVersion == ""
	cv.DRs, cv.VSs, cv.Network = drs, vss, network
	cv.Services = buildServices(svcs, slcs, nodeLabels)
	switch {
	case ewErr != nil:
		cv.EW = ewUnknown
	case ew:
		cv.EW = ewUp
	default:
		cv.EW = ewDown
	}

	return cv
}

func wrap(what string, err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("%s: %w", what, err)
}

// errMissing says a resource is not served by a cluster.
var errMissing = errors.New("not served")

func nonMissing(err error) error {
	if errors.Is(err, errMissing) {
		return nil
	}

	return err
}

// listIstio lists an Istio networking resource of every namespace, in the
// newest version the cluster serves. A cluster that serves none is no error:
// it has none, and the version comes back blank.
func listIstio(ctx context.Context, dial dynamic.Interface, resource string) ([]*unstructured.Unstructured, string, error) {
	for _, v := range istioVersions {
		oo, err := listAll(ctx, dial, schema.GroupVersionResource{Group: "networking.istio.io", Version: v, Resource: resource}, client.BlankNamespace)
		switch {
		case err == nil:
			return oo, v, nil
		case apierrors.IsNotFound(err):
			continue
		default:
			return nil, "", err
		}
	}

	return nil, "", errMissing
}

// listAll lists a resource straight from the api server, in pages.
func listAll(ctx context.Context, dial dynamic.Interface, gvr schema.GroupVersionResource, ns string) ([]*unstructured.Unstructured, error) {
	var (
		out  []*unstructured.Unstructured
		next string
	)
	for {
		var ri dynamic.ResourceInterface = dial.Resource(gvr)
		if ns != "" {
			ri = dial.Resource(gvr).Namespace(ns)
		}
		ll, err := ri.List(ctx, metav1.ListOptions{Limit: 500, Continue: next})
		if err != nil {
			return nil, err
		}
		for i := range ll.Items {
			out = append(out, &ll.Items[i])
		}
		if next = ll.GetContinue(); next == "" {
			return out, nil
		}
	}
}

// TrafficDiffOf returns what differs between the clusters in the Istio
// resources that apply to a service: the spec of its DestinationRules and of
// the VirtualServices that name it, per cluster that holds the service. The
// first cluster is the one the others are compared with.
func TrafficDiffOf(ctx context.Context, e *Env, ns, name string) (string, error) {
	members := e.Members()
	if len(members) < 2 {
		return "", ErrTrafficNeedsFleet
	}
	cc := e.readClusters(ctx, members, ns)

	var (
		order, errs []string
		names       = map[string]string{}
		drs, vss    = map[string]string{}, map[string]string{}
		key         = ns + "/" + name
	)
	for _, c := range cc {
		names[c.Name] = c.alias()
		// What a cluster that can't be read holds is not known: it is no
		// part of the comparison.
		if c.Err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", c.alias(), c.Err))
			continue
		}
		order = append(order, c.Name)
		if c.Services[key] == nil {
			continue
		}
		drs[c.Name], vss[c.Name] = specsYAML(drsFor(c, ns, name)), specsYAML(vsFor(c, ns, name))
	}
	if len(drs) == 0 {
		return "", errors.Join(append(stringsToErrs(errs), fmt.Errorf("%s not found in any cluster", key))...)
	}

	var out strings.Builder
	for _, part := range []struct {
		title string
		texts map[string]string
	}{{"DestinationRules", drs}, {"VirtualServices", vss}} {
		if d := drift.DiffTexts(order, names, part.texts); d != "" {
			fmt.Fprintf(&out, "# %s\n%s\n", part.title, d)
		}
	}
	if len(errs) > 0 {
		fmt.Fprintf(&out, "\nNot read: %s\n", strings.Join(errs, "; "))
	}
	if out.Len() == 0 {
		return "No difference: the DestinationRules and VirtualServices of the service are the same in every cluster.\n", nil
	}

	return out.String(), nil
}

func stringsToErrs(ss []string) []error {
	out := make([]error, len(ss))
	for i, s := range ss {
		out[i] = errors.New(s)
	}

	return out
}

// specsYAML renders the specs of resources, each under its name.
func specsYAML(oo []*unstructured.Unstructured) string {
	if len(oo) == 0 {
		return "(none)\n"
	}
	sorted := slices.Clone(oo)
	slices.SortFunc(sorted, func(a, b *unstructured.Unstructured) int {
		return strings.Compare(a.GetNamespace()+"/"+a.GetName(), b.GetNamespace()+"/"+b.GetName())
	})
	var b strings.Builder
	for _, o := range sorted {
		spec, _, _ := unstructured.NestedMap(o.Object, "spec")
		bb, err := yaml.Marshal(spec)
		if err != nil {
			bb = []byte(fmt.Sprintf("(unable to render: %v)\n", err))
		}
		fmt.Fprintf(&b, "# %s/%s\n%s", o.GetNamespace(), o.GetName(), bb)
	}

	return b.String()
}
