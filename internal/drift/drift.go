// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package drift

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// The workload kinds drift is computed for.
const (
	KindDeployment  = "Deployment"
	KindStatefulSet = "StatefulSet"
	KindDaemonSet   = "DaemonSet"

	kindHPA       = "HorizontalPodAutoscaler"
	kindNamespace = "Namespace"
)

// Kinds lists the workload kinds drift is computed for.
var Kinds = []string{KindDeployment, KindStatefulSet, KindDaemonSet}

// What can differ.
const (
	Missing  = "missing"
	Image    = "image"
	Replicas = "replicas"
	Rev      = "rev"
	Spec     = "spec"

	absent = "-"
	same   = "same"
)

// Options tunes a computation.
type Options struct {
	// Kinds restricts the workload kinds looked at. All of them if empty.
	Kinds []string
}

// Row is a workload across clusters. Its per cluster slices follow Clusters.
type Row struct {
	Kind      string
	Namespace string
	Name      string
	// Clusters lists every cluster looked at, in order.
	Clusters []string
	Present  []bool
	// Desired and Ready are the replicas wanted and ready, "-" where absent.
	Desired []string
	Ready   []string
	// Images, Revs and Specs are what each cluster runs: blank where absent.
	Images []string
	Revs   []string
	Specs  []string
	// HPA is true if a horizontal pod autoscaler targets the workload in any cluster.
	HPA bool
	// Classes lists what differs, in the order of the constants above.
	Classes []string
}

// Result is the outcome of a computation.
type Result struct {
	// Rows lists the workloads, the ones that drift first.
	Rows []Row
	// Drifted counts the rows that drift.
	Drifted int
	// Total counts the rows.
	Total int
}

// Drifted returns true if something differs.
func (r *Row) Drifted() bool { return len(r.Classes) > 0 }

// Has returns true if the class of drift is reported.
func (r *Row) Has(class string) bool { return slices.Contains(r.Classes, class) }

// PresentCount returns how many clusters hold the workload.
func (r *Row) PresentCount() int {
	var n int
	for _, p := range r.Present {
		if p {
			n++
		}
	}

	return n
}

// ClustersText is the number of clusters holding the workload, out of all.
func (r *Row) ClustersText() string {
	return fmt.Sprintf("%d/%d", r.PresentCount(), len(r.Clusters))
}

// ImagesText tells if the clusters run the same images.
func (r *Row) ImagesText() string { return r.variants(r.Images) }

// RevText tells if the clusters use the same Istio revision.
func (r *Row) RevText() string { return r.variants(r.Revs) }

// ReplicasText lists the replicas wanted per cluster, flagged with ~ when an
// autoscaler is expected to make them differ.
func (r *Row) ReplicasText() string {
	t := strings.Join(r.Desired, "|")
	if r.HPA {
		t = "~" + t
	}

	return t
}

// ReadyText lists the replicas ready per cluster.
func (r *Row) ReadyText() string { return strings.Join(r.Ready, "|") }

// DriftText lists what differs, blank if nothing does.
func (r *Row) DriftText() string { return strings.Join(r.Classes, ",") }

func (r *Row) variants(vv []string) string {
	if n := len(distinct(r.Present, vv)); n > 1 {
		return fmt.Sprintf("%d variants", n)
	}

	return same
}

// distinct returns the distinct values of the clusters that hold the workload.
func distinct(present []bool, vv []string) []string {
	var out []string
	for i, v := range vv {
		if present[i] && !slices.Contains(out, v) {
			out = append(out, v)
		}
	}

	return out
}

type key struct{ kind, ns, name string }

// Compute finds the drift of the workloads of clusters, listed in order. A
// cluster in order that has no entry in objs is looked at all the same: it
// holds nothing. objs may hold other kinds of objects than workloads: the
// namespaces and the horizontal pod autoscalers of a cluster feed the Istio
// revision and the replicas. The objects are not modified.
func Compute(order []string, objs map[string][]*unstructured.Unstructured, opts Options) Result {
	kinds := opts.Kinds
	if len(kinds) == 0 {
		kinds = Kinds
	}
	type cluster struct {
		workloads map[key]*unstructured.Unstructured
		nsLabels  map[string]map[string]string
	}
	var (
		cc   = make(map[string]*cluster, len(order))
		keys = make(map[key]struct{})
		hpa  = make(map[key]bool)
	)
	for _, name := range order {
		c := &cluster{workloads: make(map[key]*unstructured.Unstructured), nsLabels: make(map[string]map[string]string)}
		cc[name] = c
		for _, o := range objs[name] {
			if o == nil {
				continue
			}
			switch k := o.GetKind(); {
			case slices.Contains(kinds, k):
				wk := key{k, o.GetNamespace(), o.GetName()}
				c.workloads[wk] = o
				keys[wk] = struct{}{}
			case k == kindNamespace:
				c.nsLabels[o.GetName()] = o.GetLabels()
			case k == kindHPA:
				if t, ok := hpaTarget(o); ok {
					hpa[t] = true
				}
			}
		}
	}

	rows := make([]Row, 0, len(keys))
	for k := range keys {
		r := Row{Kind: k.kind, Namespace: k.ns, Name: k.name, Clusters: slices.Clone(order), HPA: hpa[k]}
		n := len(order)
		r.Present, r.Desired, r.Ready = make([]bool, n), make([]string, n), make([]string, n)
		r.Images, r.Revs, r.Specs = make([]string, n), make([]string, n), make([]string, n)
		ff := make([]Facet, n)
		for i, name := range order {
			o, ok := cc[name].workloads[k]
			if !ok {
				ff[i] = Facet{Desired: absent, Ready: absent, HPA: r.HPA}
				r.Desired[i], r.Ready[i] = absent, absent
				continue
			}
			r.Present[i] = true
			ff[i] = FacetOf(o, cc[name].nsLabels[k.ns], r.HPA)
			r.Desired[i], r.Ready[i] = ff[i].Desired, ff[i].Ready
			r.Images[i], r.Revs[i], r.Specs[i] = ff[i].Image, ff[i].Rev, ff[i].Spec
		}
		r.Classes = Classify(k.kind, r.Present, ff)
		rows = append(rows, r)
	}
	slices.SortFunc(rows, func(a, b Row) int {
		if a.Drifted() != b.Drifted() {
			if a.Drifted() {
				return -1
			}
			return 1
		}
		return cmp.Or(
			cmp.Compare(a.Kind, b.Kind),
			cmp.Compare(a.Namespace, b.Namespace),
			cmp.Compare(a.Name, b.Name),
		)
	})

	res := Result{Rows: rows, Total: len(rows)}
	for i := range rows {
		if rows[i].Drifted() {
			res.Drifted++
		}
	}

	return res
}

// Facet is what a workload shows in one cluster, as far as drift is concerned.
type Facet struct {
	// Desired and Ready are the replicas wanted and ready.
	Desired, Ready string
	// Image, Rev and Spec are what the cluster runs: the images, the Istio
	// revision and the hash of the spec.
	Image, Rev, Spec string
	// HPA is true if a horizontal pod autoscaler targets the workload. It
	// answers for the workload in any cluster: Classify looks at every facet.
	HPA bool
}

// FacetOf returns the facet of a workload, given the labels of its namespace
// and whether an autoscaler targets it.
func FacetOf(o *unstructured.Unstructured, nsLabels map[string]string, hpa bool) Facet {
	d, r := replicasOf(o)

	return Facet{
		Desired: d,
		Ready:   r,
		Image:   imagesOf(o),
		Rev:     revOf(o, nsLabels),
		Spec:    SpecHash(o),
		HPA:     hpa,
	}
}

// Classify returns what differs between the facets of a workload of a kind,
// one per cluster, in the order of the constants above. present tells which
// clusters hold the workload: the facets of the others are ignored.
func Classify(kind string, present []bool, ff []Facet) []string {
	var (
		cc  []string
		hpa bool
	)
	for i := range ff {
		hpa = hpa || ff[i].HPA
	}
	if slices.Contains(present, false) {
		cc = append(cc, Missing)
	}
	if len(distinctOf(present, ff, func(f *Facet) string { return f.Image })) > 1 {
		cc = append(cc, Image)
	}
	// What a daemon set runs follows the nodes: it has no replicas to compare.
	if !hpa && kind != KindDaemonSet && len(distinctOf(present, ff, func(f *Facet) string { return f.Desired })) > 1 {
		cc = append(cc, Replicas)
	}
	if len(distinctOf(present, ff, func(f *Facet) string { return f.Rev })) > 1 {
		cc = append(cc, Rev)
	}
	if len(distinctOf(present, ff, func(f *Facet) string { return f.Spec })) > 1 {
		cc = append(cc, Spec)
	}

	return cc
}

func distinctOf(present []bool, ff []Facet, get func(*Facet) string) []string {
	vv := make([]string, len(ff))
	for i := range ff {
		vv[i] = get(&ff[i])
	}

	return distinct(present, vv)
}

// hpaTarget returns the workload an autoscaler targets.
func hpaTarget(o *unstructured.Unstructured) (key, bool) {
	kind, _, _ := unstructured.NestedString(o.Object, "spec", "scaleTargetRef", "kind")
	name, _, _ := unstructured.NestedString(o.Object, "spec", "scaleTargetRef", "name")

	return key{kind, o.GetNamespace(), name}, kind != "" && name != ""
}

// replicasOf returns the replicas wanted and ready. A daemon set wants as many
// as nodes it is scheduled on.
func replicasOf(o *unstructured.Unstructured) (desired, ready string) {
	if o.GetKind() == KindDaemonSet {
		return count(o, "status", "desiredNumberScheduled"), count(o, "status", "numberReady")
	}
	d := "1"
	if _, ok, _ := unstructured.NestedFieldNoCopy(o.Object, "spec", "replicas"); ok {
		d = count(o, "spec", "replicas")
	}

	return d, count(o, "status", "readyReplicas")
}

func count(o *unstructured.Unstructured, path ...string) string {
	v, ok, _ := unstructured.NestedFieldNoCopy(o.Object, path...)
	if !ok {
		return "0"
	}
	switch n := v.(type) {
	case int64:
		return strconv.FormatInt(n, 10)
	case int32:
		return strconv.FormatInt(int64(n), 10)
	case int:
		return strconv.Itoa(n)
	case float64:
		return strconv.FormatInt(int64(n), 10)
	default:
		return "0"
	}
}

// imagesOf returns the sorted, distinct images of every container.
func imagesOf(o *unstructured.Unstructured) string {
	var ii []string
	for _, f := range []string{containersKey, initContainersKey} {
		cc, _, _ := unstructured.NestedSlice(o.Object, "spec", "template", "spec", f)
		for _, c := range cc {
			if m, ok := c.(map[string]any); ok {
				if img, _ := m["image"].(string); img != "" {
					ii = append(ii, img)
				}
			}
		}
	}
	slices.Sort(ii)

	return strings.Join(slices.Compact(ii), ",")
}

// revOf returns the Istio revision a workload is injected with: the one of its
// pod template, else of its namespace. The default revision is named "default".
func revOf(o *unstructured.Unstructured, nsLabels map[string]string) string {
	if rev, _, _ := unstructured.NestedString(o.Object, "spec", "template", "metadata", "labels", RevisionLabel); rev != "" {
		return rev
	}
	if rev := nsLabels[RevisionLabel]; rev != "" {
		return rev
	}
	if nsLabels[InjectionLabel] == "enabled" {
		return "default"
	}

	return ""
}
