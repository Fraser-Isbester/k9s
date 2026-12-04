// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package drift finds where the same workload differs from one cluster to the
// next. It is pure: it works on the objects it is given and knows nothing of
// clusters, sessions or views.
package drift

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

// What legitimately differs from one cluster to the next, and is therefore not
// drift. These are the normalisation rules of the pod template:
//
//  1. Of the template's metadata only labels and annotations are kept.
//  2. The annotations in ignoredAnnotations are dropped.
//  3. Node selector keys, and node affinity match expressions and fields,
//     whose key starts with one of topologyPrefixes are dropped, and what is
//     left empty by it is pruned. Pod affinity and topology spread constraints
//     are left alone.
//  4. Env vars named in ignoredEnv are dropped, from containers, init
//     containers and ephemeral containers.
//
// A spec hash is the hash of the normalised template, without container images
// and without the Istio revision label, as these are reported on their own.
var (
	ignoredAnnotations = []string{
		"kubectl.kubernetes.io/restartedAt",
		"deployment.kubernetes.io/revision",
	}
	topologyPrefixes = []string{
		"topology.kubernetes.io/",
		"topology.istio.io/",
	}
	ignoredEnv = []string{
		"CLUSTER",
		"CLUSTER_ID",
		"REGION",
		"ISTIO_META_CLUSTER_ID",
	}
)

const (
	// RevisionLabel is the label naming the Istio revision of a pod or namespace.
	RevisionLabel = "istio.io/rev"
	// InjectionLabel is the label of the namespaces that get the default revision.
	InjectionLabel = "istio-injection"

	containersKey     = "containers"
	initContainersKey = "initContainers"
)

// NormalizeTemplate returns a copy of the pod template of a workload, stripped
// of what is allowed to differ between clusters. It is nil for an object that
// has no template. The object is not modified.
func NormalizeTemplate(o *unstructured.Unstructured) map[string]any {
	if o == nil {
		return nil
	}
	tpl, ok, _ := unstructured.NestedMap(o.Object, "spec", "template")
	if !ok {
		return nil
	}
	normalize(tpl)

	return tpl
}

// TemplateYAML renders the normalised pod template of a workload.
func TemplateYAML(o *unstructured.Unstructured) string {
	tpl := NormalizeTemplate(o)
	if tpl == nil {
		return ""
	}
	bb, err := yaml.Marshal(tpl)
	if err != nil {
		return ""
	}

	return string(bb)
}

// SpecHash returns a stable hash of the pod template, normalised, and leaving
// out the images and the Istio revision label of the template.
func SpecHash(o *unstructured.Unstructured) string {
	tpl := NormalizeTemplate(o)
	if tpl == nil {
		return ""
	}
	if md, ok := tpl["metadata"].(map[string]any); ok {
		if lbl, ok := md["labels"].(map[string]any); ok {
			delete(lbl, RevisionLabel)
			if len(lbl) == 0 {
				delete(md, "labels")
			}
		}
		if len(md) == 0 {
			delete(tpl, "metadata")
		}
	}
	if spec, ok := tpl["spec"].(map[string]any); ok {
		for _, k := range []string{containersKey, initContainersKey, "ephemeralContainers"} {
			forEachMap(spec[k], func(c map[string]any) { delete(c, "image") })
		}
	}
	// Map keys are sorted by the encoder: the encoding is canonical.
	bb, err := json.Marshal(tpl)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(bb)

	return hex.EncodeToString(sum[:])[:12]
}

func normalize(tpl map[string]any) {
	keep := make(map[string]any)
	if md, ok := tpl["metadata"].(map[string]any); ok {
		if lbl, ok := md["labels"].(map[string]any); ok && len(lbl) > 0 {
			keep["labels"] = lbl
		}
		if ann, ok := md["annotations"].(map[string]any); ok {
			for _, k := range ignoredAnnotations {
				delete(ann, k)
			}
			if len(ann) > 0 {
				keep["annotations"] = ann
			}
		}
	}
	if len(keep) == 0 {
		delete(tpl, "metadata")
	} else {
		tpl["metadata"] = keep
	}

	spec, ok := tpl["spec"].(map[string]any)
	if !ok {
		return
	}
	if ns, ok := spec["nodeSelector"].(map[string]any); ok {
		for k := range ns {
			if isTopologyKey(k) {
				delete(ns, k)
			}
		}
		if len(ns) == 0 {
			delete(spec, "nodeSelector")
		}
	}
	pruneNodeAffinity(spec)
	for _, k := range []string{containersKey, initContainersKey, "ephemeralContainers"} {
		forEachMap(spec[k], dropEnv)
	}
}

func isTopologyKey(k string) bool {
	for _, p := range topologyPrefixes {
		if strings.HasPrefix(k, p) {
			return true
		}
	}

	return false
}

func forEachMap(v any, fn func(map[string]any)) {
	ss, _ := v.([]any)
	for _, s := range ss {
		if m, ok := s.(map[string]any); ok {
			fn(m)
		}
	}
}

func dropEnv(c map[string]any) {
	ee, ok := c["env"].([]any)
	if !ok {
		return
	}
	out := make([]any, 0, len(ee))
	for _, e := range ee {
		if m, ok := e.(map[string]any); ok {
			if n, _ := m["name"].(string); isIgnoredEnv(n) {
				continue
			}
		}
		out = append(out, e)
	}
	if len(out) == 0 {
		delete(c, "env")
		return
	}
	c["env"] = out
}

func isIgnoredEnv(n string) bool {
	for _, e := range ignoredEnv {
		if n == e {
			return true
		}
	}

	return false
}

// pruneNodeAffinity drops the topology keys of the node affinity, and whatever
// that leaves empty.
func pruneNodeAffinity(spec map[string]any) {
	aff, ok := spec["affinity"].(map[string]any)
	if !ok {
		return
	}
	na, ok := aff["nodeAffinity"].(map[string]any)
	if ok {
		const req, pref = "requiredDuringSchedulingIgnoredDuringExecution", "preferredDuringSchedulingIgnoredDuringExecution"
		if r, ok := na[req].(map[string]any); ok {
			terms, _ := r["nodeSelectorTerms"].([]any)
			if terms = pruneTerms(terms, nil); len(terms) == 0 {
				delete(na, req)
			} else {
				r["nodeSelectorTerms"] = terms
			}
		}
		if pp, ok := na[pref].([]any); ok {
			if pp = pruneTerms(pp, func(m map[string]any) any { return m["preference"] }); len(pp) == 0 {
				delete(na, pref)
			} else {
				na[pref] = pp
			}
		}
		if len(na) == 0 {
			delete(aff, "nodeAffinity")
		}
	}
	if len(aff) == 0 {
		delete(spec, "affinity")
	}
}

// pruneTerms drops the topology requirements of node selector terms, and the
// terms left empty. A term is the item itself, or what sel extracts from it.
func pruneTerms(items []any, sel func(map[string]any) any) []any {
	out := make([]any, 0, len(items))
	for _, it := range items {
		m, ok := it.(map[string]any)
		if !ok {
			out = append(out, it)
			continue
		}
		term := m
		if sel != nil {
			if term, ok = sel(m).(map[string]any); !ok {
				out = append(out, it)
				continue
			}
		}
		for _, k := range []string{"matchExpressions", "matchFields"} {
			rr, ok := term[k].([]any)
			if !ok {
				continue
			}
			keep := make([]any, 0, len(rr))
			for _, r := range rr {
				if rm, ok := r.(map[string]any); ok {
					if key, _ := rm["key"].(string); isTopologyKey(key) {
						continue
					}
				}
				keep = append(keep, r)
			}
			if len(keep) == 0 {
				delete(term, k)
			} else {
				term[k] = keep
			}
		}
		if len(term) > 0 {
			out = append(out, it)
		}
	}

	return out
}
