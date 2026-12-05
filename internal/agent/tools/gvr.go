// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"fmt"
	"slices"
	"strings"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// kubeResource is a resource a cluster serves.
type kubeResource struct {
	gvr  *client.GVR
	meta *metav1.APIResource
}

// alwaysAsks tells whether a change to objects of this kind must be approved
// every time, whatever was trusted: access control, credentials, and objects
// that are not in a namespace.
func (k kubeResource) alwaysAsks() bool {
	if !k.meta.Namespaced {
		return true
	}
	if k.gvr != nil && k.gvr.G() == "rbac.authorization.k8s.io" {
		return true
	}
	switch k.meta.Kind {
	case "Secret", "ServiceAccount", "Role", "RoleBinding":
		return true
	}

	return false
}

func (k kubeResource) can(verb string) bool {
	return slices.Contains(k.meta.Verbs, verb)
}

// resources lists what a cluster serves, discovering it first if needed.
// Resources k9s makes up (pulses, helm, rbac views) are left out.
func resources(sess *fleet.Session) ([]kubeResource, error) {
	list := func() []kubeResource {
		meta := sess.Meta()
		var out []kubeResource
		for _, gvr := range meta.AllGVRs() {
			m, err := meta.MetaFor(gvr)
			if err != nil || !dao.IsK8sMeta(m) || strings.Contains(m.Name, "/") || gvr.V() == "" {
				continue
			}
			out = append(out, kubeResource{gvr: gvr, meta: m})
		}
		slices.SortFunc(out, func(a, b kubeResource) int { return strings.Compare(a.gvr.String(), b.gvr.String()) })

		return out
	}
	if rr := list(); len(rr) > 0 {
		return rr, nil
	}
	if err := sess.Meta().LoadResources(sess.Factory()); err != nil {
		return nil, fmt.Errorf("discovering the resources of the cluster: %w", err)
	}

	return list(), nil
}

// findResource resolves what the model calls a resource: a plural, a
// singular, a short name, a kind or a full group/version/resource, in any case.
// The closest kind of match wins; if several resources are equally close it
// says which.
func findResource(sess *fleet.Session, input string, verbs ...string) (kubeResource, error) {
	rr, err := resources(sess)
	if err != nil {
		return kubeResource{}, err
	}
	in := strings.ToLower(strings.TrimSpace(input))
	if in == "" {
		return kubeResource{}, fmt.Errorf("resource is required")
	}

	tiers := make([][]kubeResource, 4)
	for _, k := range rr {
		if !allows(k, verbs) {
			continue
		}
		switch {
		case strings.ToLower(k.gvr.String()) == in || (strings.Contains(in, "/") && strings.HasSuffix(strings.ToLower(k.gvr.String()), "/"+in)):
			tiers[0] = append(tiers[0], k)
		case strings.EqualFold(k.meta.Name, in):
			tiers[1] = append(tiers[1], k)
		case strings.EqualFold(k.meta.SingularName, in) || slices.Contains(lowered(k.meta.ShortNames), in):
			tiers[2] = append(tiers[2], k)
		case strings.EqualFold(k.meta.Kind, in) || strings.EqualFold(k.meta.Name+"."+k.meta.Group, in):
			tiers[3] = append(tiers[3], k)
		}
	}
	for _, tier := range tiers {
		switch len(tier) {
		case 0:
		case 1:
			return tier[0], nil
		default:
			names := make([]string, 0, len(tier))
			for _, k := range tier {
				names = append(names, k.gvr.String())
			}

			return kubeResource{}, fmt.Errorf("resource %q is ambiguous: pass one of %s", input, strings.Join(names, ", "))
		}
	}

	return kubeResource{}, fmt.Errorf("resource %q is not served by the cluster (see list_api_resources)", input)
}

func allows(k kubeResource, verbs []string) bool {
	for _, v := range verbs {
		if !k.can(v) {
			return false
		}
	}

	return true
}

func lowered(ss []string) []string {
	out := make([]string, len(ss))
	for i, s := range ss {
		out[i] = strings.ToLower(s)
	}

	return out
}

// findKind resolves an apiVersion and kind, as found in a manifest.
func findKind(sess *fleet.Session, apiVersion, kind string) (kubeResource, error) {
	rr, err := resources(sess)
	if err != nil {
		return kubeResource{}, err
	}
	for _, k := range rr {
		if k.meta.Kind == kind && k.gvr.GV().String() == apiVersion {
			return k, nil
		}
	}

	return kubeResource{}, fmt.Errorf("the cluster serves no %s of version %s", kind, apiVersion)
}
