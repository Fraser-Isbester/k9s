// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestAlwaysAsks(t *testing.T) {
	uu := map[string]struct {
		gvr        string
		kind       string
		namespaced bool
		want       bool
	}{
		"deployment":     {gvr: "apps/v1/deployments", kind: "Deployment", namespaced: true},
		"configmap":      {gvr: "v1/configmaps", kind: "ConfigMap", namespaced: true},
		"secret":         {gvr: "v1/secrets", kind: "Secret", namespaced: true, want: true},
		"serviceaccount": {gvr: "v1/serviceaccounts", kind: "ServiceAccount", namespaced: true, want: true},
		"rolebinding":    {gvr: "rbac.authorization.k8s.io/v1/rolebindings", kind: "RoleBinding", namespaced: true, want: true},
		"clusterrole":    {gvr: "rbac.authorization.k8s.io/v1/clusterroles", kind: "ClusterRole", want: true},
		"node":           {gvr: "v1/nodes", kind: "Node", want: true},
		"webhook":        {gvr: "admissionregistration.k8s.io/v1/validatingwebhookconfigurations", kind: "ValidatingWebhookConfiguration", want: true},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			r := kubeResource{gvr: client.NewGVR(u.gvr), meta: &metav1.APIResource{Kind: u.kind, Namespaced: u.namespaced}}
			assert.Equal(t, u.want, r.alwaysAsks())
		})
	}
}
