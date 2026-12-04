// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config

import "strings"

// DefaultIstioRootNamespace is where Istio is installed unless configured otherwise.
const DefaultIstioRootNamespace = "istio-system"

// Istio tunes the Istio multi-cluster features.
type Istio struct {
	// RootNamespace is the namespace holding istiod and its remote secrets.
	RootNamespace string `json:"rootNamespace,omitempty" yaml:"rootNamespace,omitempty"`
}

// IstioRootNamespace returns the Istio root namespace.
func (k *K9s) IstioRootNamespace() string {
	k.mx.RLock()
	defer k.mx.RUnlock()

	if k.Istio == nil || strings.TrimSpace(k.Istio.RootNamespace) == "" {
		return DefaultIstioRootNamespace
	}

	return strings.TrimSpace(k.Istio.RootNamespace)
}
