// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config_test

import (
	"testing"

	"github.com/derailed/k9s/internal/config"
	"github.com/stretchr/testify/assert"
)

func TestIstioRootNamespace(t *testing.T) {
	k := new(config.K9s)
	assert.Equal(t, "istio-system", k.IstioRootNamespace())

	k.Istio = &config.Istio{RootNamespace: "  "}
	assert.Equal(t, "istio-system", k.IstioRootNamespace())

	k.Istio = &config.Istio{RootNamespace: "mesh-root"}
	assert.Equal(t, "mesh-root", k.IstioRootNamespace())

	other := new(config.K9s)
	other.Merge(k)
	assert.Equal(t, "mesh-root", other.IstioRootNamespace())
}
