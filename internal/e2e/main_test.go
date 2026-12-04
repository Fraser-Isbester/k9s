// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"flag"
	"os"
	"testing"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/derailed/k9s/internal/fakecluster"
)

var update = flag.Bool("update", false, "rewrite the golden files")

func TestMain(m *testing.M) {
	flag.Parse()
	e2e.UpdateGolden = *update
	os.Exit(e2e.Main(m))
}

// seedWorkloads gives every cluster pods and deployments whose names carry the
// cluster, so a row on screen says which cluster it came from.
func seedWorkloads(name string, c *fakecluster.Cluster) {
	e2e.SeedNamespaces(c, "default", "kube-system")
	e2e.SeedPods(c, "default", "web-"+name, 3)
	e2e.SeedPods(c, "kube-system", "dns-"+name, 1)
	e2e.SeedDeployments(c, "default", "web-"+name, "nginx:1.27", 1)
}
