//go:build e2e

package e2e_test

import (
	"fmt"
	"time"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/derailed/k9s/internal/fakecluster"
)

// seedMesh makes the clusters an Istio mesh with a shop whose web service is
// healthy in alpha, short of an endpoint in bravo and down in charlie.
func seedMesh(name string, c *fakecluster.Cluster) {
	seedDrift(name, c)
	c.Add(e2e.RunningPod("default", "shared"))
	for i := range 3 {
		c.AppendLog("default", "shared", time.Now().Add(time.Duration(i-5)*time.Second), fmt.Sprintf("line %d from %s", i+1, name))
	}
	regions := map[string][2]string{"alpha": {"us-east-1", "us-east-1a"}, "bravo": {"eu-west-1", "eu-west-1b"}, "charlie": {"ap-southeast-2", "ap-southeast-2c"}}
	e2e.SeedMesh(name, c, e2e.MeshOptions{Region: regions[name][0], Zone: regions[name][1]})
	e2e.SeedService(c, "shop", "cache", true, true)
	switch name {
	case "alpha":
		e2e.SeedService(c, "shop", "web", true, true, true)
		e2e.SeedService(c, "shop", "db", true)
		e2e.SeedDestinationRule(c, "shop", "web", "web", true, true)
	case "bravo":
		e2e.SeedService(c, "shop", "web", true, true, false)
		e2e.SeedDestinationRule(c, "shop", "web", "web.shop.svc.cluster.local", true, false)
	default:
		e2e.SeedService(c, "shop", "web", false)
	}
}
