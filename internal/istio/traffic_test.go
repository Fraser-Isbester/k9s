// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio_test

import (
	"context"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/istio"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var discoveryV1 = schema.GroupVersion{Group: "discovery.k8s.io", Version: "v1"}

func addEndpointSlices(c *fakecluster.Cluster) {
	c.AddResource(metav1.APIResource{Name: "endpointslices", Kind: "EndpointSlice", Namespaced: true}, discoveryV1)
}

func addIstioCRDs(c *fakecluster.Cluster) {
	c.AddCRD("networking.istio.io", "v1", "destinationrules", "DestinationRule", true)
	c.AddCRD("networking.istio.io", "v1", "virtualservices", "VirtualService", true)
}

func trafficNode(name, region, zone string) *unstructured.Unstructured {
	n := fakecluster.NewObject("v1", "Node", "", name)
	n.SetLabels(map[string]string{"topology.kubernetes.io/region": region, "topology.kubernetes.io/zone": zone})

	return n
}

func endpoint(node string, ready bool) map[string]any {
	return map[string]any{"nodeName": node, "addresses": []any{"10.0.0.1"}, "conditions": map[string]any{"ready": ready}}
}

// addService seeds a service with one slice whose endpoints are on the nodes,
// ready as told.
func addService(c *fakecluster.Cluster, ns, name string, eps ...map[string]any) {
	c.Add(fakecluster.NewObject("v1", "Namespace", "", ns))
	c.Add(fakecluster.NewObject("v1", "Service", ns, name))
	sl := fakecluster.NewObject("discovery.k8s.io/v1", "EndpointSlice", ns, name+"-abc")
	sl.SetLabels(map[string]string{"kubernetes.io/service-name": name})
	items := make([]any, len(eps))
	for i, e := range eps {
		items[i] = e
	}
	sl.Object["endpoints"] = items
	c.Add(sl)
}

// addEastWest seeds an east-west gateway with an external address and, if
// ready, an endpoint.
func addEastWest(c *fakecluster.Cluster, ns string, ready bool) {
	addEndpointSlices(c)
	gw := fakecluster.NewObject("v1", "Service", ns, "istio-eastwestgateway")
	gw.SetLabels(map[string]string{"istio": "eastwestgateway"})
	gw.Object["status"] = map[string]any{"loadBalancer": map[string]any{"ingress": []any{map[string]any{"ip": "192.0.2.10"}}}}
	sl := fakecluster.NewObject("discovery.k8s.io/v1", "EndpointSlice", ns, "istio-eastwestgateway-x")
	sl.SetLabels(map[string]string{"kubernetes.io/service-name": "istio-eastwestgateway"})
	sl.Object["endpoints"] = []any{endpoint("n1", ready)}
	c.Add(gw, sl)
}

func rule(kind, ns, name string, spec map[string]any) *unstructured.Unstructured {
	o := fakecluster.NewObject("networking.istio.io/v1", kind, ns, name)
	o.Object["spec"] = spec

	return o
}

func destRule(name, host string, locality, outlier bool) *unstructured.Unstructured {
	tp := map[string]any{}
	if locality {
		tp["loadBalancer"] = map[string]any{"localityLbSetting": map[string]any{
			"failover": []any{map[string]any{"from": "us-east-1", "to": "eu-west-1"}},
		}}
	}
	if outlier {
		tp["outlierDetection"] = map[string]any{"consecutive5xxErrors": int64(5)}
	}

	return rule("DestinationRule", "shop", name, map[string]any{"host": host, "trafficPolicy": tp})
}

// trafficMesh seeds three clusters. web is healthy in use1, loses an endpoint
// and its outlier detection in euw1, and has nothing ready in apse2. db lives
// in use1 only.
func trafficMesh(t *testing.T) (cc []*fakecluster.Cluster, env *istio.Env) {
	t.Helper()

	names := []string{"use1", "euw1", "apse2"}
	regions := map[string][2]string{"use1": {"us-east-1", "us-east-1a"}, "euw1": {"eu-west-1", "eu-west-1b"}, "apse2": {"ap-southeast-2", "ap-southeast-2c"}}
	var mm []istio.Member
	for i, n := range names {
		c := fakecluster.New(t, fakecluster.Options{Name: n})
		addEndpointSlices(c)
		addIstioCRDs(c)
		c.Add(trafficNode("n1", regions[n][0], regions[n][1]), trafficNode("n2", regions[n][0], regions[n][1]+"x"))
		addEastWest(c, "istio-system", true)
		cc = append(cc, c)
		mm = append(mm, member(t, c, n, i == 0, true))
	}
	addService(cc[0], "shop", "web", endpoint("n1", true), endpoint("n1", true), endpoint("n2", true))
	addService(cc[1], "shop", "web", endpoint("n1", true), endpoint("n1", true), endpoint("n2", false))
	addService(cc[2], "shop", "web", endpoint("n1", false))
	addService(cc[0], "shop", "db", endpoint("n1", true))
	cc[0].Add(destRule("web", "web", true, true))
	cc[1].Add(destRule("web", "web.shop.svc.cluster.local", true, false))
	cc[0].Add(rule("VirtualService", "shop", "web", map[string]any{"hosts": []any{"web"}}))

	return cc, envOf(3*time.Second, mm...)
}

func trafficList(t *testing.T, env *istio.Env, ns string, opts *istio.TrafficOpts) []*render.TrafficEntry {
	t.Helper()

	ctx := istio.WithEnv(context.Background(), env)
	if opts != nil {
		ctx = istio.WithTraffic(ctx, opts)
	}
	var tr istio.Traffic
	oo, err := tr.List(ctx, ns)
	require.NoError(t, err)
	out := make([]*render.TrafficEntry, len(oo))
	for i, o := range oo {
		out[i] = o.(*render.TrafficEntry)
	}

	return out
}

func webRow(t *testing.T, ee []*render.TrafficEntry) *render.TrafficEntry {
	t.Helper()

	for _, e := range ee {
		if e.Name == "web" {
			return e
		}
	}
	require.Fail(t, "no web service", "in %d rows", len(ee))

	return nil
}

func TestTrafficList(t *testing.T) {
	_, env := trafficMesh(t)
	var stats istio.TrafficStats

	ee := trafficList(t, env, "", &istio.TrafficOpts{Stats: &stats})

	require.Len(t, ee, 3)
	assert.Equal(t, []string{"db", "web", "istio-eastwestgateway"}, []string{ee[0].Name, ee[1].Name, ee[2].Name}, "the flagged ones first")
	assert.Equal(t, render.TrafficEntry{
		Namespace:  "shop",
		Name:       "web",
		Clusters:   "use1|euw1|apse2",
		Endpoints:  "3/3|2/3|0/1",
		Localities: "us-east-1/a,ax|eu-west-1/b|-",
		Failover:   "locality|locality|none",
		VS:         "1|0|0",
		Flags:      "no-endpoints,no-outlier,dr-drift,vs-drift",
	}, *ee[1])
	assert.Equal(t, render.TrafficEntry{
		Namespace:  "shop",
		Name:       "db",
		Clusters:   "use1|-   |-",
		Endpoints:  "1/1|  -|  -",
		Localities: "us-east-1/a   |-          |-",
		Failover:   "none",
		VS:         "0",
		Flags:      "single-cluster",
	}, *ee[0])

	flagged, total, failed := stats.Snapshot()
	assert.Equal(t, 2, flagged)
	assert.Equal(t, 3, total)
	assert.Empty(t, failed)

	t.Run("only-flagged", func(t *testing.T) {
		cc, env := trafficMesh(t)
		cc[0].Add(destRule("db", "db", false, false))
		addService(cc[1], "shop", "db", endpoint("n1", true))
		cc[1].Add(destRule("db", "db", false, false))
		addService(cc[2], "shop", "db", endpoint("n1", true))
		cc[2].Add(destRule("db", "db", false, false))
		var stats istio.TrafficStats

		ee := trafficList(t, env, "", &istio.TrafficOpts{OnlyFlagged: true, Stats: &stats})

		require.Len(t, ee, 1)
		assert.Equal(t, "web", ee[0].Name)
		flagged, total, _ := stats.Snapshot()
		assert.Equal(t, 1, flagged)
		assert.Equal(t, 3, total, "hidden rows still count in the total")
	})

	t.Run("namespace", func(t *testing.T) {
		cc, env := trafficMesh(t)
		addService(cc[0], "other", "api", endpoint("n1", true))

		ee := trafficList(t, env, "other", nil)

		require.Len(t, ee, 1)
		assert.Equal(t, "api", ee[0].Name)
		assert.Len(t, trafficList(t, env, "all", nil), 4)
	})
}

func TestTrafficNoIstioOnAMember(t *testing.T) {
	cc, env := trafficMesh(t)
	bare := fakecluster.New(t, fakecluster.Options{Name: "bare"})
	addEndpointSlices(bare)
	addService(bare, "shop", "web", endpoint("n1", true))
	mm := append(env.Members(), member(t, bare, "bare", false, true))
	env = envOf(3*time.Second, mm...)
	_ = cc
	var stats istio.TrafficStats

	ee := trafficList(t, env, "shop", &istio.TrafficOpts{Stats: &stats})

	require.Len(t, ee, 2)
	web := webRow(t, ee)
	assert.Equal(t, "use1|euw1|apse2|bare", web.Clusters)
	assert.Equal(t, "locality|locality|none|none", web.Failover, "no istio is no rules")
	_, _, failed := stats.Snapshot()
	assert.Equal(t, []string{"bare(no istio)"}, failed)
}

func TestTrafficUnreadableMembers(t *testing.T) {
	t.Run("unreachable", func(t *testing.T) {
		cc, _ := trafficMesh(t)
		mm := make([]istio.Member, len(cc))
		for i, c := range cc {
			mm[i] = member(t, c, c.Name(), i == 0, true)
		}
		cc[1].SetReachable(false)
		var stats istio.TrafficStats

		ee := trafficList(t, envOf(2*time.Second, mm...), "shop", &istio.TrafficOpts{Stats: &stats})

		web := webRow(t, ee)
		assert.Equal(t, "use1|?|apse2", web.Clusters)
		assert.Equal(t, "3/3|?|0/1", web.Endpoints)
		_, _, failed := stats.Snapshot()
		assert.Equal(t, []string{"euw1"}, failed)
	})

	t.Run("slow", func(t *testing.T) {
		cc, _ := trafficMesh(t)
		mm := make([]istio.Member, len(cc))
		for i, c := range cc {
			mm[i] = member(t, c, c.Name(), i == 0, true)
		}
		// The deadline is far above what the others take on a loaded machine and
		// far below the delay: the list ends at the deadline, not when the slow
		// member answers.
		const delay = time.Minute
		cc[2].SetLatency(delay)
		var stats istio.TrafficStats

		start := time.Now()
		ee := trafficList(t, envOf(2*time.Second, mm...), "shop", &istio.TrafficOpts{Stats: &stats})

		assert.Less(t, time.Since(start), delay/2)
		assert.Equal(t, "use1|euw1|?", webRow(t, ee).Clusters)
		_, _, failed := stats.Snapshot()
		assert.Equal(t, []string{"apse2"}, failed)
	})

	t.Run("not-ready", func(t *testing.T) {
		cc, _ := trafficMesh(t)
		mm := make([]istio.Member, len(cc))
		for i, c := range cc {
			mm[i] = member(t, c, c.Name(), i == 0, i != 2)
		}
		var stats istio.TrafficStats

		ee := trafficList(t, envOf(time.Second, mm...), "shop", &istio.TrafficOpts{Stats: &stats})

		assert.Equal(t, "use1|euw1|?", webRow(t, ee).Clusters)
		_, _, failed := stats.Snapshot()
		assert.Equal(t, []string{"apse2"}, failed)
	})

	t.Run("rbac-denied", func(t *testing.T) {
		cc, env := trafficMesh(t)
		cc[1].Forbid("destinationrules")
		var stats istio.TrafficStats

		ee := trafficList(t, env, "shop", &istio.TrafficOpts{Stats: &stats})

		assert.Equal(t, "use1|?|apse2", webRow(t, ee).Clusters, "the others are shown")
		_, _, failed := stats.Snapshot()
		assert.Equal(t, []string{"euw1"}, failed)
	})

	t.Run("all", func(t *testing.T) {
		cc, env := trafficMesh(t)
		for _, c := range cc {
			c.SetReachable(false)
		}
		ctx := istio.WithEnv(context.Background(), env)
		var tr istio.Traffic

		_, err := tr.List(ctx, "")

		require.ErrorContains(t, err, "no cluster could be read")
	})
}

func TestTrafficNeedsAFleet(t *testing.T) {
	cc, _ := trafficMesh(t)
	env := envOf(time.Second, member(t, cc[0], "use1", true, true))
	var tr istio.Traffic

	_, err := tr.List(istio.WithEnv(context.Background(), env), "")
	require.ErrorIs(t, err, istio.ErrTrafficNeedsFleet)
	require.EqualError(t, err, "traffic needs more than one cluster")

	_, err = tr.List(context.Background(), "")
	require.Error(t, err)
}

func TestTrafficEastWest(t *testing.T) {
	gateway := func(c *fakecluster.Cluster, mutate func(*unstructured.Unstructured)) {
		addEndpointSlices(c)
		gw := fakecluster.NewObject("v1", "Service", "istio-system", "gw")
		gw.Object["status"] = map[string]any{"loadBalancer": map[string]any{"ingress": []any{map[string]any{"hostname": "gw.example.com"}}}}
		mutate(gw)
		sl := fakecluster.NewObject("discovery.k8s.io/v1", "EndpointSlice", "istio-system", "gw-x")
		sl.SetLabels(map[string]string{"kubernetes.io/service-name": "gw"})
		sl.Object["endpoints"] = []any{endpoint("n1", true)}
		c.Add(gw, sl)
	}
	uu := map[string]struct {
		setup func(*fakecluster.Cluster)
		want  bool
	}{
		"label": {func(c *fakecluster.Cluster) {
			gateway(c, func(o *unstructured.Unstructured) { o.SetLabels(map[string]string{"istio": "eastwestgateway"}) })
		}, true},
		"network-and-tls-port-name": {func(c *fakecluster.Cluster) {
			gateway(c, func(o *unstructured.Unstructured) {
				o.SetLabels(map[string]string{"topology.istio.io/network": "n1"})
				o.Object["spec"] = map[string]any{"ports": []any{map[string]any{"name": "tls", "port": int64(443)}}}
			})
		}, true},
		"network-and-15443": {func(c *fakecluster.Cluster) {
			gateway(c, func(o *unstructured.Unstructured) {
				o.SetLabels(map[string]string{"topology.istio.io/network": "n1"})
				o.Object["spec"] = map[string]any{"ports": []any{map[string]any{"name": "mesh", "port": int64(15443)}}}
			})
		}, true},
		"network-only": {func(c *fakecluster.Cluster) {
			gateway(c, func(o *unstructured.Unstructured) {
				o.SetLabels(map[string]string{"topology.istio.io/network": "n1"})
				o.Object["spec"] = map[string]any{"ports": []any{map[string]any{"name": "http", "port": int64(80)}}}
			})
		}, false},
		"no-address": {func(c *fakecluster.Cluster) {
			gateway(c, func(o *unstructured.Unstructured) {
				o.SetLabels(map[string]string{"istio": "eastwestgateway"})
				o.Object["status"] = map[string]any{}
			})
		}, false},
		"external-ip": {func(c *fakecluster.Cluster) {
			gateway(c, func(o *unstructured.Unstructured) {
				o.SetLabels(map[string]string{"istio": "eastwestgateway"})
				o.Object["status"] = map[string]any{}
				o.Object["spec"] = map[string]any{"externalIPs": []any{"192.0.2.20"}}
			})
		}, true},
		"no-ready-endpoint": {func(c *fakecluster.Cluster) {
			addEastWest(c, "istio-system", false)
		}, false},
		"nothing": {func(*fakecluster.Cluster) {}, false},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			c := fakecluster.New(t, fakecluster.Options{Name: "c"})
			u.setup(c)

			ok, err := istio.EastWest(context.Background(), newFactory(t, c), "istio-system")

			require.NoError(t, err)
			assert.Equal(t, u.want, ok)
		})
	}
}

func TestTrafficFlagsEastWestDown(t *testing.T) {
	cc, _ := trafficMesh(t)
	broken := fakecluster.New(t, fakecluster.Options{Name: "euw1b"})
	addEndpointSlices(broken)
	addIstioCRDs(broken)
	addService(broken, "shop", "web", endpoint("n1", true))
	mm := []istio.Member{member(t, cc[0], "use1", true, true), member(t, broken, "euw1b", false, true)}

	ee := trafficList(t, envOf(2*time.Second, mm...), "shop", nil)

	assert.Contains(t, webRow(t, ee).Flags, "ew-down")
}

func TestTrafficDiff(t *testing.T) {
	_, env := trafficMesh(t)

	out, err := istio.TrafficDiffOf(context.Background(), env, "shop", "web")

	require.NoError(t, err)
	assert.Contains(t, out, "# DestinationRules\n")
	assert.Contains(t, out, "--- use1\n+++ euw1\n")
	assert.Contains(t, out, "-  outlierDetection:")
	assert.Contains(t, out, "--- use1\n+++ apse2\n")
	assert.Contains(t, out, "+(none)")
	assert.Contains(t, out, "# VirtualServices\n")
	assert.Contains(t, out, "-# shop/web")
	assert.NotContains(t, out, "Not read")

	t.Run("same", func(t *testing.T) {
		cc, env2 := trafficMesh(t)
		cc[0].Delete(schema.GroupVersionResource{Group: "networking.istio.io", Version: "v1", Resource: "virtualservices"}, "shop", "web")
		for _, c := range cc {
			c.Add(destRule("web", "web", true, true))
		}

		out, err := istio.TrafficDiffOf(context.Background(), env2, "shop", "web")

		require.NoError(t, err)
		assert.Contains(t, out, "No difference")
	})

	t.Run("unknown-service", func(t *testing.T) {
		_, err := istio.TrafficDiffOf(context.Background(), env, "shop", "ghost")

		require.ErrorContains(t, err, "shop/ghost not found in any cluster")
	})

	t.Run("not-read", func(t *testing.T) {
		cc, env2 := trafficMesh(t)
		cc[2].SetReachable(false)

		out, err := istio.TrafficDiffOf(context.Background(), env2, "shop", "web")

		require.NoError(t, err)
		assert.Contains(t, out, "Not read: apse2")
		assert.NotContains(t, out, "Not present in", "what an unread cluster holds is not known")
	})
}
