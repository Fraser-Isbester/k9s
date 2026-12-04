// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func obj(kind, ns, name string, spec map[string]any) *unstructured.Unstructured {
	o := &unstructured.Unstructured{Object: map[string]any{"spec": spec}}
	o.SetAPIVersion("networking.istio.io/v1")
	o.SetKind(kind)
	o.SetNamespace(ns)
	o.SetName(name)

	return o
}

func dr(name, host string, policy map[string]any) *unstructured.Unstructured {
	spec := map[string]any{"host": host}
	if policy != nil {
		spec["trafficPolicy"] = policy
	}

	return obj("DestinationRule", "shop", name, spec)
}

var (
	outlier  = map[string]any{"consecutive5xxErrors": int64(3)}
	failover = map[string]any{"failover": []any{map[string]any{"from": "r1", "to": "r2"}}}
)

func localityPolicy(withOutlier bool) map[string]any {
	p := map[string]any{"loadBalancer": map[string]any{"localityLbSetting": failover}}
	if withOutlier {
		p["outlierDetection"] = outlier
	}

	return p
}

func TestHostMatches(t *testing.T) {
	uu := map[string]struct {
		host, owner string
		want        bool
	}{
		"short-same-namespace":  {"web", "shop", true},
		"short-other-namespace": {"web", "other", false},
		"name.ns":               {"web.shop", "other", true},
		"name.ns.svc":           {"web.shop.svc", "other", true},
		"fqdn":                  {"web.shop.svc.cluster.local", "other", true},
		"fqdn-case-and-dot":     {"WEB.shop.svc.cluster.local.", "other", true},
		"other-service":         {"web2", "shop", false},
		"other-namespace":       {"web.other.svc.cluster.local", "shop", false},
		"suffix-only":           {"myweb.shop", "shop", false},
		"external":              {"web.example.com", "shop", false},
		"blank":                 {"", "shop", false},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, hostMatches(u.host, u.owner, "shop", "web"))
		})
	}
}

func TestFailoverOf(t *testing.T) {
	lb := func(setting map[string]any) map[string]any {
		return map[string]any{"loadBalancer": map[string]any{"localityLbSetting": setting}}
	}
	withSubset := func(top, subset map[string]any) *unstructured.Unstructured {
		spec := map[string]any{"host": "web", "subsets": []any{map[string]any{"name": "v1", "trafficPolicy": subset}}}
		if top != nil {
			spec["trafficPolicy"] = top
		}

		return obj("DestinationRule", "shop", "d", spec)
	}
	uu := map[string]struct {
		dr                           *unstructured.Unstructured
		locality, outlier, noOutlier bool
	}{
		"none":             {dr("d", "web", nil), false, false, false},
		"outlier":          {dr("d", "web", map[string]any{"outlierDetection": outlier}), false, true, false},
		"locality":         {dr("d", "web", localityPolicy(false)), true, false, true},
		"both":             {dr("d", "web", localityPolicy(true)), true, true, false},
		"distribute":       {dr("d", "web", lb(map[string]any{"distribute": []any{map[string]any{"from": "a"}}})), true, false, false},
		"failoverPriority": {dr("d", "web", lb(map[string]any{"failoverPriority": []any{"topology.kubernetes.io/region"}})), true, false, true},
		"empty-setting":    {dr("d", "web", lb(map[string]any{})), false, false, false},
		"disabled":         {dr("d", "web", lb(map[string]any{"enabled": false, "failover": failover["failover"]})), false, false, false},
		"empty-outlier":    {dr("d", "web", map[string]any{"outlierDetection": map[string]any{}}), false, true, false},
		"in-a-subset":      {withSubset(nil, localityPolicy(true)), true, true, false},
		// The rule itself, and so the subsets that state nothing, detect nothing.
		"outlier-only-in-a-subset": {withSubset(localityPolicy(false), map[string]any{"outlierDetection": outlier}), true, true, true},
		"subset-takes-from-rule":   {withSubset(map[string]any{"outlierDetection": outlier}, localityPolicy(false)), true, true, false},
		"port":                     {dr("d", "web", map[string]any{"portLevelSettings": []any{localityPolicy(true)}}), true, true, false},
		// A port takes nothing from the policy it is in.
		"port-without-outlier": {dr("d", "web", map[string]any{"outlierDetection": outlier, "portLevelSettings": []any{localityPolicy(false)}}), true, true, true},
		"subset-port":          {withSubset(nil, map[string]any{"portLevelSettings": []any{localityPolicy(false)}}), true, false, true},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			l, o, n := failoverOf(u.dr)
			assert.Equal(t, u.locality, l, "locality")
			assert.Equal(t, u.outlier, o, "outlier")
			assert.Equal(t, u.noOutlier, n, "noOutlier")
		})
	}
}

func TestClassOf(t *testing.T) {
	loc, loc2 := dr("a", "web", localityPolicy(false)), dr("b", "web", map[string]any{"outlierDetection": outlier})

	class, noOutlier := classOf(nil)
	assert.Equal(t, "none", class)
	assert.False(t, noOutlier)
	class, noOutlier = classOf([]*unstructured.Unstructured{loc})
	assert.Equal(t, "locality", class)
	assert.True(t, noOutlier, "locality failover without outlier detection does nothing")
	class, noOutlier = classOf([]*unstructured.Unstructured{loc, loc2})
	assert.Equal(t, "locality", class)
	assert.True(t, noOutlier, "the detection of another rule does not make up for it")
	class, noOutlier = classOf([]*unstructured.Unstructured{loc2})
	assert.Equal(t, "outlier", class)
	assert.False(t, noOutlier)
}

func TestDRsFor(t *testing.T) {
	names := func(c *clusterView) []string {
		var out []string
		for _, d := range drsFor(c, "shop", "web") {
			out = append(out, d.GetName())
		}

		return out
	}
	wide, ns := dr("wide", "*.svc.cluster.local", nil), dr("ns", "*.shop.svc.cluster.local", nil)
	all, elsewhere := dr("all", "*", nil), dr("elsewhere", "*.pay.svc.cluster.local", nil)
	exact, exact2 := dr("exact", "web", nil), dr("exact2", "web.shop.svc.cluster.local", nil)

	assert.Empty(t, names(&clusterView{DRs: []*unstructured.Unstructured{elsewhere}}))
	assert.Equal(t, []string{"all"}, names(&clusterView{DRs: []*unstructured.Unstructured{all, elsewhere}}))
	assert.Equal(t, []string{"ns"}, names(&clusterView{DRs: []*unstructured.Unstructured{all, wide, ns, elsewhere}}), "the closest wildcard")
	assert.Equal(t, []string{"exact", "exact2"}, names(&clusterView{DRs: []*unstructured.Unstructured{ns, exact, wide, exact2}}), "a rule that names the service takes over")

	// A rule of another namespace serves the clients of that namespace only.
	client := obj("DestinationRule", "client", "client", map[string]any{"host": "web.shop.svc.cluster.local"})
	root := obj("DestinationRule", "istio-system", "root", map[string]any{"host": "web.shop.svc.cluster.local"})
	custom := obj("DestinationRule", "mesh", "custom", map[string]any{"host": "*.shop.svc.cluster.local"})
	assert.Equal(t, []string{"ns"}, names(&clusterView{DRs: []*unstructured.Unstructured{client, ns, root}}), "the namespace of the service comes first")
	assert.Equal(t, []string{"root"}, names(&clusterView{DRs: []*unstructured.Unstructured{client, root, custom}}), "then the root namespace")
	assert.Equal(t, []string{"custom"}, names(&clusterView{RootNS: "mesh", DRs: []*unstructured.Unstructured{client, root, custom}}))
	assert.Empty(t, names(&clusterView{DRs: []*unstructured.Unstructured{client}}))
}

func TestVSRefersTo(t *testing.T) {
	route := func(host string) []any {
		return []any{map[string]any{"route": []any{map[string]any{"destination": map[string]any{"host": host}}}}}
	}
	uu := map[string]struct {
		vs   *unstructured.Unstructured
		want bool
	}{
		"host":        {obj("VirtualService", "shop", "v", map[string]any{"hosts": []any{"web"}}), true},
		"host-other":  {obj("VirtualService", "other", "v", map[string]any{"hosts": []any{"web"}}), false},
		"destination": {obj("VirtualService", "other", "v", map[string]any{"hosts": []any{"gw.example.com"}, "http": route("web.shop.svc.cluster.local")}), true},
		"mirror": {obj("VirtualService", "shop", "v", map[string]any{"hosts": []any{"api"}, "http": []any{map[string]any{
			"route": route("api")[0].(map[string]any)["route"], "mirror": map[string]any{"host": "web"},
		}}}), true},
		"mirrors": {obj("VirtualService", "shop", "v", map[string]any{"hosts": []any{"api"}, "http": []any{map[string]any{
			"mirrors": []any{map[string]any{"destination": map[string]any{"host": "web.shop"}}},
		}}}), true},
		"mirror-elsewhere": {obj("VirtualService", "shop", "v", map[string]any{"hosts": []any{"api"}, "http": []any{map[string]any{"mirror": map[string]any{"host": "api2"}}}}), false},
		"tcp":              {obj("VirtualService", "shop", "v", map[string]any{"hosts": []any{"x"}, "tcp": route("web")}), true},
		"unrelated":        {obj("VirtualService", "shop", "v", map[string]any{"hosts": []any{"x"}, "http": route("api")}), false},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, vsRefersTo(u.vs, "shop", "web"))
		})
	}
}

func TestSignatureIgnoresWhatIsNotSpec(t *testing.T) {
	a := dr("d", "web", outlierPolicy())
	b := dr("d", "web", outlierPolicy())
	b.SetResourceVersion("42")
	b.SetManagedFields([]metav1.ManagedFieldsEntry{{Manager: "kubectl"}})
	b.SetAnnotations(map[string]string{"a": "b"})
	b.Object["status"] = map[string]any{"observedGeneration": int64(3)}
	assert.Equal(t, signature([]*unstructured.Unstructured{a}), signature([]*unstructured.Unstructured{b}))

	c := dr("d", "web", localityPolicy(true))
	assert.NotEqual(t, signature([]*unstructured.Unstructured{a}), signature([]*unstructured.Unstructured{c}))
	assert.NotEqual(t, signature([]*unstructured.Unstructured{a}), signature(nil), "a rule that is missing differs")
}

func outlierPolicy() map[string]any { return map[string]any{"outlierDetection": outlier} }

func slice(ns, svc string, eps ...map[string]any) *unstructured.Unstructured {
	o := &unstructured.Unstructured{Object: map[string]any{}}
	o.SetNamespace(ns)
	o.SetName(svc + "-x")
	o.SetLabels(map[string]string{serviceNameKey: svc})
	items := make([]any, len(eps))
	for i, e := range eps {
		items[i] = e
	}
	o.Object["endpoints"] = items

	return o
}

func ep(node string, ready bool) map[string]any {
	return map[string]any{"nodeName": node, "conditions": map[string]any{"ready": ready}}
}

func svc(name string) *unstructured.Unstructured {
	o := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{}}}
	o.SetNamespace("shop")
	o.SetName(name)

	return o
}

func TestBuildServices(t *testing.T) {
	nodes := map[string]map[string]string{
		"n1": {regionKey: "us-east-1", zoneKey: "us-east-1a"},
		"n2": {regionKey: "us-east-1", zoneKey: "us-east-1b"},
		"n3": {regionKey: "eu-west-1", zoneKey: "eu-west-1a"},
		"n4": {},
	}
	ext := svc("ext")
	ext.Object["spec"] = map[string]any{"type": "ExternalName"}
	local := svc("local")
	local.SetAnnotations(map[string]string{"networking.istio.io/exportTo": " . "})
	mixed := svc("mixed")
	mixed.SetAnnotations(map[string]string{"networking.istio.io/exportTo": " ., ns2"})
	other := svc("other")
	other.SetLabels(map[string]string{"topology.istio.io/exportTo": "*"})
	noReady := map[string]any{"nodeName": "n1"}

	got := buildServices(
		[]*unstructured.Unstructured{svc("web"), ext, local, mixed, other, svc("empty")},
		[]*unstructured.Unstructured{
			slice("shop", "web", ep("n1", true), ep("n2", true), ep("n3", false)),
			slice("shop", "web", ep("n1", true), noReady, ep("n4", true), map[string]any{"zone": "z9", "conditions": map[string]any{"ready": true}}),
			slice("shop", "ghost", ep("n1", true)),
			slice("elsewhere", "web", ep("n1", true)),
		},
		nodes,
	)

	require.Len(t, got, 6)
	web := got["shop/web"]
	assert.Equal(t, 7, web.Total)
	assert.Equal(t, 6, web.Ready, "an endpoint that states no readiness is ready")
	assert.Equal(t, []string{"", "/z9", "us-east-1/us-east-1a", "us-east-1/us-east-1b"}, web.Localities, "the ready endpoints only, n3 is not ready")
	assert.True(t, got["shop/ext"].External)
	assert.True(t, got["shop/local"].Local)
	assert.False(t, got["shop/mixed"].Local, "exported to another namespace too")
	assert.False(t, got["shop/other"].Local)
	assert.Zero(t, got["shop/empty"].Total)
}

func TestCompactLocalities(t *testing.T) {
	assert.Equal(t, "-", compactLocalities(nil))
	assert.Equal(t, "us-east-1/a,b", compactLocalities([]string{"us-east-1/us-east-1a", "us-east-1/us-east-1b"}))
	assert.Equal(t, "eu-west-1/a+us-east-1/c", compactLocalities([]string{"eu-west-1/eu-west-1a", "us-east-1/us-east-1c"}))
	assert.Equal(t, "us-east-1", compactLocalities([]string{"us-east-1"}))
	assert.Equal(t, "?", compactLocalities([]string{""}))
	assert.Equal(t, "z9", compactLocalities([]string{"/z9"}))
	assert.Equal(t, "za,zb+us-east-1/a", compactLocalities([]string{"/za", "/zb", "us-east-1/us-east-1a"}))
}

// cluster builds a readable cluster that serves web in shop, with the given
// endpoints ready out of total, and the given rules.
func cluster(name string, ready, total int, rules ...*unstructured.Unstructured) *clusterView {
	c := &clusterView{Name: name, Display: name, EW: ewUp, Services: map[string]*serviceView{}}
	c.Services["shop/web"] = &serviceView{Namespace: "shop", Name: "web", Ready: ready, Total: total, Localities: []string{name + "/" + name + "a"}}
	for _, r := range rules {
		if r.GetKind() == "VirtualService" {
			c.VSs = append(c.VSs, r)
		} else {
			c.DRs = append(c.DRs, r)
		}
	}

	return c
}

func only(t *testing.T, cc ...*clusterView) TrafficRow {
	t.Helper()

	res := ComputeTraffic(cc)
	require.Len(t, res.Rows, 1)

	return res.Rows[0]
}

func TestComputeTrafficFlags(t *testing.T) {
	good := func() *unstructured.Unstructured { return dr("web", "web", localityPolicy(true)) }
	vs := func(name string) *unstructured.Unstructured {
		return obj("VirtualService", "shop", name, map[string]any{"hosts": []any{"web"}})
	}

	t.Run("healthy", func(t *testing.T) {
		r := only(t, cluster("a", 3, 3, good()), cluster("b", 2, 2, good()), cluster("c", 1, 1, good()))
		assert.Empty(t, r.Flags)
		assert.Equal(t, "locality", r.Failover, "they agree")
		assert.Equal(t, "0", r.VS)
		assert.Equal(t, "a|b|c", r.Clusters)
		assert.Equal(t, "3/3|2/2|1/1", r.Endpoints)
	})

	t.Run("no-endpoints", func(t *testing.T) {
		r := only(t, cluster("a", 3, 3), cluster("b", 0, 2))
		assert.Equal(t, []string{FlagNoEndpoints}, r.Flags)
		assert.Equal(t, "3/3|0/2", r.Endpoints)
	})

	t.Run("single-cluster", func(t *testing.T) {
		b := &clusterView{Name: "b", Display: "b", Services: map[string]*serviceView{}}
		r := only(t, cluster("a", 1, 1), b)
		assert.Equal(t, []string{FlagSingleCluster}, r.Flags)
		assert.Equal(t, "a|-", r.Clusters)
		assert.Equal(t, "1/1|-", r.Endpoints)
		assert.Equal(t, "none", r.Failover)

		// A cluster that can't be read may hold it too.
		c := &clusterView{Name: "c", Display: "c", Err: errors.New("down")}
		assert.Empty(t, only(t, cluster("a", 1, 1), b, c).Flags)
	})

	t.Run("no-outlier", func(t *testing.T) {
		r := only(t, cluster("a", 1, 1, good()), cluster("b", 1, 1, dr("web", "web", localityPolicy(false))))
		assert.Contains(t, r.Flags, FlagNoOutlier)
		assert.Contains(t, r.Flags, FlagDRDrift)
		assert.Equal(t, "locality", r.Failover)
	})

	t.Run("failover-disagrees", func(t *testing.T) {
		r := only(t, cluster("a", 1, 1, good()), cluster("b", 1, 1), cluster("c", 1, 1, good()))
		assert.Equal(t, []string{FlagDRDrift}, r.Flags)
		assert.Equal(t, "locality|none|locality", r.Failover)
	})

	t.Run("dr-spec-drift-with-the-same-class", func(t *testing.T) {
		other := dr("web", "web.shop.svc.cluster.local", localityPolicy(true))
		other.Object["spec"].(map[string]any)["trafficPolicy"].(map[string]any)["outlierDetection"] = map[string]any{"consecutive5xxErrors": int64(9)}
		r := only(t, cluster("a", 1, 1, good()), cluster("b", 1, 1, other))
		assert.Equal(t, []string{FlagDRDrift}, r.Flags)
		assert.Equal(t, "locality", r.Failover)
	})

	t.Run("vs-drift", func(t *testing.T) {
		r := only(t, cluster("a", 1, 1, vs("one"), vs("two")), cluster("b", 1, 1, vs("one")), cluster("c", 1, 1))
		assert.Equal(t, []string{FlagVSDrift}, r.Flags)
		assert.Equal(t, "2|1|0", r.VS)
	})

	t.Run("vs-the-same", func(t *testing.T) {
		r := only(t, cluster("a", 1, 1, vs("one")), cluster("b", 1, 1, vs("one")))
		assert.Empty(t, r.Flags)
		assert.Equal(t, "1", r.VS)
	})

	t.Run("global-off", func(t *testing.T) {
		a := cluster("a", 1, 1)
		a.Services["shop/web"].Local = true
		r := only(t, a, cluster("b", 1, 1))
		assert.Equal(t, []string{FlagGlobalOff}, r.Flags)
	})

	t.Run("ew-down", func(t *testing.T) {
		b := cluster("b", 1, 1)
		b.EW = ewDown
		assert.Equal(t, []string{FlagEWDown}, only(t, cluster("a", 1, 1), b).Flags)

		// A cluster that does not hold the service is not reached for it.
		c := &clusterView{Name: "c", Display: "c", EW: ewDown, Services: map[string]*serviceView{}}
		assert.Empty(t, only(t, cluster("a", 1, 1), cluster("b", 1, 1), c).Flags)

		b.EW = ewUnknown
		assert.Empty(t, only(t, cluster("a", 1, 1), b).Flags, "unknown is not down")

		// Clusters of one network reach each other directly.
		a := cluster("a", 1, 1)
		a.EW, b.EW = ewDown, ewDown
		assert.Empty(t, only(t, a, b).Flags, "no cluster runs a gateway: nothing tells the mesh spans networks")
		a.EW, a.Network, b.Network = ewUp, "net1", "net1"
		assert.Empty(t, only(t, a, b).Flags, "same network")
		b.Network = "net2"
		assert.Equal(t, []string{FlagEWDown}, only(t, a, b).Flags, "another network")
		a.EW = ewDown
		assert.Equal(t, []string{FlagEWDown}, only(t, a, b).Flags, "networks differ, whoever runs a gateway")
	})

	t.Run("external-name", func(t *testing.T) {
		a := cluster("a", 0, 0)
		a.Services["shop/web"].External = true
		r := only(t, a, cluster("b", 1, 1))
		assert.Empty(t, r.Flags, "an external name has no endpoints to lack")
		assert.Equal(t, "ext|1/1", r.Endpoints)
	})

	t.Run("unreadable-cluster", func(t *testing.T) {
		b := &clusterView{Name: "b", Display: "b", Err: errors.New("denied")}
		r := only(t, cluster("a", 1, 1), cluster("c", 1, 1), b)
		assert.Equal(t, "a|c|?", r.Clusters)
		assert.Equal(t, "1/1|1/1|?", r.Endpoints)
		assert.Empty(t, r.Flags)
	})
}

func TestComputeTrafficSortsFlaggedFirst(t *testing.T) {
	a, b := cluster("a", 1, 1), cluster("b", 1, 1)
	for _, c := range []*clusterView{a, b} {
		c.Services["shop/api"] = &serviceView{Namespace: "shop", Name: "api", Ready: 1, Total: 1}
		c.Services["shop/zed"] = &serviceView{Namespace: "shop", Name: "zed", Ready: 1, Total: 1}
	}
	b.Services["shop/zed"].Ready = 0

	res := ComputeTraffic([]*clusterView{a, b})

	require.Len(t, res.Rows, 3)
	assert.Equal(t, "zed", res.Rows[0].Name, "flagged first")
	assert.Equal(t, []string{"api", "web"}, []string{res.Rows[1].Name, res.Rows[2].Name})
	assert.Equal(t, 1, res.Flagged)
	assert.Equal(t, 3, res.Total)
}

func TestFormatAlignsClusters(t *testing.T) {
	a, b, c := cluster("use1", 12, 12), cluster("euw1", 2, 3), cluster("apse2", 0, 0)
	a.Services["shop/db"] = &serviceView{Namespace: "shop", Name: "db", Ready: 3, Total: 3}
	b.Services["shop/db"] = &serviceView{Namespace: "shop", Name: "db", Ready: 1, Total: 1}

	res := ComputeTraffic([]*clusterView{a, b, c})

	require.Len(t, res.Rows, 2)
	byName := map[string]TrafficRow{}
	for _, r := range res.Rows {
		byName[r.Name] = r
	}
	assert.Equal(t, "12/12|2/3|0/0", byName["web"].Endpoints, "numbers line up on the right")
	assert.Equal(t, "  3/3|1/1|  -", byName["db"].Endpoints)
	assert.Equal(t, "use1|euw1|apse2", byName["web"].Clusters)
	assert.Equal(t, "use1|euw1|-", byName["db"].Clusters)
	assert.Equal(t, "use1/a|euw1/a|apse2/a", byName["web"].Localities)
}

func TestFormatSummarisesBigFleets(t *testing.T) {
	var cc []*clusterView
	for i := range 10 {
		c := cluster(fmt.Sprintf("c%d", i), 3, 3, dr("web", "web", localityPolicy(true)))
		c.Services["shop/web"].Localities = []string{"r1/r1a", "r1/r1b", fmt.Sprintf("r%d/x", i%3+2)}
		switch i {
		case 0:
			c.Services["shop/web"].Ready = 0
			c.DRs = nil
		case 1:
			c.Services["shop/web"].Ready = 0
		case 9:
			delete(c.Services, "shop/web")
		}
		cc = append(cc, c)
	}

	r := only(t, cc...)

	assert.Equal(t, "9/10", r.Clusters)
	assert.Equal(t, "21/27 (7/9 up)", r.Endpoints)
	assert.Equal(t, "locality:8 none:1", r.Failover)
	assert.Equal(t, "0", r.VS)
	assert.Equal(t, "4 regions, 5 zones", r.Localities)
	assert.NotContains(t, r.Endpoints, "|")
	assert.Contains(t, r.Flags, FlagNoEndpoints)
	assert.Contains(t, r.Flags, FlagDRDrift)
}

func TestAliasIsBounded(t *testing.T) {
	c := &clusterView{Name: "x", Display: "production-eu-central-1-blue"}
	assert.Equal(t, "production-…", c.alias())
	assert.Equal(t, "x", (&clusterView{Name: "x"}).alias())
}
