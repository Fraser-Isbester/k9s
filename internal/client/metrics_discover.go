// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
	"golang.org/x/sync/singleflight"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	discoverTTL     = 10 * time.Minute
	discoverTimeout = time.Second
)

// discoverySelectors find the Services that usually front a Prometheus.
var discoverySelectors = []string{
	"app.kubernetes.io/name in (prometheus,thanos-query)",
	"operated-prometheus=true",
	"app=kube-prometheus-stack-prometheus",
}

// discoveryCandidates are the well known Services, tried in order.
var discoveryCandidates = []ServiceRef{
	httpSvc("monitoring", "prometheus-operated", "9090"),
	httpSvc("monitoring", "prometheus-k8s", "9090"),
	httpSvc("monitoring", kubePrometheusStack, "9090"),
	httpSvc("prometheus", kubePrometheusStack, "9090"),
	httpSvc("kube-prometheus-stack", kubePrometheusStack, "9090"),
	httpSvc("gmp-public", "frontend", "9090"),
	httpSvc("default", "frontend", "9090"),
	httpSvc("prometheus", "prometheus-server", "80"),
	httpSvc("monitoring", "prometheus-server", "80"),
	httpSvc("monitoring", "thanos-query", "9090"),
	httpSvc("monitoring", "thanos-query-frontend", "9090"),
}

const kubePrometheusStack = "kube-prometheus-stack-prometheus"

func httpSvc(ns, name, port string) ServiceRef {
	return ServiceRef{Namespace: ns, Name: name, Port: port, Scheme: schemeHTTP}
}

// discoverer finds a Prometheus Service of the cluster. It only reads Service
// objects. The outcome, positive or negative, is remembered for discoverTTL.
type discoverer struct {
	conn   Connection
	prefix string

	flight singleflight.Group
	mx     sync.Mutex
	ref    *ServiceRef
	err    error
	at     time.Time
}

// resolve returns the Service to query. While a search runs, callers give up
// when ctx does; the search carries on and its outcome is there for the next call.
func (d *discoverer) resolve(ctx context.Context) (ServiceRef, error) {
	if ref, err, ok := d.cached(); ok {
		return ref, err
	}

	ch := d.flight.DoChan("discover", func() (any, error) {
		d.search(context.WithoutCancel(ctx))
		return nil, nil //nolint:nilnil // the outcome is read from the cache.
	})
	select {
	case <-ch:
	case <-ctx.Done():
		return ServiceRef{}, ctx.Err()
	}

	ref, err, _ := d.cached()

	return ref, err
}

func (d *discoverer) cached() (ref ServiceRef, err error, ok bool) {
	d.mx.Lock()
	defer d.mx.Unlock()

	if d.at.IsZero() || time.Since(d.at) > discoverTTL {
		return ServiceRef{}, nil, false
	}
	if d.ref == nil {
		return ServiceRef{}, d.err, true
	}

	return *d.ref, nil, true
}

func (d *discoverer) found() *ServiceRef {
	d.mx.Lock()
	defer d.mx.Unlock()

	return d.ref
}

func (d *discoverer) search(ctx context.Context) {
	var found *ServiceRef
	tried := 0
	for _, c := range d.candidates(ctx) {
		tried++
		if d.probe(ctx, c) {
			found = &c
			break
		}
	}

	d.mx.Lock()
	defer d.mx.Unlock()
	d.at, d.ref, d.err = time.Now(), found, nil
	if found == nil {
		d.err = fmt.Errorf("no Prometheus found in the cluster (%d services tried)", tried)
	}
}

func (d *discoverer) candidates(ctx context.Context) []ServiceRef {
	var cc []ServiceRef
	if dial, err := d.conn.Dial(); err == nil {
		for _, sel := range discoverySelectors {
			ll, err := dial.CoreV1().Services(metav1.NamespaceAll).List(ctx, metav1.ListOptions{LabelSelector: sel})
			if err != nil {
				break
			}
			for i := range ll.Items {
				svc := &ll.Items[i]
				if len(svc.Spec.Ports) == 0 {
					continue
				}
				cc = append(cc, ServiceRef{
					Namespace: svc.Namespace, Name: svc.Name, Scheme: schemeHTTP,
					Port: strconv.Itoa(int(pickPort(svc.Spec.Ports))),
				})
			}
		}
	}

	for _, c := range discoveryCandidates {
		if !slices.Contains(cc, c) {
			cc = append(cc, c)
		}
	}

	return cc
}

// pickPort prefers the port a Prometheus UI usually listens on.
func pickPort(pp []v1.ServicePort) int32 {
	for i := range pp {
		switch pp[i].Name {
		case "web", "http", "http-web", "web-http":
			return pp[i].Port
		}
	}
	for i := range pp {
		if pp[i].Port == 9090 {
			return 9090
		}
	}

	return pp[0].Port
}

func (d *discoverer) probe(ctx context.Context, ref ServiceRef) bool {
	ctx, cancel := context.WithTimeout(ctx, discoverTimeout)
	defer cancel()

	c := prom.New(&serviceDoer{conn: d.conn, ref: ref, prefix: d.prefix}, discoverTimeout)
	vv, _, err := c.Instant(ctx, "vector(1)", time.Time{})

	return err == nil && len(vv) > 0
}

// discoverDoer queries whatever Service the discoverer settles on.
type discoverDoer struct{ d *discoverer }

// Get implements prom.Doer.
func (dd *discoverDoer) Get(ctx context.Context, path string, params url.Values) ([]byte, error) {
	ref, err := dd.d.resolve(ctx)
	if err != nil {
		return nil, err
	}

	return (&serviceDoer{conn: dd.d.conn, ref: ref, prefix: dd.d.prefix}).Get(ctx, path, params)
}
