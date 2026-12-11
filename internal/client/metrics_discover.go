// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
	"golang.org/x/sync/singleflight"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

// DiscoveryError is why discovery found no Prometheus, with what kept it from
// looking where it could not: a Service listing that was refused, a candidate
// that answered 403. A Service that is not there is only counted.
type DiscoveryError struct {
	// Listing is why the Services could not be listed, nil if they could.
	Listing error
	// Failed are the candidates that could not be asked, by cause.
	Failed []CandidateFailure
	// Tried is the number of Services asked, Failed included.
	Tried int
}

// CandidateFailure is a Service that discovery could not ask.
type CandidateFailure struct {
	Ref ServiceRef
	// Cause is one short phrase: "forbidden", "timeout"...
	Cause string
}

// maxNamed is how many Services of one cause an error names.
const maxNamed = 2

// Error implements error. It is one line that says what was not possible, so
// that a lane does not read as if there were simply no Prometheus.
func (e *DiscoveryError) Error() string {
	var parts []string
	if e.Listing != nil {
		parts = append(parts, "list services "+causeOf(e.Listing))
	}
	var causes []string
	by := make(map[string][]string)
	for _, f := range e.Failed {
		if _, seen := by[f.Cause]; !seen {
			causes = append(causes, f.Cause)
		}
		by[f.Cause] = append(by[f.Cause], f.Ref.Namespace+"/"+f.Ref.Name)
	}
	for _, c := range causes {
		names := by[c]
		more := ""
		if len(names) > maxNamed {
			more = fmt.Sprintf(" +%d", len(names)-maxNamed)
			names = names[:maxNamed]
		}
		parts = append(parts, c+": "+strings.Join(names, ", ")+more)
	}
	if rest := e.Tried - len(e.Failed); rest > 0 {
		if len(parts) == 0 {
			parts = append(parts, fmt.Sprintf("none of %d services is a Prometheus", rest))
		} else {
			parts = append(parts, fmt.Sprintf("%d not found", rest))
		}
	}

	return strings.Join(parts, "; ")
}

// causeOf is the short phrase for why a request failed.
func causeOf(err error) string {
	var st *prom.StatusError
	switch {
	case apierrors.IsForbidden(err):
		return "forbidden"
	case errors.As(err, &st) && st.Status == http.StatusForbidden:
		return "forbidden"
	case errors.As(err, &st) && st.Status == http.StatusServiceUnavailable:
		// The Service is there, and nothing behind it is ready.
		return "no ready endpoints"
	case errors.As(err, &st):
		return fmt.Sprintf("http status %d", st.Status)
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	}
	msg := strings.Join(strings.Fields(err.Error()), " ")
	if r := []rune(msg); len(r) > 40 {
		msg = string(r[:39]) + "…"
	}

	return msg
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
	derr := new(DiscoveryError)
	cc, listing := d.candidates(ctx)
	derr.Listing = listing
	for _, c := range cc {
		derr.Tried++
		ok, cause := d.probe(ctx, c)
		if ok {
			found = &c
			break
		}
		if cause != "" {
			derr.Failed = append(derr.Failed, CandidateFailure{Ref: c, Cause: cause})
		}
	}

	d.mx.Lock()
	defer d.mx.Unlock()
	d.at, d.ref, d.err = time.Now(), found, nil
	if found == nil {
		d.err = derr
	}
}

// candidates are the Services to ask, and why the cluster could not be listed
// for them, if it could not.
func (d *discoverer) candidates(ctx context.Context) ([]ServiceRef, error) {
	var (
		cc      []ServiceRef
		listing error
	)
	dial, err := d.conn.Dial()
	if err != nil {
		listing = err
	} else {
		for _, sel := range discoverySelectors {
			ll, err := dial.CoreV1().Services(metav1.NamespaceAll).List(ctx, metav1.ListOptions{LabelSelector: sel})
			if err != nil {
				listing = err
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

	return cc, listing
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

// probe asks a candidate. A candidate that is not there, which is what most
// are, has no cause: one that could not be asked says why.
func (d *discoverer) probe(ctx context.Context, ref ServiceRef) (ok bool, cause string) {
	ctx, cancel := context.WithTimeout(ctx, discoverTimeout)
	defer cancel()

	c := prom.New(&serviceDoer{conn: d.conn, ref: ref, prefix: d.prefix}, discoverTimeout)
	vv, _, err := c.Instant(ctx, "vector(1)", time.Time{})
	var st *prom.StatusError
	switch {
	case err == nil && len(vv) > 0:
		return true, ""
	case err == nil:
		return false, "answered nothing"
	case errors.As(err, &st) && st.Status == http.StatusNotFound:
		return false, ""
	}

	return false, causeOf(err)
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
