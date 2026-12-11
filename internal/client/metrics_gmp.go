// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

const (
	// gmpBase is where Google Managed Prometheus answers queries of a project.
	gmpBase  = "https://monitoring.googleapis.com"
	gmpScope = "https://www.googleapis.com/auth/monitoring.read"
	// GMPMinWindow is the shortest window of rate() that GMP's scrape interval
	// leaves enough samples in.
	GMPMinWindow = 4 * time.Minute

	// GMPFreshFor is how long an answer of GMP is as good as a new one: its
	// series move no more often, and every query is billed to a quota that a
	// fleet of many clusters shares.
	GMPFreshFor = 15 * time.Second

	gmpTimeout   = 10 * time.Second
	gmpTokenWait = 15 * time.Second

	gmpLabel  = "gmp"
	loginHint = "run: gcloud auth application-default login"
)

// The phrases GMP failures are told with. Nothing a library said is in them:
// the errors of oauth2 can hold what Google answered.
const (
	gmpNotGKE   = "GMP: not a GKE context"
	gmpNoCreds  = "GMP: no Google credentials (" + loginHint + ")"
	gmpExpired  = "GMP: Google credentials expired (" + loginHint + ")"
	gmpNoToken  = "GMP: unable to get a Google token" //nolint:gosec // a phrase, not a credential.
	gmpTimedOut = "GMP: timed out"
	gmpNoReply  = "GMP: request failed"
)

// GMPKind tells what became of a try to read GMP.
type GMPKind int

const (
	// GMPFailed is a source that was asked, and could not answer.
	GMPFailed GMPKind = iota
	// GMPNotGKE is a cluster that GMP has nothing to say of: nothing went wrong.
	GMPNotGKE
	// GMPNoCredentials is a source that can not be asked, as there is no usable
	// Google identity to ask it with.
	GMPNoCredentials
)

// GMPError is why GMP could not be read. Its text is a short fixed phrase, safe
// to show: it holds neither a token nor anything of what Google answered.
type GMPError struct {
	Kind   GMPKind
	Phrase string
	// timeout is true when the cause was a deadline.
	timeout bool
}

// Error implements error.
func (e *GMPError) Error() string { return e.Phrase }

// Is lets a timeout be told as one, without chaining the error it came from.
func (e *GMPError) Is(target error) bool {
	return e.timeout && target == context.DeadlineExceeded
}

// gmpAuth is what the requests of a doer are signed with.
type gmpAuth struct {
	ts oauth2.TokenSource
	// quota is the project that is billed, blank if the credentials name none.
	quota string
}

// gmpCreds finds the Google identity. It is a seam of tests: they never read
// the one of the machine they run on.
type gmpCreds func(ctx context.Context) (*gmpAuth, error)

// adcCreds reads Application Default Credentials.
func adcCreds(ctx context.Context) (*gmpAuth, error) {
	// The token source lives as long as the doer does, not as long as the first
	// request, and refreshes are bounded.
	ctx = context.WithValue(context.WithoutCancel(ctx), oauth2.HTTPClient, &http.Client{Timeout: gmpTokenWait})
	c, err := google.FindDefaultCredentials(ctx, gmpScope)
	if err != nil {
		return nil, &GMPError{Kind: GMPNoCredentials, Phrase: gmpNoCreds}
	}

	return &gmpAuth{ts: oauth2.ReuseTokenSource(nil, c.TokenSource), quota: quotaProject(c.JSON)}, nil
}

// quotaProject reads the project the credentials bill, if they name one.
func quotaProject(js []byte) string {
	var f struct {
		Quota string `json:"quota_project_id"`
	}
	if json.Unmarshal(js, &f) != nil || strings.ContainsFunc(f.Quota, func(r rune) bool { return r <= ' ' || r > '~' }) {
		return ""
	}

	return f.Quota
}

// gmpDoer reaches the Prometheus compatible API of Google Managed Prometheus
// for one project. It is the only thing that ever sees a Google token, and
// sends it to nothing but its host: no kube credentials are attached, and no
// redirect is followed.
type gmpDoer struct {
	base  string
	ref   GKERef
	hc    *http.Client
	creds gmpCreds

	mx   sync.Mutex
	auth *gmpAuth
}

func newGMPDoer(ref GKERef) *gmpDoer {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = http.ProxyFromEnvironment

	return &gmpDoer{
		base:  gmpBase,
		ref:   ref,
		creds: adcCreds,
		hc: &http.Client{
			Transport: tr,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

// token returns a token and the project to bill. The credentials are looked up
// on first use and kept: that they are not found is not, so that logging in
// takes effect without a restart.
func (d *gmpDoer) token(ctx context.Context) (tok, quota string, err error) {
	d.mx.Lock()
	if d.auth == nil {
		a, cerr := d.creds(ctx)
		if cerr != nil {
			d.mx.Unlock()
			return "", "", asGMPError(cerr, gmpNoCreds)
		}
		d.auth = a
	}
	a := d.auth
	d.mx.Unlock()

	t, err := a.ts.Token()
	if err != nil {
		var re *oauth2.RetrieveError
		if errors.As(err, &re) && (re.Response == nil || re.Response.StatusCode < http.StatusInternalServerError) {
			return "", "", &GMPError{Kind: GMPNoCredentials, Phrase: gmpExpired}
		}

		return "", "", &GMPError{Phrase: gmpNoToken, timeout: errors.Is(err, context.DeadlineExceeded)}
	}

	return t.AccessToken, a.quota, nil
}

// asGMPError keeps an error that is already a phrase, and words any other.
func asGMPError(err error, phrase string) error {
	var ge *GMPError
	if errors.As(err, &ge) {
		return ge
	}

	return &GMPError{Kind: GMPNoCredentials, Phrase: phrase}
}

// Get implements prom.Doer.
func (d *gmpDoer) Get(ctx context.Context, path string, params url.Values) ([]byte, error) {
	tok, quota, err := d.token(ctx)
	if err != nil {
		return nil, err
	}

	u := strings.TrimRight(d.base, "/") + "/v1/projects/" + url.PathEscape(d.ref.Project) +
		"/location/global/prometheus/" + strings.TrimLeft(path, "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u+"?"+params.Encode(), http.NoBody)
	if err != nil {
		return nil, &GMPError{Phrase: gmpNoReply}
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+tok)
	if quota != "" {
		req.Header.Set("X-Goog-User-Project", quota)
	}

	resp, err := d.hc.Do(req)
	if err != nil {
		// What a transport says holds the URL, and is not worth more than this.
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, &GMPError{Phrase: gmpTimedOut, timeout: true}
		}
		if errors.Is(err, context.Canceled) {
			return nil, context.Canceled
		}

		return nil, &GMPError{Phrase: gmpNoReply}
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMetricsBody))
	if err != nil {
		return nil, &GMPError{Phrase: gmpNoReply, timeout: errors.Is(err, context.DeadlineExceeded)}
	}
	if resp.StatusCode >= 200 && resp.StatusCode <= 299 {
		return body, nil
	}

	// The body of a refusal is Google's, not Prometheus': it is not returned.
	return nil, d.statusError(resp.StatusCode)
}

func (d *gmpDoer) statusError(code int) error {
	switch code {
	case http.StatusUnauthorized:
		return &GMPError{Kind: GMPNoCredentials, Phrase: gmpExpired}
	case http.StatusForbidden:
		return &GMPError{Phrase: "GMP: forbidden: needs monitoring.timeSeries.list on project " + d.ref.Project}
	default:
		return &GMPError{Phrase: "GMP: http status " + strconv.Itoa(code)}
	}
}

var _ prom.Doer = (*gmpDoer)(nil)

// GMPQuerier runs the queries of a cluster against Google Managed Prometheus.
// Whatever it is asked, it only ever reads the series of its own cluster: that
// is for the caller to scope with Matchers.
type GMPQuerier struct {
	ref *GKERef
	b   *promBackend
}

// NewGMPQuerier returns the querier of a GKE cluster. A nil ref is a cluster
// that is not one: it answers every query with a GMPNotGKE, and reaches
// nothing.
func NewGMPQuerier(ref *GKERef) *GMPQuerier {
	if ref == nil {
		return &GMPQuerier{}
	}

	return newGMPQuerier(ref, newGMPDoer(*ref))
}

func newGMPQuerier(ref *GKERef, d prom.Doer) *GMPQuerier {
	spec := &MetricsSpec{
		Name:       "GMP",
		Kind:       PrometheusKind,
		Matchers:   ref.Matchers(),
		Timeout:    gmpTimeout,
		RateWindow: GMPMinWindow,
	}
	st := newStatusTracker("", PrometheusKind, false)
	st.st.Label = gmpLabel
	b := &promBackend{spec: spec.normalized(), status: st, desc: "gmp " + ref.String()}
	b.q = newPromQuerier(d, b.spec)

	return &GMPQuerier{ref: ref, b: b}
}

// Matchers are the matchers that scope every query to the cluster: blank for
// one that is not a GKE cluster.
func (q *GMPQuerier) Matchers() string {
	if q.ref == nil {
		return ""
	}

	return q.ref.Matchers()
}

// QueryBatch runs the queries together, one answer for each, in order.
func (q *GMPQuerier) QueryBatch(ctx context.Context, o Batch, qq ...string) ([]Answer, error) {
	if q.b == nil {
		return nil, &GMPError{Kind: GMPNotGKE, Phrase: gmpNotGKE}
	}

	return q.b.batch(ctx, o, qq...)
}

// Status tells how the source is doing.
func (q *GMPQuerier) Status() MetricsStatus {
	if q.b == nil {
		return MetricsStatus{Kind: PrometheusKind, Label: gmpLabel, Source: gmpLabel}
	}
	st := q.b.status.get()
	st.Source = q.b.Describe()

	return st
}
