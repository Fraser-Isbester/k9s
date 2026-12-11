// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

// fakeToken is what the tests sign with. It must never be seen anywhere.
const fakeToken = "ya29.FAKE-TOKEN-must-not-leak" //nolint:gosec // not a credential.

const instantReply = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"source_cluster":"a"},"value":[1735689600.123,"7"]}]}}`

var gmpRef = GKERef{Project: "acme-prod", Location: "us-east1", Cluster: "apps-1"}

func staticCreds(quota string) gmpCreds {
	return func(context.Context) (*gmpAuth, error) {
		return &gmpAuth{ts: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: fakeToken}), quota: quota}, nil
	}
}

// testDoer is a doer of the fake Google at base, that never reads the
// credentials of the machine.
func testDoer(base string, creds gmpCreds) *gmpDoer {
	d := newGMPDoer(gmpRef)
	d.base, d.creds = base, creds

	return d
}

// request is what the fake Google saw.
type request struct {
	path   string
	query  url.Values
	header http.Header
}

type fakeGoogle struct {
	*httptest.Server
	mx   sync.Mutex
	seen []request
}

func newFakeGoogle(t *testing.T, h func(w http.ResponseWriter, r *http.Request)) *fakeGoogle {
	t.Helper()

	f := &fakeGoogle{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mx.Lock()
		f.seen = append(f.seen, request{path: r.URL.Path, query: r.URL.Query(), header: r.Header.Clone()})
		f.mx.Unlock()
		h(w, r)
	}))
	t.Cleanup(f.Close)

	return f
}

func (f *fakeGoogle) requests() []request {
	f.mx.Lock()
	defer f.mx.Unlock()

	return append([]request(nil), f.seen...)
}

func ok(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(instantReply)) }

// noSecret fails if the token is anywhere in what it is given.
func noSecret(t *testing.T, what string, vv ...any) {
	t.Helper()

	for _, v := range vv {
		assert.NotContains(t, fmt.Sprintf("%v %+v %#v", v, v, v), "FAKE-TOKEN", what)
	}
}

// logs captures what is logged for the length of a test.
func logs(t *testing.T) *bytes.Buffer {
	t.Helper()

	var b bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&b, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	return &b
}

func TestGMPDoerRequest(t *testing.T) {
	log := logs(t)
	g := newFakeGoogle(t, ok)
	d := testDoer(g.URL, staticCreds(""))

	body, err := d.Get(context.Background(), "api/v1/query", url.Values{"query": {`sum(rate(x{a="b"}[4m]))`}, "timeout": {"10s"}})

	require.NoError(t, err)
	assert.JSONEq(t, instantReply, string(body))
	rr := g.requests()
	require.Len(t, rr, 1)
	assert.Equal(t, "/v1/projects/acme-prod/location/global/prometheus/api/v1/query", rr[0].path)
	assert.Equal(t, url.Values{"query": {`sum(rate(x{a="b"}[4m]))`}, "timeout": {"10s"}}, rr[0].query)
	assert.Equal(t, "Bearer "+fakeToken, rr[0].header.Get("Authorization"))
	assert.Empty(t, rr[0].header.Get("X-Goog-User-Project"), "no quota project unless the credentials name one")
	assert.Equal(t, "application/json", rr[0].header.Get("Accept"))
	noSecret(t, "log", log.String())
}

func TestGMPDoerQuotaProject(t *testing.T) {
	g := newFakeGoogle(t, ok)
	d := testDoer(g.URL, staticCreds("billing-proj"))

	_, err := d.Get(context.Background(), "api/v1/query", url.Values{"query": {"up"}})

	require.NoError(t, err)
	assert.Equal(t, "billing-proj", g.requests()[0].header.Get("X-Goog-User-Project"))
}

func TestGMPDoerUsesTheHostOfGoogle(t *testing.T) {
	assert.Equal(t, "https://monitoring.googleapis.com", newGMPDoer(gmpRef).base)
}

func TestGMPDoerStatuses(t *testing.T) {
	uu := map[string]struct {
		code int
		want string
		kind GMPKind
	}{
		"unauthorized": {code: 401, want: "GMP: Google credentials expired (run: gcloud auth application-default login)", kind: GMPNoCredentials},
		"forbidden":    {code: 403, want: "GMP: forbidden: needs monitoring.timeSeries.list on project acme-prod"},
		"not found":    {code: 404, want: "GMP: http status 404"},
		"bad request":  {code: 400, want: "GMP: http status 400"},
		"unavailable":  {code: 503, want: "GMP: http status 503"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			log := logs(t)
			// What Google says in a refusal is not shown, whatever it holds.
			g := newFakeGoogle(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(u.code)
				_, _ = w.Write([]byte(`{"error":{"message":"secret body ` + fakeToken + `"}}`))
			})
			d := testDoer(g.URL, staticCreds(""))

			body, err := d.Get(context.Background(), "api/v1/query", url.Values{"query": {"up"}})

			require.Error(t, err)
			assert.Nil(t, body)
			assert.Equal(t, u.want, err.Error())
			var ge *GMPError
			require.ErrorAs(t, err, &ge)
			assert.Equal(t, u.kind, ge.Kind)
			noSecret(t, "error", err, log.String())
			assert.NotContains(t, err.Error(), "secret body")
		})
	}
}

func TestGMPDoerDoesNotFollowRedirects(t *testing.T) {
	other := newFakeGoogle(t, ok)
	g := newFakeGoogle(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/steal", http.StatusFound)
	})
	d := testDoer(g.URL, staticCreds(""))

	_, err := d.Get(context.Background(), "api/v1/query", url.Values{"query": {"up"}})

	require.Error(t, err)
	assert.Equal(t, "GMP: http status 302", err.Error())
	assert.Empty(t, other.requests(), "the token goes to the host of Google and to no other")
}

func TestGMPDoerNoCredentials(t *testing.T) {
	g := newFakeGoogle(t, ok)
	d := testDoer(g.URL, func(context.Context) (*gmpAuth, error) {
		return nil, errors.New("could not find default credentials: file /home/me/.config/gcloud/secret.json " + fakeToken)
	})

	_, err := d.Get(context.Background(), "api/v1/query", url.Values{"query": {"up"}})

	require.Error(t, err)
	assert.Equal(t, "GMP: no Google credentials (run: gcloud auth application-default login)", err.Error())
	var ge *GMPError
	require.ErrorAs(t, err, &ge)
	assert.Equal(t, GMPNoCredentials, ge.Kind)
	noSecret(t, "error", err)
	assert.Empty(t, g.requests(), "nothing is asked of Google without a token")
}

// A login that happens while k9s runs is picked up: not finding credentials is
// not remembered, finding them is.
func TestGMPDoerCredentialsAreLookedUpOnceFound(t *testing.T) {
	g := newFakeGoogle(t, ok)
	var n atomic.Int32
	d := testDoer(g.URL, func(ctx context.Context) (*gmpAuth, error) {
		if n.Add(1) == 1 {
			return nil, errors.New("none")
		}

		return staticCreds("")(ctx)
	})
	get := func() error {
		_, err := d.Get(context.Background(), "api/v1/query", url.Values{"query": {"up"}})
		return err
	}

	require.Error(t, get())
	require.NoError(t, get())
	require.NoError(t, get())
	require.NoError(t, get())

	assert.EqualValues(t, 2, n.Load(), "found once, used again")
	assert.Len(t, g.requests(), 3)
}

type failingSource struct{ err error }

func (f failingSource) Token() (*oauth2.Token, error) { return nil, f.err }

func TestGMPDoerRefreshFailure(t *testing.T) {
	uu := map[string]struct {
		err  error
		want string
		kind GMPKind
	}{
		"refused": {
			err: &oauth2.RetrieveError{
				Response:         &http.Response{StatusCode: 400},
				Body:             []byte(`{"error":"invalid_grant","error_description":"` + fakeToken + `"}`),
				ErrorCode:        "invalid_grant",
				ErrorDescription: fakeToken,
			},
			want: "GMP: Google credentials expired (run: gcloud auth application-default login)",
			kind: GMPNoCredentials,
		},
		"wrapped": {
			err:  fmt.Errorf("oauth2: %w", &oauth2.RetrieveError{Response: &http.Response{StatusCode: 401}, Body: []byte(fakeToken)}),
			want: "GMP: Google credentials expired (run: gcloud auth application-default login)",
			kind: GMPNoCredentials,
		},
		"google down": {
			err:  &oauth2.RetrieveError{Response: &http.Response{StatusCode: 503}, Body: []byte(fakeToken)},
			want: "GMP: unable to get a Google token",
		},
		"network": {
			err:  errors.New("Post https://oauth2.googleapis.com/token: " + fakeToken),
			want: "GMP: unable to get a Google token",
		},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			g := newFakeGoogle(t, ok)
			d := testDoer(g.URL, func(context.Context) (*gmpAuth, error) {
				return &gmpAuth{ts: failingSource{u.err}}, nil
			})

			_, err := d.Get(context.Background(), "api/v1/query", url.Values{"query": {"up"}})

			require.Error(t, err)
			assert.Equal(t, u.want, err.Error())
			var ge *GMPError
			require.ErrorAs(t, err, &ge)
			assert.Equal(t, u.kind, ge.Kind)
			noSecret(t, "error", err)
			assert.Empty(t, g.requests())
		})
	}
}

func TestGMPDoerTransportErrorsAreRedacted(t *testing.T) {
	g := newFakeGoogle(t, ok)
	base := g.URL
	g.Close()
	d := testDoer(base, staticCreds(""))

	_, err := d.Get(context.Background(), "api/v1/query", url.Values{"query": {"up"}})

	require.Error(t, err)
	assert.Equal(t, "GMP: request failed", err.Error(), "what a transport says holds the URL")
}

func TestGMPDoerTimeout(t *testing.T) {
	g := newFakeGoogle(t, func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	d := testDoer(g.URL, staticCreds(""))
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := d.Get(ctx, "api/v1/query", url.Values{"query": {"up"}})

	require.Error(t, err)
	assert.Equal(t, "GMP: timed out", err.Error())
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestGMPDoerCapsTheBody(t *testing.T) {
	g := newFakeGoogle(t, func(w http.ResponseWriter, _ *http.Request) {
		chunk := bytes.Repeat([]byte("x"), 1<<20)
		for range maxMetricsBody/(1<<20) + 4 {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	})
	d := testDoer(g.URL, staticCreds(""))

	body, err := d.Get(context.Background(), "api/v1/query", url.Values{"query": {"up"}})

	require.NoError(t, err)
	assert.Len(t, body, maxMetricsBody)
}

func TestQuotaProject(t *testing.T) {
	uu := map[string]struct{ js, want string }{
		"set":       {js: `{"type":"authorized_user","quota_project_id":"billing","refresh_token":"s3cret"}`, want: "billing"},
		"absent":    {js: `{"type":"authorized_user"}`},
		"not json":  {js: `nope`},
		"empty":     {},
		"injection": {js: `{"quota_project_id":"a\r\nX-Evil: 1"}`},
		"space":     {js: `{"quota_project_id":"a b"}`},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, quotaProject([]byte(u.js)))
		})
	}
}

func newTestGMPQuerier(base string, creds gmpCreds) *GMPQuerier {
	ref := gmpRef

	return newGMPQuerier(&ref, testDoer(base, creds))
}

func TestGMPQuerierAsksOnlyForItsClusterWithTheTokenOnly(t *testing.T) {
	log := logs(t)
	g := newFakeGoogle(t, ok)
	q := newTestGMPQuerier(g.URL, staticCreds("billing"))
	query := `group(present_over_time(istio_requests_total{` + q.Matchers() + `}[1h]))`

	aa, err := q.QueryBatch(context.Background(), Batch{MixedClusters: true}, query)

	require.NoError(t, err)
	require.Len(t, aa, 1)
	require.Len(t, aa[0].Vec, 1)
	assert.InDelta(t, 7, aa[0].Vec[0].Value, 0)
	rr := g.requests()
	require.Len(t, rr, 1, "no guard query is made: the matchers scope the source")
	assert.Equal(t, query, rr[0].query.Get("query"))
	assert.Contains(t, rr[0].query.Get("query"), `cluster="apps-1",location="us-east1",project_id="acme-prod"`)

	st := q.Status()
	assert.Equal(t, "gmp", st.Short())
	assert.Equal(t, "gmp acme-prod/us-east1/apps-1", st.Source)
	noSecret(t, "status", st, st.Source, st.Short(), q.b.Describe(), log.String())
}

func TestGMPQuerierReportsWhatFailedAndNeverTheToken(t *testing.T) {
	log := logs(t)
	g := newFakeGoogle(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(fakeToken))
	})
	q := newTestGMPQuerier(g.URL, staticCreds(""))

	_, err := q.QueryBatch(context.Background(), Batch{MixedClusters: true}, "up")

	require.Error(t, err)
	var ge *GMPError
	require.ErrorAs(t, err, &ge)
	assert.Equal(t, "GMP: forbidden: needs monitoring.timeSeries.list on project acme-prod", ge.Error())
	st := q.Status()
	assert.Equal(t, "gmp ✗", st.Short())
	require.Error(t, st.Err)
	noSecret(t, "error", err, st, st.Err, q.b.Describe(), log.String())
}

func TestGMPQuerierOfAClusterThatIsNotGKEReachesNothing(t *testing.T) {
	q := NewGMPQuerier(nil)

	aa, err := q.QueryBatch(context.Background(), Batch{}, "up")

	assert.Nil(t, aa)
	var ge *GMPError
	require.ErrorAs(t, err, &ge)
	assert.Equal(t, GMPNotGKE, ge.Kind)
	assert.Equal(t, "GMP: not a GKE context", ge.Error())
	assert.Empty(t, q.Matchers())
	assert.Equal(t, "gmp", q.Status().Short())
}

func TestNewGMPQuerierIsScopedAndHasNoAnswerYet(t *testing.T) {
	ref := gmpRef
	q := NewGMPQuerier(&ref)

	assert.Equal(t, ref.Matchers(), q.Matchers())
	require.NoError(t, prom.ValidMatchers(q.Matchers()))
	assert.True(t, strings.HasPrefix(q.Status().Source, "gmp "))
}

// The lookup of Application Default Credentials is pointed at a file of the
// test: the credentials of the machine are never read, and no token is asked.
func TestADCCredentials(t *testing.T) {
	t.Run("quota project", func(t *testing.T) {
		dir := t.TempDir()
		f := dir + "/adc.json"
		require.NoError(t, os.WriteFile(f, []byte(`{"type":"authorized_user","client_id":"id","client_secret":"s","refresh_token":"r","quota_project_id":"billing"}`), 0o600))
		t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", f)
		t.Setenv("HOME", dir)

		a, err := adcCreds(context.Background())

		require.NoError(t, err)
		assert.Equal(t, "billing", a.quota)
		assert.NotNil(t, a.ts)
	})

	t.Run("none", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", dir+"/missing.json")
		t.Setenv("HOME", dir)

		_, err := adcCreds(context.Background())

		var ge *GMPError
		require.ErrorAs(t, err, &ge)
		assert.Equal(t, GMPNoCredentials, ge.Kind)
		assert.Equal(t, "GMP: no Google credentials (run: gcloud auth application-default login)", ge.Error())
		assert.NotContains(t, err.Error(), dir)
	})
}
