// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// bindContexts configures a Prometheus source and binds the given contexts to it.
func bindContexts(a *App, ctxs ...string) {
	m := &config.Metrics{
		Sources: map[string]*config.MetricsSource{
			"p": {Service: &config.PromService{Namespace: "monitoring", Name: "prometheus", Port: "9090"}, Matchers: `cluster="${context}"`},
		},
		Contexts: map[string]*data.MetricsBinding{},
	}
	for _, c := range ctxs {
		m.Contexts[c] = &data.MetricsBinding{Source: "p"}
	}
	a.Config.K9s.Metrics = m
}

func specOf(t *testing.T, a *App, name string) *client.MetricsSpec {
	t.Helper()

	s, ok := a.Fleet().Get(fleet.ClusterName(name))
	require.True(t, ok, name)
	require.NotNil(t, s.Conn(), name)

	return s.Conn().Config().MetricsSpec()
}

func TestMetricsSpecsAreBoundAtDial(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	a := e.app
	bindContexts(a, "alpha", "beta")
	a.applyMetricsSpecs()

	e.dial(t)

	for _, n := range []string{"alpha", "beta"} {
		s := specOf(t, a, n)
		require.NotNil(t, s, n)
		assert.Equal(t, `cluster="`+n+`"`, s.Matchers, "each member is bound for its own context")
		assert.Equal(t, "monitoring/prometheus:9090", s.Service.String())
	}
	assert.Nil(t, specOf(t, a, "gamma"), "an unbound member keeps metrics-server")
	assert.Same(t, a.Conn().Config().MetricsSpec(), specOf(t, a, "alpha"), "the current context is bound too")
	assert.False(t, client.DialMetrics(a.Conn()).Status().Default)
	assert.True(t, client.DialMetrics(a.Fleet().Sessions()[2].Conn()).Status().Default)
}

func TestMetricsSpecForAMemberAddedLater(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma")
	a := e.app
	bindContexts(a, "gamma")

	require.NoError(t, adjust(t, a, "+gamma"))
	waitReady(t, a, 2)

	s := specOf(t, a, "gamma")
	require.NotNil(t, s, "a member added later gets its source")
	assert.Equal(t, `cluster="gamma"`, s.Matchers)
	assert.Nil(t, specOf(t, a, "alpha"))
}

func TestMetricsSpecOfTheNewCurrentContext(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	a := e.app
	bindContexts(a, "beta")
	a.applyMetricsSpecs()
	e.dial(t)
	beta := specOf(t, a, "beta")
	require.NotNil(t, beta)
	mx := client.DialMetrics(a.Fleet().Sessions()[1].Conn())

	require.NoError(t, adjust(t, a, "-alpha"))

	assert.Equal(t, "beta", a.Config.ActiveContextName())
	assert.Same(t, beta, a.Conn().Config().MetricsSpec(), "the new current context keeps its source")
	assert.Same(t, mx, client.DialMetrics(a.Conn()), "and the source's cache: the session's connection is reused")
	assert.Nil(t, specOf(t, a, "gamma"), "the other member stays unbound")
}

func TestMetricsSpecOfAContextSwitch(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta")
	a := e.app
	bindContexts(a, "beta")

	_, err := a.swapConnection("beta")
	require.NoError(t, err)

	s := a.Conn().Config().MetricsSpec()
	require.NotNil(t, s)
	assert.Equal(t, `cluster="beta"`, s.Matchers)

	_, err = a.swapConnection("alpha")
	require.NoError(t, err)
	assert.Nil(t, a.Conn().Config().MetricsSpec(), "the next context does not inherit the source")
}

func TestFleetBindingFollowsTheNamedFleet(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	a := e.app
	a.Config.K9s.Metrics = &config.Metrics{Sources: map[string]*config.MetricsSource{
		"p": {URL: "https://prom.example.com"},
	}}
	a.Config.K9s.Fleets = map[string]*config.Fleet{
		"prod": {Contexts: []string{"alpha", "beta"}, Metrics: &data.MetricsBinding{Source: "p"}},
	}
	sel := a.Config.FleetSelection()
	sel.Name = "prod"
	a.Config.SetFleetSelection(sel)
	e.dial(t)
	a.applyMetricsSpecs()

	require.NotNil(t, specOf(t, a, "alpha"))
	require.NotNil(t, specOf(t, a, "beta"))

	// Leaving the fleet by name takes the binding away from the members that stay.
	require.NoError(t, adjust(t, a, "-beta"))
	assert.Nil(t, specOf(t, a, "alpha"), "no longer the named fleet")
}

func TestBindMetricsKeepsTheSourceOfAnUnchangedSpec(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	a := e.app
	bindContexts(a, "alpha")

	a.applyMetricsSpecs()
	first := a.Conn().Config().MetricsSpec()
	mx := client.DialMetrics(a.Conn())
	require.NotNil(t, first)

	a.applyMetricsSpecs()

	assert.Same(t, first, a.Conn().Config().MetricsSpec())
	assert.Same(t, mx, client.DialMetrics(a.Conn()), "what the source cached is kept")
}

func TestNothingConfiguredBindsNothing(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	a := e.app
	e.dial(t)

	a.applyMetricsSpecs()

	assert.Nil(t, specOf(t, a, "alpha"))
	assert.Nil(t, specOf(t, a, "beta"))
	st := client.DialMetrics(a.Conn()).Status()
	assert.True(t, st.Default)
	assert.Equal(t, client.MetricsOK, st.State)
	assert.Zero(t, e.clusters["alpha"].RequestCount("/api/v1/namespaces/monitoring/services/"), "no Prometheus request")
}
