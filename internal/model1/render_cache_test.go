// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/duration"
)

// ageRenderer renders the name and the age of an object.
type ageRenderer struct{}

func (*ageRenderer) IsGeneric() bool                    { return false }
func (*ageRenderer) SetViewSetting(*config.ViewSetting) {}
func (*ageRenderer) ColorerFunc() ColorerFunc           { return nil }
func (*ageRenderer) Healthy(context.Context, any) error { return nil }
func (*ageRenderer) Header(string) Header {
	return Header{
		HeaderColumn{Name: "NAME"},
		HeaderColumn{Name: "AGE", Attrs: Attrs{Time: true}},
	}
}

func (*ageRenderer) Render(o any, _ string, row *Row) error {
	u := o.(*unstructured.Unstructured)
	created := u.GetCreationTimestamp()
	row.ID = client.FQN(u.GetNamespace(), u.GetName())
	row.Fields = Fields{u.GetName(), duration.HumanDuration(clock.Sub(created.Time))}
	row.Age = created.Time

	return nil
}

// clock is the time ageRenderer renders at.
var clock time.Time

func pod(name, rv string, created time.Time) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{}}
	u.SetName(name)
	u.SetNamespace("ns")
	u.SetResourceVersion(rv)
	u.SetCreationTimestamp(metav1.NewTime(created))

	return u
}

func TestAgeExpiryProperty(t *testing.T) {
	base := time.Date(2024, 3, 1, 12, 0, 0, 0, time.UTC)
	ages := []time.Duration{
		0, time.Second, 59 * time.Second, 119 * time.Second, 9*time.Minute + 59*time.Second,
		10 * time.Minute, 3*time.Hour + 17*time.Minute, 7*time.Hour + 59*time.Minute,
		8 * time.Hour, 47 * time.Hour, 7*24*time.Hour + 5*time.Hour, 8 * 24 * time.Hour,
		400 * 24 * time.Hour, 8*365*24*time.Hour + 24*time.Hour, 9 * 365 * 24 * time.Hour,
	}
	offsets := []time.Duration{0, 1, 333 * time.Millisecond, 999 * time.Millisecond, 17 * time.Second}

	for _, a := range ages {
		for _, off := range offsets {
			created := base.Add(-a).Add(-off)
			text := duration.HumanDuration(base.Sub(created))
			exp := AgeExpiry(created, base)
			require.True(t, exp.After(base), "age %s+%s expires at %s", a, off, exp)

			// Nothing changes before the expiry...
			for _, probe := range []time.Time{base, exp.Add(-time.Nanosecond), exp.Add(-(exp.Sub(base)) / 2)} {
				assert.Equal(t, text, duration.HumanDuration(probe.Sub(created)), "age %s+%s at %s", a, off, probe)
			}
			// ...and the text reads differently at it, or the expiry is early.
			if got := duration.HumanDuration(exp.Sub(created)); got == text {
				assert.LessOrEqual(t, exp.Sub(base), ageUnit(base.Sub(created)), "age %s+%s", a, off)
			}
		}
	}
	assert.True(t, AgeExpiry(time.Time{}, base).IsZero())
	assert.True(t, AgeExpiry(base.Add(time.Hour), base).After(base))
}

func TestAgeExpiryNeverLate(t *testing.T) {
	base := time.Date(2024, 3, 1, 12, 0, 0, 0, time.UTC)
	for s := time.Duration(0); s < 3*24*time.Hour; s += 7*time.Second + 123*time.Millisecond {
		created := base.Add(-s)
		text := duration.HumanDuration(base.Sub(created))
		exp := AgeExpiry(created, base)
		// Sample the whole span before the expiry: the text must not change.
		for p := base; p.Before(exp); p = p.Add(exp.Sub(base)/4 + 1) {
			require.Equal(t, text, duration.HumanDuration(p.Sub(created)), "created %s probe %s", s, p)
		}
	}
}

func TestHydrateCachedReusesFreshRows(t *testing.T) {
	now := time.Date(2024, 3, 1, 12, 0, 0, 0, time.UTC)
	clock = now
	r := new(ageRenderer)
	c := NewRenderCache()
	oo := []runtime.Object{
		pod("a", "1", now.Add(-3*time.Hour)),
		pod("b", "1", now.Add(-30*time.Second)),
	}

	rows := make(Rows, 2)
	n, err := HydrateCached("", oo, rows, r, c, now, time.Second)
	require.NoError(t, err)
	assert.Equal(t, 2, n)

	// Same versions, a moment later: nothing is rendered again.
	n, err = HydrateCached("", oo, make(Rows, 2), r, c, now.Add(500*time.Millisecond), time.Second)
	require.NoError(t, err)
	assert.Zero(t, n)

	// The age of b reads differently a minute on, the one of a does not.
	later := now.Add(31 * time.Second)
	clock = later
	rows = make(Rows, 2)
	n, err = HydrateCached("", oo, rows, r, c, later, time.Second)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, "3h", rows[0].Fields[1])
	assert.Equal(t, "61s", rows[1].Fields[1])

	// A new version of a renders again.
	oo[0] = pod("a", "2", now.Add(-3*time.Hour))
	n, err = HydrateCached("", oo, make(Rows, 2), r, c, later, time.Second)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
}

func TestHydrateCachedDropsDeletedAndInvalidates(t *testing.T) {
	now := time.Now()
	clock = now
	r := new(ageRenderer)
	c := NewRenderCache()
	oo := []runtime.Object{pod("a", "1", now.Add(-time.Hour)), pod("b", "1", now.Add(-time.Hour))}

	_, err := HydrateCached("", oo, make(Rows, 2), r, c, now, time.Second)
	require.NoError(t, err)
	assert.Equal(t, 2, c.Len())

	_, err = HydrateCached("", oo[:1], make(Rows, 1), r, c, now, time.Second)
	require.NoError(t, err)
	assert.Equal(t, 1, c.Len())

	c.Invalidate()
	n, err := HydrateCached("", oo[:1], make(Rows, 1), r, c, now, time.Second)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
}

func TestHydrateCachedSkipsObjectsWithoutVersion(t *testing.T) {
	now := time.Now()
	clock = now
	r := new(ageRenderer)
	c := NewRenderCache()
	oo := []runtime.Object{pod("a", "", now.Add(-time.Hour))}

	for range 2 {
		n, err := HydrateCached("", oo, make(Rows, 1), r, c, now, time.Second)
		require.NoError(t, err)
		assert.Equal(t, 1, n)
	}
	assert.Zero(t, c.Len())
}

func TestHydrateCachedNilCache(t *testing.T) {
	now := time.Now()
	clock = now
	r := new(ageRenderer)
	rows := make(Rows, 1)
	n, err := HydrateCached("", []runtime.Object{pod("a", "1", now)}, rows, r, nil, now, 0)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, "ns/a", rows[0].ID)
}

// TestHydrateCachedEqualsHydrate walks a clock and checks that the cache never
// shows anything a plain render would not.
func TestHydrateCachedEqualsHydrate(t *testing.T) {
	start := time.Date(2024, 3, 1, 12, 0, 0, 0, time.UTC)
	var oo []runtime.Object
	for i, a := range []time.Duration{3 * time.Second, 59 * time.Second, 9 * time.Minute, 3 * time.Hour, 7*time.Hour + 59*time.Minute, 50 * time.Hour} {
		oo = append(oo, pod("p"+strconv.Itoa(i), "1", start.Add(-a)))
	}
	r := new(ageRenderer)
	c := NewRenderCache()
	for now := start; now.Before(start.Add(3 * time.Hour)); now = now.Add(1500 * time.Millisecond) {
		clock = now
		got := make(Rows, len(oo))
		_, err := HydrateCached("", oo, got, r, c, now, time.Second)
		require.NoError(t, err)

		want := make(Rows, len(oo))
		require.NoError(t, Hydrate("", oo, want, r))
		for i := range want {
			if got[i].Fields[1] == want[i].Fields[1] {
				continue
			}
			// A cached row may lag by the floor, never by more.
			prev := make(Rows, 1)
			clock = now.Add(-time.Second)
			require.NoError(t, Hydrate("", oo[i:i+1], prev, r))
			require.Equal(t, prev[0].Fields[1], got[i].Fields[1], "row %d at %s", i, now)
			clock = now
		}
	}
}
