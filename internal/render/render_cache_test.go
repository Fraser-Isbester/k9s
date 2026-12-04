// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render_test

import (
	"testing"
	"time"

	cfg "github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/duration"
)

func TestPodExpiresOnAgeAndRestart(t *testing.T) {
	now := time.Now()
	pod := fakecluster.GenPods(1, 1, 1)[0]
	pod.SetCreationTimestamp(metav1.NewTime(now.Add(-30 * time.Second)))
	pwm := &render.PodWithMetrics{Raw: pod}

	r := render.NewPod()
	exp := r.Expires(pwm, now)
	require.True(t, exp.After(now))
	assert.LessOrEqual(t, exp.Sub(now), time.Second)

	var before model1.Row
	require.NoError(t, r.Render(pwm, "", &before))
	assert.Equal(t, duration.HumanDuration(time.Since(before.Age)), before.Fields[ageIdx(t, r)])

	// A pod with custom columns can show anything: it is volatile.
	r.SetViewSetting(&cfg.ViewSetting{Columns: []string{"NAME", "AGE:.metadata.creationTimestamp"}})
	assert.False(t, r.Expires(pwm, now).After(now))
}

func ageIdx(t *testing.T, r model1.Renderer) int {
	t.Helper()

	i, ok := r.Header("").IndexOf("AGE", true)
	require.True(t, ok)

	return i
}

func TestJobAndCronJobExpire(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name string
		fix  string
		r    interface {
			Expires(any, time.Time) time.Time
		}
	}{
		{"job", "job", render.Job{}},
		{"cronjob", "cj", render.CronJob{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := load(t, tc.fix)
			o.SetCreationTimestamp(metav1.NewTime(now.Add(-90 * time.Minute)))
			exp := tc.r.Expires(o, now)
			require.True(t, exp.After(now))
			assert.LessOrEqual(t, exp.Sub(now), time.Minute)
			assert.False(t, tc.r.Expires("not an object", now).After(now))
		})
	}
}
