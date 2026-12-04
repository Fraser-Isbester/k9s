// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/require"
)

// BenchmarkFleetEvent is the cost of showing a change in one cluster of a
// watched fleet, from the change to the table that holds it.
func BenchmarkFleetEvent(b *testing.B) {
	for _, n := range []int{3, 20} {
		b.Run(fmt.Sprintf("%dclusters/1changed", n), func(b *testing.B) {
			const pods = 1000
			names := make([]string, n)
			for i := range n {
				names[i] = fmt.Sprintf("c%02d", i)
			}
			e := newBenchEnv(b, names...)
			for i, c := range e.cc {
				ps := fakecluster.GenPods(pods, 10, int64(i+1))
				for _, p := range ps {
					p.SetName(names[i] + "-" + p.GetName())
				}
				c.Add(ps...)
			}
			changed := e.cc[0]
			victim := fakecluster.GenPods(1, 10, 1)[0]
			victim.SetName(names[0] + "-" + victim.GetName())
			id := client.ClusterFQN(names[0], victim.GetNamespace()+"/"+victim.GetName())

			ta := model.NewTable(client.PodGVR)
			ta.SetNamespace(client.NamespaceAll)
			ta.SetFanoutTimings(time.Minute, time.Minute)
			ta.SetRefreshRate(time.Hour)
			l := newSnapListener()
			ta.AddListener(l)
			ctx, cancel := context.WithCancel(e.ctx())
			defer cancel()
			waitRows(ctx, b, ta, n*pods)
			require.NoError(b, ta.Watch(ctx))
			time.Sleep(time.Second)

			sig := func() string {
				d := l.last.Load()
				if d == nil {
					return ""
				}
				re, ok := d.FindRow(id)
				if !ok {
					return ""
				}

				return strings.Join(re.Row.Fields, "|")
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				was := sig()
				fakecluster.MutatePod(victim, i+1)
				changed.Update(victim)
				require.Eventually(b, func() bool { return sig() != was }, time.Minute, time.Millisecond)
			}
		})
	}
}
