// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao_test

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/tview"
	"github.com/stretchr/testify/assert"
)

func TestLogItemEmpty(t *testing.T) {
	uu := map[string]struct {
		s string
		e bool
	}{
		"empty": {s: "", e: true},
		"full":  {s: "Testing 1,2,3..."},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			i := dao.NewLogItemFromString(u.s)
			assert.Equal(t, u.e, i.IsEmpty())
		})
	}
}

func TestLogItemRender(t *testing.T) {
	uu := map[string]struct {
		opts    dao.LogOptions
		cluster string
		log     string
		e       string
	}{
		"cluster-pod": {
			opts: dao.LogOptions{
				Path:            "blee/fred",
				Container:       "blee",
				SingleContainer: true,
			},
			cluster: "east",
			log:     fmt.Sprintf("%s %s\n", "2018-12-14T10:36:43.326972-07:00", "Testing 1,2,3..."),
			e:       "[yellow::]east/fred [yellow::b]blee[-::-] Testing 1,2,3...\n",
		},
		"cluster-pod-full": {
			opts: dao.LogOptions{
				Path:            "blee/fred",
				Container:       "blee",
				SingleContainer: true,
				ShowTimestamp:   true,
			},
			cluster: "east",
			log:     fmt.Sprintf("%s %s\n", "2018-12-14T10:36:43.326972-07:00", "Testing 1,2,3..."),
			e:       "[gray::b]2018-12-14T10:36:43.326972-07:00 [-::-][yellow::]east/fred [yellow::b]blee[-::-] Testing 1,2,3...\n",
		},
		"cluster-container": {
			opts:    dao.LogOptions{Container: "fred"},
			cluster: "east",
			log:     fmt.Sprintf("%s %s\n", "2018-12-14T10:36:43.326972-07:00", "Testing 1,2,3..."),
			e:       "[yellow::]east [yellow::b]fred[-::-] Testing 1,2,3...\n",
		},
		"cluster-only": {
			opts:    dao.LogOptions{},
			cluster: "east",
			log:     fmt.Sprintf("%s %s\n", "2018-12-14T10:36:43.326972-07:00", "Testing 1,2,3..."),
			e:       "[yellow::]east[-::] Testing 1,2,3...\n",
		},
		"cluster-escaped": {
			opts:    dao.LogOptions{},
			cluster: "[east]",
			log:     fmt.Sprintf("%s %s\n", "2018-12-14T10:36:43.326972-07:00", "Testing 1,2,3..."),
			e:       "[yellow::][east[][-::] Testing 1,2,3...\n",
		},
		"empty": {
			opts: dao.LogOptions{},
			log:  fmt.Sprintf("%s %s\n", "2018-12-14T10:36:43.326972-07:00", "Testing 1,2,3..."),
			e:    "Testing 1,2,3...\n",
		},
		"container": {
			opts: dao.LogOptions{
				Container: "fred",
			},
			log: fmt.Sprintf("%s %s\n", "2018-12-14T10:36:43.326972-07:00", "Testing 1,2,3..."),
			e:   "[yellow::b]fred[-::-] Testing 1,2,3...\n",
		},
		"pod": {
			opts: dao.LogOptions{
				Path:            "blee/fred",
				Container:       "blee",
				SingleContainer: true,
			},
			log: fmt.Sprintf("%s %s\n", "2018-12-14T10:36:43.326972-07:00", "Testing 1,2,3..."),
			e:   "[yellow::]fred [yellow::b]blee[-::-] Testing 1,2,3...\n",
		},
		"full": {
			opts: dao.LogOptions{
				Path:            "blee/fred",
				Container:       "blee",
				SingleContainer: true,
				ShowTimestamp:   true,
			},
			log: fmt.Sprintf("%s %s\n", "2018-12-14T10:36:43.326972-07:00", "Testing 1,2,3..."),
			e:   "[gray::b]2018-12-14T10:36:43.326972-07:00 [-::-][yellow::]fred [yellow::b]blee[-::-] Testing 1,2,3...\n",
		},
		"log-level": {
			opts: dao.LogOptions{
				Path:            "blee/fred",
				Container:       "",
				SingleContainer: false,
				ShowTimestamp:   false,
			},
			log: fmt.Sprintf("%s %s\n", "2018-12-14T10:36:43.326972-07:00", "2021-10-28T13:06:37Z [INFO] [blah-blah] Testing 1,2,3..."),
			e:   "[yellow::]fred[-::] 2021-10-28T13:06:37Z [INFO[] [blah-blah[] Testing 1,2,3...\n",
		},
		"escape": {
			opts: dao.LogOptions{
				Path:            "blee/fred",
				Container:       "",
				SingleContainer: false,
				ShowTimestamp:   false,
			},
			log: fmt.Sprintf("%s %s\n", "2018-12-14T10:36:43.326972-07:00", `{"foo":["bar"]} Server listening on: [::]:5000`),
			e:   `[yellow::]fred[-::] {"foo":["bar"[]} Server listening on: [::[]:5000` + "\n",
		},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			i := dao.NewLogItem([]byte(tview.Escape(u.log)))
			_, n := client.Namespaced(u.opts.Path)
			i.Pod, i.Container = n, u.opts.Container
			i.Cluster = u.cluster

			bb := bytes.NewBuffer(make([]byte, 0, i.Size()))
			i.Render("yellow", u.opts.ShowTimestamp, bb)
			assert.Equal(t, u.e, bb.String())
		})
	}
}

func TestLogItemID(t *testing.T) {
	uu := map[string]struct {
		item dao.LogItem
		want string
	}{
		"container":         {item: dao.LogItem{Container: "c"}, want: "c"},
		"pod":               {item: dao.LogItem{Pod: "p", Container: "c"}, want: "p"},
		"cluster-container": {item: dao.LogItem{Cluster: "east", Container: "c"}, want: "east/c"},
		"cluster-pod":       {item: dao.LogItem{Cluster: "east", Pod: "p", Container: "c"}, want: "east/p"},
	}
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, u.item.ID())
		})
	}

	east, west := dao.LogItem{Cluster: "east", Pod: "web"}, dao.LogItem{Cluster: "west", Pod: "web"}
	assert.NotEqual(t, east.ID(), west.ID())
	assert.Greater(t, east.Size(), (&dao.LogItem{Pod: "web"}).Size())
}

func TestLogItemItemsColorTellsClustersApart(t *testing.T) {
	ii := dao.NewLogItems()
	for _, c := range []string{"alpha", "beta", "gamma", "delta"} {
		ii.Add(&dao.LogItem{Cluster: c, Pod: "web", Container: "c", Bytes: []byte("ts line\n")})
	}
	var colors = map[string]struct{}{}
	for _, l := range ii.StrLines(0, false) {
		c, _, _ := strings.Cut(l, "::]")
		colors[c] = struct{}{}
	}
	assert.Greater(t, len(colors), 1, "same named pods of different clusters share a color")
}

func TestLogOptionsCluster(t *testing.T) {
	o := dao.LogOptions{Path: "blee/fred", Container: "c", Cluster: "east", MultiPods: true, Resume: dao.NewResume()}

	c := o.Clone()
	assert.Equal(t, "east", c.Cluster)
	assert.Same(t, o.Resume, c.Resume)
	assert.Equal(t, dao.StreamID{Cluster: "east", Pod: "fred", Container: "c"}, c.StreamID())

	item := o.ToLogItem([]byte("ts line\n"))
	assert.Equal(t, "east", item.Cluster)
	assert.Equal(t, o.StreamID(), item.Stream())
	assert.Equal(t, "east", o.ToErrLogItem(errors.New("boom")).Cluster)

	single := dao.LogOptions{Path: "blee/fred", Container: "c"}
	assert.Empty(t, single.ToLogItem([]byte("ts line\n")).Cluster)
	assert.Empty(t, single.ToErrLogItem(errors.New("boom")).Cluster)
}

func TestLogOptionsResumeIsPerStream(t *testing.T) {
	r := dao.NewResume()
	r.Set(dao.StreamID{Cluster: "east", Container: "c"}, "2024-01-01T10:00:00Z")
	r.Set(dao.StreamID{Cluster: "west", Container: "c"}, "2024-01-01T10:30:00Z")

	east := dao.LogOptions{Cluster: "east", Container: "c", Resume: r}
	west := dao.LogOptions{Cluster: "west", Container: "c", Resume: r}
	other := dao.LogOptions{Cluster: "north", Container: "c", Resume: r}

	assert.Equal(t, time.Date(2024, 1, 1, 10, 0, 1, 0, time.UTC), east.ToPodLogOptions().SinceTime.UTC())
	assert.Equal(t, time.Date(2024, 1, 1, 10, 30, 1, 0, time.UTC), west.ToPodLogOptions().SinceTime.UTC())
	assert.Nil(t, other.ToPodLogOptions().SinceTime)

	// What one shared since time did: every stream was asked from the last
	// line of whichever stream spoke last.
	shared := dao.LogOptions{Cluster: "east", Container: "c", SinceTime: "2024-01-01T10:30:00Z"}
	assert.True(t, shared.ToPodLogOptions().SinceTime.After(east.ToPodLogOptions().SinceTime.Time))
}

func BenchmarkLogItemRenderTS(b *testing.B) {
	s := []byte(fmt.Sprintf("%s %s\n", "2018-12-14T10:36:43.326972-07:00", "Testing 1,2,3..."))
	i := dao.NewLogItem(s)
	i.Pod, i.Container = "fred", "blee"

	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		bb := bytes.NewBuffer(make([]byte, 0, i.Size()))
		i.Render("yellow", true, bb)
	}
}

func BenchmarkLogItemRenderNoTS(b *testing.B) {
	s := []byte(fmt.Sprintf("%s %s\n", "2018-12-14T10:36:43.326972-07:00", "Testing 1,2,3..."))
	i := dao.NewLogItem(s)
	i.Pod, i.Container = "fred", "blee"

	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		bb := bytes.NewBuffer(make([]byte, 0, i.Size()))
		i.Render("yellow", false, bb)
	}
}

func TestLogItemClusterColor(t *testing.T) {
	uu := map[string]struct {
		item dao.LogItem
		e    string
	}{
		"cluster-pod": {
			item: dao.LogItem{Cluster: "east", ClusterColor: "#ffa500", Pod: "fred", Container: "blee", SingleContainer: true, Bytes: []byte("ts line\n")},
			e:    "[#ffa500::]east[yellow::]/fred[-::] line\n",
		},
		"cluster-only": {
			item: dao.LogItem{Cluster: "east", ClusterColor: "#ffa500", Bytes: []byte("ts line\n")},
			e:    "[#ffa500::]east[-::] line\n",
		},
		"no-color-is-the-stream-color": {
			item: dao.LogItem{Cluster: "east", Pod: "fred", Container: "blee", SingleContainer: true, Bytes: []byte("ts line\n")},
			e:    "[yellow::]east/fred[-::] line\n",
		},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			var bb bytes.Buffer
			u.item.Render("yellow", false, &bb)
			assert.Equal(t, u.e, bb.String())
		})
	}
}

func TestLogOptionsClusterColor(t *testing.T) {
	o := dao.LogOptions{Path: "blee/fred", Container: "c", Cluster: "east", ClusterColor: "#ffa500"}

	assert.Equal(t, "#ffa500", o.Clone().ClusterColor)
	assert.Equal(t, "#ffa500", o.ToLogItem([]byte("ts line\n")).ClusterColor)
	assert.Equal(t, "#ffa500", o.ToErrLogItem(errors.New("boom")).ClusterColor)
}
