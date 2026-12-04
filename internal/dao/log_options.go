// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"fmt"
	"time"

	"github.com/derailed/k9s/internal/client"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// LogOptions represents logger options.
type LogOptions struct {
	CreateDuration time.Duration
	Path           string
	// Cluster is the display name of the cluster the path lives in. It is
	// blank unless logs of several clusters are tailed together.
	Cluster string
	// ClusterColor is the color the cluster is shown in, a tview color. It is
	// blank if the cluster has none.
	ClusterColor     string
	Container        string
	DefaultContainer string
	SinceTime        string
	Lines            int64
	SinceSeconds     int64
	Head             bool
	Previous         bool
	SingleContainer  bool
	MultiPods        bool
	ShowTimestamp    bool
	AllContainers    bool
	LogBufferSize    int
	// Resume tells where each stream left off. It is shared by clones.
	Resume *Resume
}

// Info returns the option pod and container info.
func (o *LogOptions) Info() string {
	if o.Container != "" {
		return fmt.Sprintf("%s (%s)", o.Path, o.Container)
	}

	return o.Path
}

// Clone clones options.
func (o *LogOptions) Clone() *LogOptions {
	return &LogOptions{
		Path:             o.Path,
		Cluster:          o.Cluster,
		ClusterColor:     o.ClusterColor,
		Resume:           o.Resume,
		Container:        o.Container,
		DefaultContainer: o.DefaultContainer,
		Lines:            o.Lines,
		Previous:         o.Previous,
		Head:             o.Head,
		SingleContainer:  o.SingleContainer,
		MultiPods:        o.MultiPods,
		ShowTimestamp:    o.ShowTimestamp,
		SinceTime:        o.SinceTime,
		SinceSeconds:     o.SinceSeconds,
		AllContainers:    o.AllContainers,
		LogBufferSize:    o.LogBufferSize,
	}
}

// HasContainer checks if a container is present.
func (o *LogOptions) HasContainer() bool {
	return o.Container != ""
}

// ToggleAllContainers toggles single or all-containers if possible.
func (o *LogOptions) ToggleAllContainers() {
	if o.SingleContainer {
		return
	}
	o.AllContainers = !o.AllContainers
	if o.AllContainers {
		o.DefaultContainer, o.Container = o.Container, ""
		return
	}

	if o.DefaultContainer != "" {
		o.Container = o.DefaultContainer
	}
}

// ToPodLogOptions returns pod log options.
func (o *LogOptions) ToPodLogOptions() *v1.PodLogOptions {
	opts := v1.PodLogOptions{
		Follow:     true,
		Timestamps: true,
		Container:  o.Container,
		Previous:   o.Previous,
		TailLines:  &o.Lines,
	}
	if o.Head {
		var maxBytes int64 = 5000
		opts.Follow = false
		opts.TailLines, opts.SinceSeconds, opts.SinceTime = nil, nil, nil
		opts.LimitBytes = &maxBytes
		return &opts
	}
	if o.SinceSeconds < 0 {
		return &opts
	}

	if o.SinceSeconds != 0 {
		opts.SinceSeconds, opts.SinceTime = &o.SinceSeconds, nil
		return &opts
	}

	since := o.SinceTime
	if o.Resume != nil {
		if ts := o.Resume.Get(o.StreamID()); ts != "" {
			since = ts
		}
	}
	if since == "" {
		return &opts
	}
	if t, err := time.Parse(time.RFC3339, since); err == nil {
		opts.SinceTime = &metav1.Time{Time: t.Add(time.Second)}
	}

	return &opts
}

// ToLogItem add a log header to display po/co information along with the log message.
func (o *LogOptions) ToLogItem(bytes []byte) *LogItem {
	item := NewLogItem(bytes)
	if len(bytes) == 0 {
		return item
	}
	item.Cluster, item.ClusterColor = o.Cluster, o.ClusterColor
	item.SingleContainer = o.SingleContainer
	if item.SingleContainer {
		item.Container = o.Container
	}
	if o.MultiPods {
		_, pod := client.Namespaced(o.Path)
		item.Pod, item.Container = pod, o.Container
	} else {
		item.Container = o.Container
	}

	return item
}

// StreamID returns the identity of the stream the options read.
func (o *LogOptions) StreamID() StreamID {
	id := StreamID{Cluster: o.Cluster, Container: o.Container}
	if o.MultiPods {
		_, id.Pod = client.Namespaced(o.Path)
	}

	return id
}

// ToErrLogItem returns an error line of the stream.
func (o *LogOptions) ToErrLogItem(err error) *LogItem {
	item := NewErrLogItem(err)
	item.Cluster, item.ClusterColor = o.Cluster, o.ClusterColor

	return item
}

// NewInfoLogItem returns an informational line.
func NewInfoLogItem(msg string) *LogItem {
	t := time.Now().UTC().Format(time.RFC3339Nano)

	return NewLogItem([]byte(fmt.Sprintf("%s [gray::i]%s[-::-]\n", t, msg)))
}

// NewErrLogItem returns an error line.
func NewErrLogItem(err error) *LogItem {
	t := time.Now().UTC().Format(time.RFC3339Nano)
	item := NewLogItem([]byte(fmt.Sprintf("%s [orange::b]%s[::-]\n", t, err)))
	item.IsError = true

	return item
}
