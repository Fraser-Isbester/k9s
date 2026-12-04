// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"bytes"
	"sync"

	"github.com/derailed/tview"
)

// LogChan represents a channel for logs.
type LogChan chan *LogItem

var ItemEOF = new(LogItem)

// LogItem represents a container log line.
type LogItem struct {
	// Cluster is the display name of the cluster the line comes from. It is
	// blank unless the logs of several clusters are tailed together.
	Cluster string
	// ClusterColor is the color the cluster is shown in, if it has one.
	ClusterColor    string
	Pod, Container  string
	SingleContainer bool
	Bytes           []byte
	IsError         bool
}

// NewLogItem returns a new item.
func NewLogItem(bb []byte) *LogItem {
	return &LogItem{
		Bytes: bb,
	}
}

// NewLogItemFromString returns a new item.
func NewLogItemFromString(s string) *LogItem {
	return &LogItem{
		Bytes: []byte(s),
	}
}

// ID returns pod and or container based id. The cluster is part of it, so the
// same pod name in two clusters is not given the same color.
func (l *LogItem) ID() string {
	id := l.Container
	if l.Pod != "" {
		id = l.Pod
	}
	if l.Cluster != "" {
		return l.Cluster + "/" + id
	}

	return id
}

// Stream returns the identity of the stream the line was read from.
func (l *LogItem) Stream() StreamID {
	return StreamID{Cluster: l.Cluster, Pod: l.Pod, Container: l.Container}
}

// GetTimestamp fetch log lime timestamp
func (l *LogItem) GetTimestamp() string {
	index := bytes.Index(l.Bytes, []byte{' '})
	if index < 0 {
		return ""
	}
	return string(l.Bytes[:index])
}

// Info returns pod and container information.
func (l *LogItem) Info() string {
	return l.Pod + "::" + l.Container
}

// IsEmpty checks if the entry is empty.
func (l *LogItem) IsEmpty() bool {
	return len(l.Bytes) == 0
}

// Size returns the size of the item.
func (l *LogItem) Size() int {
	return 100 + len(l.Bytes) + len(l.Cluster) + len(l.Pod) + len(l.Container)
}

// Render returns a log line as string.
func (l *LogItem) Render(paint string, showTime bool, bb *bytes.Buffer) {
	index := bytes.Index(l.Bytes, []byte{' '})
	if showTime && index > 0 {
		bb.WriteString("[gray::b]")
		bb.Write(l.Bytes[:index])
		bb.WriteString(" ")
		if l := 30 - len(l.Bytes[:index]); l > 0 {
			bb.Write(bytes.Repeat([]byte{' '}, l))
		}
		bb.WriteString("[-::-]")
	}

	prefixed := l.Pod != "" || l.Cluster != ""
	if l.Cluster != "" {
		// The cluster is told by its own color, if it has one, and the pod by its.
		clr := paint
		if l.ClusterColor != "" {
			clr = l.ClusterColor
		}
		bb.WriteString("[" + clr + "::]" + tview.Escape(l.Cluster))
		if l.Pod != "" {
			if l.ClusterColor != "" {
				bb.WriteString("[" + paint + "::]")
			}
			bb.WriteString("/")
		}
	}
	if l.Pod != "" {
		if l.Cluster == "" {
			bb.WriteString("[" + paint + "::]")
		}
		bb.WriteString(l.Pod)
	}

	if !l.SingleContainer && l.Container != "" {
		if prefixed {
			bb.WriteString(" ")
		}
		bb.WriteString("[" + paint + "::b]" + l.Container + "[-::-] ")
	} else if prefixed {
		bb.WriteString("[-::] ")
	}

	if index > 0 {
		bb.Write(l.Bytes[index+1:])
	} else {
		bb.Write(l.Bytes)
	}
}

// StreamID identifies one log stream: a container of a pod of a cluster. The
// pod is only known for lines of several pods.
type StreamID struct {
	Cluster, Pod, Container string
}

// Resume tracks the timestamp of the last line read from each stream, so a
// restarted stream picks up after its own last line. Clusters don't share a
// clock: a single timestamp for every stream would skip or repeat lines.
type Resume struct {
	mx   sync.RWMutex
	seen map[StreamID]string
}

// NewResume returns an empty tracker.
func NewResume() *Resume {
	return &Resume{seen: make(map[StreamID]string)}
}

// Set records the timestamp of the last line of a stream.
func (r *Resume) Set(id StreamID, ts string) {
	r.mx.Lock()
	defer r.mx.Unlock()

	r.seen[id] = ts
}

// Get returns the timestamp of the last line of a stream, if any.
func (r *Resume) Get(id StreamID) string {
	r.mx.RLock()
	defer r.mx.RUnlock()

	return r.seen[id]
}
