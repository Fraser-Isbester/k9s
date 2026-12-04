// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster

import (
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// logEntry is a line of a pod log.
type logEntry struct {
	at   time.Time
	text string
}

// podLog is the log of a pod. Every container of the pod reads it.
type podLog struct {
	lines []logEntry
	// more is closed, and replaced, each time lines are appended.
	more chan struct{}
}

// AppendLog adds a line to the log of a pod. The line is stamped with at, which
// need not be near the time of the machine: clusters keep their own clocks. A
// pod with a log of its own is served that log, in place of the one static
// line every other pod answers with. Open follow streams get the line.
func (c *Cluster) AppendLog(ns, pod string, at time.Time, text string) {
	c.mx.Lock()
	defer c.mx.Unlock()

	k := key(ns, pod)
	pl, ok := c.logs[k]
	if !ok {
		pl = &podLog{more: make(chan struct{})}
		c.logs[k] = pl
	}
	pl.lines = append(pl.lines, logEntry{at: at.UTC(), text: text})
	close(pl.more)
	pl.more = make(chan struct{})
}

// DropLogStreams abruptly ends the open follow streams, as a network failure
// or a restarted node would. Clients that ask again are served as usual.
func (c *Cluster) DropLogStreams() {
	c.mx.Lock()
	defer c.mx.Unlock()

	close(c.logDrop)
	c.logDrop = make(chan struct{})
}

// logQuery is what a log request asks for.
type logQuery struct {
	follow, timestamps bool
	since              time.Time
	tail               int
}

func parseLogQuery(r *http.Request) (logQuery, error) {
	q := r.URL.Query()
	lq := logQuery{follow: q.Get("follow") == strTrue, timestamps: q.Get("timestamps") == strTrue, tail: -1}
	if s := q.Get("sinceTime"); s != "" {
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return lq, fmt.Errorf("bad sinceTime %q", s)
		}
		lq.since = t
	}
	if s := q.Get("sinceSeconds"); s != "" {
		secs, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return lq, fmt.Errorf("bad sinceSeconds %q", s)
		}
		lq.since = time.Now().Add(-time.Duration(secs) * time.Second)
	}
	if s := q.Get("tailLines"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 0 {
			return lq, fmt.Errorf("bad tailLines %q", s)
		}
		lq.tail = n
	}

	return lq, nil
}

// serveLog answers a log request. A pod without a log of its own is answered
// with a static line.
func (c *Cluster) serveLog(w http.ResponseWriter, r *http.Request, gvr schema.GroupVersionResource, ns, name string) {
	if _, ok := c.Get(gvr, ns, name); !ok {
		notFound(w, gvr, name)
		return
	}
	c.mx.Lock()
	pl, ok := c.logs[key(ns, name)]
	c.mx.Unlock()
	w.Header().Set("Content-Type", "text/plain")
	if !ok {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, logLine)

		return
	}
	lq, err := parseLogQuery(r)
	if err != nil {
		status(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
		return
	}

	c.mx.Lock()
	drop := c.logDrop
	var sent int
	if lq.tail >= 0 {
		// The tail is taken of the lines left once since is applied.
		var n int
		for _, l := range pl.lines {
			if !l.at.Before(lq.since) {
				n++
			}
		}
		skip := max(n-lq.tail, 0)
		for sent < len(pl.lines) && skip > 0 {
			if !pl.lines[sent].at.Before(lq.since) {
				skip--
			}
			sent++
		}
	}
	c.mx.Unlock()

	w.WriteHeader(http.StatusOK)
	fl, _ := w.(http.Flusher)
	for {
		c.mx.Lock()
		batch := append([]logEntry(nil), pl.lines[sent:]...)
		sent = len(pl.lines)
		more := pl.more
		c.mx.Unlock()

		var sb strings.Builder
		for _, l := range batch {
			if l.at.Before(lq.since) {
				continue
			}
			if lq.timestamps {
				sb.WriteString(l.at.Format(time.RFC3339Nano) + " ")
			}
			sb.WriteString(l.text + "\n")
		}
		if sb.Len() > 0 {
			_, _ = io.WriteString(w, sb.String())
		}
		if fl != nil {
			fl.Flush()
		}
		if !lq.follow {
			return
		}

		select {
		case <-more:
		case <-r.Context().Done():
			return
		case <-drop:
			// Ends the connection without finishing the response.
			panic(http.ErrAbortHandler)
		}
	}
}
