// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster

import (
	"io"
	"net/http"
	"strings"
)

const (
	subPortForward = "portforward"

	// spdyUpgraded answers a SPDY upgrade of a port-forward request.
	spdyUpgraded = "HTTP/1.1 101 Switching Protocols\r\n" +
		"Connection: Upgrade\r\n" +
		"Upgrade: SPDY/3.1\r\n" +
		"X-Stream-Protocol-Version: portforward.k8s.io\r\n\r\n"
)

// servePortForward accepts the SPDY upgrade of a port-forward request, and
// holds the connection open until the client hangs up or the cluster closes. It
// serves no stream: that is enough for a client to be forwarding, and for the
// tests to tell which cluster it dialed. Websocket tunneling is not offered:
// clients that try it first must be told not to (KUBECTL_PORT_FORWARD_WEBSOCKETS=false).
func (c *Cluster) servePortForward(w http.ResponseWriter, r *http.Request) {
	hj, ok := w.(http.Hijacker)
	if !ok || r.Method != http.MethodPost || !strings.EqualFold(r.Header.Get("Upgrade"), "SPDY/3.1") {
		http.Error(w, "port-forward needs a SPDY upgrade", http.StatusBadRequest)
		return
	}
	conn, _, err := hj.Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, spdyUpgraded); err != nil {
		return
	}

	hungUp := make(chan struct{})
	go func() {
		defer close(hungUp)
		_, _ = io.Copy(io.Discard, conn)
	}()
	select {
	case <-hungUp:
	case <-c.closed:
	}
}
