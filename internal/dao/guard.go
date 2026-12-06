// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"strings"

	"github.com/derailed/k9s/internal/client"
)

// ErrWrongCluster is returned when a path names another cluster than the one a
// factory is bound to.
var ErrWrongCluster = client.ErrWrongCluster

// LocalPath checks a possibly cluster qualified path against the factory's
// cluster and returns the unqualified path. The factory's cluster is the active
// context of its connection.
func LocalPath(f Factory, path string) (string, error) {
	if err := client.RejectGroup(path); err != nil {
		return path, err
	}
	if !strings.Contains(path, client.ClusterSep) {
		return path, nil
	}
	var conn client.Connection
	if f != nil {
		conn = f.Client()
	}

	return client.LocalPath(conn, path)
}

// local checks a path against the cluster the resource is bound to.
func (n *NonResource) local(path string) (string, error) {
	return LocalPath(n.getFactory(), path)
}
