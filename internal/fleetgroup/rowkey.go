// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fleetgroup

import "github.com/derailed/k9s/internal/client"

// RowKind distinguishes a single-cluster row from a cross-cluster grouped row.
type RowKind uint8

const (
	// RowKindSingle identifies a row belonging to a specific cluster.
	RowKindSingle RowKind = iota
	// RowKindGroup identifies a row folded across multiple clusters.
	RowKindGroup
)

// RowKey is a strongly-typed, comparable value key for a row in a fleet table,
// replacing ad-hoc string-encoded ClusterFQN / GroupFQN parsing.
type RowKey struct {
	Kind    RowKind
	Cluster string // empty for RowKindGroup
	NS      string // empty for cluster-scoped resources
	Name    string
}

// SingleRowKey constructs a RowKey for an object on a specific cluster.
func SingleRowKey(cluster, ns, name string) RowKey {
	return RowKey{
		Kind:    RowKindSingle,
		Cluster: cluster,
		NS:      ns,
		Name:    name,
	}
}

// GroupRowKey constructs a RowKey for a grouped object across clusters.
func GroupRowKey(ns, name string) RowKey {
	return RowKey{
		Kind: RowKindGroup,
		NS:   ns,
		Name: name,
	}
}

// ParseRowKey parses a string-encoded row ID (GroupFQN, ClusterFQN, or plain FQN)
// into a strongly-typed RowKey.
func ParseRowKey(id string) RowKey {
	if client.IsGroupFQN(id) {
		ns, name := client.Namespaced(client.GroupPath(id))
		return GroupRowKey(ns, name)
	}
	cluster, path := client.SplitClusterFQN(id)
	ns, name := client.Namespaced(path)

	return SingleRowKey(cluster, ns, name)
}

// GroupKey returns the cross-cluster object Key (namespace + name).
func (k RowKey) GroupKey() Key {
	return Key{NS: k.NS, Name: k.Name}
}

// IsGroup reports whether this key represents a grouped row.
func (k RowKey) IsGroup() bool {
	return k.Kind == RowKindGroup
}

// FQN returns the plain namespace/name (or name) path without cluster or group prefix.
func (k RowKey) FQN() string {
	return client.FQN(k.NS, k.Name)
}

// String encodes the RowKey back to a model1.Row.ID string (GroupFQN, ClusterFQN, or plain FQN).
func (k RowKey) String() string {
	fqn := k.FQN()
	if k.Kind == RowKindGroup {
		return client.GroupFQN(fqn)
	}
	if k.Cluster != "" {
		return client.ClusterFQN(k.Cluster, fqn)
	}

	return fqn
}
