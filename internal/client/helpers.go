// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/user"
	"path"
	"regexp"
	"strings"

	"github.com/derailed/k9s/internal/slogs"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var toFileName = regexp.MustCompile(`[^(\w/.)]`)

// IsClusterWide returns true if ns designates cluster scope, false otherwise.
func IsClusterWide(ns string) bool {
	return ns == NamespaceAll || ns == BlankNamespace || ns == ClusterScope
}

func PrintNamespace(ns string) string {
	if IsAllNamespaces(ns) {
		return "all"
	}

	return ns
}

// CleanseNamespace ensures all ns maps to blank.
func CleanseNamespace(ns string) string {
	if IsAllNamespace(ns) {
		return BlankNamespace
	}

	return ns
}

// IsAllNamespace returns true if ns == all.
func IsAllNamespace(ns string) bool {
	return ns == NamespaceAll
}

// IsAllNamespaces returns true if all namespaces, false otherwise.
func IsAllNamespaces(ns string) bool {
	return ns == NamespaceAll || ns == BlankNamespace
}

// IsNamespaced returns true if a specific ns is given.
func IsNamespaced(ns string) bool {
	return !IsAllNamespaces(ns) && !IsClusterScoped(ns)
}

// IsClusterScoped returns true if resource is not namespaced.
func IsClusterScoped(ns string) bool {
	return ns == ClusterScope
}

// ClusterSep separates a cluster name from a resource path in a cluster
// qualified path. The ASCII unit separator can't be part of a kube name and is
// unlikely to be typed into a context name.
const ClusterSep = "\x1f"

// ClusterFQN qualifies a resource path with the cluster it lives in. A blank
// cluster leaves the path unchanged.
func ClusterFQN(cluster, p string) string {
	if cluster == "" {
		return p
	}

	return cluster + ClusterSep + p
}

// SplitClusterFQN splits a cluster qualified path. A path that is not
// qualified yields a blank cluster.
func SplitClusterFQN(p string) (cluster, rest string) {
	if i := strings.Index(p, ClusterSep); i >= 0 {
		return p[:i], p[i+len(ClusterSep):]
	}

	return "", p
}

// GroupSep leads the ID of a row that stands for the same object on several
// clusters, see GroupFQN. Like ClusterSep it can't be part of a kube name.
const GroupSep = "\x1e"

// GroupFQN makes the ID of the row that stands for an object, given by its
// ns/name path, on every cluster that has it.
func GroupFQN(p string) string {
	return GroupSep + p
}

// IsGroupFQN returns true if id is that of a row standing for several clusters.
func IsGroupFQN(id string) bool {
	return strings.HasPrefix(id, GroupSep)
}

// SplitGroupFQN returns the ns/name path of a group ID. An ID that is not one
// is returned as it is, and ok is false.
func SplitGroupFQN(id string) (p string, ok bool) {
	if !IsGroupFQN(id) {
		return id, false
	}

	return id[len(GroupSep):], true
}

// PlainPath returns the ns/name path of a possibly cluster qualified ID. The ID
// of a group row is returned as it is: it names no object of any cluster, and
// what is made of it is never the path of one. Use GroupPath where the path of
// a group is meant.
func PlainPath(id string) string {
	if IsGroupFQN(id) {
		return id
	}
	_, p := SplitClusterFQN(id)

	return p
}

// GroupPath returns the ns/name path of the object a group ID stands for. A
// plain or cluster qualified ID is treated as PlainPath does.
func GroupPath(id string) string {
	if p, ok := SplitGroupFQN(id); ok {
		return p
	}

	return PlainPath(id)
}

// ErrGroupRow is what acting on a row that stands for several clusters yields:
// there is no cluster to route such a row to, and it is never given to the
// current context.
var ErrGroupRow = errors.New("row stands for several clusters")

// GroupRowError is the error of acting on the group row of ID. It is ErrGroupRow.
// It holds what happened: the views word it for the screen.
type GroupRowError struct {
	ID string
	// Action names what was asked of the row, if it is known.
	Action string
}

// Error implements error.
func (e *GroupRowError) Error() string {
	return GroupPath(e.ID) + " is on several clusters"
}

// Is reports whether target is ErrGroupRow.
func (*GroupRowError) Is(target error) bool {
	return target == ErrGroupRow
}

// qualifiedRX matches the cluster qualified path in a text: the cluster, and
// the path that follows the separator.
var qualifiedRX = regexp.MustCompile("([^\\s\"'`(\\[,;]+)" + ClusterSep + "([^\\s\"'`)\\],;]+)")

// ScrubClusterSep makes a text that holds cluster qualified paths fit for
// humans: ns/name@cluster stands for the raw path. It is a safety net for the
// text sinks of the UI, where the separator must never reach the screen. Any
// separator it can't make sense of is replaced by an at sign.
func ScrubClusterSep(s string) string {
	if !strings.Contains(s, ClusterSep) && !strings.Contains(s, GroupSep) {
		return s
	}
	s = qualifiedRX.ReplaceAllString(s, "$2@$1")
	// A group has no cluster to name: its path stands for itself.
	s = strings.ReplaceAll(s, GroupSep, "")

	return strings.ReplaceAll(s, ClusterSep, "@")
}

// ErrWrongCluster is returned when a path names another cluster than the one a
// connection or factory is bound to.
var ErrWrongCluster = errors.New("path belongs to another cluster")

// RejectGroup fails with a GroupRowError if id is that of a row that stands for
// several clusters. Such a path names an object on no cluster in particular, and
// must never be parsed into a namespace and a name to act on.
func RejectGroup(id string) error {
	if IsGroupFQN(id) {
		return &GroupRowError{ID: id}
	}

	return nil
}

// LocalPath checks a possibly cluster qualified path against the cluster the
// connection is bound to, and returns the unqualified path. An unqualified path,
// or one qualified for the connection's own cluster, is accepted. Anything else,
// including a qualified path with no connection to compare it to, is refused.
func LocalPath(conn Connection, p string) (string, error) {
	if err := RejectGroup(p); err != nil {
		return p, err
	}
	i := strings.Index(p, ClusterSep)
	if i < 0 {
		return p, nil
	}
	cluster, rest := p[:i], p[i+len(ClusterSep):]
	if conn == nil {
		return rest, fmt.Errorf("%w: %q is qualified for cluster %q but nothing is bound to a cluster", ErrWrongCluster, rest, cluster)
	}
	if bound := conn.ActiveContext(); bound != cluster {
		return rest, fmt.Errorf("%w: %q is qualified for cluster %q but this is cluster %q", ErrWrongCluster, rest, cluster, bound)
	}

	return rest, nil
}

// Namespaced converts a resource path to namespace and resource name. A cluster
// qualifier, if any, is ignored.
func Namespaced(p string) (ns, name string) {
	ns, name = path.Split(GroupPath(p))

	return strings.Trim(ns, "/"), name
}

// CoFQN returns a fully qualified container name.
func CoFQN(m *metav1.ObjectMeta, co string) string {
	return MetaFQN(m) + ":" + co
}

// FQN returns a fully qualified resource name.
func FQN(ns, n string) string {
	if ns == "" {
		return n
	}
	return ns + "/" + n
}

// MetaFQN returns a fully qualified resource name.
func MetaFQN(m *metav1.ObjectMeta) string {
	if m.Namespace == "" {
		return FQN(ClusterScope, m.Name)
	}

	return FQN(m.Namespace, m.Name)
}

func mustHomeDir() string {
	usr, err := user.Current()
	if err != nil {
		slog.Error("Die getting user home directory", slogs.Error, err)
		os.Exit(1)
	}
	return usr.HomeDir
}

func toHostDir(host string) string {
	h := strings.Replace(
		strings.Replace(host, "https://", "", 1),
		"http://", "", 1,
	)
	return toFileName.ReplaceAllString(h, "_")
}
