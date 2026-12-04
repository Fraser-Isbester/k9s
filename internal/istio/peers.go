// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package istio holds the logic behind k9s' Istio multi-cluster features:
// discovering the clusters of a mesh, resolving the mesh identity of a cluster
// and feeding the mesh and drift views.
//
// Credentials are never read from the remote secrets istiod keeps: they belong
// to istiod, not to the user. Only the API server URL of a peer is extracted.
package istio

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/slogs"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	// logReason is the log key of why something was skipped.
	logReason = "reason"

	// DefaultRootNS is the namespace Istio is installed in by default.
	DefaultRootNS = "istio-system"

	// multiClusterLabel flags the secrets istiod reads remote clusters from.
	multiClusterLabel = "istio/multiCluster=true"
)

var (
	// ErrDenied indicates the user may not read what is needed.
	ErrDenied = errors.New("access denied")
	// ErrNoPeers indicates the cluster knows no remote cluster.
	ErrNoPeers = errors.New("no remote cluster secrets found")
	// ErrNotInstalled indicates the Istio root namespace does not exist.
	ErrNotInstalled = errors.New("istio is not installed")
)

// Peer is a remote cluster a cluster knows about.
type Peer struct {
	// ClusterID is the Istio cluster ID, the data key of the remote secret.
	ClusterID string
	// Server is the API server URL of the peer, as the secret gives it.
	Server string
	// SecretName is the name of the secret that holds the peer.
	SecretName string
}

// PeerSet is what a cluster knows about its peers.
type PeerSet struct {
	Peers []Peer
	// Skipped notes the remote secret entries that could not be used. Notes
	// never hold anything taken from the secret's content.
	Skipped []string
}

// Peers lists the remote clusters the given cluster knows about.
func Peers(ctx context.Context, f dao.Factory, rootNS string) ([]Peer, error) {
	ps, err := ListPeers(ctx, f, rootNS)

	return ps.Peers, err
}

// ListPeers is Peers, and notes what was skipped.
//
// Only the secrets of the Istio root namespace that carry the multi cluster
// label are listed, never the secrets of the cluster at large. Of each one,
// only the API server URL is kept: whatever credentials the embedded
// kubeconfig holds are left alone, are not logged, and are dropped as soon as
// the URL is read.
func ListPeers(ctx context.Context, f dao.Factory, rootNS string) (PeerSet, error) {
	var ps PeerSet
	if f == nil || f.Client() == nil {
		return ps, errors.New("no cluster connection")
	}
	if rootNS == "" {
		rootNS = DefaultRootNS
	}
	if ok, err := f.Client().CanI(rootNS, client.SecGVR, "", client.ListAccess); err != nil || !ok {
		return ps, fmt.Errorf("listing secrets in namespace %q is not allowed: %w", rootNS, ErrDenied)
	}
	dial, err := f.Client().DynDial()
	if err != nil {
		return ps, err
	}
	ll, err := dial.Resource(client.SecGVR.GVR()).Namespace(rootNS).List(ctx, metav1.ListOptions{LabelSelector: multiClusterLabel})
	if err != nil {
		if apierrors.IsForbidden(err) {
			return ps, fmt.Errorf("listing secrets in namespace %q is not allowed: %w", rootNS, ErrDenied)
		}
		return ps, fmt.Errorf("listing remote secrets in namespace %q: %w", rootNS, err)
	}
	if len(ll.Items) == 0 {
		return ps, noPeersErr(ctx, dial, rootNS)
	}

	for i := range ll.Items {
		peersOf(&ll.Items[i], &ps)
	}
	slices.SortFunc(ps.Peers, func(a, b Peer) int {
		if c := strings.Compare(a.ClusterID, b.ClusterID); c != 0 {
			return c
		}
		return strings.Compare(a.SecretName, b.SecretName)
	})
	slices.Sort(ps.Skipped)
	if len(ps.Peers) == 0 {
		return ps, fmt.Errorf("%w in namespace %q", ErrNoPeers, rootNS)
	}

	return ps, nil
}

// noPeersErr tells apart a cluster that has no Istio from one that has no peers.
func noPeersErr(ctx context.Context, dial dynamic.Interface, rootNS string) error {
	_, err := dial.Resource(client.NsGVR.GVR()).Get(ctx, rootNS, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return fmt.Errorf("%w: namespace %q does not exist", ErrNotInstalled, rootNS)
	}

	return fmt.Errorf("%w in namespace %q", ErrNoPeers, rootNS)
}

// peersOf extracts the peers of a remote secret.
func peersOf(sec *unstructured.Unstructured, ps *PeerSet) {
	data, _, _ := unstructured.NestedStringMap(sec.Object, "data")
	for id, enc := range data {
		raw, err := base64.StdEncoding.DecodeString(enc)
		if err != nil {
			skip(ps, sec.GetName(), id, "not base64")
			continue
		}
		server, ok := serverOf(raw)
		clear(raw)
		if !ok {
			skip(ps, sec.GetName(), id, "not a usable kubeconfig")
			continue
		}
		ps.Peers = append(ps.Peers, Peer{ClusterID: id, Server: server, SecretName: sec.GetName()})
	}
}

func skip(ps *PeerSet, secret, key, why string) {
	note := fmt.Sprintf("secret %s, key %s: %s", secret, key, why)
	ps.Skipped = append(ps.Skipped, note)
	// Names only: nothing of the secret's content ever reaches the logs.
	slog.Warn("Skipping a remote cluster secret entry",
		slogs.Subsys, "istio",
		slogs.FQN, secret,
		slogs.ResName, key,
		logReason, why,
	)
}

// serverOf returns the API server URL of a kubeconfig and nothing else: its
// credentials are not looked at, kept or returned. The cluster of the current
// context is used if the kubeconfig has one, else its only, else its first by
// name.
func serverOf(kubeconfig []byte) (string, bool) {
	cfg, err := clientcmd.Load(kubeconfig)
	if err != nil || cfg == nil {
		return "", false
	}
	name := ""
	if c, ok := cfg.Contexts[cfg.CurrentContext]; ok && c != nil {
		name = c.Cluster
	}
	if _, ok := cfg.Clusters[name]; !ok {
		names := make([]string, 0, len(cfg.Clusters))
		for n := range cfg.Clusters {
			names = append(names, n)
		}
		slices.Sort(names)
		if len(names) == 0 {
			return "", false
		}
		name = names[0]
	}
	cl := cfg.Clusters[name]
	if cl == nil || strings.TrimSpace(cl.Server) == "" {
		return "", false
	}

	return strings.TrimSpace(cl.Server), true
}
