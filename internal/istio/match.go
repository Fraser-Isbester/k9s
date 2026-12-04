// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio

import (
	"net"
	"net/url"
	"slices"
	"strings"

	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

// Why a context was picked among the ones that reach the same API server.
const (
	ByOnly  = "only context"
	ByName  = "name is the cluster ID"
	ByUser  = "same user as the current context"
	ByFirst = "first by name"
)

// Choice is the context chosen for a peer.
type Choice struct {
	ClusterID string
	Context   string
	// Candidates lists every context that reaches the peer's API server, sorted.
	Candidates []string
	// Reason tells how Context was picked among the candidates.
	Reason string
}

// Ambiguous returns true if several contexts reach the peer.
func (c *Choice) Ambiguous() bool { return len(c.Candidates) > 1 }

// NormalizeServer reduces an API server URL to what identifies it: lower case
// scheme and host, no default port, no trailing slash. A URL without a scheme
// is taken to be https. It returns false for a blank or unusable URL.
func NormalizeServer(s string) (string, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", false
	}
	if !strings.Contains(s, "://") {
		s = "https://" + s
	}
	u, err := url.Parse(s)
	if err != nil || u.Hostname() == "" {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if (scheme == "https" && port == "443") || (scheme == "http" && port == "80") {
		port = ""
	}
	hostport := host
	if strings.Contains(host, ":") {
		hostport = "[" + host + "]"
	}
	if port != "" {
		hostport = net.JoinHostPort(host, port)
	}

	return scheme + "://" + hostport + strings.TrimRight(u.EscapedPath(), "/"), true
}

// Match maps peers to the contexts of the user's kubeconfig that reach the
// same API server. It returns the context per cluster ID, and the peers that
// no context matches.
//
//nolint:gocritic // the signature is the API: a kubeconfig is passed by value, as it is loaded.
func Match(peers []Peer, raw clientcmdapi.Config) (matched map[string]string, unmatched []Peer) {
	cc, unmatched := MatchDetail(peers, &raw)
	matched = make(map[string]string, len(cc))
	for i := range cc {
		matched[cc[i].ClusterID] = cc[i].Context
	}

	return matched, unmatched
}

// MatchDetail is Match, and tells how each context was chosen.
//
// When several contexts reach the same server, the one named after the cluster
// ID wins, else the one that uses the same user as the current context, else
// the first by name.
func MatchDetail(peers []Peer, raw *clientcmdapi.Config) (choices []Choice, unmatched []Peer) {
	byServer := make(map[string][]string)
	for name, ctx := range raw.Contexts {
		if ctx == nil {
			continue
		}
		cl, ok := raw.Clusters[ctx.Cluster]
		if !ok || cl == nil {
			continue
		}
		if srv, ok := NormalizeServer(cl.Server); ok {
			byServer[srv] = append(byServer[srv], name)
		}
	}
	for _, v := range byServer {
		slices.Sort(v)
	}
	curUser := ""
	if c, ok := raw.Contexts[raw.CurrentContext]; ok && c != nil {
		curUser = c.AuthInfo
	}

	for _, p := range peers {
		srv, ok := NormalizeServer(p.Server)
		cands := byServer[srv]
		if !ok || len(cands) == 0 {
			unmatched = append(unmatched, p)
			continue
		}
		ch := Choice{ClusterID: p.ClusterID, Candidates: cands}
		ch.Context, ch.Reason = pick(p.ClusterID, cands, curUser, raw)
		choices = append(choices, ch)
	}

	return choices, unmatched
}

func pick(clusterID string, cands []string, curUser string, raw *clientcmdapi.Config) (ctx, why string) {
	if len(cands) == 1 {
		return cands[0], ByOnly
	}
	if slices.Contains(cands, clusterID) {
		return clusterID, ByName
	}
	if curUser != "" {
		for _, c := range cands {
			if raw.Contexts[c].AuthInfo == curUser {
				return c, ByUser
			}
		}
	}

	return cands[0], ByFirst
}
