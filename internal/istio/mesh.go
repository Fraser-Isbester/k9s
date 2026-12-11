// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"

	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/render"
	"k8s.io/apimachinery/pkg/runtime"
)

var _ dao.Accessor = (*Mesh)(nil)

// Mesh lists the clusters of the fleet along with their identity in the mesh.
// It is not merged across clusters: it asks each of them itself.
type Mesh struct {
	dao.NonResource
}

// List returns a row per cluster of the fleet, the current context first. A cluster
// that is not ready, unreachable or slow is listed with its health and what
// could be told of it, and never holds the others back.
func (*Mesh) List(ctx context.Context, _ string) ([]runtime.Object, error) {
	env, ok := EnvFrom(ctx)
	if !ok {
		return nil, errors.New("no cluster available to the mesh view")
	}
	members := env.Members()

	type meshResult struct {
		entry *render.MeshEntry
		peers int
		known bool
	}
	summary := collectMembers(ctx, env.timeout(), members, func(cctx context.Context, m *Member) (meshResult, error) {
		entry, peers, known := env.meshEntry(cctx, m)
		return meshResult{entry: entry, peers: peers, known: known}, nil
	})

	entries := make([]*render.MeshEntry, len(members))
	counts := make([]int, len(members))
	known := make([]bool, len(members))
	for i, r := range summary.Results {
		if r.Value.entry != nil {
			entries[i], counts[i], known[i] = r.Value.entry, r.Value.peers, r.Value.known
			continue
		}
		m := &members[i]
		entry := &render.MeshEntry{Name: m.Name, Cluster: m.Display, Context: m.Context, Health: m.Health}
		if entry.Cluster == "" {
			entry.Cluster = m.Name
		}
		entries[i] = entry
	}
	flagPeerDisagreement(entries, counts, known)

	oo := make([]runtime.Object, len(entries))
	for i, e := range entries {
		oo[i] = e
	}

	return oo, nil
}

// meshEntry asks a cluster for its identity and the peers it holds, within the
// timeout. known tells if the peers could be counted.
func (e *Env) meshEntry(ctx context.Context, m *Member) (entry *render.MeshEntry, peers int, known bool) {
	entry = &render.MeshEntry{Name: m.Name, Cluster: m.Display, Context: m.Context, Health: m.Health}
	if entry.Cluster == "" {
		entry.Cluster = m.Name
	}
	if !m.Ready || m.Factory == nil {
		return entry, 0, false
	}

	type result struct {
		id       Identity
		peers    []Peer
		peersErr error
		ew       bool
		ewErr    error
	}
	done := make(chan result, 1)
	go func() {
		var (
			r  result
			wg sync.WaitGroup
		)
		wg.Add(3)
		go func() {
			defer wg.Done()
			if e.Cache != nil {
				r.id, _ = e.Cache.Identify(ctx, m.Name, m.Factory, e.rootNS())
			} else {
				r.id, _ = Identify(ctx, m.Factory, e.rootNS())
			}
		}()
		go func() {
			defer wg.Done()
			r.peers, r.peersErr = Peers(ctx, m.Factory, e.rootNS())
		}()
		go func() {
			defer wg.Done()
			r.ew, r.ewErr = EastWest(ctx, m.Factory, e.rootNS())
		}()
		wg.Wait()
		done <- r
	}()

	select {
	case r := <-done:
		entry.MeshID, entry.Network, entry.Region = r.id.ClusterID, r.id.Network, r.id.Regions
		entry.Istio = istioText(&r.id)
		switch {
		case r.ewErr != nil:
		case r.ew:
			entry.EW = "ok"
		default:
			entry.EW = "-"
		}
		switch {
		case r.peersErr == nil:
			entry.Peers, peers, known = strconv.Itoa(len(r.peers)), len(r.peers), true
		case errors.Is(r.peersErr, ErrNoPeers):
			entry.Peers, known = "0", true
		}
	case <-ctx.Done():
	}

	return entry, peers, known
}

func istioText(id *Identity) string {
	switch {
	case id.Version != "" && id.Revisions != "":
		return fmt.Sprintf("%s (%s)", id.Version, id.Revisions)
	case id.Version != "":
		return id.Version
	default:
		return id.Revisions
	}
}

// flagPeerDisagreement flags the clusters whose peer count differs from the
// one most clusters hold, the highest on a tie: in a healthy mesh they all
// know the same number of remote clusters.
func flagPeerDisagreement(entries []*render.MeshEntry, counts []int, known []bool) {
	tally := make(map[int]int)
	for i := range entries {
		if known[i] {
			tally[counts[i]]++
		}
	}
	if len(tally) < 2 {
		return
	}
	mode, best := 0, 0
	for n, c := range tally {
		if c > best || (c == best && n > mode) {
			mode, best = n, c
		}
	}
	for i := range entries {
		if known[i] && counts[i] != mode {
			entries[i].PeersDiffer = true
		}
	}
}
