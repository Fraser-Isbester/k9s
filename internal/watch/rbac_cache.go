// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package watch

import (
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client"
)

const defaultRBACTtl = 30 * time.Second

type rbacKey struct {
	ns    string
	gvr   string
	name  string
	verbs string
}

type rbacEntry struct {
	allowed   bool
	expiresAt time.Time
}

// rbacCache caches CanI authorization decisions with a TTL so hot paths
// (List, HasSynced, Subscribe, SubscribeEvents) never hammer the API server.
type rbacCache struct {
	mx      sync.RWMutex
	entries map[rbacKey]rbacEntry
	ttl     time.Duration
	now     func() time.Time
}

func newRBACCache(ttl time.Duration) *rbacCache {
	if ttl <= 0 {
		ttl = defaultRBACTtl
	}
	return &rbacCache{
		entries: make(map[rbacKey]rbacEntry),
		ttl:     ttl,
		now:     time.Now,
	}
}

// rbacPruneAt is how many decisions are kept before the expired ones are let go.
const rbacPruneAt = 512

func makeRBACKey(ns string, gvr *client.GVR, name string, verbs []string) rbacKey {
	return rbacKey{
		ns:    ns,
		gvr:   gvr.String(),
		name:  name,
		verbs: strings.Join(verbs, ","),
	}
}

func (c *rbacCache) get(k rbacKey) (allowed, ok bool) {
	c.mx.RLock()
	e, found := c.entries[k]
	c.mx.RUnlock()
	if !found {
		return false, false
	}
	if !c.now().Before(e.expiresAt) {
		return false, false
	}
	return e.allowed, true
}

func (c *rbacCache) set(k rbacKey, allowed bool) {
	c.mx.Lock()
	// The key names the object: without this, every short-lived pod looked at
	// would stay for the life of the session.
	if now := c.now(); len(c.entries) >= rbacPruneAt {
		for key, e := range c.entries {
			if !now.Before(e.expiresAt) {
				delete(c.entries, key)
			}
		}
	}
	c.entries[k] = rbacEntry{
		allowed:   allowed,
		expiresAt: c.now().Add(c.ttl),
	}
	c.mx.Unlock()
}

func (c *rbacCache) clear() {
	c.mx.Lock()
	clear(c.entries)
	c.mx.Unlock()
}
