// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"context"
	"log/slog"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/slogs"
	"k8s.io/apimachinery/pkg/runtime"
)

var (
	_ Accessor   = (*Context)(nil)
	_ Switchable = (*Context)(nil)
)

// Context represents a kubernetes context.
type Context struct {
	NonResource
}

func (c *Context) config() *client.Config {
	return c.getFactory().Client().Config()
}

// Get a Context.
func (c *Context) Get(_ context.Context, path string) (runtime.Object, error) {
	co, err := c.config().GetContext(path)
	if err != nil {
		return nil, err
	}
	return &render.NamedContext{Name: path, Context: co}, nil
}

// List all Contexts on the current cluster.
func (c *Context) List(ctx context.Context, _ string) ([]runtime.Object, error) {
	ctxs, err := c.config().Contexts()
	if err != nil {
		return nil, err
	}
	lookup, _ := ctx.Value(internal.KeyFleetInfo).(render.FleetLookup)
	cc := make([]runtime.Object, 0, len(ctxs))
	for k, v := range ctxs {
		nc := render.NewNamedContext(c.config(), k, v)
		if lookup != nil {
			nc.Fleet, nc.Health = lookup(k)
		}
		cc = append(cc, nc)
	}

	return cc, nil
}

// MustCurrentContextName return the active context name.
func (c *Context) MustCurrentContextName() string {
	cl, err := c.config().CurrentContextName()
	if err != nil {
		slog.Error("Fetching current context", slogs.Error, err)
	}
	return cl
}

// CanSwitch checks a context exists and can be switched to.
// Switching builds a new connection and is orchestrated by the app.
func (c *Context) CanSwitch(ctx string) error {
	_, err := c.config().GetContext(ctx)

	return err
}
