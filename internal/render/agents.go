// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render

import (
	"context"
	"fmt"
	"strings"

	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/tcell/v2"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const activeMarker = "(*)"

// AgentEntry represents an active agent session for the :agents view.
type AgentEntry struct {
	Session  string
	Status   string
	Model    string
	Tools    string
	Watches  string
	Activity string
	Active   bool
}

// AgentCatalog lists active agent sessions.
type AgentCatalog func() []*AgentEntry

type agentCatalogKey struct{}

// WithAgentCatalog attaches an AgentCatalog to ctx.
func WithAgentCatalog(ctx context.Context, fn AgentCatalog) context.Context {
	return context.WithValue(ctx, agentCatalogKey{}, fn)
}

// AgentCatalogFrom extracts an AgentCatalog from ctx.
func AgentCatalogFrom(ctx context.Context) (AgentCatalog, bool) {
	fn, ok := ctx.Value(agentCatalogKey{}).(AgentCatalog)
	return fn, ok
}

// GetObjectKind returns a schema object.
func (*AgentEntry) GetObjectKind() schema.ObjectKind { return nil }

// DeepCopyObject returns a copy.
func (e *AgentEntry) DeepCopyObject() runtime.Object {
	c := *e
	return &c
}

// Agent renders active agent sessions.
type Agent struct {
	Base
}

// ColorerFunc colors an agent session row.
func (Agent) ColorerFunc() model1.ColorerFunc {
	return func(ns string, h model1.Header, re *model1.RowEvent) tcell.Color {
		if i, ok := h.IndexOf("STATUS", true); ok && i < len(re.Row.Fields) {
			if strings.EqualFold(strings.TrimSpace(re.Row.Fields[i]), "error") {
				return model1.ErrColor
			}
		}
		if len(re.Row.Fields) > 0 && strings.Contains(strings.TrimSpace(re.Row.Fields[0]), activeMarker) {
			return model1.HighlightColor
		}

		return model1.DefaultColorer(ns, h, re)
	}
}

// Header returns a header row.
func (Agent) Header(string) model1.Header {
	return model1.Header{
		model1.HeaderColumn{Name: "SESSION"},
		model1.HeaderColumn{Name: "STATUS"},
		model1.HeaderColumn{Name: "MODEL"},
		model1.HeaderColumn{Name: "TOOLS"},
		model1.HeaderColumn{Name: "WATCHES"},
		model1.HeaderColumn{Name: "ACTIVITY"},
	}
}

// Render renders an agent session row to screen.
func (Agent) Render(o any, _ string, r *model1.Row) error {
	e, ok := o.(*AgentEntry)
	if !ok {
		return fmt.Errorf("expected *AgentEntry, but got %T", o)
	}

	session := e.Session
	if e.Active {
		session += activeMarker
	}

	r.ID = e.Session
	r.Fields = model1.Fields{
		session,
		e.Status,
		e.Model,
		e.Tools,
		e.Watches,
		e.Activity,
	}

	return nil
}
