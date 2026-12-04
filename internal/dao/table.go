// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"context"
	"fmt"
	goruntime "runtime"
	"sync"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/rest"
)

const (
	gvFmt       = "application/json;as=Table;v=%s;g=%s, application/json"
	includeMeta = "Metadata"
	includeObj  = "Object"
	includeNone = "None"
	header      = "application/json;as=Table;v=v1;g=meta.k8s.io,application/json;as=Table;v=v1beta1;g=meta.k8s.io,application/json"
)

// Table retrieves K8s resources as tabular data.
type Table struct {
	Generic
}

// Get returns a given resource.
func (t *Table) Get(ctx context.Context, path string) (runtime.Object, error) {
	path, err := t.local(path)
	if err != nil {
		return nil, err
	}
	f, p := t.codec()
	c, err := t.getClient(f)
	if err != nil {
		return nil, err
	}

	ns, n := client.Namespaced(path)
	a := fmt.Sprintf(gvFmt, metav1.SchemeGroupVersion.Version, metav1.GroupName)
	req := c.Get().
		SetHeader("Accept", a).
		Name(n).
		Resource(t.gvr.R()).
		VersionedParams(&metav1.TableOptions{}, p)
	if ns != client.ClusterScope {
		req = req.Namespace(ns)
	}

	return req.Do(ctx).Get()
}

// List all Resources in a given namespace.
func (t *Table) List(ctx context.Context, ns string) ([]runtime.Object, error) {
	sel := labels.Everything()
	if labelSel, ok := ctx.Value(internal.KeyLabels).(labels.Selector); ok {
		sel = labelSel
	}
	fieldSel, _ := ctx.Value(internal.KeyFields).(string)

	includeObject := includeMeta
	if t.includeObj {
		includeObject = includeObj
	}

	f, _ := t.codec()
	c, err := t.getClient(f)
	if err != nil {
		return nil, err
	}
	o, err := c.Get().
		SetHeader("Accept", header).
		Param("includeObject", includeObject).
		Namespace(ns).
		Resource(t.gvr.R()).
		VersionedParams(&metav1.ListOptions{
			LabelSelector: sel.String(),
			FieldSelector: fieldSel,
		}, metav1.ParameterCodec).
		Do(ctx).Get()
	if err != nil {
		return nil, err
	}

	namespaced := true
	if res, e := MetaFor(t.Factory).MetaFor(t.gvr); e == nil && !res.Namespaced {
		namespaced = false
	}
	ta, err := decodeTable(ctx, o.(*metav1.Table), namespaced)
	if err != nil {
		return nil, err
	}

	return []runtime.Object{ta}, nil
}

// ----------------------------------------------------------------------------
// Helpers...

func decodeTable(ctx context.Context, table *metav1.Table, namespaced bool) (runtime.Object, error) {
	if namespaced {
		table.ColumnDefinitions = append([]metav1.TableColumnDefinition{{Name: "Namespace", Type: "string"}}, table.ColumnDefinitions...)
	}
	if err := decodeRows(ctx, table.Rows, namespaced); err != nil {
		return nil, fmt.Errorf("failed to decode table rows: %w", err)
	}

	return table, nil
}

// decodeRows decodes the objects of the rows, in as many chunks as there are
// CPUs. It returns the first failure, once every chunk is done.
func decodeRows(ctx context.Context, rows []metav1.TableRow, namespaced bool) error {
	workers := min(goruntime.NumCPU(), len(rows))
	if workers < 1 {
		return nil
	}
	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
		size     = (len(rows) + workers - 1) / workers
	)
	for lo := 0; lo < len(rows); lo += size {
		chunk := rows[lo:min(lo+size, len(rows))]
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range chunk {
				if ctx.Err() != nil {
					return
				}
				if err := decodeRow(&chunk[i], namespaced); err != nil {
					errOnce.Do(func() { firstErr = err })
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}

	return ctx.Err()
}

func decodeRow(row *metav1.TableRow, namespaced bool) error {
	if row.Object.Raw == nil || row.Object.Object != nil {
		return nil
	}
	converted, err := runtime.Decode(unstructured.UnstructuredJSONScheme, row.Object.Raw)
	if err != nil {
		return err
	}
	row.Object.Object = converted
	if namespaced {
		var ns string
		if m, _ := meta.Accessor(converted); m != nil {
			ns = m.GetNamespace()
		}
		row.Cells = append([]any{ns}, row.Cells...)
	}

	return nil
}

func (t *Table) getClient(f serializer.CodecFactory) (*rest.RESTClient, error) {
	cfg, err := t.Client().RestConfig()
	if err != nil {
		return nil, err
	}
	gv := t.gvr.GV()
	cfg.GroupVersion = &gv
	cfg.APIPath = "/apis"
	if t.gvr.G() == "" {
		cfg.APIPath = "/api"
	}
	cfg.NegotiatedSerializer = f.WithoutConversion()
	crRestClient, err := rest.RESTClientFor(cfg)
	if err != nil {
		return nil, err
	}

	return crRestClient, nil
}

// codecs holds the codec of each group version. A scheme is only written to
// while it is built, then it is shared: tables of several clusters may be
// listed at once.
var codecs sync.Map

type codecEntry struct {
	factory serializer.CodecFactory
	params  runtime.ParameterCodec
}

// codec returns the codec of the resource group version, building it once.
func (t *Table) codec() (serializer.CodecFactory, runtime.ParameterCodec) {
	gv := t.gvr.GV()
	if c, ok := codecs.Load(gv); ok {
		e := c.(*codecEntry)
		return e.factory, e.params
	}
	genScheme := runtime.NewScheme()
	var tt metav1.Table
	opts := metav1.TableOptions{IncludeObject: metav1.IncludeObject}
	metav1.AddToGroupVersion(genScheme, gv)
	genScheme.AddKnownTypes(gv, &tt, &opts)
	genScheme.AddKnownTypes(metav1.SchemeGroupVersion, &tt, &opts)

	c, _ := codecs.LoadOrStore(gv, &codecEntry{
		factory: serializer.NewCodecFactory(genScheme),
		params:  runtime.NewParameterCodec(genScheme),
	})
	e := c.(*codecEntry)

	return e.factory, e.params
}
