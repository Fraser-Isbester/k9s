// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/port"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/watch"
	"github.com/derailed/tcell/v2"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/portforward"
)

// PortForwardExtender adds port-forward extensions.
type PortForwardExtender struct {
	ResourceViewer
}

// NewPortForwardExtender returns a new extender.
func NewPortForwardExtender(r ResourceViewer) ResourceViewer {
	p := PortForwardExtender{ResourceViewer: r}
	p.AddBindKeysFn(p.bindKeys)

	return &p
}

func (p *PortForwardExtender) bindKeys(aa *ui.KeyActions) {
	aa.Bulk(ui.KeyMap{
		ui.KeyF:      ui.NewKeyActionWithOpts("Show PortForward", p.showPFCmd, ui.ActionOpts{Visible: true, Groups: ui.GroupFirst}),
		ui.KeyShiftF: ui.NewKeyAction("Port-Forward", p.portFwdCmd, true),
	})
}

func (p *PortForwardExtender) portFwdCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := p.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}
	r, err := p.App().ref(path)
	if err != nil {
		p.App().Flash().Err(err)
		return nil
	}

	podName, err := p.fetchPodName(&r)
	if err != nil {
		p.App().Flash().Err(err)
		return nil
	}
	if err := ensurePodPortFwdAllowed(r.Factory, podName); err != nil {
		p.App().Flash().Err(err)
		return nil
	}
	if err := showFwdDialog(p, client.ClusterFQN(r.Cluster, podName), startFwdCB); err != nil {
		p.App().Flash().Err(err)
	}

	return nil
}

// forwardedMember returns the first cluster of a group that forwards a port of
// the object, and the pod that is forwarded there.
func (p *PortForwardExtender) forwardedMember(g groupTarget) (r rowRef, pod string, ok bool) {
	for _, m := range g.have() {
		ref, err := p.App().ref(m.Path)
		if err != nil {
			continue
		}
		if name, found, err := p.forwardedPod(&ref); err == nil && found {
			return ref, name, true
		}
	}

	return rowRef{}, "", false
}

// forwardedPod returns the first pod of a row that has a forward: any replica
// of a workload may hold it, not only the one a new forward would go to.
func (p *PortForwardExtender) forwardedPod(r *rowRef) (pod string, ok bool, err error) {
	pods, err := p.fetchPodNames(r)
	if err != nil {
		return "", false, err
	}
	ff := r.Factory.Forwarders()
	for _, name := range pods {
		if ff.IsPodForwarded(name) {
			return name, true, nil
		}
	}

	return "", false, nil
}

func (p *PortForwardExtender) showPFCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := p.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}
	r, podName, ok, err := p.forwarded(path)
	if err != nil {
		p.App().Flash().Err(err)
		return nil
	}
	if !ok {
		p.App().Flash().Errf("no port-forward defined")
		return nil
	}

	// Forwards are kept by pod: the path of a service or a workload names none.
	pf := NewPortForward(client.PfGVR)
	pf.SetContextFn(pinned(r.Cluster, p.portForwardContext(podName+"|")))
	if err := p.App().inject(pf, false); err != nil {
		p.App().Flash().Err(err)
	}

	return nil
}

// forwarded returns the cluster and the pod that hold a forward of the row at
// path, which may stand for several clusters.
func (p *PortForwardExtender) forwarded(path string) (r rowRef, pod string, ok bool, err error) {
	if client.IsGroupFQN(path) {
		g, found := p.App().groupOf(p.GetTable().GetModel(), path)
		if !found {
			return rowRef{}, "", false, nil
		}
		r, pod, ok = p.forwardedMember(g)

		return r, pod, ok, nil
	}
	if r, err = p.App().ref(path); err != nil {
		return rowRef{}, "", false, err
	}
	pod, ok, err = p.forwardedPod(&r)

	return r, pod, ok, err
}

// fetchPodNames returns every pod a row of the cluster stands for.
func (p *PortForwardExtender) fetchPodNames(r *rowRef) ([]string, error) {
	res, err := dao.AccessorFor(r.Factory, p.GVR())
	if err != nil {
		return nil, err
	}
	if pl, ok := res.(dao.PodLister); ok {
		return pl.Pods(r.Path)
	}
	pod, err := p.fetchPodName(r)
	if err != nil {
		return nil, err
	}

	return []string{pod}, nil
}

// fetchPodName returns the pod a row of the cluster stands for.
func (p *PortForwardExtender) fetchPodName(r *rowRef) (string, error) {
	res, err := dao.AccessorFor(r.Factory, p.GVR())
	if err != nil {
		return "", err
	}
	ctrl, ok := res.(dao.Controller)
	if !ok {
		return "", fmt.Errorf("expecting a controller resource for %q", p.GVR())
	}

	return ctrl.Pod(r.Path)
}

// portForwardContext lists the forwards of the object at a plain path.
func (p *PortForwardExtender) portForwardContext(path string) ContextFunc {
	return func(ctx context.Context) context.Context {
		if bc := p.App().BenchFile; bc != "" {
			ctx = context.WithValue(ctx, internal.KeyBenchCfg, p.App().BenchFile)
		}

		return context.WithValue(ctx, internal.KeyPath, path)
	}
}

// ----------------------------------------------------------------------------
// Helpers...

func ensurePodPortFwdAllowed(factory dao.Factory, podName string) error {
	pod, err := fetchPod(factory, podName)
	if err != nil {
		return err
	}
	if pod.Status.Phase != v1.PodRunning {
		return fmt.Errorf("pod must be running. Current status=%v", pod.Status.Phase)
	}

	return nil
}

// runForward registers a forward with the factory of the cluster it runs against
// and holds it until it ends.
func runForward(v ResourceViewer, fac *watch.Factory, pf watch.Forwarder, f *portforward.PortForwarder) {
	fac.AddForwarder(pf)

	v.App().QueueUpdateDraw(func() {
		DismissPortForwards(v, v.App().Content.Pages)
	})

	pf.SetActive(true)
	if err := f.ForwardPorts(); err != nil {
		v.App().Flash().Warnf("PortForward failed for %s: %s. Deleting!", pf.ID(), err)
	}
	v.App().QueueUpdateDraw(func() {
		if err := fac.DeleteForwarder(pf.ID()); err != nil {
			slog.Warn("Unable to delete portforward", slogs.ID, pf.ID(), slogs.Error, err)
		}
		pf.SetActive(false)
	})
}

// startFwdCB starts forwards to a pod, which is named by its cluster qualified
// path, through the factory of the cluster it lives on.
func startFwdCB(v ResourceViewer, path string, pts port.PortTunnels) error {
	r, err := v.App().ref(path)
	if err != nil {
		return err
	}
	if err := v.App().portHeldErr(pts); err != nil {
		return err
	}
	if err := pts.CheckAvailable(context.Background()); err != nil {
		return err
	}

	tt := make([]string, 0, len(pts))
	for _, pt := range pts {
		if _, ok := r.Factory.ForwarderFor(dao.PortForwardID(r.Path, pt.Container, pt.PortMap())); ok {
			return fmt.Errorf("port-forward is already active on pod %s", v.App().displayPath(path))
		}
		pf := dao.NewPortForwarder(r.Factory)
		fwd, err := pf.Start(r.Path, pt)
		if err != nil {
			return err
		}
		slog.Debug(">>> Starting port forward",
			slogs.PFID, pf.ID(),
			slogs.PFTunnel, pt,
			slogs.Cluster, r.Cluster,
		)
		go runForward(v, r.Factory, pf, fwd)
		tt = append(tt, pt.LocalPort)
	}
	if len(tt) == 1 {
		v.App().Flash().Infof("PortForward activated %s", tt[0])
		return nil
	}
	v.App().Flash().Infof("PortForwards activated %s", strings.Join(tt, ","))

	return nil
}

func showFwdDialog(v ResourceViewer, path string, cb PortForwardCB) error {
	f, plain, err := v.App().factoryFor(path)
	if err != nil {
		return err
	}
	mm, anns, err := fetchPodPorts(f, plain)
	if err != nil {
		return err
	}
	ports := make(port.ContainerPortSpecs, 0, len(mm))
	for co, pp := range mm {
		for _, p := range pp {
			if p.Protocol != v1.ProtocolTCP {
				continue
			}
			ports = append(ports, port.NewPortSpec(co, p.Name, p.ContainerPort))
		}
	}
	if spec, ok := anns[port.K9sAutoPortForwardsKey]; ok {
		pfs, err := port.ParsePFs(spec)
		if err != nil {
			return err
		}

		pts, err := pfs.ToTunnels(v.App().Config.K9s.PortForwardAddress, ports, port.IsPortFree)
		if err != nil {
			return err
		}

		return startFwdCB(v, path, pts)
	}
	ShowPortForwards(v, path, ports, anns, cb)

	return nil
}

func fetchPodPorts(f *watch.Factory, path string) (ports map[string][]v1.ContainerPort, anns map[string]string, err error) {
	slog.Debug("Fetching ports on pod", slogs.FQN, path)
	o, err := f.Get(client.PodGVR, path, true, labels.Everything())
	if err != nil {
		return nil, nil, err
	}

	var pod v1.Pod
	err = runtime.DefaultUnstructuredConverter.FromUnstructured(o.(*unstructured.Unstructured).Object, &pod)
	if err != nil {
		return nil, nil, err
	}

	pp := make(map[string][]v1.ContainerPort, len(pod.Spec.Containers))
	for i := range pod.Spec.Containers {
		pp[pod.Spec.Containers[i].Name] = pod.Spec.Containers[i].Ports
	}

	return pp, pod.Annotations, nil
}
