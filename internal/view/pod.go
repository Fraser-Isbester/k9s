// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"strings"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/ui/dialog"
	"github.com/derailed/k9s/internal/watch"
	"github.com/derailed/tcell/v2"
	"github.com/fatih/color"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/cli-runtime/pkg/genericclioptions"
)

const (
	windowsOS        = "windows"
	osSelector       = "kubernetes.io/os"
	osBetaSelector   = "beta." + osSelector
	trUpload         = "Upload"
	trDownload       = "Download"
	pfIndicator      = "[orange::b]Ⓕ"
	defaultTxRetries = 999
	magicPrompt      = "Yes Please!"
)

// Pod represents a pod viewer.
type Pod struct {
	ResourceViewer
}

// NewPod returns a new viewer.
func NewPod(gvr *client.GVR) ResourceViewer {
	var p Pod
	p.ResourceViewer = NewPortForwardExtender(
		NewOwnerExtender(
			NewVulnerabilityExtender(
				NewImageExtender(
					NewLogsExtender(NewBrowser(gvr), p.logOptions),
				),
			),
		),
	)
	p.AddBindKeysFn(p.bindKeys)
	p.GetTable().SetEnterFn(p.showContainers)
	p.GetTable().SetDecorateFn(p.portForwardIndicator)

	return &p
}

func (p *Pod) portForwardIndicator(data *model1.TableData) {
	defer decorateCpuMemHeaderRows(p.App(), data)
	idx, ok := data.IndexOfHeader("PF")
	if !ok {
		return
	}

	// A pod is forwarded by the forwards of its own cluster only.
	ff := make(map[string]watch.Forwarders)
	data.RowsRange(func(i int, re model1.RowEvent) bool {
		cluster, plain := clusterOf(re.Row.ID)
		if _, ok := ff[cluster]; !ok {
			ff[cluster] = nil
			if f, err := p.App().sessionFactory(cluster); err == nil {
				ff[cluster] = f.Forwarders()
			}
		}
		if ff[cluster].IsPodForwarded(plain) {
			data.SetField(i, idx, pfIndicator)
		}
		return true
	})
}

func (p *Pod) bindDangerousKeys(aa *ui.KeyActions) {
	aa.Bulk(ui.KeyMap{
		tcell.KeyCtrlK: ui.NewKeyActionWithOpts(
			"Kill",
			p.killCmd,
			ui.ActionOpts{
				Visible:   true,
				Dangerous: true,
			}),
		ui.KeyS: ui.NewKeyActionWithOpts(
			"Shell",
			p.shellCmd,
			ui.ActionOpts{
				Visible:   true,
				Dangerous: true,
			}),
		ui.KeyA: ui.NewKeyActionWithOpts(
			"Attach",
			p.attachCmd,
			ui.ActionOpts{
				Visible:   true,
				Dangerous: true,
			}),
		ui.KeyT: ui.NewKeyActionWithOpts(
			"Transfer",
			p.transferCmd,
			ui.ActionOpts{
				Visible:   true,
				Dangerous: true,
			}),
		ui.KeyZ: ui.NewKeyActionWithOpts(
			"Sanitize",
			p.sanitizeCmd,
			ui.ActionOpts{
				Visible:   true,
				Dangerous: true,
			}),
	})
}

func (p *Pod) bindKeys(aa *ui.KeyActions) {
	if !p.App().Config.IsReadOnly() {
		p.bindDangerousKeys(aa)
	}

	aa.Bulk(ui.KeyMap{
		ui.KeyO: ui.NewKeyAction("Show Node", p.showNode, true),
	})
}

func (p *Pod) logOptions(path string, prev bool) (*dao.LogOptions, error) {
	ref, err := p.App().ref(path)
	if err != nil {
		return nil, err
	}
	pod, err := fetchPod(ref.Factory, ref.Path)
	if err != nil {
		return nil, err
	}

	return podLogOptions(p.App(), ref.Path, prev, &pod.ObjectMeta, &pod.Spec), nil
}

func (p *Pod) showContainers(app *App, _ ui.Tabular, _ *client.GVR, _ string) {
	co := NewContainer(client.CoGVR)
	co.SetContextFn(p.coContext)
	if err := app.inject(co, false); err != nil {
		app.Flash().Err(err)
	}
}

func (p *Pod) coContext(ctx context.Context) context.Context {
	// The containers belong to the pod's cluster: they carry the plain path.
	cluster, path := clusterOf(p.GetTable().GetSelectedItem())

	return pinned(cluster, func(ctx context.Context) context.Context {
		return context.WithValue(ctx, internal.KeyPath, path)
	})(ctx)
}

// Handlers...

func (p *Pod) showNode(evt *tcell.EventKey) *tcell.EventKey {
	path := p.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}
	no, err := nodeViewOf(p.App(), path)
	if err != nil {
		p.App().Flash().Err(err)
		return nil
	}
	if err := p.App().inject(no, false); err != nil {
		p.App().Flash().Err(err)
	}

	return nil
}

// nodeViewOf returns a view of the node a pod runs on, pinned to the pod's cluster.
func nodeViewOf(a *App, podPath string) (ResourceViewer, error) {
	f, plain, err := a.factoryFor(podPath)
	if err != nil {
		return nil, err
	}
	pod, err := fetchPod(f, plain)
	if err != nil {
		return nil, err
	}
	nodeName := render.PodNodeName(&pod.Spec)
	if nodeName == "" {
		return nil, errors.New("no node assigned")
	}
	no := NewNode(client.NodeGVR)
	cluster, _ := clusterOf(podPath)
	no.SetInstance(client.ClusterFQN(cluster, nodeName))

	return no, nil
}

func (p *Pod) killCmd(evt *tcell.EventKey) *tcell.EventKey {
	selections := p.GetTable().GetSelectedItems()
	if len(selections) == 0 {
		return evt
	}
	if p.App().refuseReadOnly("kill", selections...) {
		return nil
	}

	if len(selections) > 1 {
		p.App().Flash().Infof("Delete %d marked %s", len(selections), p.GVR())
	} else {
		p.App().Flash().Infof("Delete resource %s %s", p.GVR(), p.App().displayPath(selections[0]))
	}
	p.GetTable().ShowDeleted()
	done, errs := p.App().perRow("kill", selections, func(r rowRef, _ string) error {
		res, err := dao.AccessorFor(r.Factory, p.GVR())
		if err != nil {
			return err
		}
		nuker, ok := res.(dao.Nuker)
		if !ok {
			return fmt.Errorf("expecting a nuker for %q", p.GVR())
		}
		if err := nuker.Delete(context.Background(), r.Path, nil, dao.NowGrace); err != nil {
			return err
		}

		return r.Factory.DeleteForwarder(r.Path)
	})
	for _, path := range done {
		p.GetTable().DeleteMark(path)
	}
	if len(errs) > 0 {
		p.App().Flash().Errf("Delete failed with %s", joinErrs(errs))
	}
	p.Refresh()

	return nil
}

func (p *Pod) shellCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := p.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}

	f, plain, err := p.App().factoryFor(path)
	if err != nil {
		p.App().Flash().Err(err)
		return nil
	}
	if !podIsRunning(f, plain) {
		p.App().Flash().Errf("%s is not in a running state", p.App().displayPath(path))
		return nil
	}

	if err := containerShellIn(p.App(), p, path, ""); err != nil {
		p.App().Flash().Err(err)
	}

	return nil
}

func (p *Pod) attachCmd(evt *tcell.EventKey) *tcell.EventKey {
	path := p.GetTable().GetSelectedItem()
	if path == "" {
		return evt
	}

	f, plain, err := p.App().factoryFor(path)
	if err != nil {
		p.App().Flash().Err(err)
		return nil
	}
	if !podIsRunning(f, plain) {
		p.App().Flash().Errf("%s is not in a happy state", p.App().displayPath(path))
		return nil
	}

	if err := containerAttachIn(p.App(), p, path, ""); err != nil {
		p.App().Flash().Err(err)
	}

	return nil
}

// sanitizeCmd sweeps the namespace of the cluster of the selected pod.
func (p *Pod) sanitizeCmd(*tcell.EventKey) *tcell.EventKey {
	path := p.GetTable().GetSelectedItem()
	if path == "" {
		if p.App().isFleet() {
			p.App().Flash().Err(errors.New("sanitize refused: select a pod of the cluster to sweep"))
			return nil
		}
		path = "_"
	}
	ref, err := p.App().mutate("sanitize", path)
	if err != nil {
		p.App().Flash().Err(err)
		return nil
	}
	res, err := dao.AccessorFor(ref.Factory, p.GVR())
	if err != nil {
		p.App().Flash().Err(err)
		return nil
	}
	s, ok := res.(dao.Sanitizer)
	if !ok {
		p.App().Flash().Err(fmt.Errorf("expecting a sanitizer for %q", p.GVR()))
		return nil
	}

	where := ""
	if ref.Cluster != "" {
		where = " on cluster [orange::b]" + p.App().clusterLabel(ref.Cluster) + "[-::-]"
	}
	msg := fmt.Sprintf("Sanitize deletes all pods in completed/error state%s\nPlease enter [orange::b]%s[-::-] to proceed.", where, magicPrompt)
	dialog.ShowConfirmAck(p.App().App, p.App().Content.Pages, magicPrompt, true, "Sanitize", msg, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*ref.Conn.Config().CallTimeout())
		defer cancel()
		total, err := s.Sanitize(ctx, p.GetTable().GetModel().GetNamespace())
		if err != nil {
			p.App().Flash().Err(err)
			return
		}
		p.App().Flash().Infof("Sanitized %d %s", total, p.GVR())
		p.Refresh()
	}, func() {})

	return nil
}

func (p *Pod) transferCmd(*tcell.EventKey) *tcell.EventKey {
	path := p.GetTable().GetSelectedItem()
	if path == "" {
		return nil
	}

	ref, err := p.App().mutate("transfer", path)
	if err != nil {
		p.App().Flash().Err(err)
		return nil
	}
	ns, n := client.Namespaced(ref.Path)
	ack := func(args dialog.TransferArgs) bool {
		local := args.To
		if !args.Download {
			local = args.From
		}
		if _, serr := os.Stat(local); !args.Download && errors.Is(serr, fs.ErrNotExist) {
			p.App().Flash().Err(serr)
			return false
		}

		opts := make([]string, 0, 10)
		opts = append(opts,
			"cp",
			strings.TrimSpace(args.From),
			strings.TrimSpace(args.To),
			fmt.Sprintf("--no-preserve=%t", args.NoPreserve),
			fmt.Sprintf("--retries=%d", args.Retries),
		)
		if args.CO != "" {
			opts = append(opts, "-c="+args.CO)
		}
		opts = append(opts, fmt.Sprintf("--retries=%d", args.Retries))

		cliOpts := shellOpts{
			background: true,
			args:       opts,
			context:    ref.Context,
		}
		op := trUpload
		if args.Download {
			op = trDownload
		}

		fqn := p.App().displayPath(path) + ":" + args.CO
		if rerr := runK(p.App(), &cliOpts); rerr != nil {
			p.App().cowCmd(rerr.Error())
		} else {
			p.App().Flash().Infof("%s successful on %s!", op, fqn)
		}
		return true
	}

	pod, err := fetchPod(ref.Factory, ref.Path)
	if err != nil {
		p.App().Flash().Err(err)
		return nil
	}

	opts := dialog.TransferDialogOpts{
		Title:      "Transfer",
		Containers: fetchContainers(&pod.ObjectMeta, &pod.Spec, false),
		Message:    "Download Files",
		Pod:        fmt.Sprintf("%s/%s:", ns, n),
		Ack:        ack,
		Retries:    defaultTxRetries,
		Cancel:     func() {},
	}
	d := p.App().Styles.Dialog()
	dialog.ShowUploads(&d, p.App().Content.Pages, &opts)

	return nil
}

// ----------------------------------------------------------------------------
// Helpers...

func containerShellIn(a *App, comp model.Component, path, co string) error {
	if co != "" {
		resumeShellIn(a, comp, path, co)
		return nil
	}

	f, plain, err := a.factoryFor(path)
	if err != nil {
		return err
	}
	pod, err := fetchPod(f, plain)
	if err != nil {
		return err
	}
	if dco, ok := dao.GetDefaultContainer(&pod.ObjectMeta, &pod.Spec); ok {
		resumeShellIn(a, comp, path, dco)
		return nil
	}

	cc := fetchContainers(&pod.ObjectMeta, &pod.Spec, false)
	if len(cc) == 1 {
		resumeShellIn(a, comp, path, cc[0])
		return nil
	}

	picker := NewPicker()
	picker.populate(cc)
	picker.SetSelectedFunc(func(_ int, co, _ string, _ rune) {
		resumeShellIn(a, comp, path, co)
	})

	return a.inject(picker, false)
}

func resumeShellIn(a *App, c model.Component, path, co string) {
	var err error
	c.Stop()
	defer func() {
		c.Start()
		a.QueueUpdate(func() {
			if err != nil {
				a.Flash().Errf("Shell exec failed: %s", err)
			}
		})
	}()

	err = shellIn(a, path, co)
}

// shellOptsFor returns what it takes to open a shell in the container of a pod
// of any cluster.
func shellOptsFor(ref *rowRef, co, platform string) *shellOpts {
	args := computeShellArgs(ref.Path, co, ref.Conn.Config().Flags(), platform)
	c := color.New(color.BgGreen).Add(color.FgBlack).Add(color.Bold)

	return &shellOpts{
		clear:   true,
		banner:  c.Sprintf(bannerFmt, ref.Path, co),
		args:    args,
		context: ref.Context,
	}
}

func shellIn(a *App, fqn, co string) error {
	ref, err := a.mutate("shell", fqn)
	if err != nil {
		return err
	}
	platform, err := getPodOS(ref.Factory, ref.Path)
	if err != nil {
		slog.Warn("OS detection failed (assuming linux)", slogs.Error, err)
		platform = "linux"
	}

	return runK(a, shellOptsFor(&ref, co, platform))
}

func containerAttachIn(a *App, comp model.Component, path, co string) error {
	if co != "" {
		resumeAttachIn(a, comp, path, co)
		return nil
	}

	f, plain, err := a.factoryFor(path)
	if err != nil {
		return err
	}
	pod, err := fetchPod(f, plain)
	if err != nil {
		return err
	}
	cc := fetchContainers(&pod.ObjectMeta, &pod.Spec, false)
	if len(cc) == 1 {
		resumeAttachIn(a, comp, path, cc[0])
		return nil
	}
	picker := NewPicker()
	picker.populate(cc)
	picker.SetSelectedFunc(func(_ int, co, _ string, _ rune) {
		resumeAttachIn(a, comp, path, co)
	})
	if err := a.inject(picker, false); err != nil {
		return err
	}

	return nil
}

func resumeAttachIn(a *App, c model.Component, path, co string) {
	c.Stop()
	defer c.Start()

	attachIn(a, path, co)
}

// attachOptsFor returns what it takes to attach to a container of a pod of any
// cluster.
func attachOptsFor(ref *rowRef, co string) *shellOpts {
	args := buildShellArgs("attach", ref.Path, co, ref.Conn.Config().Flags())
	c := color.New(color.BgGreen).Add(color.FgBlack).Add(color.Bold)

	return &shellOpts{
		clear:   true,
		banner:  c.Sprintf(bannerFmt, ref.Path, co),
		args:    args,
		context: ref.Context,
	}
}

func attachIn(a *App, path, co string) {
	ref, err := a.mutate("attach", path)
	if err != nil {
		a.Flash().Err(err)
		return
	}
	if err := runK(a, attachOptsFor(&ref, co)); err != nil {
		a.Flash().Errf("Attach exec failed: %s", err)
	}
}

func computeShellArgs(path, co string, flags *genericclioptions.ConfigFlags, platform string) []string {
	args := buildShellArgs("exec", path, co, flags)
	if platform == windowsOS {
		return append(args, "--", "cmd", "/c", winShellCheck)
	}

	return append(args, "--", "sh", "-c", shellCheck)
}

func isFlagSet(flag *string) (string, bool) {
	if flag == nil || *flag == "" {
		return "", false
	}

	return *flag, true
}

func buildShellArgs(cmd, path, co string, flags *genericclioptions.ConfigFlags) []string {
	args := make([]string, 0, 15)

	args = append(args, cmd, "-it")
	ns, po := client.Namespaced(path)
	if ns != client.BlankNamespace {
		args = append(args, "-n", ns)
	}
	args = append(args, po)
	if flags != nil {
		if v, ok := isFlagSet(flags.KubeConfig); ok {
			args = append(args, "--kubeconfig", v)
		}
		if v, ok := isFlagSet(flags.Context); ok {
			args = append(args, "--context", v)
		}
		if v, ok := isFlagSet(flags.BearerToken); ok {
			args = append(args, "--token", v)
		}
	}
	if co != "" {
		args = append(args, "-c", co)
	}

	return args
}

func fetchContainers(meta *metav1.ObjectMeta, spec *v1.PodSpec, allContainers bool) []string {
	nn := make([]string, 0, len(spec.Containers)+len(spec.EphemeralContainers)+len(spec.InitContainers))
	// put the default container as the first entry
	defaultContainer, ok := dao.GetDefaultContainer(meta, spec)
	if ok {
		nn = append(nn, defaultContainer)
	}

	for i := range spec.Containers {
		if spec.Containers[i].Name != defaultContainer {
			nn = append(nn, spec.Containers[i].Name)
		}
	}

	for i := range spec.InitContainers {
		isSidecar := spec.InitContainers[i].RestartPolicy != nil && *spec.InitContainers[i].RestartPolicy == v1.ContainerRestartPolicyAlways
		if allContainers || isSidecar {
			nn = append(nn, spec.InitContainers[i].Name)
		}
	}
	for i := range spec.EphemeralContainers {
		nn = append(nn, spec.EphemeralContainers[i].Name)
	}

	return nn
}

func fetchPod(f dao.Factory, path string) (*v1.Pod, error) {
	o, err := f.Get(client.PodGVR, path, true, labels.Everything())
	if err != nil {
		return nil, err
	}

	var pod v1.Pod
	err = runtime.DefaultUnstructuredConverter.FromUnstructured(o.(*unstructured.Unstructured).Object, &pod)
	if err != nil {
		return nil, err
	}

	return &pod, nil
}

func podIsRunning(f dao.Factory, fqn string) bool {
	po, err := fetchPod(f, fqn)
	if err != nil {
		slog.Error("Unable to fetch pod",
			slogs.FQN, fqn,
			slogs.Error, err,
		)
		return false
	}

	var re render.Pod
	return re.Phase(po.DeletionTimestamp, &po.Spec, &po.Status) == render.Running
}

func getPodOS(f dao.Factory, fqn string) (string, error) {
	po, err := fetchPod(f, fqn)
	if err != nil {
		return "", err
	}
	if podOS, ok := osFromSelector(po.Spec.NodeSelector); ok {
		return podOS, nil
	}

	node, err := dao.FetchNode(context.Background(), f, po.Spec.NodeName)
	if err == nil {
		if nodeOS, ok := osFromSelector(node.Labels); ok {
			return nodeOS, nil
		}
	}

	return "", errors.New("no os information available")
}

func osFromSelector(s map[string]string) (string, bool) {
	if platform, ok := s[osBetaSelector]; ok {
		return platform, ok
	}
	platform, ok := s[osSelector]

	return platform, ok
}
