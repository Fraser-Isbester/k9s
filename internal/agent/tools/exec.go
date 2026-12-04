// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"context"
	"errors"
	"io"

	"github.com/derailed/k9s/internal/client"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"
)

// apiExecutor runs commands through the API server of the cluster.
type apiExecutor struct{}

// Exec implements Executor.
func (apiExecutor) Exec(ctx context.Context, conn client.Connection, ns, pod, container string, argv []string, out, errOut io.Writer) (int, error) {
	cfg, err := conn.RestConfig()
	if err != nil {
		return 0, err
	}
	dial, err := conn.Dial()
	if err != nil {
		return 0, err
	}
	req := dial.CoreV1().RESTClient().Post().Resource("pods").Namespace(ns).Name(pod).SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{Container: container, Command: argv, Stdout: true, Stderr: true}, scheme.ParameterCodec)
	ex, err := remotecommand.NewSPDYExecutor(cfg, "POST", req.URL())
	if err != nil {
		return 0, err
	}
	err = ex.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: out, Stderr: errOut})
	var ee utilexec.ExitError
	if errors.As(err, &ee) && ee.Exited() {
		return ee.ExitStatus(), nil
	}

	return 0, err
}

func (r *Registry) executor() Executor {
	if r.o.Exec != nil {
		return r.o.Exec
	}

	return apiExecutor{}
}
