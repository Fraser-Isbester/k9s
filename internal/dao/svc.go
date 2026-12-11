// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"context"
	"errors"
	"fmt"

	"github.com/derailed/k9s/internal/client"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

var (
	_ Accessor   = (*Service)(nil)
	_ Loggable   = (*Service)(nil)
	_ Controller = (*Service)(nil)
	_ PodLister  = (*Service)(nil)
)

// Service represents a k8s service.
type Service struct {
	Resource
}

// TailLogs tail logs for all pods represented by this Service.
func (s *Service) TailLogs(ctx context.Context, opts *LogOptions) ([]LogChan, error) {
	if _, err := s.local(opts.Path); err != nil {
		return nil, err
	}
	svc, err := s.GetInstance(opts.Path)
	if err != nil {
		return nil, err
	}
	if len(svc.Spec.Selector) == 0 {
		return nil, fmt.Errorf("no valid selector found on Service %s", opts.Path)
	}

	return podLogs(ctx, svc.Spec.Selector, opts)
}

// Pod returns a pod victim by name.
func (s *Service) Pod(fqn string) (string, error) {
	svc, err := s.GetInstance(fqn)
	if err != nil {
		return "", err
	}

	return podFromSelector(s.Factory, svc.Namespace, svc.Spec.Selector)
}

// Pods returns all pods matching the service selector.
func (s *Service) Pods(fqn string) ([]string, error) {
	svc, err := s.GetInstance(fqn)
	if err != nil {
		return nil, err
	}

	return podsFromSelector(s.Factory, svc.Namespace, svc.Spec.Selector)
}

// GetInstance returns a service instance.
func (s *Service) GetInstance(fqn string) (*v1.Service, error) {
	o, err := s.getFactory().Get(s.gvr, fqn, true, labels.Everything())
	if err != nil {
		return nil, err
	}

	var svc v1.Service
	err = runtime.DefaultUnstructuredConverter.FromUnstructured(o.(*unstructured.Unstructured).Object, &svc)
	if err != nil {
		return nil, errors.New("expecting Service resource")
	}

	return &svc, nil
}

// ----------------------------------------------------------------------------
// Helpers...

func podFromSelector(f Factory, ns string, sel map[string]string) (string, error) {
	pods, err := podsFromSelector(f, ns, sel)
	if err != nil {
		return "", err
	}

	return pods[0], nil
}

func podsFromSelector(f Factory, ns string, sel map[string]string) ([]string, error) {
	if len(sel) == 0 {
		return nil, fmt.Errorf("no valid selector")
	}

	return podsFromK8sSelector(f, ns, labels.Set(sel).AsSelector())
}

func podsFromLabelSelector(f Factory, ns string, sel *metav1.LabelSelector) ([]string, error) {
	if sel == nil || (len(sel.MatchLabels) == 0 && len(sel.MatchExpressions) == 0) {
		return nil, fmt.Errorf("no valid selector")
	}
	lsel, err := metav1.LabelSelectorAsSelector(sel)
	if err != nil {
		return nil, err
	}

	return podsFromK8sSelector(f, ns, lsel)
}

func podsFromK8sSelector(f Factory, ns string, sel labels.Selector) ([]string, error) {
	oo, err := f.List(client.PodGVR, ns, true, sel)
	if err != nil {
		return nil, err
	}

	if len(oo) == 0 {
		return nil, fmt.Errorf("no matching pods for %v", sel)
	}

	pods := make([]string, 0, len(oo))
	for _, o := range oo {
		var pod v1.Pod
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(o.(*unstructured.Unstructured).Object, &pod); err != nil {
			return nil, err
		}
		pods = append(pods, client.FQN(pod.Namespace, pod.Name))
	}

	return pods, nil
}
