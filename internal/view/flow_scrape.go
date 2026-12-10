// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/derailed/k9s/internal/flow/source"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/kubernetes"
)

// dialer is what a podScraper needs of a connection: the client of its cluster.
type dialer interface {
	Dial() (kubernetes.Interface, error)
}

// podScraper reads the stats of the sidecar of a pod through the API server's
// proxy of pods, with the kube identity of its connection and over no other
// path: one GET, of the stats, of the pod it is asked for, on the cluster of
// that connection. What it reads is handed over and never logged.
type podScraper struct {
	conn dialer
}

var _ source.Scraper = (*podScraper)(nil)

func newPodScraper(c dialer) *podScraper { return &podScraper{conn: c} }

// Scrape implements source.Scraper.
func (p *podScraper) Scrape(ctx context.Context, namespace, pod string) (io.ReadCloser, error) {
	if p.conn == nil {
		return nil, errors.New("not connected")
	}
	cs, err := p.conn.Dial()
	if err != nil {
		return nil, err
	}

	params := map[string]string{"usedonly": ""}
	if f := source.ScrapeFilter(ctx); f != "" {
		params["filter"] = f
	}
	rc, err := cs.CoreV1().Pods(namespace).
		ProxyGet("", pod, strconv.Itoa(source.SidecarPort), source.StatsPath[1:], params).
		Stream(ctx)
	if err != nil {
		return nil, scrapeError(ctx, err)
	}

	return rc, nil
}

// scrapeError words what the API server said of a scrape for a lane: what
// failed and what to do about it, and nothing of what it answered.
func scrapeError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var st apierrors.APIStatus
	if !errors.As(err, &st) {
		return err
	}
	switch code := int(st.Status().Code); code {
	case http.StatusForbidden:
		return errors.New("forbidden: needs get on pods/proxy")
	case http.StatusUnauthorized:
		return errors.New("unauthorized")
	case http.StatusNotFound:
		return errors.New("pod or stats not found")
	case http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusGatewayTimeout:
		return fmt.Errorf("sidecar not answering (http %d)", code)
	default:
		return fmt.Errorf("http status %d", code)
	}
}
