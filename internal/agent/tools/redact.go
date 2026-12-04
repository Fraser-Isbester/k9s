// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"encoding/base64"
	"fmt"
	"regexp"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	kindSecret    = "Secret"
	kindConfigMap = "ConfigMap"

	lastApplied     = "kubectl.kubernetes.io/last-applied-configuration"
	remoteSecretKey = "istio/multiCluster"                  //nolint:gosec // a label name, not a credential.
	saTokenType     = "kubernetes.io/service-account-token" //nolint:gosec // a secret type, not a credential.
	redactedKubecfg = "<redacted: kubeconfig, %d bytes>"
)

var (
	// credentialLine matches the fields of a kubeconfig that carry credentials, wherever they appear.
	credentialLine = regexp.MustCompile(`(?i)\b((?:client-key-data|client-key|id-token|refresh-token|access-token)"?\s*[:=]\s*)("[^"\n]*"|\S+)`)
	bearerLine     = regexp.MustCompile(`(?m)^(\s*"?token"?\s*:\s*)[A-Za-z0-9._~+/=-]{24,}\s*$`)
	privateKey     = regexp.MustCompile(`(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|\z)`)
)

// scrubText is the last line of defense over any text sent to the model: it blanks
// what is shaped like a credential, whatever produced it.
func scrubText(s string) string {
	s = privateKey.ReplaceAllString(s, "<redacted: private key>")
	s = credentialLine.ReplaceAllString(s, "${1}<redacted>")

	return bearerLine.ReplaceAllString(s, "${1}<redacted>")
}

// looksLikeKubeconfig tells if a value is a kubeconfig, by its keys.
func looksLikeKubeconfig(s string) bool {
	has := func(key string) bool {
		return strings.Contains(s, key+":") || strings.Contains(s, `"`+key+`"`)
	}

	return has("clusters") && (has("users") || has("contexts")) && (has("server") || has("current-context"))
}

// redactObject blanks, in place, what the model must not see in an object.
// Secrets lose their data unless the registry reveals secrets, which never
// covers the credentials of a cluster: Istio remote secrets, service account
// tokens and anything shaped like a kubeconfig stay hidden.
func (r *Registry) redactObject(o *unstructured.Unstructured, showManaged bool) {
	if !showManaged {
		unstructured.RemoveNestedField(o.Object, "metadata", "managedFields")
	}
	switch o.GetKind() {
	case kindSecret:
		r.redactSecret(o)
	case kindConfigMap:
		redactConfigMap(o)
	}
	scrubValues(o.Object)
}

func (r *Registry) redactSecret(o *unstructured.Unstructured) {
	anns := o.GetAnnotations()
	if _, ok := anns[lastApplied]; ok {
		delete(anns, lastApplied)
		o.SetAnnotations(anns)
	}
	typ, _, _ := unstructured.NestedString(o.Object, "type")
	hard := o.GetLabels()[remoteSecretKey] == "true" || typ == saTokenType
	for _, field := range []string{"data", "stringData"} {
		m, found, _ := unstructured.NestedMap(o.Object, field)
		if !found {
			continue
		}
		for k, v := range m {
			s, _ := v.(string)
			raw := s
			if field == "data" {
				if dec, err := base64.StdEncoding.DecodeString(s); err == nil {
					raw = string(dec)
				}
			}
			switch {
			case looksLikeKubeconfig(raw):
				m[k] = fmt.Sprintf(redactedKubecfg, len(raw))
			case hard || !r.o.RevealSecrets:
				m[k] = fmt.Sprintf("<redacted: %d bytes>", len(raw))
			}
		}
		_ = unstructured.SetNestedMap(o.Object, m, field)
	}
}

func redactConfigMap(o *unstructured.Unstructured) {
	m, found, _ := unstructured.NestedMap(o.Object, "data")
	if !found {
		return
	}
	for k, v := range m {
		if s, ok := v.(string); ok && looksLikeKubeconfig(s) {
			m[k] = fmt.Sprintf(redactedKubecfg, len(s))
		}
	}
	_ = unstructured.SetNestedMap(o.Object, m, "data")
}

// scrubValues blanks kubeconfigs and private keys held by string values anywhere in an object.
func scrubValues(v any) {
	switch t := v.(type) {
	case map[string]any:
		for k, e := range t {
			if s, ok := e.(string); ok {
				switch {
				case looksLikeKubeconfig(s):
					t[k] = fmt.Sprintf(redactedKubecfg, len(s))
				case privateKey.MatchString(s):
					t[k] = privateKey.ReplaceAllString(s, "<redacted: private key>")
				}
				continue
			}
			scrubValues(e)
		}
	case []any:
		for i, e := range t {
			if s, ok := e.(string); ok && looksLikeKubeconfig(s) {
				t[i] = fmt.Sprintf(redactedKubecfg, len(s))
				continue
			}
			scrubValues(e)
		}
	}
}
