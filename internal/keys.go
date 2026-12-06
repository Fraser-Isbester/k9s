// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package internal

// ContextKey represents context key.
type ContextKey string

// A collection of context keys.
const (
	KeyFactory       ContextKey = "factory"
	KeyLabels        ContextKey = "labels"
	KeyFields        ContextKey = "fields"
	KeyTable         ContextKey = "table"
	KeyDir           ContextKey = "dir"
	KeyPath          ContextKey = "path"
	KeySubject       ContextKey = "subject"
	KeyGVR           ContextKey = "gvr"
	KeyFQN           ContextKey = "fqn"
	KeyForwards      ContextKey = "forwards"
	KeyContainers    ContextKey = "containers"
	KeyBenchCfg      ContextKey = "benchcfg"
	KeyAliases       ContextKey = "aliases"
	KeyUID           ContextKey = "uid"
	KeySubjectKind   ContextKey = "subjectKind"
	KeySubjectName   ContextKey = "subjectName"
	KeyNamespace     ContextKey = "namespace"
	KeyCluster       ContextKey = "cluster"
	KeyApp           ContextKey = "app"
	KeyStyles        ContextKey = "styles"
	KeyMetrics       ContextKey = "metrics"
	KeyHasMetrics    ContextKey = "has-metrics"
	KeyToast         ContextKey = "toast"
	KeyWithMetrics   ContextKey = "withMetrics"
	KeyViewConfig    ContextKey = "viewConfig"
	KeyWait          ContextKey = "wait"
	KeyPodCounting   ContextKey = "podCounting"
	KeyEnableImgScan ContextKey = "vulScan"
	KeyFleet         ContextKey = "fleet"
	KeyClusterPin    ContextKey = "clusterPin"
	KeyFleetInfo     ContextKey = "fleetInfo"
	KeyFleetCatalog  ContextKey = "fleetCatalog"
	// KeyFleetGroup carries the *fleetgroup.Spec a table merged across a fleet is
	// folded by, one row per object. Without it, there is a row per cluster.
	KeyFleetGroup ContextKey = "fleetGroup"
	// KeyUnavailable carries the error that says the cluster a view is bound to
	// can't be served. A model fed such a context lists nothing.
	KeyUnavailable ContextKey = "unavailable"
)
