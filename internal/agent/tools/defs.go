// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/derailed/k9s/internal/client/prom"
	"github.com/xeipuuv/gojsonschema"
)

// args is every argument any tool takes, so that one decoding serves all.
type args struct {
	Cluster  string   `json:"cluster"`
	Clusters []string `json:"clusters"`

	Resource      string `json:"resource"`
	Name          string `json:"name"`
	Namespace     string `json:"namespace"`
	Filter        string `json:"filter"`
	LabelSelector string `json:"labelSelector"`
	FieldSelector string `json:"fieldSelector"`
	Limit         int    `json:"limit"`
	Continue      string `json:"continue"`
	Format        string `json:"format"`
	ShowManaged   bool   `json:"showManaged"`

	Pod          string `json:"pod"`
	Container    string `json:"container"`
	TailLines    int    `json:"tailLines"`
	SinceSeconds int    `json:"sinceSeconds"`
	Previous     bool   `json:"previous"`
	Grep         string `json:"grep"`

	Kind        string   `json:"kind"`
	Types       []string `json:"types"`
	Kinds       []string `json:"kinds"`
	OnlyDrifted *bool    `json:"onlyDrifted"`

	Manifest       string `json:"manifest"`
	ForceConflicts bool   `json:"forceConflicts"`

	Propagation        string `json:"propagation"`
	GracePeriodSeconds *int64 `json:"gracePeriodSeconds"`
	Replicas           *int   `json:"replicas"`

	PatchType string            `json:"type"`
	Patch     string            `json:"patch"`
	Set       map[string]string `json:"set"`
	Remove    []string          `json:"remove"`

	Command        []string `json:"command"`
	TimeoutSeconds int      `json:"timeoutSeconds"`

	Query      string `json:"query"`
	Start      string `json:"start"`
	End        string `json:"end"`
	Step       string `json:"step"`
	Profile    string `json:"profile"`
	Engine     string `json:"engine"`
	Model      string `json:"model"`
	OnlyIssues bool   `json:"onlyIssues"`
}

// tool is a tool of the registry.
type tool struct {
	name     string
	desc     string
	required []string
	props    props
	mutating bool

	// clusterArg tells the tool takes a cluster; cross, a list of clusters.
	clusterArg bool
	cross      bool
	needsExec  bool
	needsView  bool

	// describe summarizes a call, from arguments that may be incomplete.
	describe func(a *args) (verb, object string)
	read     func(cc *callCtx) (*output, error)
	plan     func(cc *callCtx) (*plan, error)

	schema   json.RawMessage
	compiled *gojsonschema.Schema
}

// Argument names and the keys the tools write.
const (
	argCluster   = "cluster"
	argClusters  = "clusters"
	argResource  = "resource"
	argNamespace = "namespace"
	argName      = "name"
	argPod       = "pod"
	argKind      = "kind"
	argLimit     = "limit"
	argPatch     = "patch"
	argCommand   = "command"
	argType      = "type"
	argFilter    = "filter"
	argView      = "view"

	keyMetadata = "metadata"
	colName     = "NAME"
)

// Tool names.
const (
	toolListClusters     = "list_clusters"
	toolListAPI          = "list_api_resources"
	toolList             = "list_resources"
	toolGet              = "get_resource"
	toolDescribe         = "describe_resource"
	toolLogs             = "get_logs"
	toolEvents           = "list_events"
	toolDrift            = "fleet_drift"
	toolDriftDiff        = "drift_diff"
	toolMesh             = "mesh_identity"
	toolView             = "current_view"
	toolNavigate         = "navigate_view"
	toolPromQuery        = "prom_query"
	toolFleetMetrics     = "fleet_metrics"
	toolCheckPerms       = "check_permissions"
	toolGPUSummary       = "gpu_summary"
	toolInferenceMetrics = "inference_metrics"
	toolApply            = "apply_manifest"
	toolDelete           = "delete_resource"
	toolScale            = "scale"
	toolRestart          = "restart"
	toolPatch            = "patch_resource"
	toolLabel            = "label_resource"
	toolAnnotate         = "annotate_resource"
	toolExec             = "exec"
	namespacedHint       = "Namespace. Required for namespaced resources; ignored for cluster-scoped ones."
	resourceHint         = "Resource type: plural, singular, short name or kind, such as pods, deploy, sts or Deployment. " +
		"Use list_api_resources to see what the cluster serves."
	maxLimit          = 500
	defaultListLimit  = 100
	defaultTailLines  = 200
	maxTailLines      = 2000
	defaultExecSecond = 30
	maxExecSecond     = 120
)

func withCluster(p props) props {
	p[argCluster] = clusterProp

	return p
}

// allTools returns fresh definitions of every tool, reads first.
func allTools() []*tool {
	return append(readTools(), writeTools()...)
}

func readTools() []*tool {
	return []*tool{
		{
			name: toolListClusters,
			desc: "List the clusters of this session: context name, alias, whether it is the current context, health, last error, whether it is read-only or writable, " +
				"whether its changes are auto-approved, and the server version. Start here: every other tool needs a context name from this list.",
			props:    props{},
			describe: func(*args) (string, string) { return argClusters, "" },
			read:     readClusters,
		},
		{
			name: toolListAPI,
			desc: "List the resource types a cluster serves (name, short names, API version, namespaced, kind), optionally keeping those matching a text. " +
				"Use it to find custom resources and the exact resource name.",
			required:   []string{argCluster},
			props:      withCluster(props{argFilter: sStr("Keep the resources whose name, short name, kind or group contains this text, case-insensitive.")}),
			describe:   func(a *args) (string, string) { return "api-resources", a.Filter },
			clusterArg: true,
			read:       readAPIResources,
		},
		{
			name: toolList,
			desc: "List the objects of a resource type in one cluster as a table, like kubectl get. Blank namespace lists all namespaces. " +
				"Results are capped: narrow with namespace, labelSelector or fieldSelector, or page with limit and continue.",
			required: []string{argCluster, argResource},
			props: withCluster(props{
				argResource:     sStr(resourceHint),
				argNamespace:    sStr("Namespace to list. Blank lists all namespaces."),
				"labelSelector": sStr("Label selector, such as app=api,tier!=db."),
				"fieldSelector": sStr("Field selector, such as status.phase=Running."),
				argLimit:        sInt("Maximum rows to return. Default 100.", 1, maxLimit),
				"continue":      sStr("The continue token a previous call reported, to get the next page."),
			}),
			describe: func(a *args) (string, string) {
				if a.Namespace == "" {
					return verbList, a.Resource + " (all namespaces)"
				}

				return verbList, a.Resource + " in " + a.Namespace
			},
			clusterArg: true,
			read:       readList,
		},
		{
			name:     toolGet,
			desc:     "Get one object of a cluster as YAML or JSON, like kubectl get -o yaml. Secret values are redacted. managedFields are left out unless asked for.",
			required: []string{argCluster, argResource, argName},
			props: withCluster(props{
				argResource:   sStr(resourceHint),
				argName:       sStr("Object name."),
				argNamespace:  sStr(namespacedHint),
				"format":      sEnum("Output format. Default yaml.", "yaml", "json"),
				"showManaged": sBool("Include metadata.managedFields."),
			}),
			describe:   func(a *args) (string, string) { return "get", objectOf(a) },
			clusterArg: true,
			read:       readGet,
		},
		{
			name:     toolDescribe,
			desc:     "Describe one object of a cluster, like kubectl describe: its state, conditions and recent events in a readable form.",
			required: []string{argCluster, argResource, argName},
			props: withCluster(props{
				argResource:  sStr(resourceHint),
				argName:      sStr("Object name."),
				argNamespace: sStr(namespacedHint),
			}),
			describe:   func(a *args) (string, string) { return "describe", objectOf(a) },
			clusterArg: true,
			read:       readDescribe,
		},
		{
			name: toolLogs,
			desc: "Read the logs of a pod of a cluster, like kubectl logs. Returns the last lines, capped in size. " +
				"Use grep to keep the matching lines, previous for a container that restarted.",
			required: []string{argCluster, argNamespace, argPod},
			props: withCluster(props{
				argNamespace:   sStr("Namespace of the pod."),
				argPod:         sStr("Pod name."),
				"container":    sStr("Container name. Required when the pod has several."),
				"tailLines":    sInt("Number of lines from the end. Default 200.", 1, maxTailLines),
				"sinceSeconds": sInt("Only lines newer than this many seconds.", 1, 0),
				"previous":     sBool("Read the logs of the previous instance of the container."),
				"grep":         sStr("Keep the lines containing this text, case-insensitive."),
			}),
			describe: func(a *args) (string, string) {
				o := a.Namespace + "/" + a.Pod
				if a.Container != "" {
					o += "/" + a.Container
				}

				return "logs", o
			},
			clusterArg: true,
			read:       readLogs,
		},
		{
			name:     toolEvents,
			desc:     "List the events of a cluster, oldest first, optionally for one namespace or one object. Warnings are what usually explains a failure.",
			required: []string{argCluster},
			props: withCluster(props{
				argNamespace:   sStr("Namespace. Blank lists all namespaces."),
				argKind:        sStr("Only events about objects of this kind, such as Pod."),
				argName:        sStr("Only events about the object of this name."),
				"types":        sEnums("Event types to keep. Default both.", "Normal", "Warning"),
				"sinceSeconds": sInt("Only events newer than this many seconds.", 1, 0),
				argLimit:       sInt("Maximum events to return, the newest. Default 100.", 1, maxLimit),
			}),
			describe: func(a *args) (string, string) {
				o := a.Namespace
				if a.Name != "" {
					o = strings.TrimPrefix(o+"/"+a.Name, "/")
				}

				return "events", o
			},
			clusterArg: true,
			read:       readEvents,
		},
		{
			name: toolDrift,
			desc: "Compare the workloads (Deployments, StatefulSets, DaemonSets) of several clusters and list where they differ: images, replicas, readiness, revisions. " +
				"Name the clusters to compare, at least two. Use drift_diff for the details of one workload.",
			required: []string{argClusters},
			props: props{
				argClusters:   sStrs("Context names of the clusters to compare, at least two.", 2),
				argNamespace:  sStr("Namespace to compare. Blank compares all namespaces."),
				"kinds":       sEnums("Workload kinds to compare. Default all three.", "Deployment", "StatefulSet", "DaemonSet"),
				"onlyDrifted": sBool("Only list the workloads that differ. Default true."),
				argLimit:      sInt("Maximum rows to return. Default 100.", 1, maxLimit),
			},
			describe: func(a *args) (string, string) { return "drift", strings.Join(a.Clusters, ", ") },
			cross:    true,
			read:     readDrift,
		},
		{
			name:     toolDriftDiff,
			desc:     "Show how one workload differs between several clusters, as a diff of the pod templates.",
			required: []string{argClusters, argKind, argNamespace, argName},
			props: props{
				argClusters:  sStrs("Context names of the clusters to compare, at least two.", 2),
				argKind:      sEnum("Workload kind.", "Deployment", "StatefulSet", "DaemonSet"),
				argNamespace: sStr("Namespace of the workload."),
				argName:      sStr("Workload name."),
			},
			describe: func(a *args) (string, string) { return "drift diff", a.Kind + " " + a.Namespace + "/" + a.Name },
			cross:    true,
			read:     readDriftDiff,
		},
		{
			name: toolMesh,
			desc: "Show how a cluster takes part in the Istio mesh: cluster ID, network, regions, revisions, version, " +
				"and the remote clusters it knows (IDs, API servers and secret names only).",
			required:   []string{argCluster},
			props:      withCluster(props{}),
			describe:   func(*args) (string, string) { return "mesh", "" },
			clusterArg: true,
			read:       readMesh,
		},
		{
			name: toolPromQuery,
			desc: "Run an instant or range PromQL query against one cluster or fan-out across multiple clusters. " +
				`Pass "cluster" for one cluster, or "clusters" (e.g. ["*"] for all clusters). ` +
				"Omit start for an instant query; pass start (RFC3339 or relative duration like 1h) for a range query. " +
				"Clusters without Prometheus configured or reachable are reported cleanly per cluster. " +
				"A cluster on a metrics source shared with others refuses a query whose selectors lack its matchers, and names them.",
			required: []string{"query"},
			props: props{
				argCluster:  sStr("Context name of one cluster to query. Omit when using clusters."),
				argClusters: sStrs(`Context names of clusters to query, or ["*"] for all fleet clusters.`, 1),
				"query":     sStr("PromQL expression to evaluate."),
				"start":     sStr("Range query start: RFC3339 timestamp or relative duration before end (e.g. 30m, 1h). Omit for an instant query."),
				"end":       sStr("Range query end: RFC3339 timestamp or 'now'. Default now."),
				"step":      sStr("Range query step duration (e.g. 30s, 1m, 5m). Default 1m."),
				argLimit:    sInt("Maximum series to return per cluster. Default 50.", 1, maxLimit),
			},
			describe: func(a *args) (string, string) {
				if a.Start != "" {
					return "prom range", a.Query
				}
				return "prom query", a.Query
			},
			read: readPromQuery,
		},
		{
			name: toolFleetMetrics,
			desc: "Return a fast, concise fleet-wide summary of cluster health, metrics source status " +
				"and Prometheus target counts across all clusters or a specified subset.",
			props: props{
				argClusters: sStrs(`Optional context names of clusters to summarize, or ["*"] for all fleet clusters. Default all.`, 1),
			},
			describe: func(a *args) (string, string) {
				if len(a.Clusters) > 0 {
					return "fleet metrics", strings.Join(a.Clusters, ", ")
				}
				return "fleet metrics", scopeAll
			},
			read: readFleetMetrics,
		},
		{
			name: toolCheckPerms,
			desc: "Run a fast parallel RBAC and telemetry permission preflight across one or more clusters. " +
				"Checks read, debug, remediate, and telemetry (PromQL/GMP) capabilities and groups identical results into a compact summary.",
			props: props{
				argClusters:  sStrs(`Optional context names of clusters to check, or ["*"] for all fleet clusters. Default ["*"].`, 1),
				argNamespace: sStr("Optional namespace for namespaced RBAC checks. Blank checks cluster-wide."),
				"profile":    sEnum("Capability profile to check. Default all.", scopeAll, "read", "debug", "remediate", "telemetry"),
			},
			describe: func(a *args) (string, string) {
				p := a.Profile
				if p == "" {
					p = scopeAll
				}
				if len(a.Clusters) > 0 {
					return "check permissions", p + " on " + strings.Join(a.Clusters, ", ")
				}
				return "check permissions", p + " on all"
			},
			read: readCheckPerms,
		},
		{
			name: toolGPUSummary,
			desc: "Summarize GPU and accelerator inventory, utilization, hardware faults (XID, ECC DBE, NVLink, thermal/power throttling), " +
				"stragglers, and zombie GPUs across one cluster or multiple clusters, grouped by topology domain " +
				"(NVL72/IMEX clique, GKE block, AWS UltraServer, rack, nodepool, or zone).",
			props: props{
				argCluster:   sStr("Context name of one cluster to inspect. Omit when using clusters."),
				argClusters:  sStrs(`Context names of clusters to inspect, or ["*"] for all fleet clusters. Default ["*"].`, 1),
				"onlyIssues": sBool("Only include topology domains and devices with hardware faults, stragglers, or zombie GPUs."),
			},
			describe: func(a *args) (string, string) {
				if a.Cluster != "" {
					return labelGPUSummary, a.Cluster
				}
				if len(a.Clusters) > 0 {
					return labelGPUSummary, strings.Join(a.Clusters, ", ")
				}
				return labelGPUSummary, scopeAll
			},
			read: readGPUSummary,
		},
		{
			name: toolInferenceMetrics,
			desc: "Evaluate declarative LLM inference engine telemetry packs (vLLM, SGLang, TensorRT-LLM: KV-cache usage, waiting queue, " +
				"preemptions, TTFT p99, ITL/TPOT p99, token throughput) across one cluster or multiple clusters. " +
				`Pass engine "auto" to probe all built-in packs and return active engines. ` +
				"Honors cluster isolation matchers on shared Prometheus/GMP sources and rejects stale answers.",
			props: props{
				"engine":     sEnum(`Inference engine pack to evaluate. Default "auto".`, "auto", prom.EngineVLLM, prom.EngineSGLang, prom.EngineTRTLLM),
				argCluster:   sStr("Context name of one cluster to query. Omit when using clusters."),
				argClusters:  sStrs(`Context names of clusters to query, or ["*"] for all fleet clusters. Default ["*"].`, 1),
				argNamespace: sStr("Optional namespace label filter."),
				"model":      sStr("Optional model name label filter."),
				argLimit:     sInt("Maximum series to return per metric. Default 50.", 1, maxLimit),
			},
			describe: func(a *args) (string, string) {
				eng := a.Engine
				if eng == "" {
					eng = "auto"
				}
				if a.Cluster != "" {
					return labelInferenceMetrics, eng + " on " + a.Cluster
				}
				if len(a.Clusters) > 0 {
					return labelInferenceMetrics, eng + " on " + strings.Join(a.Clusters, ", ")
				}
				return labelInferenceMetrics, eng + " on all"
			},
			read: readInferenceMetrics,
		},
		{
			name: toolView,
			desc: "Say what the user is looking at in k9s: the resource view, namespace, filter, " +
				"the selected row, marked rows, and any redacted visible excerpt (logs/YAML/describe).",
			props:     props{},
			describe:  func(*args) (string, string) { return argView, "" },
			needsView: true,
			read:      readView,
		},
	}
}

// objectOf names an object as resource ns/name.
func objectOf(a *args) string {
	if a.Namespace == "" {
		return a.Resource + " " + a.Name
	}

	return fmt.Sprintf("%s %s/%s", a.Resource, a.Namespace, a.Name)
}
