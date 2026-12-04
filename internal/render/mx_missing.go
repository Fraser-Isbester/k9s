// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render

import "github.com/derailed/k9s/internal/model1"

const (
	colCPUofReq = "%CPU/R"
	colCPUofLim = "%CPU/L"
	colMEMofReq = "%MEM/R"
	colMEMofLim = "%MEM/L"
)

var (
	// usageCols are the columns of a pod or a container that tell its usage.
	usageCols = []string{colCPU, colCPUofReq, colCPUofLim, colMEM, colMEMofReq, colMEMofLim}
	// nodeUsageCols are the columns of a node that tell its usage.
	nodeUsageCols = []string{colCPU, "%CPU", colMEM, "%MEM"}
)

// naMX shows n/a in the usage columns of a row the metrics source has no
// sample for: zero would claim the resource uses nothing.
func naMX(h model1.Header, f model1.Fields, cols ...string) {
	for _, c := range cols {
		if i, ok := h.IndexOf(c, true); ok && i < len(f) {
			f[i] = NAValue
		}
	}
}
