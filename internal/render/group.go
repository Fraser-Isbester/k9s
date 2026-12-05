// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render

import "github.com/derailed/k9s/internal/model1"

// The renderers below tell how the rows of an object that lives on several
// clusters are folded into one, see model1.GroupSpecer. What they do not
// mention is shown by model1.Default.

var (
	_ model1.GroupSpecer = Deployment{}
	_ model1.GroupSpecer = StatefulSet{}
	_ model1.GroupSpecer = DaemonSet{}
	_ model1.GroupSpecer = Service{}
)

// GroupSpec implements model1.GroupSpecer.
const (
	colUpToDate  = "UP-TO-DATE"
	colAvailable = "AVAILABLE"
)

func (Deployment) GroupSpec(h model1.Header) model1.GroupSpec {
	return model1.GroupSpec{
		Aggs: map[string]model1.AggFunc{
			colReady:     model1.AggSumRatio,
			colUpToDate:  model1.AggSum,
			colAvailable: model1.AggSum,
		},
		Breakdown: breakdownCol(h, colReady),
	}
}

// GroupSpec implements model1.GroupSpecer.
func (StatefulSet) GroupSpec(h model1.Header) model1.GroupSpec {
	return model1.GroupSpec{
		Aggs:      map[string]model1.AggFunc{colReady: model1.AggSumRatio},
		Breakdown: breakdownCol(h, colReady),
	}
}

// GroupSpec implements model1.GroupSpecer.
func (DaemonSet) GroupSpec(h model1.Header) model1.GroupSpec {
	return model1.GroupSpec{
		Aggs: map[string]model1.AggFunc{
			colDesired:   model1.AggSum,
			colCurrent:   model1.AggSum,
			colReady:     model1.AggSum,
			colUpToDate:  model1.AggSum,
			colAvailable: model1.AggSum,
		},
		Breakdown: breakdownCol(h, colReady),
	}
}

// GroupSpec implements model1.GroupSpecer.
func (Service) GroupSpec(model1.Header) model1.GroupSpec {
	return model1.GroupSpec{
		Aggs: map[string]model1.AggFunc{
			colType:  model1.AggSame,
			colPorts: model1.AggUnion,
		},
	}
}

// breakdownCol returns the column to break the group down by, if the header
// has it.
func breakdownCol(h model1.Header, name string) string {
	if _, ok := h.IndexOf(name, true); ok {
		return name
	}

	return ""
}
