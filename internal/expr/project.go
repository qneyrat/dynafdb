// Package expr: ProjectionExpression applied to an item.

package expr

import (
	"sort"

	"github.com/qneyrat/dynafdb/internal/types"
)

type projNode struct {
	leaf  bool
	names map[string]*projNode
	idx   map[int]*projNode
}

func (n *projNode) child(e PathElement) *projNode {
	if e.IsIndex {
		if n.idx == nil {
			n.idx = map[int]*projNode{}
		}
		if n.idx[e.Index] == nil {
			n.idx[e.Index] = &projNode{}
		}
		return n.idx[e.Index]
	}
	if n.names == nil {
		n.names = map[string]*projNode{}
	}
	if n.names[e.Name] == nil {
		n.names[e.Name] = &projNode{}
	}
	return n.names[e.Name]
}

// Project returns the parts of item that paths select, as GetItem, Query and Scan
// return them with a ProjectionExpression: a selected value is copied whole; maps
// keep only the selected keys that exist; lists keep only the selected elements that
// exist, in index order and packed ("l[3], l[0]" gives [l[0], l[3]]). Paths that
// select several parts of one map or list element are merged into one element
// ("l[2].x, l[2].z"). A path that does not exist, or goes through a value of the wrong
// type, selects nothing, and a map or list from which nothing is selected is left
// out. A nil item gives nil; otherwise the result is never nil (an empty Item when
// nothing matches). The result shares no memory with item.
func Project(item types.Item, paths []Path) types.Item {
	if item == nil {
		return nil
	}
	root := &projNode{}
	for _, p := range paths {
		n := root
		for _, e := range p {
			n = n.child(e)
		}
		n.leaf = true
	}
	out := types.Item{}
	for name, c := range root.names {
		v, ok := item[name]
		if !ok {
			continue
		}
		if v, ok := projectValue(v, c); ok {
			out[name] = v
		}
	}
	return out
}

// Apply is Project(item, p.Paths).
func (p *Projection) Apply(item types.Item) types.Item {
	return Project(item, p.Paths)
}

func projectValue(v types.AV, n *projNode) (types.AV, bool) {
	if n.leaf {
		return types.Clone(v), true
	}
	switch v.Kind {
	case types.KindM:
		if len(n.names) == 0 {
			return types.AV{}, false
		}
		m := map[string]types.AV{}
		for name, c := range n.names {
			if w, ok := v.M[name]; ok {
				if w, ok := projectValue(w, c); ok {
					m[name] = w
				}
			}
		}
		return types.M(m), len(m) > 0
	case types.KindL:
		if len(n.idx) == 0 {
			return types.AV{}, false
		}
		idx := make([]int, 0, len(n.idx))
		for i := range n.idx {
			idx = append(idx, i)
		}
		sort.Ints(idx)
		var l []types.AV
		for _, i := range idx {
			if i < len(v.L) {
				if w, ok := projectValue(v.L[i], n.idx[i]); ok {
					l = append(l, w)
				}
			}
		}
		return types.L(l...), len(l) > 0
	}
	return types.AV{}, false
}
