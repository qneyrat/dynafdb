// Package expr: overlap and conflict detection between the paths of an
// UpdateExpression or a ProjectionExpression.
//
// DynamoDB inserts the paths into a tree in reverse textual order and fails on the
// first one that overlaps (equal to, prefix of, or extension of an earlier one) or
// conflicts (a map key where a list index already is, or the reverse). The message
// names the path being inserted and one path already in the tree, found by walking
// down from the node where the clash happened, taking at each node the first child in
// java.util.HashMap iteration order (lowest bucket, earliest inserted on a tie). The
// child's hash is fitted, not known: the java.lang.String hash of its name, or its
// index, plus pathPickOffset. That offset is the only one of the 2^23 values that
// matter (tables up to 128 children) to reproduce 2876 answers of DynamoDB Local
// (sibling names and indexes, nested parents, up to 120 siblings); it then matched
// all 534 answers of a held-out batch. testdata/adv_oracle.json holds both
// (testdata/adv/sibling_exprs.json lists the expressions).
//
// The same tree orders the actions of ApplyUpdate (actionOrder): DynamoDB Local
// applies them in a depth-first walk of it, which decides the run-time error reported
// when several actions fail (checked on the random pairs of testdata/adv_eval.json).

package expr

import "sort"

type pathNode struct {
	children []pathChild // insertion order
	terminal bool
}

type pathChild struct {
	key  PathElement
	node *pathNode
}

type pathTree struct {
	root pathNode
}

func (n *pathNode) child(e PathElement) *pathNode {
	for _, c := range n.children {
		if c.key == e {
			return c.node
		}
	}
	return nil
}

// insert adds p, returning the overlap or conflict detail message on a clash.
func (t *pathTree) insert(p Path) (string, bool) {
	n := &t.root
	for i, e := range p {
		if len(n.children) > 0 && n.children[0].key.IsIndex != e.IsIndex {
			return sprintf(msgConflict, formatPathList(p), formatPathList(n.describe(p[:i]))), false
		}
		c := n.child(e)
		if c != nil && (c.terminal || i == len(p)-1) {
			return sprintf(msgOverlap, formatPathList(p), formatPathList(n.describe(p[:i]))), false
		}
		if c == nil {
			c = &pathNode{}
			n.children = append(n.children, pathChild{key: e, node: c})
		}
		n = c
	}
	n.terminal = true
	return "", true
}

// describe returns one path of the subtree under n, which is reached by prefix.
func (n *pathNode) describe(prefix Path) Path {
	out := append(Path(nil), prefix...)
	for len(n.children) > 0 {
		c := n.pick()
		out = append(out, c.key)
		n = c.node
	}
	return out
}

// pathPickOffset is added to a child's name hash or index before java.util.HashMap
// spreads it into a bucket (see the comment at the top of this file).
const pathPickOffset = 0xFDF81

func (n *pathNode) pick() pathChild {
	best, bb := 0, childBucket(n.children[0].key, len(n.children))
	for i := 1; i < len(n.children); i++ {
		if b := childBucket(n.children[i].key, len(n.children)); b < bb {
			best, bb = i, b
		}
	}
	return n.children[best]
}

// childBucket is the java.util.HashMap bucket of a child among n siblings, with the
// fitted hash (see the comment at the top of this file).
func childBucket(e PathElement, n int) uint32 {
	h := int32(e.Index)
	if !e.IsIndex {
		h = javaStringHash(e.Name)
	}
	return javaSpread(h+pathPickOffset) & (javaCapacity(n) - 1)
}

// meet returns the message format of two paths that overlap (one is a prefix of the
// other) or conflict (they part at a map key in one and a list index in the other), ""
// for two paths that go together.
func meet(a, b Path) string {
	for i := range min(len(a), len(b)) {
		switch {
		case a[i].IsIndex != b[i].IsIndex:
			return msgConflict
		case a[i] != b[i]:
			return ""
		}
	}
	return msgOverlap
}

// actionOrder returns the indexes of paths (the targets of an update, which do not
// overlap) in the order DynamoDB Local applies them: a depth-first walk of the tree
// built from the paths in reverse textual order, visiting the children of a node in
// java.util.HashMap iteration order (bucket, then insertion). It falls back to the
// textual order if two paths overlap.
func actionOrder(paths []Path) []int {
	type onode struct {
		keys   []PathElement
		kids   []*onode
		action int
	}
	root := &onode{action: -1}
	for i := len(paths) - 1; i >= 0; i-- {
		n := root
		for _, e := range paths[i] {
			var c *onode
			for j, k := range n.keys {
				if k == e {
					c = n.kids[j]
				}
			}
			if c == nil {
				c = &onode{action: -1}
				n.keys = append(n.keys, e)
				n.kids = append(n.kids, c)
			}
			n = c
		}
		if n.action >= 0 || len(n.kids) > 0 {
			return textualOrder(len(paths))
		}
		n.action = i
	}
	out := make([]int, 0, len(paths))
	var walk func(n *onode)
	walk = func(n *onode) {
		if n.action >= 0 {
			out = append(out, n.action)
		}
		idx := make([]int, len(n.keys))
		for i := range idx {
			idx[i] = i
		}
		sort.SliceStable(idx, func(a, b int) bool {
			return childBucket(n.keys[idx[a]], len(n.keys)) < childBucket(n.keys[idx[b]], len(n.keys))
		})
		for _, i := range idx {
			walk(n.kids[i])
		}
	}
	walk(root)
	if len(out) != len(paths) {
		return textualOrder(len(paths))
	}
	return out
}

func textualOrder(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}
