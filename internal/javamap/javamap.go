// Package javamap gives the iteration order of a java.util.HashMap keyed by
// strings.
//
// The service reads the maps of a request (Item, ExpressionAttributeValues,
// Expected...) into such maps and reports their faults in that order: with
// two faulty members, the one it names is the first of the iteration
// (measured on Amazon DynamoDB by the ExtendDB suite,
// tests/test_request_member_order.py and tests/test_request_nesting_depth.py).
package javamap

import (
	"math/bits"
	"slices"
	"unicode/utf16"
)

const (
	treeifyAt   = 8  // nodes of a bucket beyond which it becomes a tree
	minTreeSize = 64 // buckets below which the table doubles instead
)

// Order returns keys, distinct and given in the order they are put, in the
// iteration order of a HashMap made for that many entries: a table of the
// smallest power of two at or above 4/3 of their number. A bucket keeps the
// order of insertion; a ninth key in one bucket doubles a table of fewer than
// 64 buckets, and in a larger one turns the bucket into a red-black tree whose
// root comes first.
func Order(keys []string) []string {
	if len(keys) < 2 {
		return keys
	}
	want := (4*len(keys) + 2) / 3
	t := table{buckets: make([]bucket, 1<<bits.Len(uint(want-1)))}
	for _, k := range keys {
		t.put(&node{key: k, hash: spread(stringHash(k))})
	}
	out := make([]string, 0, len(keys))
	for _, b := range t.buckets {
		for n := b.head; n != nil; n = n.next {
			out = append(out, n.key)
		}
	}
	return out
}

// stringHash is java.lang.String.hashCode, over UTF-16 code units.
func stringHash(s string) uint32 {
	var h uint32
	for _, r := range s {
		if r1, r2 := utf16.EncodeRune(r); r >= 0x10000 {
			h = 31*(31*h+uint32(r1)) + uint32(r2)
			continue
		}
		h = 31*h + uint32(r)
	}
	return h
}

// spread is java.util.HashMap.hash.
func spread(h uint32) uint32 { return h ^ h>>16 }

type table struct{ buckets []bucket }

// bucket is one bin: a list of nodes in iteration order (linked, so that a
// request made of colliding keys stays cheap to order), and the root of their
// tree once there is one.
type bucket struct {
	head, tail *node
	n          int
	root       *node
}

type node struct {
	key                 string
	hash                uint32
	prev, next          *node // the list
	parent, left, right *node // the tree
	red                 bool
}

func (t *table) at(n *node) *bucket { return &t.buckets[n.hash&uint32(len(t.buckets)-1)] }

func (t *table) put(n *node) {
	b := t.at(n)
	if b.root != nil {
		b.insert(n)
		return
	}
	b.after(b.tail, n)
	switch {
	case b.n <= treeifyAt:
	case len(t.buckets) < minTreeSize:
		t.double()
	default:
		b.treeify()
	}
}

// double rehashes a table without trees (they need 64 buckets): each bucket
// splits in two, in order.
func (t *table) double() {
	old := t.buckets
	t.buckets = make([]bucket, 2*len(old))
	for _, b := range old {
		for n := b.head; n != nil; {
			next := n.next
			nb := t.at(n)
			nb.after(nb.tail, n)
			n = next
		}
	}
}

// after puts n in the list behind p (nil: at the front).
func (b *bucket) after(p, n *node) {
	n.prev, n.next = p, b.head
	if p != nil {
		n.next, p.next = p.next, n
	} else {
		b.head = n
	}
	if n.next != nil {
		n.next.prev = n
	} else {
		b.tail = n
	}
	b.n++
}

// treeify builds the tree of a bucket in its order, then moves the root to
// the front.
func (b *bucket) treeify() {
	for n := b.head; n != nil; n = n.next {
		b.link(n)
	}
	b.rootFirst()
}

// insert adds a node to a tree bucket: it comes right after its parent in
// the iteration, then the root moves to the front.
func (b *bucket) insert(n *node) {
	b.after(b.link(n), n)
	b.rootFirst()
}

func (b *bucket) rootFirst() {
	r := b.root
	if r == b.head {
		return
	}
	r.prev.next = r.next
	if r.next != nil {
		r.next.prev = r.prev
	} else {
		b.tail = r.prev
	}
	b.n--
	b.after(nil, r)
}

// link inserts n in the tree and balances it; it returns the parent n was
// first given.
func (b *bucket) link(n *node) *node {
	if b.root == nil {
		b.root = n
		return nil
	}
	p := b.root
	for {
		child := &p.right
		if before(n, p) {
			child = &p.left
		}
		if *child == nil {
			*child, n.parent, n.red = n, p, true
			b.balance(n)
			return p
		}
		p = *child
	}
}

// before orders two nodes of a tree: by hash (a Java int), then by key.
func before(a, b *node) bool {
	if a.hash != b.hash {
		return int32(a.hash) < int32(b.hash)
	}
	return slices.Compare(utf16.Encode([]rune(a.key)), utf16.Encode([]rune(b.key))) < 0
}

// balance restores the red-black rules after the insertion of x.
func (b *bucket) balance(x *node) {
	for x.parent != nil && x.parent.red {
		p := x.parent
		g := p.parent // a red node is never the root
		uncle, inner := g.right, p.right
		if p == g.right {
			uncle, inner = g.left, p.left
		}
		if uncle != nil && uncle.red {
			p.red, uncle.red, g.red = false, false, true
			x = g
			continue
		}
		if x == inner {
			b.rotate(p, x)
			p = x
		}
		p.red, g.red = false, true
		b.rotate(g, p)
		break
	}
	b.root.red = false
}

// rotate puts c, a child of p, in the place of p.
func (b *bucket) rotate(p, c *node) {
	var moved *node
	if c == p.left {
		moved, p.left, c.right = c.right, c.right, p
	} else {
		moved, p.right, c.left = c.left, c.left, p
	}
	if moved != nil {
		moved.parent = p
	}
	c.parent = p.parent
	switch {
	case p.parent == nil:
		b.root = c
	case p.parent.left == p:
		p.parent.left = c
	default:
		p.parent.right = c
	}
	p.parent = c
}
