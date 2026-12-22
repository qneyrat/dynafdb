package placement

import (
	"fmt"
	"strings"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/sigv4"
)

// Request describes a table to place.
type Request struct {
	Table string
	// Group is the co-location group of the principal creating the table
	// (GroupOf).
	Group string
	// Cells are the cells to choose from, in configuration order.
	Cells []string
}

// Policy chooses the cell of a new table name, inside the directory
// transaction that binds it (it may read and write the directory).
type Policy interface {
	Choose(tr fdb.Transaction, d *Directory, r Request) (string, error)
	String() string
}

// Policy names (flag -placement-policy).
const (
	PolicyFirst       = "first"
	PolicyRoundRobin  = "round-robin"
	PolicyLeastLoaded = "least-loaded"
)

// Co-location rules (flag -placement-colocate).
const (
	ColocateAccount = "account"
	ColocateNone    = "none"
)

// NewPolicy builds a policy from its flag values: base is PolicyFirst,
// PolicyRoundRobin or PolicyLeastLoaded; colocate is ColocateAccount
// (every table of a group goes to the group's home cell, chosen by base
// for its first table) or ColocateNone.
func NewPolicy(base, colocate string) (Policy, error) {
	var p Policy
	switch base {
	case PolicyFirst:
		p = First{}
	case PolicyRoundRobin:
		p = RoundRobin{}
	case PolicyLeastLoaded:
		p = LeastLoaded{}
	default:
		return nil, fmt.Errorf("placement: unknown policy %q (%s, %s or %s)", base, PolicyFirst, PolicyRoundRobin, PolicyLeastLoaded)
	}
	switch colocate {
	case ColocateAccount:
		return Colocated{Base: p}, nil
	case ColocateNone, "":
		return p, nil
	}
	return nil, fmt.Errorf("placement: unknown co-location rule %q (%s or %s)", colocate, ColocateAccount, ColocateNone)
}

// First places every table in the first cell.
type First struct{}

func (First) Choose(_ fdb.Transaction, _ *Directory, r Request) (string, error) {
	return r.Cells[0], nil
}
func (First) String() string { return PolicyFirst }

// RoundRobin alternates between the cells, one table each (a counter in
// the directory, shared by every process; two binds at once may pick the
// same cell).
type RoundRobin struct{}

func (RoundRobin) Choose(tr fdb.Transaction, d *Directory, r Request) (string, error) {
	n, err := d.nextRoundRobin(tr)
	if err != nil {
		return "", err
	}
	return r.Cells[int(uint64(n)%uint64(len(r.Cells)))], nil
}
func (RoundRobin) String() string { return PolicyRoundRobin }

// LeastLoaded picks the cell with the fewest bound names (first in
// configuration order on a tie). The count is a proxy for load: it does
// not see sizes nor traffic.
type LeastLoaded struct{}

func (LeastLoaded) Choose(tr fdb.Transaction, d *Directory, r Request) (string, error) {
	counts, err := d.Counts(tr)
	if err != nil {
		return "", err
	}
	best := r.Cells[0]
	for _, c := range r.Cells[1:] {
		if counts[c] < counts[best] {
			best = c
		}
	}
	return best, nil
}
func (LeastLoaded) String() string { return PolicyLeastLoaded }

// Colocated puts every table of a co-location group in the group's home
// cell, chosen by Base for the group's first table (and again when the
// home is no longer among the cells). Transactions only span tables of
// one cell: co-locating an account's tables keeps its multi-table
// transactions possible (decision D16).
type Colocated struct{ Base Policy }

func (p Colocated) Choose(tr fdb.Transaction, d *Directory, r Request) (string, error) {
	home, err := d.Home(tr, r.Group)
	if err != nil {
		return "", err
	}
	for _, c := range r.Cells {
		if c == home {
			return home, nil
		}
	}
	c, err := p.Base.Choose(tr, d, r)
	if err != nil {
		return "", err
	}
	d.SetHomeTx(tr, r.Group, c)
	return c, nil
}
func (p Colocated) String() string { return p.Base.String() + "+" + ColocateAccount }

// Fixed places the table in one cell (restores: the cell of the backup or
// of the source table; dynafdbctl placement pin).
type Fixed string

func (f Fixed) Choose(fdb.Transaction, *Directory, Request) (string, error) { return string(f), nil }
func (f Fixed) String() string                                              { return "fixed:" + string(f) }

// GroupOf is the co-location group of a principal: its account when the
// credential store gives one (dynafdbctl keys create -account), else its
// access key, else "" (authentication off: everyone is one group).
func GroupOf(p sigv4.Principal) string {
	switch {
	case p.AccountID != "":
		return "account:" + p.AccountID
	case p.AccessKeyID != "":
		return "key:" + strings.TrimSpace(p.AccessKeyID)
	}
	return ""
}
