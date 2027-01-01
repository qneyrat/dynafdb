package partiql

// Ref is what a statement names, read without analysis: its table (and
// index, for a SELECT on "table"."index") and whether it writes. The
// server's interceptors use it (Call.Tables, throttling) before the
// handler parses the statement again.
type Ref struct {
	Table, Index string
	// Write is true for INSERT, UPDATE, DELETE and EXISTS (a condition
	// check: a member of a write transaction).
	Write bool
}

// StatementRef parses src and returns its Ref; false when it does not
// parse or names no table (a statement DynamoDB does not serve, a source
// that is not a table name).
func StatementRef(src string) (Ref, bool) {
	ref, _, ok := StatementTarget(src)
	return ref, ok
}

// StatementTarget is StatementRef with the kind of the statement (package
// authz: each kind is an action).
func StatementTarget(src string) (ref Ref, kind StmtKind, ok bool) {
	defer func() {
		if recover() != nil { // never fail the request here: its handler reports
			ref, ok = Ref{}, false
		}
	}()
	st, err := Parse(src)
	if err != nil || st == nil {
		return Ref{}, kind, false
	}
	var t *Target
	write := false
	switch st.Kind {
	case StmtSelect, StmtExists:
		if st.Select != nil {
			t = st.Select.From
		}
		write = st.Kind == StmtExists
	case StmtInsert, StmtUpdate, StmtDelete:
		t, write = st.Target, true
	}
	if t == nil || t.Bad != "" || t.Table == "" {
		return Ref{}, st.Kind, false
	}
	r := Ref{Table: t.Table, Write: write}
	if t.HasIndex {
		r.Index = t.Index
	}
	return r, st.Kind, true
}
