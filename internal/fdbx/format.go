package fdbx

import (
	"context"
	"fmt"
	"strconv"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

// Format is the version of everything a cell stores (key layout, items,
// catalog, jobs, streams, backups). It changes when a binary of the
// previous version could no longer read or safely write the cell; a new
// field that older binaries ignore does not change it.
//
// The cell carries it under ("format") in its root directory, and Open
// refuses a cell of another version: an old binary put back by mistake
// stops instead of writing what the new one no longer reads. There is no
// automatic conversion: a version that changes Format comes with its own
// migration.
const Format = 1

// CheckFormat marks a cell that has no version (a new one, or one from
// before the mark, which is version 1) and refuses the others.
func (d *DB) CheckFormat(ctx context.Context) error {
	key := d.Root.Pack(tuple.Tuple{"format"})
	v, err := Read(ctx, d, func(tr fdb.ReadTransaction) ([]byte, error) { return tr.Get(key).Get() })
	if err == nil && v == nil {
		v, err = Run(ctx, d, func(tr fdb.Transaction) ([]byte, error) {
			if v, err := tr.Get(key).Get(); err != nil || v != nil {
				return v, err
			}
			v := []byte("1")
			tr.Set(key, v)
			return v, nil
		})
	}
	if err != nil {
		return fmt.Errorf("fdbx: format of %v: %w", d.Path, err)
	}
	if n, err := strconv.Atoi(string(v)); err != nil || n != Format {
		return fmt.Errorf("fdbx: the cell %v has data format %q, this binary reads and writes format %d: use the dynafdb version that matches the data", d.Path, v, Format)
	}
	return nil
}
