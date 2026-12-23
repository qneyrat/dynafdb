package fdbx_test

import (
	"context"
	"strings"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
)

func TestCellFormat(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	open := func() error {
		_, err := fdbx.Open(ctx, fdbx.Config{RootPath: db.Path})
		return err
	}
	key := db.Root.Pack(tuple.Tuple{"format"})
	set := func(v string) {
		if _, err := fdbx.Run(ctx, db, func(tr fdb.Transaction) (bool, error) { tr.Set(key, []byte(v)); return true, nil }); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 { // unmarked, then marked
		if err := open(); err != nil {
			t.Fatal(err)
		}
	}
	for _, v := range []string{"2", "0", "?"} {
		set(v)
		if err := open(); err == nil || !strings.Contains(err.Error(), "data format") {
			t.Errorf("format %q: %v", v, err)
		}
	}
}
