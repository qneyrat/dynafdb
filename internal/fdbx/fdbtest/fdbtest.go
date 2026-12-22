// Package fdbtest gives each test a private FoundationDB root directory on
// the shared development cluster.
package fdbtest

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// Open opens the default cluster with a private root directory
// ["dynafdb-test", <test name>-<nanotime>] that is removed when the test
// ends. Several agents share the cluster: never write outside it.
func Open(t testing.TB) *fdbx.DB {
	t.Helper()
	ctx := context.Background()
	if err := fdbx.SelectAPIVersion(); err != nil {
		t.Fatal(err)
	}
	db, err := fdb.OpenDefault()
	if err != nil {
		t.Fatalf("open FDB: %v", err)
	}
	name := strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())
	path := []string{"dynafdb-test", fmt.Sprintf("%s-%d", name, time.Now().UnixNano())}
	d, err := fdbx.OpenRoot(ctx, db, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		d.SetFaults(nil)
		if err := d.RemoveRoot(context.Background()); err != nil {
			t.Errorf("remove test root: %v", err)
		}
	})
	return d
}

// OpenCluster is Open on the cluster of clusterFile (a second cluster for
// tests of several cells: scripts/dev-fdb-solo), with the same private
// root directory removed when the test ends.
func OpenCluster(t testing.TB, clusterFile string) *fdbx.DB {
	t.Helper()
	ctx := context.Background()
	if err := fdbx.SelectAPIVersion(); err != nil {
		t.Fatal(err)
	}
	db, err := fdb.OpenDatabase(clusterFile)
	if err != nil {
		t.Fatalf("open FDB %s: %v", clusterFile, err)
	}
	name := strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())
	path := []string{"dynafdb-test", fmt.Sprintf("%s-%d", name, time.Now().UnixNano())}
	d, err := fdbx.OpenRoot(ctx, db, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		d.SetFaults(nil)
		if err := d.RemoveRoot(context.Background()); err != nil {
			t.Errorf("remove test root: %v", err)
		}
	})
	return d
}
