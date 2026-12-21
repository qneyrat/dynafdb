package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/directory"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/obs"
	"github.com/qneyrat/dynafdb/internal/obs/fdbstatus"
)

// statusJSONRequested tells whether "status" was given --json.
func statusJSONRequested(args []string) bool {
	for _, a := range args {
		if a == "-json" || a == "--json" {
			return true
		}
	}
	return false
}

type statusTable struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Items  int64  `json:"items"`
	Bytes  int64  `json:"bytes"`
	ID     string `json:"id"`
}

type statusDoc struct {
	Cell   []string           `json:"cell"`
	FDB    *fdbstatus.Summary `json:"fdb"`
	Tables []statusTable      `json:"tables"`
	// More is true when only the first 100 tables are listed.
	More bool `json:"more_tables,omitempty"`
	// Error tells why the tables are missing (database unavailable, cell
	// absent, catalog unreadable).
	Error string `json:"error,omitempty"`
	// Raw is FDB's whole status document (--raw).
	Raw json.RawMessage `json:"fdb_status,omitempty"`
}

// statusJSON runs "dynafdbctl status --json [--raw]" and returns the exit
// code: it prints the summary of FDB's status document that dynafdb
// exports as metrics (package obs/fdbstatus), then the cell's tables when
// the database is available; --raw adds the whole document. The status is
// read first, with a plain transaction (10 s at most): a cluster without
// quorum still answers the client section after a couple of seconds, so
// this works when FDB is down (exit 1, "error" set).
func statusJSON(ctx context.Context, raw fdb.Database, clusterFile, cell, region, account string, args []string, w io.Writer) int {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	fs.Bool("json", false, "print JSON")
	withRaw := fs.Bool("raw", false, "with --json: include FDB's whole status document")
	_ = fs.Parse(args)
	out := statusDoc{Cell: append(append([]string(nil), cellParent...), cell)}
	print := func(code int) int {
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		if err := enc.Encode(out); err != nil {
			fmt.Fprintln(os.Stderr, "dynafdbctl:", err)
			return 1
		}
		return code
	}
	doc, err := obs.ReadStatus(ctx, raw, 10*time.Second)
	if err != nil {
		out.Error = "status: " + err.Error()
		return print(1)
	}
	if *withRaw {
		out.Raw = doc
	}
	if out.FDB, err = fdbstatus.Parse(doc); err != nil {
		out.Error = err.Error()
		return print(1)
	}
	if !out.FDB.Available {
		out.Error = "database unavailable"
		return print(1)
	}
	tctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ok, err := directory.Exists(raw, out.Cell)
	if err != nil || !ok {
		out.Error = fmt.Sprintf("cell %q does not exist (dynafdbctl cells list)", cell)
		if err != nil {
			out.Error = err.Error()
		}
		return print(1)
	}
	db, err := fdbx.Open(tctx, fdbx.Config{ClusterFile: clusterFile, Cell: cell})
	if err != nil {
		out.Error = err.Error()
		return print(1)
	}
	cat, err := catalog.New(tctx, db, catalog.Config{Region: region, Account: account})
	if err != nil {
		out.Error = err.Error()
		return print(1)
	}
	list, err := cat.ListTables(tctx, &api.ListTablesInput{})
	if err != nil {
		out.Error = err.Error()
		return print(1)
	}
	out.Tables = []statusTable{}
	for _, n := range list.TableNames {
		d, err := cat.DescribeTable(tctx, &api.DescribeTableInput{TableName: api.Ptr(n)})
		if err != nil {
			continue
		}
		t := d.Table
		out.Tables = append(out.Tables, statusTable{Name: n, Status: string(*t.TableStatus), Items: *t.ItemCount, Bytes: *t.TableSizeBytes, ID: *t.TableId})
	}
	out.More = list.LastEvaluatedTableName != nil
	return print(0)
}
