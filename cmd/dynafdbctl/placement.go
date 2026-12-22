package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/placement"
)

// placementCmd administers the global placement directory of a multi-cell
// deployment (dynafdb -cells):
//
//	dynafdbctl [-cluster-file global] [-placement-root placement] placement cells
//	dynafdbctl placement list [-cell c] [-limit n]
//	dynafdbctl placement pin <table> <cell>
//	dynafdbctl placement home <group> [<cell>]
//
// -cluster-file names the cluster of the directory (the server's
// -placement-cluster-file, default its first cell's).
func placementCmd(ctx context.Context, clusterFile, root string, args []string, w io.Writer) error {
	if len(args) == 0 {
		return errUsage
	}
	db, err := fdbx.Open(ctx, fdbx.Config{ClusterFile: clusterFile, Cell: root})
	if err != nil {
		return err
	}
	dir, err := placement.OpenDirectory(ctx, db)
	if err != nil {
		return err
	}
	switch args[0] {
	case "cells":
		cells, err := dir.Cells(ctx)
		if err != nil {
			return err
		}
		homes, err := dir.Homes(ctx)
		if err != nil {
			return err
		}
		groups := map[string]int{}
		for _, c := range homes {
			groups[c]++
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "CELL\tTABLES\tGROUPS\tLAST SEEN")
		for _, c := range cells {
			seen := "-"
			if c.Seen > 0 {
				seen = time.UnixMilli(c.Seen).UTC().Format("2006-01-02 15:04:05")
			}
			fmt.Fprintf(tw, "%s\t%d\t%d\t%s\n", c.Name, c.Tables, groups[c.Name], seen)
		}
		return tw.Flush()
	case "list":
		fs := flag.NewFlagSet("placement list", flag.ContinueOnError)
		cell := fs.String("cell", "", "only the tables of this cell")
		limit := fs.Int("limit", 0, "at most this many tables (0: all)")
		if err := fs.Parse(args[1:]); err != nil {
			return errUsage
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "TABLE\tCELL\tSTATE\tEPOCH\tGROUP\tSINCE")
		after, n := "", 0
		for {
			es, more, err := dir.List(ctx, after, 500)
			if err != nil {
				return err
			}
			for _, e := range es {
				after = e.Name
				if *cell != "" && e.Cell != *cell {
					continue
				}
				state := e.State
				if e.To != "" {
					state += "->" + e.To
				}
				if e.Pinned {
					state += ",PINNED"
				}
				fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%s\n", e.Name, e.Cell, state, e.Epoch, e.Group, time.UnixMilli(e.At).UTC().Format("2006-01-02 15:04:05"))
				n++
				if *limit > 0 && n >= *limit {
					return tw.Flush()
				}
			}
			if !more {
				return tw.Flush()
			}
		}
	case "pin":
		if len(args) != 3 {
			return errUsage
		}
		table, cell := args[1], args[2]
		known := false
		cells, err := dir.Cells(ctx)
		if err != nil {
			return err
		}
		for _, c := range cells {
			known = known || c.Name == cell
		}
		if !known {
			return fmt.Errorf("cell %q is not registered (dynafdbctl placement cells)", cell)
		}
		e, created, err := dir.Pin(ctx, table, cell)
		if err != nil {
			return err
		}
		if e.Cell != cell {
			return fmt.Errorf("table %q is already placed in cell %q (moving a table is a migration)", table, e.Cell)
		}
		if created {
			fmt.Fprintf(w, "%s pinned to %s (epoch %d): CreateTable will create it there\n", table, cell, e.Epoch)
		} else {
			fmt.Fprintf(w, "%s already in %s (epoch %d)\n", table, cell, e.Epoch)
		}
		return nil
	case "home":
		if len(args) != 2 && len(args) != 3 {
			return errUsage
		}
		cell := ""
		if len(args) == 3 {
			cell = args[2]
		}
		if err := dir.SetHome(ctx, args[1], cell); err != nil {
			return err
		}
		if cell == "" {
			fmt.Fprintf(w, "group %s has no home cell\n", args[1])
		} else {
			fmt.Fprintf(w, "new tables of group %s go to %s\n", args[1], cell)
		}
		return nil
	}
	return errUsage
}
