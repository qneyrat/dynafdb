package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/migrate"
)

// tablesCmd moves tables between the cells of a multi-cell deployment
// (dynafdb -cells; package migrate):
//
//	dynafdbctl [-cluster-file global] [-placement-root placement] tables migrate [-wait] <table> <cell>
//	dynafdbctl tables status [-json] [<table>]
//	dynafdbctl tables abort [-wait] <table>
//
// The commands only write the move's record in the global directory: the
// dynafdb processes serving the cells (worker role) do the move. migrate
// waits until the move is accepted (COPYING) or refused, and with -wait
// until it ends; abort rolls back any step before the target serves the
// table.
func tablesCmd(ctx context.Context, clusterFile, root string, args []string, w io.Writer) error {
	if len(args) == 0 {
		return errUsage
	}
	db, err := fdbx.Open(ctx, fdbx.Config{ClusterFile: clusterFile, Cell: root})
	if err != nil {
		return err
	}
	ctl, err := migrate.OpenControl(ctx, db)
	if err != nil {
		return err
	}
	switch args[0] {
	case "migrate":
		fs := flag.NewFlagSet("tables migrate", flag.ContinueOnError)
		wait := fs.Bool("wait", false, "wait for the end of the move")
		timeout := fs.Duration("timeout", time.Hour, "give up waiting after this long (the move goes on)")
		if err := fs.Parse(args[1:]); err != nil || fs.NArg() != 2 {
			return errUsage
		}
		table, cell := fs.Arg(0), fs.Arg(1)
		r, err := ctl.Request(ctx, table, cell)
		if errors.Is(err, migrate.ErrBusy) {
			return fmt.Errorf("a move of %s to %s is in progress (%s): dynafdbctl tables status %s", table, r.To, r.State, table)
		}
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "move %s of %s to %s requested\n", r.ID, table, cell)
		r, err = waitMove(ctx, ctl, table, r.ID, *timeout, func(r *migrate.Record) bool {
			return migrate.Terminal(r.State) || (!*wait && r.State != migrate.StateRequested)
		})
		if err != nil {
			return err
		}
		printMove(w, r)
		if r.State == migrate.StateFailed {
			return fmt.Errorf("move refused or failed: %s", r.Error)
		}
		return nil
	case "status":
		fs := flag.NewFlagSet("tables status", flag.ContinueOnError)
		asJSON := fs.Bool("json", false, "the records as JSON")
		if err := fs.Parse(args[1:]); err != nil || fs.NArg() > 1 {
			return errUsage
		}
		var rs []*migrate.Record
		if fs.NArg() == 1 {
			r, err := ctl.Get(ctx, fs.Arg(0))
			if err != nil {
				return err
			}
			if r == nil {
				return fmt.Errorf("no move of %s", fs.Arg(0))
			}
			rs = []*migrate.Record{r}
		} else if rs, err = ctl.List(ctx); err != nil {
			return err
		}
		if *asJSON {
			enc := json.NewEncoder(w)
			enc.SetIndent("", "  ")
			return enc.Encode(rs)
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "TABLE\tFROM\tTO\tSTATE\tROUNDS\tITEMS\tFENCE MS\tSINCE\tERROR")
		for _, r := range rs {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%d\t%d\t%s\t%s\n", r.Table, r.From, r.To, r.State, len(r.Rounds), r.Items, r.FenceMs,
				time.UnixMilli(r.RequestedMs).UTC().Format("2006-01-02 15:04:05"), r.Error)
		}
		return tw.Flush()
	case "abort":
		fs := flag.NewFlagSet("tables abort", flag.ContinueOnError)
		wait := fs.Bool("wait", true, "wait for the end of the move")
		if err := fs.Parse(args[1:]); err != nil || fs.NArg() != 1 {
			return errUsage
		}
		r, err := ctl.Abort(ctx, fs.Arg(0))
		if err != nil {
			return err
		}
		if r == nil {
			return fmt.Errorf("no move of %s", fs.Arg(0))
		}
		if migrate.Terminal(r.State) {
			printMove(w, r)
			return fmt.Errorf("the move of %s is over (%s)", r.Table, r.State)
		}
		fmt.Fprintf(w, "abort of move %s of %s requested\n", r.ID, r.Table)
		if !*wait {
			return nil
		}
		if r, err = waitMove(ctx, ctl, r.Table, r.ID, time.Hour, func(r *migrate.Record) bool { return migrate.Terminal(r.State) }); err != nil {
			return err
		}
		printMove(w, r)
		if r.State == migrate.StateDone {
			return fmt.Errorf("too late: %s", r.Error)
		}
		return nil
	}
	return errUsage
}

func waitMove(ctx context.Context, ctl *migrate.Control, table, id string, timeout time.Duration, done func(*migrate.Record) bool) (*migrate.Record, error) {
	deadline := time.Now().Add(timeout)
	for {
		r, err := ctl.Get(ctx, table)
		if err != nil {
			return nil, err
		}
		if r == nil || r.ID != id {
			return r, fmt.Errorf("the move record of %s was replaced", table)
		}
		if done(r) {
			return r, nil
		}
		if time.Now().After(deadline) {
			return r, fmt.Errorf("still %s after %v (no dynafdb -cells worker running?)", r.State, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func printMove(w io.Writer, r *migrate.Record) {
	fmt.Fprintf(w, "%s: %s -> %s %s", r.Table, r.From, r.To, r.State)
	if r.Error != "" {
		fmt.Fprintf(w, " (%s)", r.Error)
	}
	if r.State == migrate.StateDone {
		fmt.Fprintf(w, ", %d items copied, %d rounds, fence %d ms, %.1f s", r.Items, len(r.Rounds), r.FenceMs, float64(r.EndedMs-r.StartedMs)/1000)
	}
	fmt.Fprintln(w)
}
