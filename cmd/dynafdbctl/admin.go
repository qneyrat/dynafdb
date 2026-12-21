package main

// Operator commands that unblock a cell: jobs show|retry|abort, index
// abort|check, ttl reset, cells list. Each returns an error and writes to
// an io.Writer, so admin_test.go runs them against a private FDB root.

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"text/tabwriter"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/directory"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/ttl"
)

// errUsage makes main print the usage and exit 2.
var errUsage = errors.New("usage")

// errInconsistent makes index check exit 3 when findings remain.
var errInconsistent = errors.New("index is not consistent with its table")

// cellsList lists the cells under parent (["dynafdb"] in production):
// their tables and jobs. It opens nothing for writing, so listing does not
// create a cell.
func cellsList(ctx context.Context, db fdb.Database, parent []string, w io.Writer) error {
	type cell struct {
		name                     string
		tables                   int
		pending, failed, aborted int
	}
	cells, err := db.ReadTransact(func(rt fdb.ReadTransaction) (any, error) {
		tr := rt.Snapshot()
		ok, err := directory.Exists(tr, parent)
		if err != nil || !ok {
			return []cell(nil), err
		}
		names, err := directory.List(tr, parent)
		if err != nil {
			return nil, err
		}
		out := make([]cell, 0, len(names))
		for _, n := range names {
			c := cell{name: n}
			if dir, err := directory.Open(tr, append(append([]string(nil), parent...), n, "catalog"), nil); err == nil {
				b, e := dir.Sub("t").FDBRangeKeys()
				kvs, err := tr.GetRange(fdb.KeyRange{Begin: b, End: e}, fdb.RangeOptions{Mode: fdb.StreamingModeWantAll}).GetSliceWithError()
				if err != nil {
					return nil, err
				}
				c.tables = len(kvs)
			} else if !errors.Is(err, directory.ErrDirNotExists) {
				return nil, err
			}
			if dir, err := directory.Open(tr, append(append([]string(nil), parent...), n, "jobs"), nil); err == nil {
				b, e := dir.Sub("j").FDBRangeKeys()
				kvs, err := tr.GetRange(fdb.KeyRange{Begin: b, End: e}, fdb.RangeOptions{Mode: fdb.StreamingModeWantAll}).GetSliceWithError()
				if err != nil {
					return nil, err
				}
				for _, kv := range kvs {
					var j jobs.Job
					if json.Unmarshal(kv.Value, &j) != nil {
						continue
					}
					switch j.Status {
					case jobs.StatusPending:
						c.pending++
					case jobs.StatusFailed:
						c.failed++
					case jobs.StatusAborted:
						c.aborted++
					}
				}
			} else if !errors.Is(err, directory.ErrDirNotExists) {
				return nil, err
			}
			out = append(out, c)
		}
		return out, nil
	})
	if err != nil {
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "CELL\tTABLES\tJOBS PENDING\tJOBS FAILED\tJOBS ABORTED")
	for _, c := range cells.([]cell) {
		fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\n", c.name, c.tables, c.pending, c.failed, c.aborted)
	}
	return tw.Flush()
}

// jobsAdmin runs jobs show|retry|abort.
func jobsAdmin(ctx context.Context, q *jobs.Queue, args []string, w io.Writer) error {
	if len(args) < 2 {
		return errUsage
	}
	id := args[1]
	switch args[0] {
	case "show":
		j, err := q.Get(ctx, id)
		if err != nil {
			return err
		}
		if j == nil {
			return jobs.ErrNoJob
		}
		tasks, err := q.Tasks(ctx, id)
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "job %s\nkind: %s\nstatus: %s\ncreated: %s\ntasks: %d/%d done\n", j.ID, j.Kind, j.Status,
			j.Created.Format("2006-01-02 15:04:05"), j.Done, j.Tasks)
		if len(j.Params) > 0 && string(j.Params) != "null" {
			fmt.Fprintf(w, "params: %s\n", j.Params)
		}
		if j.Error != "" {
			fmt.Fprintf(w, "error: %s\n", j.Error)
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "TASK\tDONE\tSTEPS\tFAILURES\tERROR")
		for _, t := range tasks {
			fmt.Fprintf(tw, "%d\t%v\t%d\t%d\t%s\n", t.Index, t.Done, t.Steps, t.Failures, t.Error)
		}
		return tw.Flush()
	case "retry":
		j, err := q.Retry(ctx, id)
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "job %s (%s) is PENDING again: %d/%d tasks done, the others resume where they stopped\n", j.ID, j.Kind, j.Done, j.Tasks)
		return nil
	case "abort":
		fs := flag.NewFlagSet("jobs abort", flag.ContinueOnError)
		fs.SetOutput(w)
		reason := fs.String("reason", "aborted by an operator", "reason stored as the job's error")
		if err := fs.Parse(args[1:]); err != nil || fs.NArg() != 1 {
			return errUsage
		}
		j, err := q.Abort(ctx, fs.Arg(0), *reason)
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "job %s (%s) is ABORTED\n", j.ID, j.Kind)
		switch j.Kind {
		case index.KindBackfill:
			fmt.Fprintln(w, "its GSI stays CREATING: remove it with 'dynafdbctl index abort <table> <index>' or retry the job")
		case ttl.KindBackfill:
			fmt.Fprintln(w, "its table's TTL stays ENABLING: unblock it with 'dynafdbctl ttl reset <table>'")
		}
		return nil
	}
	return errUsage
}

// indexAdmin runs index abort|check.
func indexAdmin(ctx context.Context, cat *catalog.Catalog, q *jobs.Queue, args []string, w io.Writer) error {
	if len(args) == 0 {
		return errUsage
	}
	switch args[0] {
	case "abort":
		if len(args) != 3 {
			return errUsage
		}
		ix, err := index.Abort(ctx, cat, q, args[1], args[2])
		if err != nil {
			return err
		}
		if ix == nil {
			fmt.Fprintf(w, "table %s has no GSI %s: nothing to do\n", args[1], args[2])
			return nil
		}
		fmt.Fprintf(w, "GSI %s (%s) removed from table %s with its entries\n", ix.Name, ix.Status, args[1])
		return nil
	case "check":
		fs := flag.NewFlagSet("index check", flag.ContinueOnError)
		fs.SetOutput(w)
		repair := fs.Bool("repair", false, "fix what is found (missing entries set, orphans cleared)")
		asJSON := fs.Bool("json", false, "print the report as JSON")
		batch := fs.Int("batch", 500, "entries or items per transaction")
		samples := fs.Int("samples", 20, "findings listed at most")
		if err := fs.Parse(args[1:]); err != nil || fs.NArg() != 2 {
			return errUsage
		}
		rep, err := index.Check(ctx, cat, fs.Arg(0), fs.Arg(1), index.CheckOptions{Repair: *repair, Batch: *batch, MaxSamples: *samples})
		if err != nil {
			return err
		}
		if *asJSON {
			b, err := index.MarshalReport(rep)
			if err != nil {
				return err
			}
			fmt.Fprintf(w, "%s\n", b)
		} else {
			printReport(w, rep)
		}
		if !rep.Consistent() && rep.Repaired < rep.Missing+rep.Orphans {
			return errInconsistent
		}
		return nil
	}
	return errUsage
}

func printReport(w io.Writer, r *index.Report) {
	fmt.Fprintf(w, "index %s of table %s (%s): %d entries, %d items checked\n", r.Index, r.Table, r.Status, r.Entries, r.Items)
	if !r.ItemsChecked {
		fmt.Fprintln(w, "the index is CREATING: only orphan entries were looked for")
	}
	fmt.Fprintf(w, "missing: %d  orphans: %d  repaired: %d\n", r.Missing, r.Orphans, r.Repaired)
	for _, f := range r.Samples {
		key, _ := json.Marshal(f.Key)
		line := fmt.Sprintf("  %s %s", f.Kind, key)
		if f.Reason != "" {
			line += " (" + f.Reason + ")"
		}
		fmt.Fprintln(w, line)
	}
	if n := r.Missing + r.Orphans; n > len(r.Samples) {
		fmt.Fprintf(w, "  ... %d more\n", n-len(r.Samples))
	}
	if r.Consistent() {
		fmt.Fprintln(w, "consistent")
	}
}

// ttlAdmin runs ttl reset.
func ttlAdmin(ctx context.Context, cat *catalog.Catalog, q *jobs.Queue, args []string, w io.Writer) error {
	if len(args) == 0 || args[0] != "reset" {
		return errUsage
	}
	fs := flag.NewFlagSet("ttl reset", flag.ContinueOnError)
	fs.SetOutput(w)
	disable := fs.Bool("disable", false, "turn TTL off (DISABLED, TTL index cleared) instead of restarting the enabling")
	if err := fs.Parse(args[1:]); err != nil || fs.NArg() != 1 {
		return errUsage
	}
	svc, err := ttl.New(ctx, engine.New(cat), ttl.Config{})
	if err != nil {
		return err
	}
	st, err := svc.Reset(ctx, q, fs.Arg(0), *disable)
	if err != nil {
		return err
	}
	if *disable {
		fmt.Fprintf(w, "TTL of table %s is DISABLED\n", fs.Arg(0))
	} else {
		fmt.Fprintf(w, "TTL of table %s is ENABLING again (generation %d): a new backfill job indexes the existing items\n", fs.Arg(0), st.Gen)
	}
	return nil
}
