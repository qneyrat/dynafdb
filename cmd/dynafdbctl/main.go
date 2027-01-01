// Command dynafdbctl administers a dynafdb cell.
//
//	dynafdbctl [-cluster-file f] [-cell c] keys create -name n -allow rule | -admin
//	dynafdbctl keys rights <access-key-id> -allow rule | -admin
//	dynafdbctl keys rewrap
//	dynafdbctl keys list
//	dynafdbctl keys disable|enable|delete <access-key-id>
//	dynafdbctl status [--json [--raw]]
//	dynafdbctl jobs list
//	dynafdbctl jobs show|retry|delete <job-id>
//	dynafdbctl jobs abort [-reason r] <job-id>
//	dynafdbctl index abort <table> <index>
//	dynafdbctl index check [-repair] [-json] <table> <index>
//	dynafdbctl ttl reset [-disable] <table>
//	dynafdbctl cells list
//	dynafdbctl [-placement-root r] placement cells|list|pin|home   (placement.go)
//	dynafdbctl [-placement-root r] tables migrate|status|abort      (tables.go)
//
// Runbooks using these commands: docs/ops.md.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"text/tabwriter"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/directory"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/authz"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/version"
)

func usage() {
	fmt.Fprintln(os.Stderr, `usage: dynafdbctl [flags] <command>

commands:
  keys create -name n (-allow actions:tables ... | -admin) [-plaintext]
                            create an access key (prints the secret once),
                            e.g. -allow @read,PutItem:orders,orders-*
                            (groups: @read, @write, @stream; needs
                            -master-key-file, or -plaintext to store the
                            secret in clear)
  keys rights <id> (-allow actions:tables ... | -admin)
                            replace the rights of an access key
  keys rewrap               encrypt every secret with the first master key
  keys list                 list access keys
  keys disable <id>         disable an access key
  keys enable <id>          enable an access key
  keys delete <id>          delete an access key
  status [--json [--raw]]   cluster and cell summary (--json: FDB status
                            summary and tables; --raw: whole status json)
  jobs list                 list background jobs
  jobs show <id>            a job and its tasks (progress, failures)
  jobs retry <id>           put a FAILED or ABORTED job back in the queue
  jobs abort [-reason r] <id>
                            stop a PENDING or FAILED job (ABORTED)
  jobs delete <id>          delete a job
  index abort <table> <index>
                            remove a GSI stuck in CREATING (or DELETING)
                            with its entries
  index check [-repair] [-json] [-batch n] <table> <index>
                            compare a GSI or LSI with a scan of its table;
                            -repair fixes it (exit 3: inconsistent)
  ttl reset [-disable] <table>
                            unblock a TTL stuck in ENABLING: restart the
                            backfill, or turn TTL off with -disable
  cells list                cells of the cluster, tables and jobs
  placement cells           cells of a multi-cell deployment (dynafdb -cells):
                            tables bound, co-location groups (-cluster-file:
                            the cluster of the placement directory)
  placement list [-cell c] [-limit n]
                            table placements: cell, state, epoch, group
  placement pin <table> <cell>
                            place a table not created yet in a cell (tests)
  placement home <group> [<cell>]
                            set (or clear) a co-location group's home cell
  tables migrate [-wait] <table> <cell>
                            move a table to another cell (dynafdb -cells;
                            -cluster-file: the placement directory's)
  tables status [-json] [<table>]
                            moves: state, rounds, items, fence window
  tables abort [-wait=true] <table>
                            roll a move back (any step before the switch)

flags:`)
	flag.PrintDefaults()
}

func main() {
	clusterFile := flag.String("cluster-file", "", "FoundationDB cluster file")
	cell := flag.String("cell", fdbx.DefaultCell, "cell")
	region := flag.String("region", "us-east-1", "region in ARNs")
	account := flag.String("account", "000000000000", "account ID of new keys")
	masterKeyFile := flag.String("master-key-file", "", "master keys that encrypt the access keys' secrets (default $"+catalog.EnvMasterKeys+")")
	showVersion := flag.Bool("version", false, "print the version and exit")
	placementRoot := flag.String("placement-root", "placement", "root [\"dynafdb\", root] of the placement directory (placement commands)")
	flag.Usage = usage
	flag.Parse()
	if *showVersion {
		fmt.Println("dynafdbctl", version.String())
		return
	}
	if flag.NArg() == 0 {
		usage()
		os.Exit(2)
	}
	ctx := context.Background()
	args := flag.Args()
	if args[0] == "placement" { // placement.go
		check(fdbx.SelectAPIVersion())
		checkAdmin(placementCmd(ctx, *clusterFile, *placementRoot, args[1:], os.Stdout))
		return
	}
	if args[0] == "tables" { // tables.go: moves between cells
		check(fdbx.SelectAPIVersion())
		checkAdmin(tablesCmd(ctx, *clusterFile, *placementRoot, args[1:], os.Stdout))
		return
	}
	switch args[0] {
	case "cells", "jobs", "index", "ttl", "status":
		// Read-mostly commands: refuse a cell that does not exist rather
		// than create it (fdbx.Open creates the cell's directory).
		check(fdbx.SelectAPIVersion())
		raw, err := openRaw(*clusterFile)
		check(err)
		if args[0] == "cells" {
			if len(args) != 2 || args[1] != "list" {
				usage()
				os.Exit(2)
			}
			check(cellsList(ctx, raw, cellParent, os.Stdout))
			return
		}
		if args[0] == "status" && statusJSONRequested(args[1:]) {
			// status_json.go: prints FDB's status even when it is down.
			os.Exit(statusJSON(ctx, raw, *clusterFile, *cell, *region, *account, args[1:], os.Stdout))
		}
		ok, err := directory.Exists(raw, append(append([]string(nil), cellParent...), *cell))
		check(err)
		if !ok {
			check(fmt.Errorf("cell %q does not exist (dynafdbctl cells list)", *cell))
		}
	}
	db, err := fdbx.Open(ctx, fdbx.Config{ClusterFile: *clusterFile, Cell: *cell})
	check(err)
	keyring, err := catalog.LoadKeyring(*masterKeyFile)
	check(err)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: *region, Account: *account, Keyring: keyring})
	check(err)
	switch args[0] {
	case "keys":
		keys(ctx, cat, keyring != nil, args[1:])
	case "status":
		status(ctx, db, cat)
	case "jobs":
		q, err := jobs.NewQueue(ctx, db)
		check(err)
		jobsCmd(ctx, q, args[1:])
	case "index", "ttl":
		q, err := jobs.NewQueue(ctx, db)
		check(err)
		cat.Jobs = q
		if args[0] == "index" {
			checkAdmin(indexAdmin(ctx, cat, q, args[1:], os.Stdout))
		} else {
			checkAdmin(ttlAdmin(ctx, cat, q, args[1:], os.Stdout))
		}
	default:
		usage()
		os.Exit(2)
	}
}

// cellParent is the directory holding the cells (fdbx.Open uses
// ["dynafdb", cell]).
var cellParent = []string{"dynafdb"}

func openRaw(clusterFile string) (fdb.Database, error) {
	if clusterFile == "" {
		return fdb.OpenDefault()
	}
	return fdb.OpenDatabase(clusterFile)
}

// checkAdmin exits on the error of an admin command: 2 for a usage error,
// 3 for an inconsistent index, 1 otherwise.
func checkAdmin(err error) {
	switch {
	case err == nil:
	case errors.Is(err, errUsage):
		usage()
		os.Exit(2)
	case errors.Is(err, errInconsistent):
		fmt.Fprintln(os.Stderr, "dynafdbctl:", err)
		os.Exit(3)
	default:
		check(err)
	}
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "dynafdbctl:", err)
		os.Exit(1)
	}
}

func need(args []string, n int) {
	if len(args) < n {
		usage()
		os.Exit(2)
	}
}

// rightsFlags adds -allow and -admin to fs and returns what reads them.
func rightsFlags(fs *flag.FlagSet) func() (authz.Rights, error) {
	var r authz.Rights
	admin := fs.Bool("admin", false, "allow everything on every table")
	fs.Func("allow", "`actions:tables` allowed, comma-separated lists; repeatable", func(s string) error {
		ru, err := authz.ParseRule(s)
		r.Allow = append(r.Allow, ru)
		return err
	})
	return func() (authz.Rights, error) {
		switch {
		case *admin && len(r.Allow) > 0:
			return r, errors.New("-admin and -allow are exclusive")
		case *admin:
			return authz.Admin(), nil
		case len(r.Allow) == 0:
			return r, errors.New("say what the key may do: -allow actions:tables, or -admin")
		}
		return r, nil
	}
}

func keys(ctx context.Context, cat *catalog.Catalog, sealed bool, args []string) {
	need(args, 1)
	switch args[0] {
	case "create":
		fs := flag.NewFlagSet("keys create", flag.ExitOnError)
		name := fs.String("name", "admin", "name of the key's owner")
		plaintext := fs.Bool("plaintext", false, "store the secret in clear, without a master key")
		rights := rightsFlags(fs)
		_ = fs.Parse(args[1:])
		r, err := rights()
		check(err)
		if !sealed && !*plaintext {
			check(errors.New("no master key: the secret would be stored in clear (-master-key-file, or -plaintext to accept it)"))
		}
		cr, err := cat.CreateCredentialWithRights(ctx, *name, r)
		check(err)
		fmt.Printf("AWS_ACCESS_KEY_ID=%s\nAWS_SECRET_ACCESS_KEY=%s\n", cr.AccessKeyID, cr.Secret)
	case "rights":
		need(args, 2)
		fs := flag.NewFlagSet("keys rights", flag.ExitOnError)
		rights := rightsFlags(fs)
		_ = fs.Parse(args[2:])
		r, err := rights()
		check(err)
		check(cat.SetCredentialRights(ctx, args[1], r))
	case "rewrap":
		n, err := cat.RewrapCredentials(ctx)
		check(err)
		fmt.Printf("%d secrets encrypted again\n", n)
	case "list":
		list, err := cat.ListCredentials(ctx)
		check(err)
		w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(w, "ACCESS KEY\tNAME\tACCOUNT\tDISABLED\tCREATED\tMASTER KEY\tRIGHTS")
		for _, c := range list {
			kid, rights := "none (clear)", "none"
			if c.Sealed != nil {
				kid = c.Sealed.KeyID
			}
			if r, err := authz.ParseRights(c.Rights); err != nil {
				rights = "unreadable: " + err.Error()
			} else if len(r.Allow) > 0 {
				rights = r.String()
			}
			fmt.Fprintf(w, "%s\t%s\t%s\t%v\t%s\t%s\t%s\n", c.AccessKeyID, c.Name, c.Account, c.Disabled, c.CreatedAt.Format("2006-01-02 15:04:05"), kid, rights)
		}
		_ = w.Flush()
	case "disable", "enable":
		need(args, 2)
		check(cat.SetCredentialDisabled(ctx, args[1], args[0] == "disable"))
	case "delete":
		need(args, 2)
		check(cat.DeleteCredential(ctx, args[1]))
	default:
		usage()
		os.Exit(2)
	}
}

func status(ctx context.Context, db *fdbx.DB, cat *catalog.Catalog) {
	raw, err := fdbx.Read(ctx, db, func(tr fdb.ReadTransaction) ([]byte, error) {
		return tr.Get(fdb.Key("\xff\xff/status/json")).Get()
	})
	check(err)
	var st struct {
		Client struct {
			DatabaseStatus struct {
				Available bool `json:"available"`
				Healthy   bool `json:"healthy"`
			} `json:"database_status"`
		} `json:"client"`
		Cluster struct {
			Processes map[string]any `json:"processes"`
			Data      struct {
				TotalKVSizeBytes int64 `json:"total_kv_size_bytes"`
			} `json:"data"`
		} `json:"cluster"`
	}
	_ = json.Unmarshal(raw, &st)
	fmt.Printf("cluster: available=%v healthy=%v processes=%d kv_bytes=%d\n",
		st.Client.DatabaseStatus.Available, st.Client.DatabaseStatus.Healthy, len(st.Cluster.Processes), st.Cluster.Data.TotalKVSizeBytes)
	fmt.Printf("cell root: %v\n", db.Path)
	out, err := cat.ListTables(ctx, &api.ListTablesInput{})
	check(err)
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "TABLE\tSTATUS\tITEMS\tBYTES\tID")
	for _, n := range out.TableNames {
		d, err := cat.DescribeTable(ctx, &api.DescribeTableInput{TableName: api.Ptr(n)})
		if err != nil {
			continue
		}
		t := d.Table
		fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%s\n", n, *t.TableStatus, *t.ItemCount, *t.TableSizeBytes, *t.TableId)
	}
	_ = w.Flush()
	if out.LastEvaluatedTableName != nil {
		fmt.Println("(first 100 tables)")
	}
}

func jobsCmd(ctx context.Context, q *jobs.Queue, args []string) {
	need(args, 1)
	switch args[0] {
	case "list":
		list, err := q.List(ctx)
		check(err)
		w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(w, "ID\tKIND\tSTATUS\tTASKS\tCREATED\tERROR")
		for _, j := range list {
			fmt.Fprintf(w, "%s\t%s\t%s\t%d/%d\t%s\t%s\n", j.ID, j.Kind, j.Status, j.Done, j.Tasks, j.Created.Format("2006-01-02 15:04:05"), j.Error)
		}
		_ = w.Flush()
	case "delete":
		need(args, 2)
		check(q.Delete(ctx, args[1]))
	case "show", "retry", "abort":
		checkAdmin(jobsAdmin(ctx, q, args, os.Stdout))
	default:
		usage()
		os.Exit(2)
	}
}
