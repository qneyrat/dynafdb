// Command dynafdbctl administers a dynafdb cell.
//
//	dynafdbctl [-cluster-file f] [-cell c] keys create [-name n]
//	dynafdbctl keys list
//	dynafdbctl keys disable|enable|delete <access-key-id>
//	dynafdbctl status
//	dynafdbctl jobs list
//	dynafdbctl jobs delete <job-id>
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"text/tabwriter"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
)

func usage() {
	fmt.Fprintln(os.Stderr, `usage: dynafdbctl [flags] <command>

commands:
  keys create [-name n]     create an access key (prints the secret once)
  keys list                 list access keys
  keys disable <id>         disable an access key
  keys enable <id>          enable an access key
  keys delete <id>          delete an access key
  status                    cluster and cell summary
  jobs list                 list background jobs
  jobs delete <id>          delete a job

flags:`)
	flag.PrintDefaults()
}

func main() {
	clusterFile := flag.String("cluster-file", "", "FoundationDB cluster file")
	cell := flag.String("cell", fdbx.DefaultCell, "cell")
	region := flag.String("region", "us-east-1", "region in ARNs")
	account := flag.String("account", "000000000000", "account ID of new keys")
	flag.Usage = usage
	flag.Parse()
	if flag.NArg() == 0 {
		usage()
		os.Exit(2)
	}
	ctx := context.Background()
	db, err := fdbx.Open(ctx, fdbx.Config{ClusterFile: *clusterFile, Cell: *cell})
	check(err)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: *region, Account: *account})
	check(err)
	args := flag.Args()
	switch args[0] {
	case "keys":
		keys(ctx, cat, args[1:])
	case "status":
		status(ctx, db, cat)
	case "jobs":
		q, err := jobs.NewQueue(ctx, db)
		check(err)
		jobsCmd(ctx, q, args[1:])
	default:
		usage()
		os.Exit(2)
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

func keys(ctx context.Context, cat *catalog.Catalog, args []string) {
	need(args, 1)
	switch args[0] {
	case "create":
		fs := flag.NewFlagSet("keys create", flag.ExitOnError)
		name := fs.String("name", "admin", "name of the key's owner")
		_ = fs.Parse(args[1:])
		cr, err := cat.CreateCredential(ctx, *name)
		check(err)
		fmt.Printf("AWS_ACCESS_KEY_ID=%s\nAWS_SECRET_ACCESS_KEY=%s\n", cr.AccessKeyID, cr.Secret)
	case "list":
		list, err := cat.ListCredentials(ctx)
		check(err)
		w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(w, "ACCESS KEY\tNAME\tACCOUNT\tDISABLED\tCREATED")
		for _, c := range list {
			fmt.Fprintf(w, "%s\t%s\t%s\t%v\t%s\n", c.AccessKeyID, c.Name, c.Account, c.Disabled, c.CreatedAt.Format("2006-01-02 15:04:05"))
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
	default:
		usage()
		os.Exit(2)
	}
}
