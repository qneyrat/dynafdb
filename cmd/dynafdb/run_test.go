package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/smithy-go"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// envRun, set, makes the test binary the dynafdb binary: TestMain runs
// run() with its lines as arguments and exits (the child processes of
// TestRunSigV4Modes; run() defines flags, so it runs once per process).
const envRun = "DYNAFDB_TEST_RUN"

func TestMain(m *testing.M) {
	if args := os.Getenv(envRun); args != "" {
		os.Args = append([]string{"dynafdb"}, strings.Split(args, "\n")...)
		if err := run(); err != nil {
			fmt.Fprintln(os.Stderr, "dynafdb:", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// TestRunSigV4 runs the binary's run() (single cell, api role, -auth
// sigv4) on a fresh cell of the default cluster (FoundationDB, in the dev
// container) and checks its wiring: a request signed for another region
// than -region is refused as DynamoDB refuses it, one signed for -region
// is served, and the cut margin left at its default is raised above a
// long -fdb-retry-budget. run() defines flags: it can run once per test
// binary (TestRunSigV4Modes runs the other modes in child processes).
func TestRunSigV4(t *testing.T) {
	ctx := context.Background()
	cell := fmt.Sprintf("test-run-%d", time.Now().UnixNano())
	cr := testCredential(t, cell)
	addr := freeAddr(t)

	oldArgs, oldBudget := os.Args, fdbx.DefaultRetryBudget
	t.Cleanup(func() {
		os.Args, fdbx.DefaultRetryBudget = oldArgs, oldBudget
		for _, name := range []string{"backup-cut-margin", "backup-latest-lag", "admin-listen", "throttle", "metrics-cell-every", "http-write-timeout"} {
			if f := flag.Lookup(name); f != nil {
				_ = f.Value.Set(f.DefValue)
			}
		}
	})
	os.Args = []string{"dynafdb", "-listen", addr, "-cell", cell, "-region", "eu-west-3", "-auth", "sigv4", "-roles", "api",
		"-admin-listen", "", "-throttle", "off", "-metrics-cell-every", "0", "-log-level", "error", "-fdb-retry-budget", "70s"}
	errc := make(chan error, 1)
	go func() { errc <- run() }()
	stopped := false
	stop := func() error {
		if stopped {
			return nil
		}
		stopped = true
		if err := syscall.Kill(syscall.Getpid(), syscall.SIGINT); err != nil { // caught by run's NotifyContext
			return err
		}
		select {
		case err := <-errc:
			return err
		case <-time.After(30 * time.Second):
			return errors.New("run did not stop within 30 s")
		}
	}
	ended := func() (bool, error) {
		select {
		case err := <-errc:
			stopped = true
			return true, err
		default:
			return false, nil
		}
	}
	if !checkRegionScope(ctx, t, addr, cr, ended) {
		_ = stop()
		return
	}
	if want := cutMarginFloor(70 * time.Second); backupFlags.cutMargin != want {
		t.Errorf("-backup-cut-margin left at its default with -fdb-retry-budget 70s: %v, want %v", backupFlags.cutMargin, want)
	}
	if backupFlags.latestLag != 5*time.Minute {
		t.Errorf("-backup-latest-lag left at its default with a 1m20s margin: %v, want 5m", backupFlags.latestLag)
	}
	if err := stop(); err != nil {
		t.Errorf("run: %v", err)
	}
}

// TestRunSigV4Modes checks the same region scope in the two other ways
// the binary authenticates: the placement router (-cells, keys in the
// -placement-root catalog) and the region group's front (-peer-regions,
// with an unreachable peer and no replication). Each runs run() in a
// child process (this test binary, envRun).
func TestRunSigV4Modes(t *testing.T) {
	ctx := context.Background()
	id := time.Now().UnixNano()
	t.Run("cells", func(t *testing.T) {
		a, b, root := fmt.Sprintf("test-run-%d-a", id), fmt.Sprintf("test-run-%d-b", id), fmt.Sprintf("test-run-%d-placement", id)
		removeOnCleanup(t, a)
		removeOnCleanup(t, b)
		cr := testCredential(t, root)
		addr := freeAddr(t)
		runChild(ctx, t, addr, cr, nil, "-cells", a+","+b, "-placement-root", root)
	})
	t.Run("peer-regions", func(t *testing.T) {
		cell := fmt.Sprintf("test-run-%d-region", id)
		cr := testCredential(t, cell)
		addr := freeAddr(t)
		runChild(ctx, t, addr, cr, []string{"DYNAFDB_REGION_SECRET=test-run-region-secret-0123456789"},
			"-cell", cell, "-peer-regions", "us-west-2=http://127.0.0.1:1", "-mrec=false")
	})
}

// runChild runs dynafdb (-region eu-west-3, -auth sigv4, api role) with
// args in a child process, checks the region scope and stops it.
func runChild(ctx context.Context, t *testing.T, addr string, cr *catalog.Credential, env []string, args ...string) {
	t.Helper()
	args = append([]string{"-listen", addr, "-region", "eu-west-3", "-auth", "sigv4", "-roles", "api",
		"-admin-listen", "", "-throttle", "off", "-metrics-cell-every", "0", "-log-level", "warn"}, args...)
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(append(os.Environ(), envRun+"="+strings.Join(args, "\n")), env...)
	var out syncBuffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	done := false
	t.Cleanup(func() { // before the roots are removed (cleanups run last first)
		if done {
			return
		}
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case err := <-waited:
			if err != nil {
				t.Errorf("dynafdb %v: %v\n%s", args, err, out.String())
			}
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			<-waited
			t.Errorf("dynafdb %v did not stop within 30 s\n%s", args, out.String())
		}
	})
	ended := func() (bool, error) {
		select {
		case err := <-waited:
			done = true
			return true, fmt.Errorf("%v\n%s", err, out.String())
		default:
			return false, nil
		}
	}
	if !checkRegionScope(ctx, t, addr, cr, ended) {
		t.Logf("dynafdb output:\n%s", out.String())
	}
}

// checkRegionScope waits until the server at addr serves a request signed
// with cr for eu-west-3, then checks that one signed for us-east-1 gets
// DynamoDB's answer. ended reports a server that stopped. It returns
// false when the server never served.
func checkRegionScope(ctx context.Context, t *testing.T, addr string, cr *catalog.Credential, ended func() (bool, error)) bool {
	t.Helper()
	client := func(region string) *dynamodb.Client {
		return dynamodb.New(dynamodb.Options{Region: region, BaseEndpoint: aws.String("http://" + addr), RetryMaxAttempts: 1,
			Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
				return aws.Credentials{AccessKeyID: cr.AccessKeyID, SecretAccessKey: cr.Secret, Source: "test"}, nil
			})})
	}
	good := client("eu-west-3")
	deadline := time.Now().Add(30 * time.Second)
	for {
		_, err := good.ListTables(ctx, &dynamodb.ListTablesInput{})
		if err == nil {
			break
		}
		if ok, rerr := ended(); ok {
			t.Errorf("server ended: %v (last request: %v)", rerr, err)
			return false
		}
		if time.Now().After(deadline) {
			t.Errorf("server not serving signed requests for -region: %v", err)
			return false
		}
		time.Sleep(100 * time.Millisecond)
	}
	_, err := client("us-east-1").ListTables(ctx, &dynamodb.ListTablesInput{})
	var ae smithy.APIError
	if !errors.As(err, &ae) || ae.ErrorCode() != "InvalidSignatureException" || !strings.Contains(ae.ErrorMessage(), "Credential should be scoped to a valid region.") {
		t.Errorf("request signed for us-east-1 on a -region eu-west-3 server: %v, want InvalidSignatureException \"Credential should be scoped to a valid region. \"", err)
	}
	return true
}

// testCredential creates an access key in the catalog of cell (a fresh
// root of the default cluster, removed by the test's cleanup).
func testCredential(t *testing.T, cell string) *catalog.Credential {
	t.Helper()
	ctx := context.Background()
	db := removeOnCleanup(t, cell)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "eu-west-3", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	cr, err := cat.CreateCredential(ctx, "run-test")
	if err != nil {
		t.Fatal(err)
	}
	return cr
}

// removeOnCleanup opens cell on the default cluster and removes its root
// when the test ends.
func removeOnCleanup(t *testing.T, cell string) *fdbx.DB {
	t.Helper()
	db, err := fdbx.Open(context.Background(), fdbx.Config{Cell: cell})
	if err != nil {
		t.Fatalf("open FDB: %v", err)
	}
	t.Cleanup(func() {
		if err := db.RemoveRoot(context.Background()); err != nil {
			t.Errorf("remove cell %s: %v", cell, err)
		}
	})
	return db
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// syncBuffer is a bytes.Buffer safe for the child's two output pipes and
// the test.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}
