package backup

// Prototype of option (a) of decision Q4 (fdbbackup/fdbrestore), run by
// hand against a throwaway one-process cluster in the dev container (never
// the shared one: fdbrestore locks the whole database). Skipped unless
// BACKUP_PROTO_CLUSTER names that cluster's file. Steps used on 2026-12-21
// (docs/00-decisions.md, Q4), in the container:
//
//	fdbserver -p 127.0.0.1:4690 -C /tmp/bkproto/fdb.cluster -d /tmp/bkproto/data -L /tmp/bkproto/log &
//	fdbcli -C /tmp/bkproto/fdb.cluster --exec "configure new single ssd"
//	/usr/lib/foundationdb/backup_agent/backup_agent -C /tmp/bkproto/fdb.cluster &
//	go test -run TestProtoLoad (PROTO_ITEMS, PROTO_SIZE, PROTO_GEN)      # prints the src range
//	fdbbackup start -C ... -d file:///tmp/bkproto/bk -k "<src range>" -t proto [-z] [-w]
//	fdbrestore start --dest-cluster-file ... -r <backup URL> -k "<src range>" \
//	    --remove-prefix <src> --add-prefix <dst> [-v VERSION] -t r1 -w
//	go test -run TestProtoWriter (PROTO_SECONDS) during the restore       # 1038 Database is locked
//	go test -run TestProtoCompare

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

func protoDB(t *testing.T) *fdbx.DB {
	cf := os.Getenv("BACKUP_PROTO_CLUSTER")
	if cf == "" {
		t.Skip("BACKUP_PROTO_CLUSTER not set")
	}
	db, err := fdbx.Open(context.Background(), fdbx.Config{ClusterFile: cf, RootPath: []string{"proto"}})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func protoPrefix(t *testing.T, db *fdbx.DB, name string) []byte {
	d, err := db.Dir(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	return d.Bytes()
}

func esc(b []byte) string {
	var s bytes.Buffer
	for _, c := range b {
		fmt.Fprintf(&s, "\\x%02x", c)
	}
	return s.String()
}

// TestProtoLoad writes PROTO_ITEMS values of PROTO_SIZE bytes under the
// "src" directory and prints its prefix and that of "dst".
func TestProtoLoad(t *testing.T) {
	db := protoDB(t)
	src := protoPrefix(t, db, "src")
	dst := protoPrefix(t, db, "dst")
	n, _ := strconv.Atoi(os.Getenv("PROTO_ITEMS"))
	size, _ := strconv.Atoi(os.Getenv("PROTO_SIZE"))
	gen, _ := strconv.Atoi(os.Getenv("PROTO_GEN"))
	val := bytes.Repeat([]byte{byte('a' + gen)}, size)
	start := time.Now()
	var wg sync.WaitGroup
	const workers = 16
	const batch = 200
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := w * batch; b < n; b += workers * batch {
				_, err := fdbx.Run(context.Background(), db, func(tr fdb.Transaction) (struct{}, error) {
					for i := b; i < min(b+batch, n); i++ {
						k := binary.BigEndian.AppendUint32(append([]byte(nil), src...), uint32(i)*2654435761)
						v := append(binary.BigEndian.AppendUint32(nil, uint32(gen)), val...)
						tr.Set(fdb.Key(k), v)
					}
					return struct{}{}, nil
				})
				if err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	el := time.Since(start)
	fmt.Printf("LOAD items=%d size=%d gen=%d took=%s MBps=%.1f\n", n, size, gen, el, float64(n*size)/1e6/el.Seconds())
	fmt.Printf("SRC=%s\nDST=%s\n", esc(src), esc(dst))
	b, e := src, append(append([]byte(nil), src...), 0xff)
	fmt.Printf("SRCRANGE=%s %s\n", esc(b), esc(e))
}

// TestProtoCompare compares the values under src and dst (after a restore
// with prefix rewrite): same keys, and the generation of each value.
func TestProtoCompare(t *testing.T) {
	db := protoDB(t)
	src := protoPrefix(t, db, "src")
	dst := protoPrefix(t, db, "dst")
	count := func(p []byte) (int, map[uint32]int) {
		gens := map[uint32]int{}
		n := 0
		begin := fdb.Key(p)
		end := fdb.Key(append(append([]byte(nil), p...), 0xff))
		for {
			kvs, err := fdbx.Read(context.Background(), db, func(tr fdb.ReadTransaction) ([]fdb.KeyValue, error) {
				return tr.GetRange(fdb.KeyRange{Begin: begin, End: end}, fdb.RangeOptions{Limit: 2000}).GetSliceWithError()
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, kv := range kvs {
				n++
				gens[binary.BigEndian.Uint32(kv.Value)]++
			}
			if len(kvs) < 2000 {
				return n, gens
			}
			begin = append(kvs[len(kvs)-1].Key, 0)
		}
	}
	ns, gs := count(src)
	nd, gd := count(dst)
	fmt.Printf("COMPARE src=%d %v dst=%d %v\n", ns, gs, nd, gd)
}

// TestProtoWriter writes one key under "other" in a loop for PROTO_SECONDS
// and counts errors: a restore that locks the database makes them fail.
func TestProtoWriter(t *testing.T) {
	db := protoDB(t)
	other := protoPrefix(t, db, "other")
	secs, _ := strconv.Atoi(os.Getenv("PROTO_SECONDS"))
	deadline := time.Now().Add(time.Duration(secs) * time.Second)
	var ok, fail atomic.Int64
	var maxLat time.Duration
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		t0 := time.Now()
		tr, err := db.FDB.CreateTransaction()
		if err == nil {
			tr.Set(fdb.Key(append(append([]byte(nil), other...), 1)), []byte(time.Now().String()))
			err = tr.Commit().Get()
		}
		cancel()
		_ = ctx
		if err != nil {
			fail.Add(1)
			if fail.Load() <= 3 {
				fmt.Printf("WRITER error: %v\n", err)
			}
		} else {
			ok.Add(1)
			maxLat = max(maxLat, time.Since(t0))
		}
		time.Sleep(50 * time.Millisecond)
	}
	fmt.Printf("WRITER ok=%d fail=%d maxLatency=%s\n", ok.Load(), fail.Load(), maxLat)
}
