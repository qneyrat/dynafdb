#!/usr/bin/env python3
"""MRSC scenario against two dynafdb regions (scripts/dev-gt) sharing the
multi-region cell of a lab cluster (scripts/dev-mr).

    MR_BASE=4750 MR_DIR=/tmp/x scripts/dev-mr start
    GT_MR_CLUSTER=/tmp/x/fdb.cluster scripts/dev-gt start
    test/globaltables/mrsc_scenario.py --east http://<ip>:8250 --west http://<ip>:8251 \
        [--failover]   # with MR_BASE/MR_DIR exported for scripts/dev-mr

1. CreateTable in us-east-1, UpdateTable to STRONG (replica us-west-2,
   witness us-east-2), ACTIVE in both regions;
2. strong reads in one region right after a write in the other (both
   directions), latencies;
3. concurrent conditional creations from both regions: exactly one wins;
4. operations MRSC refuses (transactions, TTL, DeleteTable of a replica);
5. --failover: numbered writers in both regions (PutItem of seq/<region>/<i>,
   no SDK retry, a failed attempt is retried on the same i: idempotent), a
   strong reader in us-west-2; dev-mr kill-dc dc1 (the active FDB DC; its
   satellite dc1s stays), restore-dc dc1, wait for dc1 to be active again
   (bounce of its log router process after --switchback-wait, the lab's
   remedy); then every acknowledged write is read back (strong) from both
   regions. Prints acknowledged / lost, the largest gaps between two
   successes, errors by name.
6. the table goes back to a regional table and is deleted.

Messages and behaviours are dynafdb's (no DynamoDB service to compare with:
not verified).
"""
import argparse
import os
import statistics
import subprocess
import sys
import threading
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, BotoCoreError

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def client(url, region, timeout=90):
    return boto3.client("dynamodb", endpoint_url=url, region_name=region,
                        aws_access_key_id="x", aws_secret_access_key="x",
                        config=Config(retries={"max_attempts": 1, "mode": "standard"},
                                      read_timeout=timeout, connect_timeout=5))


def err_name(e):
    if isinstance(e, ClientError):
        return e.response["Error"]["Code"]
    return type(e).__name__


def wait_active(c, name, what, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        d = c.describe_table(TableName=name)["Table"]
        reps = {r["RegionName"]: r["ReplicaStatus"] for r in d.get("Replicas", [])}
        wit = [w["WitnessStatus"] for w in d.get("GlobalTableWitnesses", [])]
        if d["TableStatus"] == "ACTIVE" and reps and all(s == "ACTIVE" for s in reps.values()) and all(s == "ACTIVE" for s in wit):
            return d, time.time() - t0
        time.sleep(0.2)
    raise SystemExit(f"{what}: not ACTIVE after {timeout} s: {d}")


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p))] if xs else float("nan")


def dev_mr(*args):
    r = subprocess.run([os.path.join(ROOT, "scripts", "dev-mr"), *args], capture_output=True, text=True)
    return (r.stdout + r.stderr).strip()


def active_dc():
    out = dev_mr("status")
    for tok in out.split():
        if tok.startswith("active_dc="):
            return tok.split("=", 1)[1]
    return "?"


class Writer(threading.Thread):
    """Numbered writer: PutItem seq/<tag>/<i> for i = 0, 1, ...; the
    acknowledged writes are exactly 0..n-1."""

    def __init__(self, c, table, tag):
        super().__init__(daemon=True)
        self.c, self.table, self.tag = c, table, tag
        self.n, self.stop, self.errors = 0, False, {}
        self.ok_times = []

    def run(self):
        while not self.stop:
            try:
                self.c.put_item(TableName=self.table, Item={"pk": {"S": f"seq/{self.tag}/{self.n:08d}"}, "i": {"N": str(self.n)}})
                self.ok_times.append(time.time())
                self.n += 1
            except (ClientError, BotoCoreError) as e:
                k = err_name(e)
                self.errors[k] = self.errors.get(k, 0) + 1
                time.sleep(0.05)


class Reader(threading.Thread):
    def __init__(self, c, table):
        super().__init__(daemon=True)
        self.c, self.table = c, table
        self.stop, self.errors, self.ok_times = False, {}, []

    def run(self):
        while not self.stop:
            try:
                self.c.get_item(TableName=self.table, Key={"pk": {"S": "probe"}}, ConsistentRead=True)
                self.ok_times.append(time.time())
            except (ClientError, BotoCoreError) as e:
                k = err_name(e)
                self.errors[k] = self.errors.get(k, 0) + 1
                time.sleep(0.05)


def gaps(times, since, until):
    ts = [t for t in times if since <= t <= until]
    if len(ts) < 2:
        return until - since, since
    best, at = 0.0, ts[0]
    for a, b in zip(ts, ts[1:]):
        if b - a > best:
            best, at = b - a, a
    return best, at


def read_back(c, table, tag, n):
    missing = []
    keys = [f"seq/{tag}/{i:08d}" for i in range(n)]
    for k in range(0, len(keys), 100):
        chunk = keys[k:k + 100]
        req = {table: {"Keys": [{"pk": {"S": x}} for x in chunk], "ConsistentRead": True}}
        got = set()
        while req:
            r = c.batch_get_item(RequestItems=req)
            got |= {it["pk"]["S"] for it in r["Responses"].get(table, [])}
            req = r.get("UnprocessedKeys") or None
        missing += [x for x in chunk if x not in got]
    return missing


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--east", required=True)
    ap.add_argument("--west", required=True)
    ap.add_argument("--table", default="gtctl-mrsc")
    ap.add_argument("--rounds", type=int, default=200)
    ap.add_argument("--failover", action="store_true")
    ap.add_argument("--healthy", type=float, default=10, help="seconds of writes before kill-dc")
    ap.add_argument("--down", type=float, default=60, help="seconds with dc1 dead")
    ap.add_argument("--switchback-wait", type=float, default=150)
    ap.add_argument("--bounce", default="2", help="dev-mr process offset of the dc1 log router to bounce when the switchback is stuck (2; 0 with dev-mr -layout compact)")
    a = ap.parse_args()
    e, w = client(a.east, "us-east-1"), client(a.west, "us-west-2")
    name = a.table

    # 1. Creation, conversion.
    e.create_table(TableName=name, BillingMode="PAY_PER_REQUEST",
                   AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                   KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}])
    try:
        w.describe_table(TableName=name)
        raise SystemExit("a regional table of us-east-1 is visible in us-west-2")
    except ClientError as x:
        assert err_name(x) == "ResourceNotFoundException", x
    t0 = time.time()
    r = e.update_table(TableName=name, ReplicaUpdates=[{"Create": {"RegionName": "us-west-2"}}],
                       GlobalTableWitnessUpdates=[{"Create": {"RegionName": "us-east-2"}}], MultiRegionConsistency="STRONG")
    td = r["TableDescription"]
    print(f"UpdateTable STRONG: {time.time() - t0:.3f} s, status {td['TableStatus']}, replicas",
          {x['RegionName']: x['ReplicaStatus'] for x in td.get('Replicas', [])})
    d, took = wait_active(w, name, "us-west-2")
    print(f"ACTIVE seen from us-west-2 after {took:.2f} s: version {d.get('GlobalTableVersion')}, consistency {d.get('MultiRegionConsistency')},"
          f" replicas {[x['RegionName'] for x in d['Replicas']]}, witnesses {[x['RegionName'] for x in d.get('GlobalTableWitnesses', [])]}")
    wait_active(e, name, "us-east-1")

    # 2. Strong reads across regions.
    stale = 0
    lat = {"east->west": ([], []), "west->east": ([], [])}
    for i in range(a.rounds):
        src, dst, key = (e, w, "east->west") if i % 2 == 0 else (w, e, "west->east")
        v = f"v{i}"
        t1 = time.time()
        src.put_item(TableName=name, Item={"pk": {"S": "lin"}, "v": {"S": v}})
        t2 = time.time()
        got = dst.get_item(TableName=name, Key={"pk": {"S": "lin"}}, ConsistentRead=True).get("Item", {})
        t3 = time.time()
        lat[key][0].append((t2 - t1) * 1000)
        lat[key][1].append((t3 - t2) * 1000)
        if got.get("v", {}).get("S") != v:
            stale += 1
    print(f"strong reads across regions: {a.rounds} rounds, {stale} stale")
    for k, (ws, rs) in lat.items():
        print(f"  {k}: PutItem p50 {statistics.median(ws):.2f} ms p99 {pct(ws, .99):.2f} ms;"
              f" GetItem(ConsistentRead) p50 {statistics.median(rs):.2f} ms p99 {pct(rs, .99):.2f} ms")
    if stale:
        raise SystemExit("stale strong read")

    # 3. Concurrent conditional creations.
    both = 0
    for i in range(50):
        res = [None, None]

        def put(j, c):
            try:
                c.put_item(TableName=name, Item={"pk": {"S": f"cond{i}"}}, ConditionExpression="attribute_not_exists(pk)")
                res[j] = "ok"
            except ClientError as x:
                res[j] = err_name(x)
        th = [threading.Thread(target=put, args=(j, c)) for j, c in enumerate((e, w))]
        [x.start() for x in th]
        [x.join() for x in th]
        if res.count("ok") != 1 or any(x not in ("ok", "ConditionalCheckFailedException") for x in res):
            raise SystemExit(f"conditional round {i}: {res}")
        both += 1
    print(f"concurrent conditional creations: {both}/50 rounds with exactly one success")

    # 4. Refusals.
    for what, f in [
        ("TransactWriteItems", lambda: w.transact_write_items(TransactItems=[{"Put": {"TableName": name, "Item": {"pk": {"S": "t"}}}}])),
        ("TransactGetItems", lambda: e.transact_get_items(TransactItems=[{"Get": {"TableName": name, "Key": {"pk": {"S": "t"}}}}])),
        ("UpdateTimeToLive", lambda: e.update_time_to_live(TableName=name, TimeToLiveSpecification={"Enabled": True, "AttributeName": "ttl"})),
        ("DeleteTable", lambda: w.delete_table(TableName=name)),
    ]:
        try:
            f()
            raise SystemExit(f"{what} accepted on a STRONG table")
        except ClientError as x:
            print(f"  {what}: {err_name(x)}: {x.response['Error']['Message']}")

    # 5. Loss of the active FDB DC.
    if a.failover:
        w.put_item(TableName=name, Item={"pk": {"S": "probe"}})
        wl, el = client(a.west, "us-west-2"), client(a.east, "us-east-1")
        ww, ew, rd = Writer(wl, name, "west"), Writer(el, name, "east"), Reader(client(a.west, "us-west-2"), name)
        for x in (ww, ew, rd):
            x.start()
        time.sleep(a.healthy)
        print("active DC before:", active_dc())
        tk = time.time()
        print(dev_mr("kill-dc", "dc1"))
        while time.time() - tk < a.down:
            time.sleep(5)
            print(f"  +{time.time() - tk:5.1f} s active_dc={active_dc()} acked west={ww.n} east={ew.n}")
        tr = time.time()
        print(dev_mr("restore-dc", "dc1"))
        bounced = False
        while True:
            time.sleep(5)
            dc = active_dc()
            print(f"  restore +{time.time() - tr:5.1f} s active_dc={dc} acked west={ww.n} east={ew.n}")
            if dc == "dc1":
                break
            if not bounced and time.time() - tr > a.switchback_wait:
                print(f"  switchback stuck: bouncing the dc1 log router process (+{a.bounce}), the lab's remedy:", dev_mr("bounce", a.bounce))
                bounced = True
            if time.time() - tr > a.switchback_wait + 150:
                print("  switchback did not happen: reporting and continuing")
                break
        tb = time.time()
        time.sleep(10)
        for x in (ww, ew, rd):
            x.stop = True
        for x in (ww, ew, rd):
            x.join(120)
        tend = time.time()
        print(f"switchback after {tb - tr:.1f} s (bounced: {bounced})")
        for wr, c in ((ww, w), (ew, e)):
            lost_w = read_back(w, name, wr.tag, wr.n)
            lost_e = read_back(e, name, wr.tag, wr.n)
            g1, at1 = gaps(wr.ok_times, tk - 1, tr)
            g2, at2 = gaps(wr.ok_times, tr, tend)
            print(f"writer {wr.tag}: {wr.n} acknowledged, missing read from us-west-2 {len(lost_w)}, from us-east-1 {len(lost_e)};"
                  f" largest gap after kill-dc {g1:.2f} s (from +{at1 - tk:.1f} s), after restore {g2:.2f} s (from +{at2 - tr:.1f} s); errors {wr.errors}")
            if lost_w or lost_e:
                print("  LOST:", (lost_w or lost_e)[:10])
        g1, at1 = gaps(rd.ok_times, tk - 1, tr)
        g2, at2 = gaps(rd.ok_times, tr, tend)
        print(f"strong reader us-west-2: {len(rd.ok_times)} reads, largest gap after kill-dc {g1:.2f} s (from +{at1 - tk:.1f} s),"
              f" after restore {g2:.2f} s; errors {rd.errors}")

    # 6. Back to regional, then deleted.
    e.update_table(TableName=name, ReplicaUpdates=[{"Delete": {"RegionName": "us-west-2"}}],
                   GlobalTableWitnessUpdates=[{"Delete": {"RegionName": "us-east-2"}}])
    t0 = time.time()
    while "Replicas" in e.describe_table(TableName=name)["Table"] or e.describe_table(TableName=name)["Table"]["TableStatus"] != "ACTIVE":
        if time.time() - t0 > 60:
            raise SystemExit("not regional after 60 s")
        time.sleep(0.2)
    e.delete_table(TableName=name)
    print("table back to regional (us-east-1) and deleted")


if __name__ == "__main__":
    sys.exit(main())
