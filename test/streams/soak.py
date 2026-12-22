#!/usr/bin/env python3
"""Stream soak test helpers (test/streams/soak.sh drives them).

  soak.py create --endpoint URL --table T
  soak.py write  --endpoint URL --table T --log W --keys 200 --rates 100,300,600 --duration 1800
  soak.py verify --endpoint URL --table T --writes W --records R [--json OUT]
  soak.py drop   --endpoint URL --table T [--table T2 ...]

write: UpdateItem ADD n :1 (ReturnValues UPDATED_NEW) on keys k0..k<keys-1>,
16 threads, paced; the duration is split evenly between the rates (writes per
second), so a stream split by rate happens at each step. Each acknowledged
write logs "<pk>\t<n>\t<unix ms>"; a write that failed after the SDK's
retries logs "<pk>\t?\t<unix ms>\t<error>" (outcome unknown).

verify: compares the KCL consumer's log (KclSoak.java) with the writes. For
each key the acknowledged values n are 1..N in order, so the stream must hold
each once, in increasing order. Reports missing records (gaps), records read
twice (a replay: same shard and sequence number; a duplicate: another
sequence number for the same change, which is a bug), order violations per
key, records of unknown writes, the shards and generations of the stream
(DescribeStream lineage) and which shards the consumer read. Exit status 1
on a gap, a duplicate or an order violation.
"""
import argparse
import collections
import json
import os
import sys
import threading
import time

import boto3
from botocore.config import Config


def client(endpoint, service="dynamodb"):
    return boto3.client(service, endpoint_url=endpoint, region_name="us-east-1",
                        aws_access_key_id="x", aws_secret_access_key="x",
                        config=Config(retries={"max_attempts": 10, "mode": "standard"}, max_pool_connections=32))


def create(a):
    c = client(a.endpoint)
    c.create_table(TableName=a.table, BillingMode="PAY_PER_REQUEST",
                   AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                   KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                   StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"})
    for _ in range(100):
        if c.describe_table(TableName=a.table)["Table"]["TableStatus"] == "ACTIVE":
            print(c.describe_table(TableName=a.table)["Table"]["LatestStreamArn"])
            return
        time.sleep(0.2)
    sys.exit("table not ACTIVE")


def write(a):
    c = client(a.endpoint)
    rates = [float(r) for r in a.rates.split(",")]
    step = a.duration / len(rates)
    lock = threading.Lock()
    out = open(a.log, "a", buffering=1)
    start = time.time()
    counts = collections.Counter()
    nxt = [start]  # next send time, shared pacing
    stop = start + a.duration

    def worker(i):
        import random
        rng = random.Random(i)
        while True:
            with lock:
                now = time.time()
                if now >= stop:
                    return
                rate = rates[min(int((now - start) / step), len(rates) - 1)]
                t = max(nxt[0], now - 1)  # no burst after a stall longer than 1 s
                nxt[0] = t + 1 / rate
            if t > now:
                time.sleep(t - now)
            pk = "k%d" % rng.randrange(a.keys)
            try:
                r = c.update_item(TableName=a.table, Key={"pk": {"S": pk}}, UpdateExpression="ADD n :one",
                                  ExpressionAttributeValues={":one": {"N": "1"}}, ReturnValues="UPDATED_NEW")
                line = "%s\t%s\t%d\n" % (pk, r["Attributes"]["n"]["N"], time.time() * 1000)
                key = "ok"
            except Exception as e:  # outcome unknown
                line = "%s\t?\t%d\t%s\n" % (pk, time.time() * 1000, str(e).replace("\n", " ")[:200])
                key = "error"
            with lock:
                out.write(line)
                counts[key] += 1

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(16)]
    for t in threads:
        t.start()
    last = start
    while any(t.is_alive() for t in threads):
        time.sleep(1)
        if time.time() - last >= 60:
            last = time.time()
            with lock:
                print("writer: %.0f s, %d ok, %d errors" % (last - start, counts["ok"], counts["error"]), flush=True)
    for t in threads:
        t.join()
    print("writer: done, %d ok, %d errors in %.0f s" % (counts["ok"], counts["error"], time.time() - start), flush=True)


def lineage(c, arn):
    shards, start = [], None
    while True:
        kw = {"StreamArn": arn}
        if start:
            kw["ExclusiveStartShardId"] = start
        d = c.describe_stream(**kw)["StreamDescription"]
        shards += d["Shards"]
        start = d.get("LastEvaluatedShardId")
        if not start:
            return shards


def verify(a):
    acked = collections.defaultdict(set)
    unknown = collections.Counter()
    for line in open(a.writes):
        f = line.rstrip("\n").split("\t")
        if f[1] == "?":
            unknown[f[0]] += 1
        else:
            acked[f[0]].add(int(f[1]))
    seen = collections.defaultdict(list)  # pk -> [(n, shard, seq)]
    records = 0
    first_ms = last_ms = None
    for line in open(a.records):
        f = line.rstrip("\n").split("\t")
        if len(f) < 6 or f[5] == "-":
            continue
        records += 1
        ms = int(f[0])
        first_ms = ms if first_ms is None else first_ms
        last_ms = ms
        seen[f[4]].append((int(f[5]), f[1], f[2]))
    missing, replays, dups, disorder, extra = 0, 0, 0, 0, 0
    examples = collections.defaultdict(list)
    for pk, ns in acked.items():
        got = seen.get(pk, [])
        have = collections.Counter(n for n, _, _ in got)
        for n in ns:
            if have[n] == 0:
                missing += 1
                examples["missing"].append((pk, n))
        by = collections.defaultdict(set)
        for n, shard, seq in got:
            by[n].add((shard, seq))
        for n, c in have.items():
            if c > 1:
                if len(by[n]) == 1:
                    replays += c - 1
                else:
                    dups += c - 1
                    examples["duplicate"].append((pk, n, sorted(by[n])))
            if n not in ns:
                extra += 1
        prev, done = 0, set()
        for n, _, _ in got:
            if n in done:
                continue  # a replay or duplicate, counted above
            if n < prev:
                disorder += 1
                examples["disorder"].append((pk, prev, n))
            prev = max(prev, n)
            done.add(n)
    c = client(a.endpoint, "dynamodbstreams")
    arn = client(a.endpoint).describe_table(TableName=a.table)["Table"]["LatestStreamArn"]
    shards = lineage(c, arn)
    read = {shard for got in seen.values() for _, shard, _ in got}
    gens = {s["ShardId"].split("-")[1] for s in shards if s["ShardId"].count("-") >= 2}
    report = {
        "writes_acked": sum(len(v) for v in acked.values()), "writes_unknown": sum(unknown.values()),
        "records": records, "missing": missing, "replays": replays, "duplicates": dups,
        "order_violations": disorder, "records_of_unknown_writes": extra,
        "shards": len(shards), "generations": len(gens), "shards_with_parent": sum(1 for s in shards if s.get("ParentShardId")),
        "shards_read": len(read), "shards_closed": sum(1 for s in shards if "EndingSequenceNumber" in s["SequenceNumberRange"]),
        "consumer_span_s": round((last_ms - first_ms) / 1000) if first_ms else 0,
        "examples": {k: v[:5] for k, v in examples.items()},
    }
    if a.shards:
        report["lineage"] = [{"id": s["ShardId"], "parent": s.get("ParentShardId"), "closed": "EndingSequenceNumber" in s["SequenceNumberRange"]} for s in shards]
    print(json.dumps(report, indent=1))
    if a.json:
        json.dump(report, open(a.json, "w"), indent=1)
    if missing or dups or disorder:
        sys.exit(1)


def drop(a):
    c = client(a.endpoint)
    for t in a.table:
        try:
            c.delete_table(TableName=t)
        except c.exceptions.ResourceNotFoundException:
            pass


def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("create", "write", "verify", "drop"):
        s = sub.add_parser(name)
        s.add_argument("--endpoint", required=True)
        s.add_argument("--table", required=True, action="append" if name == "drop" else "store")
        if name == "write":
            s.add_argument("--log", required=True)
            s.add_argument("--keys", type=int, default=200)
            s.add_argument("--rates", default="100,300,600")
            s.add_argument("--duration", type=float, required=True, help="seconds")
        if name == "verify":
            s.add_argument("--writes", required=True)
            s.add_argument("--records", required=True)
            s.add_argument("--json")
            s.add_argument("--shards", action="store_true", help="include the shard lineage")
    a = p.parse_args()
    {"create": create, "write": write, "verify": verify, "drop": drop}[a.cmd](a)


if __name__ == "__main__":
    main()
