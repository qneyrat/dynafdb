#!/usr/bin/env python3
"""Backup and restore scenario, boto3, dynafdb against DynamoDB Local.

DynamoDB Local implements none of the backup operations (it answers
UnknownOperationException): the scenario records that, then compares what
Local does implement, the tables. The restored tables of dynafdb (from an
on-demand backup, and to a point in time) are compared with a table of
Local holding the expected items: Scan, Query on the GSI and the LSI, and
the shape of DescribeTable (key schema, attributes, indexes, billing).

    test/backup/scenario.py --dynafdb http://<container ip>:8110 --oracle http://localhost:8001

The dynafdb server must run with a short -backup-latest-lag (3s) for the
point-in-time part, e.g.
    scripts/dev-serve 8110 -cell p5backup -admin-listen 0.0.0.0:9110 -backup-latest-lag 3s
"""

import argparse
import json
import sys
import time
from datetime import datetime, timezone

import boto3
import botocore

P = "backup_"


def client(url):
    return boto3.client("dynamodb", endpoint_url=url, region_name="us-east-1",
                        aws_access_key_id="x", aws_secret_access_key="x",
                        config=botocore.config.Config(retries={"max_attempts": 1}))


def err(fn, **kw):
    try:
        fn(**kw)
        return None
    except botocore.exceptions.ClientError as e:
        return e.response["Error"]["Code"], e.response["Error"]["Message"]


def create(c, name):
    c.create_table(
        TableName=name,
        AttributeDefinitions=[{"AttributeName": a, "AttributeType": t} for a, t in
                              (("pk", "S"), ("sk", "N"), ("g", "S"), ("l", "S"))],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
        LocalSecondaryIndexes=[{"IndexName": "byl", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"},
                                                                {"AttributeName": "l", "KeyType": "RANGE"}],
                                "Projection": {"ProjectionType": "ALL"}}],
        GlobalSecondaryIndexes=[{"IndexName": "byg", "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                                 "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["v"]}}],
        BillingMode="PAY_PER_REQUEST")


def item(i, v):
    it = {"pk": {"S": f"p{i % 5}"}, "sk": {"N": str(i)}, "v": {"N": str(v)}, "l": {"S": f"l{i:03d}"},
          "doc": {"M": {"ss": {"SS": ["a", str(i)]}, "b": {"BOOL": i % 2 == 0}, "n": {"NULL": True}}},
          "bin": {"B": bytes([i % 256]) * 3}}
    if i % 3:
        it["g"] = {"S": f"g{i % 4}"}
    return it


def scan(c, t):
    out, kw = [], {"TableName": t, "ConsistentRead": True}
    while True:
        r = c.scan(**kw)
        out += r["Items"]
        if "LastEvaluatedKey" not in r:
            return sorted(json.dumps(i, sort_keys=True, default=str) for i in out)
        kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]


def query(c, t, index, attr, value):
    r = c.query(TableName=t, IndexName=index, KeyConditionExpression="#a = :v",
                ExpressionAttributeNames={"#a": attr}, ExpressionAttributeValues={":v": {"S": value}})
    return [json.dumps(i, sort_keys=True, default=str) for i in r["Items"]]


def shape(c, t):
    d = c.describe_table(TableName=t)["Table"]
    idx = lambda l: sorted((i["IndexName"], json.dumps(i["KeySchema"]), json.dumps(i["Projection"], sort_keys=True)) for i in l)
    return {"KeySchema": d["KeySchema"],
            "AttributeDefinitions": sorted(d["AttributeDefinitions"], key=lambda a: a["AttributeName"]),
            "GSI": idx(d.get("GlobalSecondaryIndexes", [])), "LSI": idx(d.get("LocalSecondaryIndexes", [])),
            "Billing": d.get("BillingModeSummary", {}).get("BillingMode"),
            "Stream": d.get("StreamSpecification")}


def wait(fn, what, timeout=120):
    t0 = time.time()
    while not fn():
        if time.time() - t0 > timeout:
            sys.exit(f"timeout: {what}")
        time.sleep(0.2)
    return time.time() - t0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dynafdb", required=True)
    ap.add_argument("--oracle", default="http://localhost:8001")
    a = ap.parse_args()
    d, o = client(a.dynafdb), client(a.oracle)
    src, ref = P + "scn", P + "scn_ref"
    bad = []

    def check(what, got, want):
        ok = got == want
        print(("OK   " if ok else "DIFF ") + what)
        if not ok:
            bad.append(what)
            print("  dynafdb:", str(got)[:600], "\n  local:  ", str(want)[:600])

    for c in (d, o):
        for t in (src, ref, src + "_r", src + "_p"):
            try:
                c.delete_table(TableName=t)
            except botocore.exceptions.ClientError:
                pass
    create(d, src)
    create(o, ref)
    for i in range(40):
        d.put_item(TableName=src, Item=item(i, 0))
        o.put_item(TableName=ref, Item=item(i, 0))

    # What Local does with the backup operations.
    arn0 = "arn:aws:dynamodb:us-east-1:000000000000:table/" + ref + "/backup/01700000000000-abcdef12"
    for op, kw in (("create_backup", {"TableName": ref, "BackupName": "bk1"}), ("list_backups", {}),
                   ("describe_backup", {"BackupArn": arn0}), ("delete_backup", {"BackupArn": arn0}),
                   ("restore_table_from_backup", {"BackupArn": arn0, "TargetTableName": ref + "_x"}),
                   ("describe_continuous_backups", {"TableName": ref}),
                   ("update_continuous_backups", {"TableName": ref, "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": True}}),
                   ("restore_table_to_point_in_time", {"SourceTableName": ref, "TargetTableName": ref + "_x", "UseLatestRestorableTime": True})):
        print("LOCAL", op, err(getattr(o, op), **kw))

    # On-demand backup, writes after it, restore.
    b = d.create_backup(TableName=src, BackupName="bk1")["BackupDetails"]
    arn = b["BackupArn"]
    print("dynafdb CreateBackup", b["BackupStatus"], arn)
    for i in range(10):
        d.put_item(TableName=src, Item=item(i, 1))
    d.delete_item(TableName=src, Key={"pk": {"S": "p1"}, "sk": {"N": "11"}})
    took = wait(lambda: d.describe_backup(BackupArn=arn)["BackupDescription"]["BackupDetails"]["BackupStatus"] == "AVAILABLE", "backup")
    print(f"backup AVAILABLE after {took:.1f}s")
    print("dynafdb ListBackups", [s["BackupArn"] == arn for s in d.list_backups(TableName=src)["BackupSummaries"]])
    r = d.restore_table_from_backup(BackupArn=arn, TargetTableName=src + "_r")["TableDescription"]
    print("dynafdb restore", r["TableStatus"], r.get("RestoreSummary", {}).get("SourceBackupArn") == arn)
    took = wait(lambda: d.describe_table(TableName=src + "_r")["Table"]["TableStatus"] == "ACTIVE", "restore")
    print(f"restore ACTIVE after {took:.1f}s")
    check("restored items = Local table before the post-backup writes", scan(d, src + "_r"), scan(o, ref))
    for g in ("g1", "g2", "g3"):
        check(f"GSI byg {g}", sorted(query(d, src + "_r", "byg", "g", g)), sorted(query(o, ref, "byg", "g", g)))
    check("LSI byl p2", query(d, src + "_r", "byl", "pk", "p2"), query(o, ref, "byl", "pk", "p2"))
    check("DescribeTable shape", shape(d, src + "_r"), shape(o, ref))
    print("dynafdb restored RestoreSummary:", d.describe_table(TableName=src + "_r")["Table"].get("RestoreSummary"))

    # Point in time: enable, write, note T, write more, restore to T.
    d.update_continuous_backups(TableName=src, PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": True})
    wait(lambda: "EarliestRestorableDateTime" in d.describe_continuous_backups(TableName=src)
         ["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"], "pitr base")
    # Bring Local's reference to the source's current state, then apply the
    # same writes before T to both.
    for i in range(10):
        o.put_item(TableName=ref, Item=item(i, 1))
    o.delete_item(TableName=ref, Key={"pk": {"S": "p1"}, "sk": {"N": "11"}})
    time.sleep(0.5)
    for i in range(20, 30):
        for c, t in ((d, src), (o, ref)):
            c.update_item(TableName=t, Key={"pk": {"S": f"p{i % 5}"}, "sk": {"N": str(i)}},
                          UpdateExpression="ADD v :one REMOVE g", ExpressionAttributeValues={":one": {"N": "1"}})
    time.sleep(1.0)
    at = datetime.now(timezone.utc)
    time.sleep(1.0)
    for i in range(30, 40):
        d.put_item(TableName=src, Item=item(i, 7))  # after T: not restored
    time.sleep(4.0)  # past -backup-latest-lag
    desc = d.describe_continuous_backups(TableName=src)["ContinuousBackupsDescription"]
    print("dynafdb DescribeContinuousBackups", json.dumps(desc, default=str))
    d.restore_table_to_point_in_time(SourceTableName=src, TargetTableName=src + "_p", RestoreDateTime=at)
    took = wait(lambda: d.describe_table(TableName=src + "_p")["Table"]["TableStatus"] == "ACTIVE", "pitr restore")
    print(f"point-in-time restore ACTIVE after {took:.1f}s")
    check("point-in-time items = Local reference at T", scan(d, src + "_p"), scan(o, ref))
    check("PITR GSI byg g1", sorted(query(d, src + "_p", "byg", "g", "g1")), sorted(query(o, ref, "byg", "g", "g1")))
    check("PITR DescribeTable shape", shape(d, src + "_p"), shape(o, ref))

    # Errors (dynafdb only: Local has no such operation).
    print("dynafdb errors:")
    for op, kw in (("restore_table_from_backup", {"BackupArn": arn, "TargetTableName": src}),
                   ("describe_backup", {"BackupArn": arn[:-8] + "00000000"}),
                   ("create_backup", {"TableName": P + "nope", "BackupName": "bk1"}),
                   ("restore_table_to_point_in_time", {"SourceTableName": src + "_r", "TargetTableName": src + "_q", "UseLatestRestorableTime": True})):
        print("  ", op, err(getattr(d, op), **kw))
    d.delete_backup(BackupArn=arn)
    for c in (d, o):
        for t in (src, ref, src + "_r", src + "_p"):
            try:
                c.delete_table(TableName=t)
            except botocore.exceptions.ClientError:
                pass
    print("FAILED: " + ", ".join(bad) if bad else "ALL OK")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
