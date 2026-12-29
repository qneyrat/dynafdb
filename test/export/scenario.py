#!/usr/bin/env python3
"""Export and import scenario, boto3, dynafdb + an S3-compatible server,
against DynamoDB Local.

DynamoDB Local implements none of the export and import operations (it
answers UnknownOperationException, checked first). The scenario writes the
same items to a table on Local and on dynafdb, keeps Local's Scan as the
expected state at an instant T, writes more on dynafdb only, exports the
dynafdb table at T (DYNAMODB_JSON and ION), checks the S3 layout and the
data files against the expected items, imports each export into a new
table and compares its Scan (and a GSI Query) with Local's. Then an
incremental export over a short period, and a CSV import with HeaderList.

    test/export/scenario.py --dynafdb http://<container ip>:8130 --oracle http://localhost:8001 \\
        --s3 http://localhost:7130 --s3-key KEY --s3-secret SECRET

dynafdb must run with a short -backup-latest-lag and -export-min-incremental
and point at the same S3 server, with the S3 secret in its environment
(DYNAFDB_S3_SECRET_KEY=SECRET, and DYNAFDB_S3_ACCESS_KEY=KEY or
-s3-access-key KEY), not on its command line (-s3-secret-key shows in ps).
scripts/dev-serve passes the caller's DYNAFDB_* variables into the container
by name, e.g.
    DYNAFDB_S3_SECRET_KEY=SECRET scripts/dev-serve 8130 -cell p5export -admin-listen 0.0.0.0:9130 \\
        -backup-latest-lag 3s -export-min-incremental 1s \\
        -s3-endpoint http://<s3 seen from the container> -s3-access-key KEY
(-s3-secret-key-file F, a file inside the container, works too.)
"""

import argparse
import base64
import gzip
import json
import sys
import time
from datetime import datetime, timezone

import boto3
import botocore

P = "export_"
BUCKET = "export-e2e"


def client(url):
    return boto3.client("dynamodb", endpoint_url=url, region_name="us-east-1",
                        aws_access_key_id="x", aws_secret_access_key="x",
                        config=botocore.config.Config(retries={"max_attempts": 1}))


def canon(item):
    def av(v):
        (t, x), = v.items()
        if t in ("SS", "NS"):
            return {t: sorted(x)}
        if t == "BS":
            return {t: sorted(base64.b64encode(b).decode() for b in x)}
        if t == "B":
            return {t: base64.b64encode(x).decode()}
        if t == "L":
            return {t: [av(e) for e in x]}
        if t == "M":
            return {t: {k: av(e) for k, e in x.items()}}
        return {t: x}
    return json.dumps({k: av(v) for k, v in item.items()}, sort_keys=True)


def canon_wire(item):
    """canon of an item in wire JSON (B as base64 text)."""
    def dec(v):
        (t, x), = v.items()
        if t == "B":
            return {t: base64.b64decode(x)}
        if t == "BS":
            return {t: [base64.b64decode(e) for e in x]}
        if t == "L":
            return {t: [dec(e) for e in x]}
        if t == "M":
            return {t: {k: dec(e) for k, e in x.items()}}
        return v
    return canon({k: dec(v) for k, v in item.items()})


def key(item):
    return canon({"pk": item["pk"], "sk": item["sk"]})


def scan(c, table):
    out, kw = {}, {}
    while True:
        r = c.scan(TableName=table, ConsistentRead=True, **kw)
        for it in r["Items"]:
            out[key(it)] = canon(it)
        if "LastEvaluatedKey" not in r:
            return out
        kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]


def rich(i):
    it = {
        "pk": {"S": f"p{i % 7}"}, "sk": {"N": str(i)},
        "n": {"N": "-12.5"}, "big": {"N": "12345678901234567890123456789012345678"},
        "b": {"B": bytes([0, 1, 255, i % 256])},
        "ss": {"SS": ["a", 'b\n"c"']}, "ns": {"NS": ["1", "2.5"]}, "bs": {"BS": [b"x", b"\xff\x00"]},
        "ok": {"BOOL": i % 2 == 0}, "nul": {"NULL": True},
        "l": {"L": [{"S": "é"}, {"N": "0"}, {"L": []}, {"M": {}}]},
        "m": {"M": {"inner": {"M": {"deep": {"L": [{"S": ""}, {"N": "1"}]}}}, "with space": {"S": "v"}}},
    }
    if i % 3:
        it["g"] = {"S": f"g{i % 4}"}
    return it


TABLE = dict(
    AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "N"},
                          {"AttributeName": "g", "AttributeType": "S"}],
    KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
    GlobalSecondaryIndexes=[{"IndexName": "g-index", "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                             "Projection": {"ProjectionType": "ALL"}}],
    BillingMode="PAY_PER_REQUEST")


def wait(fn, what, timeout=180):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = fn()
        if v:
            return v
        time.sleep(0.5)
    sys.exit(f"timeout: {what}")


def drop(c, table):
    try:
        c.delete_table(TableName=table)
    except botocore.exceptions.ClientError:
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dynafdb", required=True)
    ap.add_argument("--oracle", default="http://localhost:8001")
    ap.add_argument("--s3", required=True)
    ap.add_argument("--s3-key", required=True)
    ap.add_argument("--s3-secret", required=True)
    a = ap.parse_args()
    d, o = client(a.dynafdb), client(a.oracle)
    s3 = boto3.client("s3", endpoint_url=a.s3, region_name="us-east-1", aws_access_key_id=a.s3_key,
                      aws_secret_access_key=a.s3_secret)
    fails = []

    def check(cond, msg):
        print(("ok   " if cond else "FAIL ") + msg)
        if not cond:
            fails.append(msg)

    for op, kw in [("export_table_to_point_in_time", dict(TableArn="arn:aws:dynamodb:us-east-1:000000000000:table/" + P + "x", S3Bucket="b")),
                   ("import_table", dict(InputFormat="CSV", S3BucketSource={"S3Bucket": "b"},
                                         TableCreationParameters={"TableName": P + "x", "AttributeDefinitions": TABLE["AttributeDefinitions"][:1], "KeySchema": TABLE["KeySchema"][:1]})),
                   ("list_exports", {}), ("list_imports", {})]:
        try:
            getattr(o, op)(**kw)
            check(False, f"Local {op}: answered")
        except botocore.exceptions.ClientError as e:
            check(e.response["Error"]["Code"] == "UnknownOperationException", f"Local {op}: {e.response['Error']['Code']}")

    try:
        s3.create_bucket(Bucket=BUCKET)
    except botocore.exceptions.ClientError:
        pass
    src = P + "src"
    tables = [src, P + "dst_json", P + "dst_ion", P + "csv"]
    for t in tables:
        drop(d, t)
        drop(o, t)
    time.sleep(1)
    for c in (d, o):
        c.create_table(TableName=src, **TABLE)
    for i in range(40):
        for c in (d, o):
            c.put_item(TableName=src, Item=rich(i))
    d.update_continuous_backups(TableName=src, PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": True})
    pitr = lambda: d.describe_continuous_backups(TableName=src)["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"]
    wait(lambda: "EarliestRestorableDateTime" in pitr(), "PITR base")
    for c in (d, o):
        c.delete_item(TableName=src, Key={"pk": {"S": "p0"}, "sk": {"N": "0"}})
        c.update_item(TableName=src, Key={"pk": {"S": "p1"}, "sk": {"N": "1"}}, UpdateExpression="SET n = :v", ExpressionAttributeValues={":v": {"N": "99"}})
    time.sleep(1.2)
    at = datetime.now(timezone.utc)
    expected = scan(o, src)
    time.sleep(1.2)
    # After T: dynafdb only.
    d.put_item(TableName=src, Item=rich(1000))
    d.delete_item(TableName=src, Key={"pk": {"S": "p2"}, "sk": {"N": "2"}})
    time.sleep(4)  # past -backup-latest-lag

    for fmt in ("DYNAMODB_JSON", "ION"):
        prefix = "e2e-" + fmt.lower()
        r = d.export_table_to_point_in_time(TableArn=d.describe_table(TableName=src)["Table"]["TableArn"], S3Bucket=BUCKET,
                                            S3Prefix=prefix, ExportTime=at, ExportFormat=fmt)["ExportDescription"]
        check(r["ExportStatus"] == "IN_PROGRESS", f"{fmt}: started IN_PROGRESS")
        arn = r["ExportArn"]
        desc = wait(lambda: (lambda x: x if x["ExportStatus"] != "IN_PROGRESS" else None)(d.describe_export(ExportArn=arn)["ExportDescription"]), "export")
        check(desc["ExportStatus"] == "COMPLETED" and desc["ItemCount"] == len(expected), f"{fmt}: COMPLETED, ItemCount {desc.get('ItemCount')} = {len(expected)}")
        eid = arn.rsplit("/", 1)[1]
        base = f"{prefix}/AWSDynamoDB/{eid}/"
        keys = [x["Key"] for x in s3.list_objects_v2(Bucket=BUCKET, Prefix=base).get("Contents", [])]
        for k in ("_started", "manifest-summary.json", "manifest-files.json", "manifest-summary.checksum", "manifest-files.checksum"):
            check(base + k in keys, f"{fmt}: s3 object {k}")
        summary = json.loads(s3.get_object(Bucket=BUCKET, Key=base + "manifest-summary.json")["Body"].read())
        check(summary["itemCount"] == len(expected) and summary["outputFormat"] == fmt and summary["exportArn"] == arn, f"{fmt}: manifest-summary")
        n = 0
        got = {}
        for line in s3.get_object(Bucket=BUCKET, Key=base + "manifest-files.json")["Body"].read().splitlines():
            f = json.loads(line)
            body = s3.get_object(Bucket=BUCKET, Key=f["dataFileS3Key"])["Body"].read()
            data = gzip.decompress(body).decode().splitlines()
            check(len(data) == f["itemCount"], f"{fmt}: {f['dataFileS3Key']} has {f['itemCount']} lines")
            n += len(data)
            if fmt == "DYNAMODB_JSON":
                for l in data:
                    it = json.loads(l)["Item"]
                    got[canon_wire(it)] = True
        check(n == len(expected), f"{fmt}: {n} lines in the data files")
        if fmt == "DYNAMODB_JSON":
            check(set(got) == set(expected.values()), f"{fmt}: data file items = Local's table at T")
        target = P + ("dst_json" if fmt == "DYNAMODB_JSON" else "dst_ion")
        imp = d.import_table(InputFormat=fmt, InputCompressionType="GZIP",
                             S3BucketSource={"S3Bucket": BUCKET, "S3KeyPrefix": base + "data/"},
                             TableCreationParameters={"TableName": target, **TABLE})["ImportTableDescription"]
        check(imp["ImportStatus"] == "IN_PROGRESS", f"{fmt}: import IN_PROGRESS")
        idesc = wait(lambda: (lambda x: x if x["ImportStatus"] != "IN_PROGRESS" else None)(d.describe_import(ImportArn=imp["ImportArn"])["ImportTableDescription"]), "import")
        check(idesc["ImportStatus"] == "COMPLETED" and idesc["ImportedItemCount"] == len(expected) and idesc["ErrorCount"] == 0,
              f"{fmt}: import COMPLETED {idesc['ImportedItemCount']}/{idesc['ProcessedItemCount']} errors {idesc['ErrorCount']}")
        wait(lambda: d.describe_table(TableName=target)["Table"]["TableStatus"] == "ACTIVE", "target ACTIVE")
        imported = scan(d, target)
        bad = [k for k in set(expected) | set(imported) if expected.get(k) != imported.get(k)]
        check(not bad, f"{fmt}: imported table = Local's table at T ({len(imported)} items, {len(bad)} differences)")
        for k in bad[:3]:
            print("   ", k, "\n     want", expected.get(k), "\n     got ", imported.get(k))
        qd = d.query(TableName=target, IndexName="g-index", KeyConditionExpression="g = :g", ExpressionAttributeValues={":g": {"S": "g1"}})["Count"]
        qo = len([1 for v in expected.values() if '"g": {"S": "g1"}' in v])
        check(qd == qo and qd > 0, f"{fmt}: GSI query {qd} items, expected {qo}")

    # Incremental export over a short period.
    time.sleep(1.2)
    f0 = datetime.now(timezone.utc)
    time.sleep(1.2)
    d.put_item(TableName=src, Item={"pk": {"S": "inc"}, "sk": {"N": "1"}, "v": {"N": "1"}})
    d.update_item(TableName=src, Key={"pk": {"S": "p3"}, "sk": {"N": "3"}}, UpdateExpression="SET n = :v", ExpressionAttributeValues={":v": {"N": "7"}})
    d.delete_item(TableName=src, Key={"pk": {"S": "p4"}, "sk": {"N": "4"}})
    time.sleep(1.2)
    t0 = datetime.now(timezone.utc)
    time.sleep(4)
    r = d.export_table_to_point_in_time(TableArn=d.describe_table(TableName=src)["Table"]["TableArn"], S3Bucket=BUCKET, S3Prefix="e2e-inc",
                                        ExportType="INCREMENTAL_EXPORT", IncrementalExportSpecification={"ExportFromTime": f0, "ExportToTime": t0, "ExportViewType": "NEW_AND_OLD_IMAGES"})["ExportDescription"]
    desc = wait(lambda: (lambda x: x if x["ExportStatus"] != "IN_PROGRESS" else None)(d.describe_export(ExportArn=r["ExportArn"])["ExportDescription"]), "incremental export")
    check(desc["ExportStatus"] == "COMPLETED" and desc["ItemCount"] == 3, f"incremental: COMPLETED, ItemCount {desc.get('ItemCount')} = 3")
    eid = r["ExportArn"].rsplit("/", 1)[1]
    changes = {}
    for line in s3.get_object(Bucket=BUCKET, Key=f"e2e-inc/AWSDynamoDB/{eid}/manifest-files.json")["Body"].read().splitlines():
        f = json.loads(line)
        check(f["dataFileS3Key"].startswith("e2e-inc/AWSDynamoDB/data/"), "incremental: data file in the shared data folder")
        for l in gzip.decompress(s3.get_object(Bucket=BUCKET, Key=f["dataFileS3Key"])["Body"].read()).decode().splitlines():
            rec = json.loads(l)
            changes[rec["Keys"]["pk"]["S"]] = ("OldImage" in rec, "NewImage" in rec, "WriteTimestampMicros" in rec["Metadata"])
    check(changes == {"inc": (False, True, True), "p3": (True, True, True), "p4": (True, False, True)}, f"incremental: changes {changes}")

    # CSV with HeaderList and a delimiter.
    s3.put_object(Bucket=BUCKET, Key="e2e-csv/a.csv", Body=b"u1;1;gA;hello\nu2;2;;\"semi;colon\"\n")
    imp = d.import_table(InputFormat="CSV", S3BucketSource={"S3Bucket": BUCKET, "S3KeyPrefix": "e2e-csv/"},
                         InputFormatOptions={"Csv": {"Delimiter": ";", "HeaderList": ["pk", "sk", "g", "text"]}},
                         TableCreationParameters={"TableName": P + "csv", **TABLE})["ImportTableDescription"]
    idesc = wait(lambda: (lambda x: x if x["ImportStatus"] != "IN_PROGRESS" else None)(d.describe_import(ImportArn=imp["ImportArn"])["ImportTableDescription"]), "csv import")
    got = scan(d, P + "csv")
    want = {key(it): canon(it) for it in [{"pk": {"S": "u1"}, "sk": {"N": "1"}, "g": {"S": "gA"}, "text": {"S": "hello"}},
                                         {"pk": {"S": "u2"}, "sk": {"N": "2"}, "text": {"S": "semi;colon"}}]}
    check(idesc["ImportStatus"] == "COMPLETED" and got == want, f"csv: {idesc['ImportStatus']}, items {got == want}")
    lst = d.list_imports(PageSize=2)
    check(len(lst["ImportSummaryList"]) == 2 and "NextToken" in lst, "list_imports: page of 2 with NextToken")

    for t in tables:
        drop(d, t)
        drop(o, t)
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET):
        for x in page.get("Contents", []):
            s3.delete_object(Bucket=BUCKET, Key=x["Key"])
    s3.delete_bucket(Bucket=BUCKET)
    print(f"{len(fails)} failures")
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
