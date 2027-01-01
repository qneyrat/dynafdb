#!/usr/bin/env python3
"""Smoke test: the same boto3 scenario against dynafdb and DynamoDB Local,
responses compared after removing volatile fields.

    scripts/dev-serve                      # dynafdb in the dev container, port 8000
    ~/Dev/perso/dynafdb-tools/.venv/bin/python test/smoke.py
    ~/Dev/perso/dynafdb-tools/.venv/bin/python test/smoke.py --dynafdb http://localhost:8000 --oracle http://localhost:8001 -v

Exit status 1 when a step differs. Known, intended differences are listed
value by value in EXPECTED_DIFFS and reported but not counted.
"""
import argparse
import hashlib
import json
import os
import re
import sys
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

# Fields that differ by nature (dates, identities, ARNs with region/account).
VOLATILE = {"CreationDateTime", "TableArn", "TableId", "LatestStreamLabel", "LatestStreamArn",
            "LastUpdateToPayPerRequestDateTime", "ResponseMetadata", "IndexArn"}

# Differences we keep on purpose: DynamoDB Local is a fast check, the real
# service decides (docs/dev.md). (steps, path, ours, oracle, reason): the two
# values are regular expressions matched whole against the JSON of the value,
# "null" for an absent one. Any other difference in the same answer counts.
NO_DATE = r'"1970-01-01 .*"'
TABLES = "create_table|describe_table|describe_counts|update_table"
NO_TABLE = r'"Cannot do operations on a non-existent table"'
EXPECTED_DIFFS = [
    (TABLES, r"ok\.(TableDescription|Table)\.WarmThroughput", r'\{"ReadUnitsPerSecond": 12000, "Status": "ACTIVE", "WriteUnitsPerSecond": 4000\}', "null",
     "DynamoDB describes the warm throughput, DynamoDB Local does not"),
    (TABLES, r"ok\.(TableDescription|Table)\.ProvisionedThroughput\.Last(Increase|Decrease)DateTime", "null", NO_DATE,
     "no date before the first change of capacity, DynamoDB Local gives 1970"),
    ("update_table", r"ok\.TableDescription\.ProvisionedThroughput\.LastIncreaseDateTime", r'"20\d\d-.*"', NO_DATE,
     "the date of this change of capacity, DynamoDB Local gives 1970"),
    ("update_table", r"ok\.TableDescription\.TableStatus", '"UPDATING"', '"ACTIVE"', "DynamoDB answers UPDATING"),
    ("err_return_values", "message", r'"ReturnValues can only be ALL_OLD or NONE"', r'"Return values set to invalid value"', "DynamoDB's wording"),
    ("err_key_missing", "message", r'"The provided key element does not match the schema"', r'"The number of conditions on the keys is invalid"', "DynamoDB's wording"),
    ("err_key_type", "message", r'"One or more parameter values were invalid: Type mismatch for key pk expected: S actual: N"',
     r'"One or more parameter values were invalid: Type mismatch for key"', "DynamoDB names the key and the types"),
    ("err_unused_value", "message", r'"1 validation error detected: Value provided in ExpressionAttributeValues unused in expressions: keys: \{:u\}"',
     r'"Value provided in ExpressionAttributeValues unused in expressions: keys: \{:u\}"', "DynamoDB prefixes what it checks before the table lookup"),
    ("err_no_table", "message", r'"Requested resource not found"', NO_TABLE, "DynamoDB's wording"),
    ("describe_deleted", "message", r'"Requested resource not found: Table: \S+ not found"', NO_TABLE, "DynamoDB's wording"),
    ("delete_table", r"ok\.TableDescription\.TableStatus", '"DELETING"', '"ACTIVE"', "DynamoDB answers DELETING"),
    ("delete_table", r"ok\.TableDescription\.(AttributeDefinitions|KeySchema)", "null", r"\[.*\]", "DynamoDB leaves the schema out of the answer"),
    ("delete_table", r"ok\.TableDescription\.ProvisionedThroughput\.Last(Increase|Decrease)DateTime", "null", NO_DATE, "DynamoDB Local gives 1970"),
    ("delete_table", r"ok\.TableDescription\.(ItemCount|TableSizeBytes)", "0", r"\d+", "dynafdb no longer counts a table being deleted"),
    ("delete_missing", r"ok\.ConsumedCapacity", "null", ".+",
     "DynamoDB Local returns ConsumedCapacity for a DeleteItem of a missing item, even unrequested"),
]


def differences(path, ours, oracle):
    """Yields (path, ours, oracle) for every value that differs."""
    if isinstance(ours, dict) and isinstance(oracle, dict):
        for k in sorted({*ours, *oracle}):
            yield from differences(f"{path}.{k}" if path else k, ours.get(k), oracle.get(k))
    elif ours != oracle:
        yield path, json.dumps(ours, sort_keys=True, default=str), json.dumps(oracle, sort_keys=True, default=str)


def expected(step, path, ours, oracle):
    """The reason of a difference kept on purpose, or None."""
    for steps, *patterns, reason in EXPECTED_DIFFS:
        if all(re.fullmatch(p, v, re.S) for p, v in zip((steps, *patterns), (step, path, ours, oracle))):
            return reason
    return None


def client(url):
    return boto3.client("dynamodb", endpoint_url=url, region_name="us-east-1",
                        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "x"),
                        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "x"),
                        config=Config(retries={"max_attempts": 1}))


def normalize(v):
    if isinstance(v, dict):
        return {k: normalize(x) for k, x in v.items() if k not in VOLATILE}
    if isinstance(v, list):
        return [normalize(x) for x in v]
    if isinstance(v, bytes):
        return {"bytes": v.hex()}
    if isinstance(v, str) and len(v) > 200:
        return {"len": len(v), "sha256": hashlib.sha256(v.encode()).hexdigest()}
    return v


def call(c, op, **kw):
    try:
        out = getattr(c, op)(**kw)
        return {"ok": out}
    except ClientError as e:
        err = e.response.get("Error", {})
        r = {"error": err.get("Code"), "message": err.get("Message")}
        if "Item" in e.response:
            r["Item"] = e.response["Item"]
        return r


def scenario(c, table):
    """Yields (step, response)."""
    K = {"pk": {"S": "a"}, "sk": {"N": "1"}}
    item = dict(K, v={"N": "10"}, name={"S": "first"}, tags={"SS": ["x", "y"]},
                doc={"M": {"l": {"L": [{"N": "1"}, {"S": "two"}, {"BOOL": True}, {"NULL": True}]}}}, bin={"B": b"\x00\x01"})
    yield "create_table", call(c, "create_table", TableName=table, BillingMode="PAY_PER_REQUEST",
                               AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "N"}],
                               KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}])
    yield "describe_table", call(c, "describe_table", TableName=table)
    yield "put", call(c, "put_item", TableName=table, Item=item, ReturnConsumedCapacity="TOTAL")
    yield "put_cond_fail", call(c, "put_item", TableName=table, Item=item, ConditionExpression="attribute_not_exists(pk)",
                                ReturnValuesOnConditionCheckFailure="ALL_OLD")
    yield "put_all_old", call(c, "put_item", TableName=table, Item=item, ReturnValues="ALL_OLD")
    yield "get", call(c, "get_item", TableName=table, Key=K, ConsistentRead=True, ReturnConsumedCapacity="TOTAL")
    yield "get_eventual", call(c, "get_item", TableName=table, Key=K, ReturnConsumedCapacity="INDEXES")
    yield "get_projection", call(c, "get_item", TableName=table, Key=K, ProjectionExpression="#n, doc.l[1], tags",
                                 ExpressionAttributeNames={"#n": "name"})
    yield "get_missing", call(c, "get_item", TableName=table, Key={"pk": {"S": "zz"}, "sk": {"N": "1"}}, ReturnConsumedCapacity="TOTAL")
    yield "update_updated_new", call(c, "update_item", TableName=table, Key=K, UpdateExpression="SET v = v + :d ADD tags :t",
                                     ExpressionAttributeValues={":d": {"N": "5"}, ":t": {"SS": ["z"]}}, ReturnValues="UPDATED_NEW")
    yield "update_all_old", call(c, "update_item", TableName=table, Key=K, UpdateExpression="REMOVE doc SET #n = :n",
                                 ExpressionAttributeNames={"#n": "name"}, ExpressionAttributeValues={":n": {"S": "second"}},
                                 ReturnValues="ALL_OLD")
    yield "update_cond_fail", call(c, "update_item", TableName=table, Key=K, UpdateExpression="SET v = :z",
                                   ConditionExpression="v = :z", ExpressionAttributeValues={":z": {"N": "0"}})
    yield "update_new_item", call(c, "update_item", TableName=table, Key={"pk": {"S": "b"}, "sk": {"N": "2"}},
                                  UpdateExpression="SET c = if_not_exists(c, :zero) + :one",
                                  ExpressionAttributeValues={":zero": {"N": "0"}, ":one": {"N": "1"}}, ReturnValues="ALL_NEW",
                                  ReturnConsumedCapacity="TOTAL")
    yield "legacy_put_expected", call(c, "put_item", TableName=table, Item={"pk": {"S": "c"}, "sk": {"N": "3"}},
                                      Expected={"pk": {"Exists": False}})
    yield "legacy_update", call(c, "update_item", TableName=table, Key={"pk": {"S": "c"}, "sk": {"N": "3"}},
                                AttributeUpdates={"n": {"Action": "ADD", "Value": {"N": "2"}}}, ReturnValues="ALL_NEW")
    yield "legacy_get", call(c, "get_item", TableName=table, Key={"pk": {"S": "c"}, "sk": {"N": "3"}}, AttributesToGet=["n"])
    big = {"pk": {"S": "big"}, "sk": {"N": "1"}, "data": {"S": "x" * 300000}}
    yield "put_big", call(c, "put_item", TableName=table, Item=big, ReturnConsumedCapacity="TOTAL")
    yield "get_big", call(c, "get_item", TableName=table, Key={"pk": {"S": "big"}, "sk": {"N": "1"}}, ReturnConsumedCapacity="TOTAL")
    yield "put_too_big", call(c, "put_item", TableName=table, Item={"pk": {"S": "big"}, "sk": {"N": "1"}, "data": {"S": "x" * 409600}})
    yield "err_return_values", call(c, "put_item", TableName=table, Item=item, ReturnValues="ALL_NEW")
    yield "err_key_missing", call(c, "get_item", TableName=table, Key={"pk": {"S": "a"}})
    yield "err_key_type", call(c, "put_item", TableName=table, Item={"pk": {"N": "1"}, "sk": {"N": "1"}})
    yield "err_unused_value", call(c, "delete_item", TableName=table, Key=K, ConditionExpression="attribute_exists(pk)",
                                   ExpressionAttributeValues={":u": {"N": "1"}})
    yield "err_no_table", call(c, "get_item", TableName="smoke-no-such-table", Key=K)
    yield "delete_all_old", call(c, "delete_item", TableName=table, Key=K, ReturnValues="ALL_OLD", ReturnConsumedCapacity="TOTAL")
    yield "delete_missing", call(c, "delete_item", TableName=table, Key=K, ReturnValues="ALL_OLD")
    yield "describe_counts", call(c, "describe_table", TableName=table)
    lt = call(c, "list_tables", Limit=100)
    if "ok" in lt:
        lt["ok"]["TableNames"] = [n for n in lt["ok"]["TableNames"] if n == table]
        lt["ok"].pop("LastEvaluatedTableName", None)
    yield "list_tables", lt
    yield "update_table", call(c, "update_table", TableName=table, BillingMode="PROVISIONED",
                               ProvisionedThroughput={"ReadCapacityUnits": 2, "WriteCapacityUnits": 3})
    yield "delete_table", call(c, "delete_table", TableName=table)
    yield "describe_deleted", call(c, "describe_table", TableName=table)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dynafdb", default="http://localhost:8000")
    ap.add_argument("--oracle", default="http://localhost:8001")
    ap.add_argument("-v", "--verbose", action="store_true")
    ap.add_argument("--table-prefix", default="smoke-", help="prefix of the table name (shared oracle: one per agent)")
    a = ap.parse_args()
    table = a.table_prefix + uuid.uuid4().hex[:8]
    ours = list(scenario(client(a.dynafdb), table))
    theirs = list(scenario(client(a.oracle), table))
    bad = 0
    for (step, got), (_, want) in zip(ours, theirs):
        g, w = normalize(got), normalize(want)
        if g == w:
            print(f"ok    {step}")
            if a.verbose:
                print("      ", json.dumps(g, default=str)[:300])
            continue
        diffs = [(*d, expected(step, *d)) for d in differences("", g, w)]
        unexpected = [d for d in diffs if d[3] is None]
        if not unexpected:
            print(f"known {step}: " + "; ".join(dict.fromkeys(d[3] for d in diffs)))
            continue
        bad += 1
        print(f"DIFF  {step}")
        for path, o, t, _ in unexpected:
            print(f"   {path}: dynafdb {o[:2000]}, oracle {t[:2000]}")
    print(f"{len(ours)} steps, {bad} differences")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
