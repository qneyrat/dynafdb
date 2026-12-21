#!/usr/bin/env python3
"""Records DynamoDB Local's answers to a DynamoDB Streams scenario.

    ~/Dev/perso/dynafdb-tools/.venv/bin/python -I internal/streams/testdata/gen_oracle.py

writes oracle.json, replayed in order by oracle_test.go against a dynafdb
server with one shard per generation (DynamoDB Local has one shard per
stream). Requests are templates: "${name}" is replaced by a value saved
from an earlier response of the same run ("save": {name: dotted path}), so
each side uses its own ARNs, shard IDs, sequence numbers and iterators.
Steps with "check": false only prepare state (control plane answers differ
on purpose, see package catalog); 500 answers of Local are not checked.
"""
import json, os, re, requests, time

URL = os.environ.get("DDB_LOCAL", "http://localhost:8001")
HERE = os.path.dirname(os.path.abspath(__file__))
AUTH = "AWS4-HMAC-SHA256 Credential=x/20261221/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=00"

def post(svc, op, body):
    target = ("DynamoDB_20120810." if svc == "ddb" else "DynamoDBStreams_20120810.") + op
    r = requests.post(URL, data=json.dumps(body), headers={"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": target, "Authorization": AUTH})
    return r.status_code, r.json()

def subst(v, env):
    if isinstance(v, str):
        m = re.fullmatch(r"\$\{(\w+)\}", v)
        if m:
            return env[m.group(1)]
        return re.sub(r"\$\{(\w+)\}", lambda m: str(env[m.group(1)]), v)
    if isinstance(v, list):
        return [subst(x, env) for x in v]
    if isinstance(v, dict):
        return {k: subst(x, env) for k, x in v.items()}
    return v

def get(doc, path):
    for p in path.split("."):
        doc = doc[int(p)] if isinstance(doc, list) else doc[p]
    return doc

# DynamoDB Local keeps the streams of deleted tables listed: fresh names per run.
RUN = format(int(time.time()), "x")
T = "strm_" + RUN
T2 = "strmh_" + RUN
KS = [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}]
AD = [{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "N"}]
K = lambda pk, sk: {"pk": {"S": pk}, "sk": {"N": str(sk)}}
FULL = dict(K("a", 1), b={"B": "AQID"}, v={"N": "1.5"}, s={"S": "x"}, l={"L": [{"S": "s"}, {"NULL": True}, {"BOOL": False}]},
            m={"M": {"ss": {"SS": ["a", "b"]}, "bs": {"BS": ["AAE="]}, "ns": {"NS": ["1", "2"]}}})

steps = []
def ddb(op, req, save=None, check=False): steps.append({"svc": "ddb", "op": op, "req": req, "save": save or {}, "check": check})
def st(op, req, save=None, check=True): steps.append({"svc": "streams", "op": op, "req": req, "save": save or {}, "check": check})

# --- A table with a NEW_AND_OLD_IMAGES stream, its empty shard.
ddb("CreateTable", {"TableName": T, "AttributeDefinitions": AD, "KeySchema": KS, "BillingMode": "PAY_PER_REQUEST",
                    "StreamSpecification": {"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"}},
    save={"arn": "TableDescription.LatestStreamArn"})
st("ListStreams", {"TableName": T})
st("DescribeStream", {"StreamArn": "${arn}"}, save={"shard": "StreamDescription.Shards.0.ShardId"})

# --- DescribeStream and ListStreams validation.
for req in [{}, {"StreamArn": ""}, {"StreamArn": "garbage"}, {"StreamArn": "${arn}x"},
            {"StreamArn": "${arn}", "Limit": 0}, {"StreamArn": "${arn}", "Limit": -3}, {"StreamArn": "${arn}", "Limit": 101},
            {"StreamArn": "${arn}", "Limit": 100}, {"StreamArn": "${arn}", "Limit": 1},
            {"StreamArn": "${arn}", "ExclusiveStartShardId": "short"}, {"StreamArn": "${arn}", "ExclusiveStartShardId": "s" * 66},
            {"StreamArn": "${arn}", "ExclusiveStartShardId": "${shard}"},
            {"StreamArn": "${arn}", "ExclusiveStartShardId": "shardId-00000000000000000000-00000000"},
            {"StreamArn": "${arn}", "ShardFilter": {"Type": "CHILD_SHARDS", "ShardId": "${shard}"}},
            {"StreamArn": "${arn}", "ShardFilter": {"Type": "CHILD_SHARDS"}},
            {"StreamArn": "${arn}", "ShardFilter": {"Type": "FOO", "ShardId": "${shard}"}},
            {"StreamArn": "${arn}", "ShardFilter": {"Type": "CHILD_SHARDS", "ShardId": "${shard}"}, "ExclusiveStartShardId": "${shard}"},
            {"StreamArn": "garbage", "Limit": 0}]:
    st("DescribeStream", req)
for req in [{"Limit": 0}, {"Limit": -1}, {"Limit": 101}, {"TableName": "strm_nope"}, {"TableName": T, "Limit": 1},
            {"TableName": T, "ExclusiveStartStreamArn": "garbage"}, {"TableName": T, "ExclusiveStartStreamArn": "${arn}"}]:
    st("ListStreams", req)

# --- Item changes: INSERT, MODIFY, REMOVE; no record when nothing changes.
ddb("PutItem", {"TableName": T, "Item": FULL})
ddb("PutItem", {"TableName": T, "Item": FULL})  # same item: no record
ddb("UpdateItem", {"TableName": T, "Key": K("a", 1), "UpdateExpression": "SET v = :v", "ExpressionAttributeValues": {":v": {"N": "1.5"}}})  # same value
ddb("UpdateItem", {"TableName": T, "Key": K("a", 1), "UpdateExpression": "SET g = :g REMOVE b, v, l, m, s", "ExpressionAttributeValues": {":g": {"S": "y"}}})
ddb("PutItem", {"TableName": T, "Item": dict(K("a", 2), v={"N": "7"}, ss={"SS": ["q", "r"]})})
ddb("PutItem", {"TableName": T, "Item": dict(K("a", 2), v={"N": "7.0"}, ss={"SS": ["r", "q"]})})  # same item: no record
ddb("UpdateItem", {"TableName": T, "Key": K("a", 2), "UpdateExpression": "ADD v :one", "ExpressionAttributeValues": {":one": {"N": "1"}}})
ddb("UpdateItem", {"TableName": T, "Key": K("b", 1)})  # creates the item from its key
ddb("DeleteItem", {"TableName": T, "Key": K("zz", 9)})  # missing item: no record
ddb("PutItem", {"TableName": T, "Item": K("t", 1)})
ddb("DeleteItem", {"TableName": T, "Key": K("t", 1)})
ddb("DeleteItem", {"TableName": T, "Key": K("a", 1), "ConditionExpression": "attribute_not_exists(pk)"})  # condition fails: no record

# --- GetShardIterator validation.
SH = {"StreamArn": "${arn}", "ShardId": "${shard}"}
for req in [{}, {"StreamArn": "${arn}"}, {"ShardId": "${shard}", "ShardIteratorType": "TRIM_HORIZON"},
            {"StreamArn": "${arn}", "ShardIteratorType": "TRIM_HORIZON"},
            dict(SH), dict(SH, ShardIteratorType="FOO"), dict(SH, ShardIteratorType="AT_TIMESTAMP"),
            dict(SH, ShardIteratorType="AT_SEQUENCE_NUMBER"), dict(SH, ShardIteratorType="AFTER_SEQUENCE_NUMBER"),
            dict(SH, ShardIteratorType="TRIM_HORIZON", SequenceNumber="0" * 21), dict(SH, ShardIteratorType="LATEST", SequenceNumber="0" * 21),
            dict(SH, ShardIteratorType="AT_SEQUENCE_NUMBER", SequenceNumber="123"),
            dict(SH, ShardIteratorType="AT_SEQUENCE_NUMBER", SequenceNumber="1" * 41),
            dict(SH, ShardIteratorType="TRIM_HORIZON", SequenceNumber="123"),
            dict(SH, ShardIteratorType="AT_SEQUENCE_NUMBER", SequenceNumber="0" * 21),
            dict(SH, ShardIteratorType="AFTER_SEQUENCE_NUMBER", SequenceNumber="0" * 20 + "1"),
            dict(SH, ShardIteratorType="AT_SEQUENCE_NUMBER", SequenceNumber="a" * 21),
            {"StreamArn": "${arn}", "ShardId": "short", "ShardIteratorType": "TRIM_HORIZON"},
            {"StreamArn": "${arn}", "ShardId": "", "ShardIteratorType": "TRIM_HORIZON"},
            {"StreamArn": "${arn}", "ShardId": "shardId-00000000000000000000-00000000", "ShardIteratorType": "TRIM_HORIZON"},
            {"StreamArn": "garbage", "ShardId": "${shard}", "ShardIteratorType": "TRIM_HORIZON"},
            {"StreamArn": "", "ShardId": "${shard}", "ShardIteratorType": "TRIM_HORIZON"},
            dict(SH, ShardIteratorType="TRIM_HORIZON", Timestamp=1)]:
    st("GetShardIterator", req)

# --- Reading: TRIM_HORIZON pages, AT/AFTER_SEQUENCE_NUMBER, LATEST.
st("GetShardIterator", dict(SH, ShardIteratorType="TRIM_HORIZON"), save={"it": "ShardIterator"})
st("GetRecords", {"ShardIterator": "${it}", "Limit": 2}, save={"seq1": "Records.1.dynamodb.SequenceNumber", "next": "NextShardIterator"})
st("GetRecords", {"ShardIterator": "${next}", "Limit": 3}, save={"next": "NextShardIterator"})
st("GetRecords", {"ShardIterator": "${next}"}, save={"next": "NextShardIterator"})
st("GetRecords", {"ShardIterator": "${next}"}, save={"tail": "NextShardIterator"})
st("GetRecords", {"ShardIterator": "${it}", "Limit": 1000})
st("GetShardIterator", dict(SH, ShardIteratorType="AT_SEQUENCE_NUMBER", SequenceNumber="${seq1}"), save={"at": "ShardIterator"})
st("GetRecords", {"ShardIterator": "${at}", "Limit": 1})
st("GetShardIterator", dict(SH, ShardIteratorType="AFTER_SEQUENCE_NUMBER", SequenceNumber="${seq1}"), save={"after": "ShardIterator"})
st("GetRecords", {"ShardIterator": "${after}", "Limit": 1})
st("GetShardIterator", dict(SH, ShardIteratorType="LATEST"), save={"latest": "ShardIterator"})
st("GetRecords", {"ShardIterator": "${latest}"}, save={"latest": "NextShardIterator"})
ddb("PutItem", {"TableName": T, "Item": dict(K("c", 1), w={"S": "late"})})
st("GetRecords", {"ShardIterator": "${latest}"})
st("GetRecords", {"ShardIterator": "${tail}"}, save={"tail": "NextShardIterator"})

# --- GetRecords validation.
for req in [{}, {"ShardIterator": ""}, {"ShardIterator": "garbage"}, {"ShardIterator": "x" * 2049},
            {"ShardIterator": "${arn}|001|Z2FyYmFnZQ=="}, {"ShardIterator": "${it}", "Limit": 0},
            {"ShardIterator": "${it}", "Limit": -1}, {"ShardIterator": "${it}", "Limit": 1001},
            {"ShardIterator": "garbage", "Limit": 0}, {"ShardIterator": "garbage", "Limit": 1001}, {"Limit": 0}]:
    st("GetRecords", req)

# --- Large items: chunked records (an item of ~400 KB, then both images).
BIG = "x" * 120000
ddb("PutItem", {"TableName": T, "Item": dict(K("big", 1), d={"S": BIG})})
ddb("UpdateItem", {"TableName": T, "Key": K("big", 1), "UpdateExpression": "SET e = :e", "ExpressionAttributeValues": {":e": {"S": "y" * 90000}}})
st("GetRecords", {"ShardIterator": "${tail}", "Limit": 1}, save={"tail": "NextShardIterator"})
st("GetRecords", {"ShardIterator": "${tail}", "Limit": 1}, save={"tail": "NextShardIterator"})
st("GetRecords", {"ShardIterator": "${tail}"}, save={"tail": "NextShardIterator"})

# --- Disabling closes the shard; the stream stays listed and readable.
ddb("UpdateTable", {"TableName": T, "StreamSpecification": {"StreamEnabled": False}})
st("DescribeStream", {"StreamArn": "${arn}"})
st("ListStreams", {"TableName": T})
st("GetRecords", {"ShardIterator": "${tail}"})
st("GetRecords", {"ShardIterator": "${latest}", "Limit": 1})
st("GetShardIterator", dict(SH, ShardIteratorType="TRIM_HORIZON"), save={"it": "ShardIterator"})
st("GetRecords", {"ShardIterator": "${it}", "Limit": 5}, save={"next": "NextShardIterator"})
st("GetRecords", {"ShardIterator": "${next}"})
st("GetShardIterator", dict(SH, ShardIteratorType="LATEST"), save={"it": "ShardIterator"})
st("GetRecords", {"ShardIterator": "${it}"})
st("GetShardIterator", dict(SH, ShardIteratorType="AFTER_SEQUENCE_NUMBER", SequenceNumber="${seq1}"), save={"it": "ShardIterator"})
st("GetRecords", {"ShardIterator": "${it}", "Limit": 1})
ddb("PutItem", {"TableName": T, "Item": K("d", 1)})  # stream disabled: no record

# --- Re-enabling creates a new stream (new label and ARN), KEYS_ONLY.
ddb("UpdateTable", {"TableName": T, "StreamSpecification": {"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"}},
    save={"arn2": "TableDescription.LatestStreamArn"})
st("ListStreams", {"TableName": T})
st("ListStreams", {"TableName": T, "Limit": 1}, save={"last": "LastEvaluatedStreamArn"})
st("ListStreams", {"TableName": T, "Limit": 1, "ExclusiveStartStreamArn": "${last}"})
st("DescribeStream", {"StreamArn": "${arn2}"}, save={"shard2": "StreamDescription.Shards.0.ShardId"})
st("DescribeStream", {"StreamArn": "${arn}"})
st("GetShardIterator", {"StreamArn": "${arn2}", "ShardId": "${shard}", "ShardIteratorType": "TRIM_HORIZON"})
ddb("PutItem", {"TableName": T, "Item": dict(K("e", 1), x={"N": "5"})})
ddb("UpdateItem", {"TableName": T, "Key": K("e", 1), "UpdateExpression": "SET x = :x", "ExpressionAttributeValues": {":x": {"N": "6"}}})
ddb("DeleteItem", {"TableName": T, "Key": K("e", 1)})
st("GetShardIterator", {"StreamArn": "${arn2}", "ShardId": "${shard2}", "ShardIteratorType": "TRIM_HORIZON"}, save={"it2": "ShardIterator"})
st("GetRecords", {"ShardIterator": "${it2}"})

# --- The two other view types, on a hash-only table.
for vt in ["NEW_IMAGE", "OLD_IMAGE"]:
    ddb("DeleteTable", {"TableName": T2})
    ddb("CreateTable", {"TableName": T2, "AttributeDefinitions": [{"AttributeName": "h", "AttributeType": "B"}],
                        "KeySchema": [{"AttributeName": "h", "KeyType": "HASH"}], "BillingMode": "PAY_PER_REQUEST",
                        "StreamSpecification": {"StreamEnabled": True, "StreamViewType": vt}},
        save={"arn3": "TableDescription.LatestStreamArn"})
    ddb("PutItem", {"TableName": T2, "Item": {"h": {"B": "AAE="}, "n": {"N": "-1e-3"}}})
    ddb("PutItem", {"TableName": T2, "Item": {"h": {"B": "AAE="}, "n": {"N": "2"}, "z": {"NULL": True}}})
    ddb("DeleteItem", {"TableName": T2, "Key": {"h": {"B": "AAE="}}})
    st("DescribeStream", {"StreamArn": "${arn3}"}, save={"shard3": "StreamDescription.Shards.0.ShardId"})
    st("GetShardIterator", {"StreamArn": "${arn3}", "ShardId": "${shard3}", "ShardIteratorType": "TRIM_HORIZON"}, save={"it3": "ShardIterator"})
    st("GetRecords", {"ShardIterator": "${it3}"})

# --- A table created without a stream has none.
ddb("CreateTable", {"TableName": T + "_none", "AttributeDefinitions": AD, "KeySchema": KS, "BillingMode": "PAY_PER_REQUEST",
                    "StreamSpecification": {"StreamEnabled": False}})
st("ListStreams", {"TableName": T + "_none"})

def main():
    for t in [T, T2, T + "_none"]:
        post("ddb", "DeleteTable", {"TableName": t})
    env, out = {}, []
    for s in steps:
        status, resp = post(s["svc"], s["op"], subst(s["req"], env))
        for name, path in s["save"].items():
            try:
                env[name] = get(resp, path)
            except (KeyError, IndexError, TypeError):
                env[name] = None
        rec = dict(s)
        if status == 500:
            rec["check"] = False
        rec["status"], rec["response"] = status, resp
        out.append(rec)
    for t in [T, T2, T + "_none"]:
        post("ddb", "DeleteTable", {"TableName": t})
    with open(os.path.join(HERE, "oracle.json"), "w") as f:
        json.dump(out, f, indent=1)
        f.write("\n")
    print(len(out), "steps,", sum(1 for s in out if s["check"]), "checked")

main()
