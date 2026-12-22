#!/usr/bin/env python3
"""Probes DynamoDB Local with the global tables surface of the API and
records its answers as goldens for docs/global-tables.md.

    ~/Dev/perso/dynafdb-tools/.venv/bin/python test/globaltables/spec_probe.py
        records Local (http://localhost:8001, or --endpoint) into
        test/globaltables/testdata/local.json
    ~/Dev/perso/dynafdb-tools/.venv/bin/python test/globaltables/spec_probe.py \
        --compare http://<container ip>:<port>
        replays the same cases against another endpoint (a dynafdb started
        with -auth signed) and prints every case whose normalised answer
        differs from the golden; exit status 1 if one differs. A case listed
        in KNOWN (a difference with Local that predates global tables) is
        compared with dynafdb's own recorded answer ("ours" in the golden),
        so every case stays guarded. --region (default us-east-1, or
        $DDB_REGION) is the region of the endpoint: the requests are signed
        for it (dynafdb -auth sigv4 accepts only its own -region).
    ~/Dev/perso/dynafdb-tools/.venv/bin/python test/globaltables/spec_probe.py \
        --record-ours http://<container ip>:<port>
        stores dynafdb's answer to the KNOWN cases as "ours" (re-recording
        Local keeps them).

Requests are sent raw, signed with SigV4 by botocore, not through a boto3
client: boto3 would refuse the bodies whose members have the wrong JSON
type before sending them.

Case IDs are a contract: internal/api TestGlobalTablesProbeBodies decodes
every recorded body and expects the IDs ending in "-wrong-type" or starting
with "ut-ser-" (and ct-src-source-arn-number) to fail decoding, all others
to decode. Keep the conventions when adding cases.

What is probed (one case = one request, in this order, on tables named
<prefix>gt, <prefix>plain and <prefix>src; --prefix, default "gtspec_"):

  - the 8 operations of global tables 2017.11.29 and of replica auto
    scaling, with an empty body, a valid body, a member of the wrong JSON
    type, a malformed body and one unsigned request;
  - UpdateTable with ReplicaUpdates (Create, Update, Delete, Disassociate,
    empty, empty member, two actions), MultiRegionConsistency,
    GlobalTableWitnessUpdates, DisassociationProtectionEnabled and
    GlobalTableSettingsReplicationMode, alone and beside a real change
    (DeletionProtectionEnabled, TableClass), each followed by DescribeTable;
  - the wrong JSON types that ExtendDB measured on the real service
    (tests/test_table_enum_members.py rows ut-replica-*), to record Local's
    answer beside the service's;
  - CreateTable with GlobalTableSourceArn and
    GlobalTableSettingsReplicationMode;
  - items whose attribute names are aws:rep:updatetime, aws:rep:updateregion
    and aws:rep:deleting (reserved by global tables 2017.11.29).

Answers are normalised before they are stored or compared: dates become
"<date>", ARNs lose their region and account, stream labels and table IDs
become placeholders. Tables are deleted at the end, also after a failure.
"""

import argparse
import json
import os
import re
import sys
from datetime import datetime, timezone

import botocore
import requests
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

HERE = os.path.dirname(os.path.abspath(__file__))
GOLDEN = os.path.join(HERE, "testdata", "local.json")
CRED = Credentials("x", "x")

# Cases whose answer is known to differ between DynamoDB Local and dynafdb
# before any global table work (measured 22/12/2026 on a fresh cell), with
# the reason. None of them is a global table behaviour: they are the
# existing choices of docs/dev.md, which follow the real service where
# Local differs. An implementation of global tables must keep these answers
# in the default mode (no peer region), and must not add a new difference.
_SER = ("SerializationException from dynafdb's wire decoding (ExtendDB measured the service's SerializationException "
        "for the ReplicaUpdates and GlobalTableSourceArn rows only), Local fails with 500 or ignores the member")
KNOWN = {
    "dt-gt-delete": "DeleteTable answers DELETING (real service), Local ACTIVE (docs/dev.md)",
    "dt-plain-delete": "DeleteTable answers DELETING (real service), Local ACTIVE (docs/dev.md)",
    "dt-src-delete": "DeleteTable answers DELETING (real service), Local ACTIVE (docs/dev.md)",
    "op-DescribeGlobalTable-malformed": "malformed JSON is refused before the operation is looked up (SerializationException)",
    "op-DescribeGlobalTable-unsigned": "-auth signed answers MissingAuthenticationTokenException with its own text",
    "ut-mrc-bogus-with-table-class": "dynafdb applies TableClass in UpdateTable, Local ignores it (Nothing to update)",
    "ut-protection-with-table-class": "dynafdb applies TableClass in UpdateTable, Local ignores it (Nothing to update)",
    "dt-gt-after-protection-with-change": "TableClassSummary after the TableClass change Local ignores",
    "dt-gt-final": "TableClassSummary after the TableClass change Local ignores",
    "ut-ser-replica-updates-string": _SER,
    "ut-ser-replica-update-string-member": _SER,
    "ut-ser-replica-create-array": _SER,
    "ut-ser-replica-region-number": _SER,
    "ut-ser-replica-disassociate-region-number": _SER,
    "ut-ser-disassociation-protection-array": _SER,
    "ut-ser-mrc-number": _SER,
    "ut-ser-witness-string": _SER,
    "ct-src-source-arn-number": _SER,
    "ut-ser-replica-create-throughput": "StreamViewType enum checked before the stream state (real service, ExtendDB row ut-replica-create-throughput)",
}


# SIGNING_REGION is the region of the endpoint the requests go to (--region):
# dynafdb -auth sigv4 accepts only signatures scoped to its -region.
SIGNING_REGION = "us-east-1"


def send(endpoint, op, body, signed=True, raw=None):
    data = raw if raw is not None else json.dumps(body)
    headers = {"X-Amz-Target": "DynamoDB_20120810." + op, "Content-Type": "application/x-amz-json-1.0"}
    if signed:
        r = AWSRequest(method="POST", url=endpoint, data=data, headers=headers)
        SigV4Auth(CRED, "dynamodb", SIGNING_REGION).add_auth(r)
        headers = dict(r.headers)
    resp = requests.post(endpoint, data=data, headers=headers, timeout=30)
    try:
        out = resp.json()
    except ValueError:
        out = {"<raw>": resp.text}
    return resp.status_code, out


ARN = re.compile(r"arn:aws:dynamodb:[^:]*:[^:]*:")


def norm(v, key=""):
    """Removes what changes between runs and servers."""
    if isinstance(v, dict):
        return {k: norm(x, k) for k, x in sorted(v.items())}
    if isinstance(v, list):
        return [norm(x, key) for x in v]
    if key.endswith("DateTime") and isinstance(v, (int, float)) and v != 0:
        return "<date>"
    if key in ("LatestStreamLabel", "TableId"):
        return "<" + key + ">"
    if isinstance(v, str):
        v = ARN.sub("arn:aws:dynamodb:<region>:<account>:", v)
        v = re.sub(r"/stream/\d{4}-\d\d-\d\dT[0-9:.]+", "/stream/<label>", v)
    return v


def wire(v):
    """What --compare ignores: the case of the error message member (the
    real service writes "message" for most errors, Local "Message"; dynafdb
    follows the service, docs/dev.md) and TableId (dynafdb returns it like
    the real service, Local never does)."""
    if isinstance(v, dict):
        v = {k: wire(x) for k, x in v.items() if k != "TableId"}
        if "__type" in v and "message" in v:
            v["Message"] = v.pop("message")
    return v


def diff(a, b, path=""):
    """Paths where a and b differ."""
    if isinstance(a, dict) and isinstance(b, dict):
        out = []
        for k in sorted(set(a) | set(b)):
            if k not in a:
                out.append(f"{path}/{k}: only got {json.dumps(b[k])[:120]}")
            elif k not in b:
                out.append(f"{path}/{k}: only local {json.dumps(a[k])[:120]}")
            else:
                out += diff(a[k], b[k], f"{path}/{k}")
        return out
    if isinstance(a, list) and isinstance(b, list) and len(a) == len(b):
        return [d for i, (x, y) in enumerate(zip(a, b)) for d in diff(x, y, f"{path}[{i}]")]
    return [] if a == b else [f"{path}: local {json.dumps(a)[:160]} got {json.dumps(b)[:160]}"]


def cases(p):
    gt, plain, src = p + "gt", p + "plain", p + "src"
    key = {"AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
           "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]}
    nai = {"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"}
    c = []

    def add(cid, op, body, **kw):
        c.append((cid, op, body, kw))

    def ut(cid, **members):
        add(cid, "UpdateTable", {"TableName": members.pop("table", gt), **members})

    def describe(cid, table=gt):
        add(cid, "DescribeTable", {"TableName": table})

    # Setup: a table ready for 2017 (stream NEW_AND_OLD_IMAGES, empty), a
    # provisioned one without stream, a third for CreateTable members.
    for t in (gt, plain, src):
        add("setup-delete-" + t[len(p):], "DeleteTable", {"TableName": t}, setup=True)
    add("ct-gt", "CreateTable", {"TableName": gt, **key, "BillingMode": "PAY_PER_REQUEST", "StreamSpecification": nai})
    add("ct-plain", "CreateTable", {"TableName": plain, **key,
                                    "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}})
    describe("dt-gt-initial")

    # The 8 operations.
    rg = [{"RegionName": "us-east-1"}, {"RegionName": "us-west-2"}]
    valid = {
        "CreateGlobalTable": {"GlobalTableName": gt, "ReplicationGroup": rg},
        "UpdateGlobalTable": {"GlobalTableName": gt, "ReplicaUpdates": [{"Create": {"RegionName": "eu-west-1"}}]},
        "DescribeGlobalTable": {"GlobalTableName": gt},
        "ListGlobalTables": {"RegionName": "us-east-1", "Limit": 10},
        "DescribeGlobalTableSettings": {"GlobalTableName": gt},
        "UpdateGlobalTableSettings": {"GlobalTableName": gt, "GlobalTableProvisionedWriteCapacityUnits": 5},
        "DescribeTableReplicaAutoScaling": {"TableName": gt},
        "UpdateTableReplicaAutoScaling": {"TableName": gt, "ProvisionedWriteCapacityAutoScalingUpdate": {
            "MinimumUnits": 1, "MaximumUnits": 10,
            "ScalingPolicyUpdate": {"TargetTrackingScalingPolicyConfiguration": {"TargetValue": 70.0}}}},
    }
    wrong = {
        "CreateGlobalTable": {"GlobalTableName": 5, "ReplicationGroup": "x"},
        "UpdateGlobalTable": {"GlobalTableName": gt, "ReplicaUpdates": "x"},
        "DescribeGlobalTable": {"GlobalTableName": [1]},
        "ListGlobalTables": {"Limit": "x"},
        "DescribeGlobalTableSettings": {"GlobalTableName": {}},
        "UpdateGlobalTableSettings": {"GlobalTableName": gt, "ReplicaSettingsUpdate": "x"},
        "DescribeTableReplicaAutoScaling": {"TableName": 5},
        "UpdateTableReplicaAutoScaling": {"TableName": gt, "ReplicaUpdates": "x"},
    }
    for op, body in valid.items():
        add("op-" + op + "-empty", op, {})
        add("op-" + op + "-valid", op, body)
        add("op-" + op + "-wrong-type", op, wrong[op])
    add("op-DescribeGlobalTable-malformed", "DescribeGlobalTable", None, raw="{")
    add("op-DescribeGlobalTable-unsigned", "DescribeGlobalTable", valid["DescribeGlobalTable"], signed=False)
    add("op-ListGlobalTables-no-body", "ListGlobalTables", None, raw="")

    # UpdateTable, global table members alone: Local ignores them.
    R = lambda r: {"RegionName": r}
    ut("ut-replica-create", ReplicaUpdates=[{"Create": R("us-west-2")}])
    ut("ut-replica-create-full", ReplicaUpdates=[{"Create": {
        "RegionName": "us-west-2", "KMSMasterKeyId": "alias/k", "ProvisionedThroughputOverride": {"ReadCapacityUnits": 3},
        "OnDemandThroughputOverride": {"MaxReadRequestUnits": 10}, "TableClassOverride": "STANDARD_INFREQUENT_ACCESS",
        "GlobalSecondaryIndexes": [{"IndexName": "nope", "ProvisionedThroughputOverride": {"ReadCapacityUnits": 2}}]}}])
    ut("ut-replica-update", ReplicaUpdates=[{"Update": R("us-west-2")}])
    ut("ut-replica-delete", ReplicaUpdates=[{"Delete": R("us-west-2")}])
    ut("ut-replica-disassociate", ReplicaUpdates=[{"Disassociate": {"RegionName": "us-east-1",
                                                                    "DisassociationMode": "WAIT_FOR_REPLICATION"}}])
    ut("ut-replica-empty-list", ReplicaUpdates=[])
    ut("ut-replica-empty-member", ReplicaUpdates=[{}])
    ut("ut-replica-create-empty", ReplicaUpdates=[{"Create": {}}])
    ut("ut-replica-two-actions-one-member", ReplicaUpdates=[{"Create": R("us-west-2"), "Delete": R("eu-west-1")}])
    ut("ut-replica-two-creates", ReplicaUpdates=[{"Create": R("us-west-2")}, {"Create": R("us-west-2")}])
    ut("ut-replica-bad-region", ReplicaUpdates=[{"Create": R("not a region")}])
    ut("ut-replica-own-region", ReplicaUpdates=[{"Create": R("us-east-1")}])
    ut("ut-mrc-strong", MultiRegionConsistency="STRONG")
    ut("ut-mrc-bogus", MultiRegionConsistency="BOGUS")
    ut("ut-mrc-strong-with-replicas", MultiRegionConsistency="STRONG",
       ReplicaUpdates=[{"Create": R("us-east-2")}, {"Create": R("us-west-2")}])
    ut("ut-mrc-strong-with-witness", MultiRegionConsistency="STRONG",
       ReplicaUpdates=[{"Create": R("us-east-2")}], GlobalTableWitnessUpdates=[{"Create": R("us-west-2")}])
    ut("ut-witness-create", GlobalTableWitnessUpdates=[{"Create": R("us-west-2")}])
    ut("ut-witness-empty-list", GlobalTableWitnessUpdates=[])
    ut("ut-witness-two", GlobalTableWitnessUpdates=[{"Create": R("us-west-2")}, {"Delete": R("us-east-2")}])
    ut("ut-disassociation-protection", DisassociationProtectionEnabled=False)
    ut("ut-settings-replication-mode", GlobalTableSettingsReplicationMode="ENABLED")
    ut("ut-settings-replication-mode-bogus", GlobalTableSettingsReplicationMode="BOGUS")
    ut("ut-missing-table-replica", table=p + "missing", ReplicaUpdates=[{"Create": R("us-west-2")}])

    # Beside a real change: accepted, applied, the global members ignored?
    ut("ut-replica-with-deletion-protection", DeletionProtectionEnabled=True,
       ReplicaUpdates=[{"Create": R("us-west-2")}])
    describe("dt-gt-after-replica-with-change")
    ut("ut-mrc-witness-with-deletion-protection", DeletionProtectionEnabled=False, MultiRegionConsistency="STRONG",
       ReplicaUpdates=[{"Create": R("us-east-2")}], GlobalTableWitnessUpdates=[{"Create": R("us-west-2")}])
    describe("dt-gt-after-mrc-with-change")
    ut("ut-mrc-bogus-with-table-class", TableClass="STANDARD_INFREQUENT_ACCESS", MultiRegionConsistency="BOGUS")
    ut("ut-protection-with-table-class", TableClass="STANDARD", DisassociationProtectionEnabled=False)
    describe("dt-gt-after-protection-with-change")
    ut("ut-plain-replica-with-throughput", table=plain,
       ProvisionedThroughput={"ReadCapacityUnits": 2, "WriteCapacityUnits": 2},
       ReplicaUpdates=[{"Create": R("us-west-2")}])
    describe("dt-plain-after-replica-with-throughput", plain)

    # Wrong JSON types (ExtendDB measured SerializationException on the
    # service for most; see docs/global-tables.md).
    ut("ut-ser-replica-updates-string", ReplicaUpdates="x")
    ut("ut-ser-replica-update-string-member", ReplicaUpdates=["x"])
    ut("ut-ser-replica-create-array", StreamSpecification={"StreamEnabled": True, "StreamViewType": "x"},
       ReplicaUpdates=[{"Create": [1]}])
    ut("ut-ser-replica-create-throughput", StreamSpecification={"StreamEnabled": True, "StreamViewType": "x"},
       ReplicaUpdates=[{"Create": {"RegionName": "us-west-2", "ProvisionedThroughput": [1]}}])
    ut("ut-ser-replica-region-number", TableClass="BOGUS", ReplicaUpdates=[{"Create": {"RegionName": 5}}])
    ut("ut-ser-replica-disassociate-region-number", TableClass="BOGUS",
       ReplicaUpdates=[{"Disassociate": {"RegionName": 5}}])
    ut("ut-ser-disassociation-protection-array", TableClass="BOGUS", DisassociationProtectionEnabled=[1])
    ut("ut-ser-mrc-number", MultiRegionConsistency=5)
    ut("ut-ser-witness-string", GlobalTableWitnessUpdates="x")

    # CreateTable members of multi-account global tables.
    add("ct-src-source-arn", "CreateTable", {"TableName": src, **key, "BillingMode": "PAY_PER_REQUEST",
                                             "GlobalTableSourceArn": "arn:aws:dynamodb:us-east-1:111122223333:table/" + src,
                                             "GlobalTableSettingsReplicationMode": "ENABLED"})
    describe("dt-src", src)
    add("ct-src-source-arn-number", "CreateTable", {"TableName": src + "x", **key, "BillingMode": "PAY_PER_REQUEST",
                                                    "GlobalTableSourceArn": 5})
    add("ct-src-replication-mode-bogus", "CreateTable", {"TableName": src + "y", **key,
                                                         "BillingMode": "PAY_PER_REQUEST",
                                                         "GlobalTableSettingsReplicationMode": "BOGUS"})

    # aws:rep:* attribute names (reserved by version 2017.11.29).
    rep = {"pk": {"S": "r1"}, "aws:rep:updatetime": {"N": "1797849348.257001"},
           "aws:rep:updateregion": {"S": "us-west-2"}, "aws:rep:deleting": {"BOOL": False}}
    add("item-put-aws-rep", "PutItem", {"TableName": gt, "Item": rep})
    add("item-get-aws-rep", "GetItem", {"TableName": gt, "Key": {"pk": {"S": "r1"}}, "ConsistentRead": True})
    add("item-get-aws-rep-projection", "GetItem", {"TableName": gt, "Key": {"pk": {"S": "r1"}},
                                                   "ProjectionExpression": "#t, #r",
                                                   "ExpressionAttributeNames": {"#t": "aws:rep:updatetime",
                                                                                "#r": "aws:rep:updateregion"}})
    add("item-get-aws-rep-bare-path", "GetItem", {"TableName": gt, "Key": {"pk": {"S": "r1"}},
                                                  "ProjectionExpression": "aws:rep:updatetime"})
    add("item-update-aws-rep", "UpdateItem", {"TableName": gt, "Key": {"pk": {"S": "r1"}},
                                              "UpdateExpression": "SET #d = :t REMOVE #r",
                                              "ExpressionAttributeNames": {"#d": "aws:rep:deleting",
                                                                           "#r": "aws:rep:updateregion"},
                                              "ExpressionAttributeValues": {":t": {"BOOL": True}},
                                              "ReturnValues": "ALL_NEW"})
    add("item-delete-aws-rep", "DeleteItem", {"TableName": gt, "Key": {"pk": {"S": "r1"}}, "ReturnValues": "ALL_OLD"})

    # 2017 preconditions on Local: a table with data, then the operations.
    add("item-put-data", "PutItem", {"TableName": gt, "Item": {"pk": {"S": "d1"}}})
    add("op-CreateGlobalTable-with-data", "CreateGlobalTable", valid["CreateGlobalTable"])
    describe("dt-gt-final")

    for t, n in ((gt, "gt"), (plain, "plain"), (src, "src")):
        add("dt-" + n + "-delete", "DeleteTable", {"TableName": t})
    return c


def run(endpoint, p):
    out = []
    try:
        for cid, op, body, kw in cases(p):
            status, resp = send(endpoint, op, body, signed=kw.get("signed", True), raw=kw.get("raw"))
            if kw.get("setup"):
                continue
            out.append({"id": cid, "op": op, "body": body if kw.get("raw") is None else kw["raw"],
                        "signed": kw.get("signed", True), "status": status, "response": norm(resp)})
    finally:
        for t in ("gt", "plain", "src", "srcx", "srcy"):
            try:
                send(endpoint, "DeleteTable", {"TableName": p + t})
            except requests.RequestException:
                pass
    return out


def compare(golden_path, endpoint, prefix):
    """Replays the cases against endpoint. A case is compared with its
    "ours" answer when the golden has one (a known difference with Local,
    recorded from dynafdb by --record-ours), with Local's answer otherwise.
    Returns the number of unexpected differences."""
    golden = {c["id"]: c for c in json.load(open(golden_path))["cases"]}
    got = run(endpoint, prefix)
    unexpected = known = 0
    for c in got:
        g = golden.get(c["id"])
        if g is None:
            print("NEW    ", c["id"])
            continue
        ref = g.get("ours") or g
        # Golden table names carry the default prefix.
        want = json.loads(json.dumps(ref["response"]).replace("gtspec_", prefix))
        d = diff({"status": ref["status"], "body": wire(want)}, {"status": c["status"], "body": wire(c["response"])})
        if "ours" in g and not d:
            known += 1
            continue
        if not d:
            continue
        unexpected += 1
        print("DIFF   ", c["id"], "(compared with ours: " + g["ours"]["why"] + ")" if "ours" in g else "")
        for line in d:
            print("   ", line)
    print(f"{len(got)} cases, {len(got) - known - unexpected} identical to Local, {known} identical to the "
          f"recorded known difference, {unexpected} unexpected differences")
    return unexpected


def record_ours(golden_path, endpoint, prefix):
    """Stores dynafdb's answer as "ours" for the cases listed in KNOWN."""
    doc = json.load(open(golden_path))
    got = {c["id"]: c for c in run(endpoint, prefix)}
    for c in doc["cases"]:
        c.pop("ours", None)
        if c["id"] in KNOWN:
            o = got[c["id"]]
            c["ours"] = {"status": o["status"], "response": o["response"], "why": KNOWN[c["id"]]}
    missing = set(KNOWN) - {c["id"] for c in doc["cases"]}
    if missing:
        sys.exit("KNOWN lists unknown cases: " + ", ".join(sorted(missing)))
    write(golden_path, doc)
    print(len(KNOWN), "known differences recorded from", endpoint)


def write(path, doc):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(doc, f, indent=1, sort_keys=False)
        f.write("\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--endpoint", default=os.environ.get("DDB_LOCAL", "http://localhost:8001"))
    ap.add_argument("--compare", help="endpoint to compare with the golden (no recording)")
    ap.add_argument("--record-ours", help="dynafdb endpoint whose answers to the KNOWN cases are stored as ours")
    ap.add_argument("--prefix", default="gtspec_")
    ap.add_argument("--golden", default=GOLDEN)
    ap.add_argument("--region", default=os.environ.get("DDB_REGION", "us-east-1"),
                    help="region of the endpoint probed (its -region), the scope of the SigV4 signatures")
    a = ap.parse_args()
    global SIGNING_REGION
    SIGNING_REGION = a.region

    if a.compare:
        sys.exit(1 if compare(a.golden, a.compare, a.prefix) else 0)
    if a.record_ours:
        record_ours(a.golden, a.record_ours, a.prefix)
        return

    got = run(a.endpoint, a.prefix)
    # Keep the recorded "ours" answers: they come from dynafdb, not Local.
    old = {}
    if os.path.exists(a.golden):
        old = {c["id"]: c.get("ours") for c in json.load(open(a.golden))["cases"]}
    for c in got:
        if old.get(c["id"]):
            c["ours"] = old[c["id"]]
    write(a.golden, {"source": "DynamoDB Local at " + a.endpoint, "botocore": botocore.__version__,
                     "recorded": datetime.now(timezone.utc).strftime("%Y-%m-%d"), "cases": got})
    by = {}
    for c in got:
        by.setdefault((c["status"], c["response"].get("__type", "").split("#")[-1]), []).append(c["id"])
    for k, v in sorted(by.items()):
        print(k, len(v))
    print(len(got), "cases written to", a.golden)


if __name__ == "__main__":
    main()
