#!/usr/bin/env python3
"""Records DynamoDB Local's answers to a sequence of UpdateTimeToLive and
DescribeTimeToLive requests.

    ~/Dev/perso/dynafdb-tools/.venv/bin/python internal/ttl/testdata/gen_oracle.py

writes oracle_ttl.json, replayed in order by oracle_test.go on a table of
the same schema (pk S). Not recorded: DynamoDB Local's coercions of
mistyped members ("Enabled": "true", "AttributeName": 5), which the
protocol layer rejects.
"""
import json, os, requests

URL = os.environ.get("DDB_LOCAL", "http://localhost:8001")
HERE = os.path.dirname(os.path.abspath(__file__))
T = "probe_ttl"


def call(op, body):
    h = {"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "DynamoDB_20120810." + op,
         "Authorization": "AWS4-HMAC-SHA256 Credential=x/20261221/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=00"}
    r = requests.post(URL, data=json.dumps(body), headers=h)
    return r.status_code, r.json()


def spec(name=None, enabled=None, omit=()):
    s = {}
    if "AttributeName" not in omit:
        s["AttributeName"] = name
    if "Enabled" not in omit:
        s["Enabled"] = enabled
    return s


def main():
    call("DeleteTable", {"TableName": T})
    st, _ = call("CreateTable", {"TableName": T, "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                                 "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "BillingMode": "PAY_PER_REQUEST"})
    assert st == 200
    U, D = "UpdateTimeToLive", "DescribeTimeToLive"
    seq = [
        (D, {}),
        (D, {"TableName": None}),
        (D, {"TableName": ""}),
        (D, {"TableName": "ab"}),
        (D, {"TableName": "nope_missing"}),
        (D, {"TableName": T}),
        (U, {}),
        (U, {"TimeToLiveSpecification": spec("ttl", True)}),
        (U, {"TableName": "ab"}),
        (U, {"TableName": "ab", "TimeToLiveSpecification": spec("ttl", True)}),
        (U, {"TableName": "nope_missing"}),
        (U, {"TableName": "nope_missing", "TimeToLiveSpecification": {}}),
        (U, {"TableName": "nope_missing", "TimeToLiveSpecification": spec("", True)}),
        (U, {"TableName": "nope_missing", "TimeToLiveSpecification": spec("ttl", True)}),
        (U, {"TableName": T}),
        (U, {"TableName": T, "TimeToLiveSpecification": None}),
        (U, {"TableName": T, "TimeToLiveSpecification": {}}),
        (U, {"TableName": T, "TimeToLiveSpecification": {"Enabled": True}}),
        (U, {"TableName": T, "TimeToLiveSpecification": {"Enabled": False}}),
        (U, {"TableName": T, "TimeToLiveSpecification": {"AttributeName": "ttl"}}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("ttl", None)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec(None, False)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("", False)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("ttl", False)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("y" * 256, False)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("", True)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("y" * 256, True)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("é" * 128, True)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("ttl", True)}),
        (D, {"TableName": T}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("ttl", True)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("other", True)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("other", False)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("", True)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("", False)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("y" * 256, True)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("y" * 256, False)}),
        (U, {"TableName": T, "TimeToLiveSpecification": {}}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("ttl", False)}),
        (D, {"TableName": T}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("ttl", False)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("x" * 255, True)}),
        (D, {"TableName": T}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("x" * 255, False)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("é" * 127, True)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("é" * 127, False)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("pk", True)}),
        (D, {"TableName": T}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("pk", False)}),
        (U, {"TableName": T, "TimeToLiveSpecification": spec("a.b", True)}),
        (D, {"TableName": T}),
    ]
    out = []
    for i, (op, body) in enumerate(seq):
        st, resp = call(op, body)
        c = {"n": i, "op": op, "request": body, "status": st}
        if st == 200:
            c["response"] = resp
        else:
            c["type"] = resp.get("__type", "").split("#")[-1]
            c["message"] = resp.get("Message", resp.get("message", ""))
        out.append(c)
    call("DeleteTable", {"TableName": T})
    with open(os.path.join(HERE, "oracle_ttl.json"), "w") as f:
        json.dump(out, f, indent=1, ensure_ascii=False)
        f.write("\n")
    print(len(out), "cases")


main()
