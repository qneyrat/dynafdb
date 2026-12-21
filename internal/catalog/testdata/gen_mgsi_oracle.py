#!/usr/bin/env python3
"""Records DynamoDB Local's answers to CreateTable requests whose global
secondary indexes have multi-attribute keys (up to 4 HASH and 4 RANGE
attributes).

    ~/Dev/perso/dynafdb-tools/.venv/bin/python internal/catalog/testdata/gen_mgsi_oracle.py

writes oracle_mgsi_create.json, in the format of oracle_create.json,
replayed by TestOracleMultiKeyCreateTable: the order of the key schema
checks, their messages, and the description of accepted tables.
"""
import json, os, requests

URL = os.environ.get("DDB_LOCAL", "http://localhost:8001")
HERE = os.path.dirname(os.path.abspath(__file__))
TABLE = "mgsi_create"


def call(op, body):
    h = {"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "DynamoDB_20120810." + op,
         "Authorization": "AWS4-HMAC-SHA256 Credential=x/20261221/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=00"}
    r = requests.post(URL, data=json.dumps(body), headers=h)
    return r.status_code, r.json()


def H(a): return {"AttributeName": a, "KeyType": "HASH"}
def R(a): return {"AttributeName": a, "KeyType": "RANGE"}
def K(a, t): return {"AttributeName": a, "KeyType": t}
def SD(a, t="S"): return {"AttributeName": a, "AttributeType": t}


UNDEFINED = ("zz", "yy")
TYPES = {"n1": "N", "n2": "N", "b1": "B"}


def body(ks, extra_defs=(), table_ks=None, lsis=None, proj=None, more_gsis=()):
    """A table with HASH pk and one GSI with key schema ks; every attribute
    named in ks is defined (S unless TYPES says otherwise), except zz and yy."""
    names = ["pk"]
    for k in [table_ks or [H("pk")], ks] + [g["KeySchema"] for g in more_gsis]:
        for e in k:
            n = e.get("AttributeName")
            if n and n not in names and n not in UNDEFINED:
                names.append(n)
    names += [n for n in extra_defs if n not in names]
    b = {"TableName": TABLE, "AttributeDefinitions": [SD(n, TYPES.get(n, "S")) for n in names],
         "KeySchema": table_ks or [H("pk")], "BillingMode": "PAY_PER_REQUEST",
         "GlobalSecondaryIndexes": [{"IndexName": "gix", "KeySchema": ks,
                                     "Projection": proj or {"ProjectionType": "ALL"}}] + list(more_gsis)}
    if lsis is not None:
        b["LocalSecondaryIndexes"] = lsis
    return b


hs = lambda s: [H(x) for x in s]
rs = lambda s: [R(x) for x in s]

CASES = [
    ("hh", body(hs("ab"))),
    ("hhh", body(hs("abc"))),
    ("4h", body(hs("abcd"))),
    ("5h", body(hs("abcde"))),
    ("h4r", body(hs("a") + rs("bcde"))),
    ("h5r", body(hs("a") + rs("bcdef"))),
    ("4h4r", body(hs("abcd") + rs("efgh"))),
    ("5h3r", body(hs("abcde") + rs("fgh"))),
    ("3h5r", body(hs("abc") + rs("defgh"))),
    ("5h4r_nine", body(hs("abcde") + rs("fghi"))),
    ("4h5r_nine", body(hs("abcd") + rs("efghi"))),
    ("nine_dup", body(hs("abcd") + rs("efgha"))),
    ("hhr", body(hs("ab") + rs("c"))),
    ("hrr", body(hs("a") + rs("bc"))),
    ("hhrr", body(hs("ab") + rs("cd"))),
    ("hhr_types", body([H("a"), H("n1"), R("b1"), R("n2")])),
    ("hrh", body([H("a"), R("b"), H("c")])),
    ("hrhr", body([H("a"), R("b"), H("c"), R("d")])),
    ("hrrh", body([H("a"), R("b"), R("c"), H("d")])),
    ("rh", body([R("a"), H("b")])),
    ("rhh", body([R("a"), H("b"), H("c")])),
    ("r5h", body([R("z0")] + hs("abcde"))),
    ("4h_r_h", body(hs("abcd") + [R("e"), H("f")])),
    ("rr", body(rs("ab"))),
    ("rrr", body(rs("abc"))),
    ("hh_same", body([H("a"), H("a")])),
    ("hr_same", body([H("a"), R("a")])),
    ("hrr_same", body([H("a"), R("b"), R("b")])),
    ("hhr_dup", body([H("a"), H("b"), R("a")])),
    ("hhh_dup", body([H("a"), H("b"), H("a")])),
    ("5h_dup", body([H("a"), H("b"), H("a"), H("c"), H("d")])),
    ("rh_dup", body([R("a"), H("a")])),
    ("rr_dup", body([R("a"), R("a")])),
    ("5r_dup", body(hs("a") + rs("bcdeb"))),
    ("h_table_pk", body([H("pk"), H("a")])),
    ("h_then_table_pk", body([H("a"), H("pk")])),
    ("range_table_pk", body([H("a"), R("b"), R("pk")])),
    ("undefined_second_hash", body([H("a"), H("zz")])),
    ("undefined_first_hash", body([H("zz"), H("a")])),
    ("undefined_second_range", body([H("a"), R("b"), R("zz")])),
    ("undefined_two", body([H("a"), R("yy"), R("zz")])),
    ("undefined_and_dup", body([H("a"), H("a"), R("zz")])),
    ("undefined_5h", body(hs("abcd") + [H("zz")])),
    ("undefined_order", body([H("a"), R("zz"), H("c")])),
    ("no_keytype", body([H("a"), {"AttributeName": "b"}])),
    ("no_name", body([H("a"), {"KeyType": "HASH"}])),
    ("dup_then_no_keytype", body([H("a"), H("a"), {"AttributeName": "c"}])),
    ("no_keytype_then_dup", body([H("a"), {"AttributeName": "c"}, H("a")])),
    ("dup_then_no_name", body([H("a"), H("a"), {"KeyType": "HASH"}])),
    ("long_name", body([H("a"), H("x" * 256)])),
    ("empty_name", body([H("a"), H("")])),
    ("unused_definition", body(hs("ab"), extra_defs=["c"])),
    ("two_multi_gsis", body(hs("ab") + rs("c"), more_gsis=[
        {"IndexName": "gix2", "KeySchema": hs("c") + rs("ab"), "Projection": {"ProjectionType": "KEYS_ONLY"}}])),
    ("multi_include", body(hs("ab") + rs("cd"), extra_defs=[],
                           proj={"ProjectionType": "INCLUDE", "NonKeyAttributes": ["x", "y"]})),
    # The table and LSI key schemas keep their own rules.
    ("table_hh", {"TableName": TABLE, "AttributeDefinitions": [SD("pk"), SD("a")],
                  "KeySchema": [H("pk"), H("a")], "BillingMode": "PAY_PER_REQUEST"}),
    ("table_hrr", {"TableName": TABLE, "AttributeDefinitions": [SD("pk"), SD("a"), SD("b")],
                   "KeySchema": [H("pk"), R("a"), R("b")], "BillingMode": "PAY_PER_REQUEST"}),
    ("lsi_hrr", {"TableName": TABLE, "AttributeDefinitions": [SD("pk"), SD("sk"), SD("a"), SD("b")],
                 "KeySchema": [H("pk"), R("sk")], "BillingMode": "PAY_PER_REQUEST",
                 "LocalSecondaryIndexes": [{"IndexName": "lix", "KeySchema": [H("pk"), R("a"), R("b")],
                                            "Projection": {"ProjectionType": "ALL"}}]}),
    ("lsi_hhr", {"TableName": TABLE, "AttributeDefinitions": [SD("pk"), SD("sk"), SD("a"), SD("b")],
                 "KeySchema": [H("pk"), R("sk")], "BillingMode": "PAY_PER_REQUEST",
                 "LocalSecondaryIndexes": [{"IndexName": "lix", "KeySchema": [H("pk"), H("a"), R("b")],
                                            "Projection": {"ProjectionType": "ALL"}}]}),
]


def main():
    out = []
    for name, b in CASES:
        call("DeleteTable", {"TableName": TABLE})
        st, j = call("CreateTable", b)
        rec = {"name": "mgsi_" + name, "op": "CreateTable", "request": b, "status": st}
        if st != 200:
            rec["type"] = j["__type"].split("#")[-1]
            rec["message"] = j.get("Message", j.get("message", ""))
        else:
            rec["response"] = j
        out.append(rec)
        print(name, st, rec.get("message", ""))
    call("DeleteTable", {"TableName": TABLE})
    with open(os.path.join(HERE, "oracle_mgsi_create.json"), "w") as f:
        json.dump(out, f, indent=1, sort_keys=True)
        f.write("\n")


if __name__ == "__main__":
    main()
