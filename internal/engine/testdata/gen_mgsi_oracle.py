#!/usr/bin/env python3
"""Records DynamoDB Local's answers to requests on global secondary indexes
with multi-attribute keys (up to 4 HASH and 4 RANGE attributes).

    ~/Dev/perso/dynafdb-tools/.venv/bin/python internal/engine/testdata/gen_mgsi_oracle.py

writes oracle_mgsi.json, in the format of oracle_read.json (gen_read_oracle.py
documents the comparison modes), replayed by TestMultiKeyOracle: key
condition rules and their order, values, ExclusiveStartKey, result order
and pages, LastEvaluatedKey, Scan and parallel Scan of the indexes, filters
and projections, capacity, and the index key checks of written items.

A case with "diff" is a known difference with DynamoDB Local (see the
engine and index doc.go): it must only be answered.
"""
import copy, json, os, requests

URL = os.environ.get("DDB_LOCAL", "http://localhost:8001")
HERE = os.path.dirname(os.path.abspath(__file__))


def call(op, body):
    h = {"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "DynamoDB_20120810." + op,
         "Authorization": "AWS4-HMAC-SHA256 Credential=x/20261221/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=00"}
    r = requests.post(URL, data=json.dumps(body), headers=h)
    return r.status_code, r.json()


def compact(v):
    """Long strings of one repeated character become {"__repeat__": [c, n]}."""
    if isinstance(v, str) and len(v) > 64 and v == v[0] * len(v):
        return {"__repeat__": [v[0], len(v)]}
    if isinstance(v, dict):
        return {k: compact(x) for k, x in v.items()}
    if isinstance(v, list):
        return [compact(x) for x in v]
    return v


def s(x): return {"S": x}
def n(x): return {"N": str(x)}
def b(x): return {"B": x}
def SD(a): return {"AttributeName": a, "AttributeType": "S"}
def ND(a): return {"AttributeName": a, "AttributeType": "N"}
def BD(a): return {"AttributeName": a, "AttributeType": "B"}
def H(a): return {"AttributeName": a, "KeyType": "HASH"}
def R(a): return {"AttributeName": a, "KeyType": "RANGE"}
def G(name, ks, proj=None):
    return {"IndexName": name, "KeySchema": ks, "Projection": proj or {"ProjectionType": "ALL"}}


# Table mgsi_q: HASH PK. Indexes:
#   idx        HASH h, RANGE a, b, c, d (S)
#   two-hash   HASH h1, h2 (S), RANGE r (N)
#   two-hash-n HASH h1 (S), n2 (N), RANGE r (N)
#   hh-only    HASH h1, h2
#   keys-only  HASH h1, h2, RANGE r, KEYS_ONLY
#   inc        HASH h, RANGE a, b, INCLUDE x
#   single     HASH g, RANGE s
#   mixed      HASH gn (N), gb (B), RANGE r (N), a (S)
# Table mgsi_c: HASH pk, RANGE sk (N); index pkreuse HASH pk, h, RANGE sk, a.
# Table mgsi_h: HASH pk only (single-attribute key condition order).
TQ, TC, TH = "mgsi_q", "mgsi_c", "mgsi_h"
TABLES = [
    {"TableName": TQ, "BillingMode": "PAY_PER_REQUEST",
     "AttributeDefinitions": [SD("PK"), SD("h"), SD("a"), SD("b"), SD("c"), SD("d"), SD("h1"), SD("h2"), ND("n2"),
                              ND("r"), SD("g"), SD("s"), ND("gn"), BD("gb")],
     "KeySchema": [H("PK")],
     "GlobalSecondaryIndexes": [
         G("idx", [H("h"), R("a"), R("b"), R("c"), R("d")]),
         G("two-hash", [H("h1"), H("h2"), R("r")]),
         G("two-hash-n", [H("h1"), H("n2"), R("r")]),
         G("hh-only", [H("h1"), H("h2")]),
         G("keys-only", [H("h1"), H("h2"), R("r")], {"ProjectionType": "KEYS_ONLY"}),
         G("inc", [H("h"), R("a"), R("b")], {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["x"]}),
         G("single", [H("g"), R("s")]),
         G("mixed", [H("gn"), H("gb"), R("r"), R("a")]),
     ]},
    {"TableName": TC, "BillingMode": "PAY_PER_REQUEST",
     "AttributeDefinitions": [SD("pk"), ND("sk"), SD("h"), SD("a")],
     "KeySchema": [H("pk"), R("sk")],
     "GlobalSecondaryIndexes": [G("pkreuse", [H("pk"), H("h"), R("sk"), R("a")])]},
    {"TableName": TH, "BillingMode": "PAY_PER_REQUEST", "AttributeDefinitions": [SD("pk")], "KeySchema": [H("pk")]},
]

# PK -> (a, b, c, d) under h = "o1" (ExtendDB's test_gsi_multi_range_query):
# ties on a are broken by b, b by c, c by d; the base key order is the
# reverse of the index order. p6 has no c: not in idx.
ITEMS = {
    "p1": ("T", "live", "b", "r1"),
    "p2": ("T", "live", "a", "r2"),
    "p3": ("T", "live", "a", "r1"),
    "p4": ("T", "draft", "c", "r1"),
    "p5": ("F", "live", "a", "r0"),
    "p6": ("T", "live", None, "r1"),
}


def items():
    out = []
    for pk, vals in ITEMS.items():
        it = {"PK": s(pk), "h": s("o1"), "x": s("x-" + pk), "y": s("y-" + pk)}
        for attr, v in zip("abcd", vals):
            if v is not None:
                it[attr] = s(v)
        out.append((TQ, it))
    # Two-HASH items: distinct r but for q3..q5 (ties: compared as sets).
    for pk, r in {"q1": 1, "q2": 2, "q3": 3, "q4": 3, "q5": 3, "q6": 10, "q7": -1}.items():
        out.append((TQ, {"PK": s(pk), "h1": s("1"), "h2": s("2"), "n2": n(0), "r": n(r), "v": n(r % 2)}))
    for i in range(12):
        out.append((TQ, {"PK": s("w%02d" % i), "h1": s("abc"[i % 3]), "h2": s("xy"[i % 2]), "n2": n(i % 4), "r": n(i),
                          "v": n(i % 2)}))
    for i in range(8):
        out.append((TQ, {"PK": s("m%d" % i), "gn": n(i % 2), "gb": b(["AA==", "/w==", "YQ=="][i % 3]), "r": n(i // 3),
                          "a": s("ab"[i % 2]), "z": s("m")}))
    for i in range(6):
        out.append((TC, {"pk": s("k%d" % (i % 2)), "sk": n(i), "h": s("hx"), "a": s("a%d" % (5 - i))}))
    return out


def setup():
    reqs = []
    for t in TABLES:
        call("DeleteTable", {"TableName": t["TableName"]})
    for t in TABLES:
        st, j = call("CreateTable", t)
        assert st == 200, j
        reqs.append({"op": "CreateTable", "request": t})
    for t, it in items():
        st, j = call("PutItem", {"TableName": t, "Item": it})
        assert st == 200, j
        reqs.append({"op": "PutItem", "request": compact({"TableName": t, "Item": it})})
    return reqs


CASES = []


def rec(op, body, cmp="exact", note="", diff=""):
    st, j = call(op, body)
    c = {"n": len(CASES) + 1, "op": op, "request": compact(body), "status": st, "cmp": cmp}
    if note:
        c["note"] = note
    if diff:
        c["diff"] = diff
    if st != 200:
        c["type"] = j.get("__type", "").split("#")[-1]
        c["message"] = j.get("message", j.get("Message"))
    else:
        c["response"] = compact(j)
    CASES.append(c)
    return st, j


def pages_of(op, body):
    pages = []
    bd = copy.deepcopy(body)
    while True:
        st, j = call(op, bd)
        assert st == 200, (body, j)
        pages.append(compact(j))
        if "LastEvaluatedKey" not in j or len(pages) > 200:
            break
        bd["ExclusiveStartKey"] = j["LastEvaluatedKey"]
    return pages


def drain(op, body, cmp):
    CASES.append({"n": len(CASES) + 1, "op": op, "request": compact(body), "status": 200, "cmp": cmp,
                  "pages": pages_of(op, body)})


def segdrain(body, total):
    pages = []
    for seg in range(total):
        pages += pages_of("Scan", dict(body, Segment=seg, TotalSegments=total))
    CASES.append({"n": len(CASES) + 1, "op": "Scan", "request": compact(dict(body, TotalSegments=total)),
                  "status": 200, "cmp": "segdrain", "pages": pages})


def vals(d):
    return {k: (v if isinstance(v, dict) else s(v)) for k, v in d.items()}


def q(index, kce, values=None, cmp="exact", diff="", **kw):
    body = {"TableName": TQ, "IndexName": index, "KeyConditionExpression": kce}
    if values:
        body["ExpressionAttributeValues"] = vals(values)
    body.update(kw)
    return rec("Query", body, cmp=cmp, diff=diff)


def lq(index, conds, cmp="set", **kw):
    kc = {}
    for attr, (op, *vs) in conds.items():
        kc[attr] = {"ComparisonOperator": op, "AttributeValueList": [v if isinstance(v, dict) else s(v) for v in vs]}
    body = {"TableName": TQ, "IndexName": index, "KeyConditions": kc}
    body.update(kw)
    return rec("Query", body, cmp=cmp)


N1 = n(1)
BIG = lambda k, c="x": s(c * k)


def key_conditions():
    # Accepted conditions on idx (results in index order).
    for kce, v in [
        ("h = :h", {":h": "o1"}),
        ("h = :h AND a = :a", {":h": "o1", ":a": "T"}),
        ("h = :h AND a = :a AND b = :b", {":h": "o1", ":a": "T", ":b": "live"}),
        ("b = :b AND h = :h AND a = :a", {":h": "o1", ":a": "T", ":b": "live"}),
        ("a = :a AND b = :b AND h = :h", {":h": "o1", ":a": "T", ":b": "live"}),
        ("h = :h AND a = :a AND b = :b AND c = :c", {":h": "o1", ":a": "T", ":b": "live", ":c": "a"}),
        ("h = :h AND a = :a AND b = :b AND c = :c AND d = :d", {":h": "o1", ":a": "T", ":b": "live", ":c": "a", ":d": "r1"}),
        ("h = :h AND a = :a AND b = :b AND c > :c", {":h": "o1", ":a": "T", ":b": "live", ":c": "a"}),
        ("h = :h AND a = :a AND b < :b", {":h": "o1", ":a": "T", ":b": "live"}),
        ("h = :h AND a = :a AND b <= :b", {":h": "o1", ":a": "T", ":b": "live"}),
        ("h = :h AND a >= :a", {":h": "o1", ":a": "T"}),
        ("h = :h AND a = :a AND b = :b AND c = :c AND begins_with(d, :d)", {":h": "o1", ":a": "T", ":b": "live", ":c": "a", ":d": "r"}),
        ("h = :h AND a = :a AND b = :b AND c = :c AND d BETWEEN :x AND :y", {":h": "o1", ":a": "T", ":b": "live", ":c": "a", ":x": "r1", ":y": "r1"}),
        ("h = :h AND a BETWEEN :x AND :y", {":h": "o1", ":x": "A", ":y": "Z"}),
        ("h = :h AND begins_with(a, :a)", {":h": "o1", ":a": "T"}),
        (":h = h AND :a < a", {":h": "o1", ":a": "G"}),
        ("h = :h AND a = :a AND b = :b AND c = :c AND d = :d", {":h": "o1", ":a": "T", ":b": "live", ":c": "zz", ":d": "r1"}),
        ("h = :h", {":h": "nobody"}),
    ]:
        q("idx", kce, v)
        q("idx", kce, v, ScanIndexForward=False)
    q("idx", "#h = :h AND #a = :a", {":h": "o1", ":a": "T"}, ExpressionAttributeNames={"#h": "h", "#a": "a"})
    # Refusals (the probes of 2026-12-21; ExtendDB's test_gsi_multi_range_query).
    for kce, v in [
        ("h > :h", {":h": "o1"}),
        ("h > :n", {":n": N1}),
        ("a = :a", {":a": "T"}),
        ("a = :a AND b = :b AND c = :c", {":a": "T", ":b": "l", ":c": "a"}),
        ("z = :z", {":z": "x"}),
        ("a > :x", {":x": "x"}), ("d > :x", {":x": "x"}), ("begins_with(a, :x)", {":x": "x"}),
        ("a BETWEEN :x AND :y", {":x": "x", ":y": "y"}),
        ("h = :h AND b = :b", {":h": "o1", ":b": "x"}),
        ("h = :h AND c = :c", {":h": "o1", ":c": "x"}),
        ("h = :h AND d = :d", {":h": "o1", ":d": "x"}),
        ("h = :h AND a = :a AND c = :c", {":h": "o1", ":a": "x", ":c": "x"}),
        ("h = :h AND a = :a AND d = :d", {":h": "o1", ":a": "x", ":d": "x"}),
        ("h = :h AND b = :b AND d = :d", {":h": "o1", ":b": "x", ":d": "x"}),
        ("h = :h AND a > :a AND c = :c", {":h": "o1", ":a": "x", ":c": "x"}),
        ("h = :h AND a > :a AND b > :b", {":h": "o1", ":a": "x", ":b": "x"}),
        ("h = :h AND a = :a AND b > :b AND c > :c", {":h": "o1", ":a": "x", ":b": "x", ":c": "x"}),
        ("h = :h AND a > :a AND b = :b AND d = :d", {":h": "o1", ":a": "x", ":b": "x", ":d": "x"}),
        ("h = :h AND a > :a AND c = :c AND d = :d", {":h": "o1", ":a": "x", ":c": "x", ":d": "x"}),
        ("h = :h AND a > :a AND b = :b AND c = :c", {":h": "o1", ":a": "x", ":b": "x", ":c": "x"}),
        ("h = :h AND a > :a AND b > :b AND c = :c", {":h": "o1", ":a": "x", ":b": "x", ":c": "x"}),
        ("h = :h AND a > :a AND b = :b AND c > :c", {":h": "o1", ":a": "x", ":b": "x", ":c": "x"}),
        ("h = :h AND a = :a AND b > :b AND c = :c AND d = :d", {":h": "o1", ":a": "x", ":b": "x", ":c": "x", ":d": "x"}),
        ("h = :h AND a > :a AND b = :b AND c > :c AND d = :d", {":h": "o1", ":a": "x", ":b": "x", ":c": "x", ":d": "x"}),
        ("h = :h AND a > :a AND b > :b AND d = :d", {":h": "o1", ":a": "x", ":b": "x", ":d": "x"}),
        ("h = :x AND h = :y", {":x": "o1", ":y": "o2"}),
        ("h = :x AND h = :y AND a = :z", {":x": "o1", ":y": "o2", ":z": "T"}),
        ("h = :x AND a = :y AND a = :z", {":x": "o1", ":y": "T", ":z": "F"}),
        ("h = :h AND a = :a AND a > :x", {":h": "o1", ":a": "T", ":x": "A"}),
        ("h = :h AND a > :x AND a = :a", {":h": "o1", ":a": "T", ":x": "A"}),
        ("h = :h AND h > :x", {":h": "o1", ":x": "a"}),
        ("h = :h AND a = :a AND b = :b AND c = :c AND d = :d AND d = :e", {":h": "o", ":a": "x", ":b": "x", ":c": "x", ":d": "x", ":e": "x"}),
        ("h = :h AND z = :z", {":h": "o1", ":z": "zz"}),
        ("h = :h AND z = :z AND y = :y", {":h": "o1", ":z": "zz", ":y": "yy"}),
        ("h = :h AND z > :z", {":h": "o1", ":z": "zz"}),
        ("h = :h AND a = :a AND z = :z", {":h": "o1", ":a": "T", ":z": "zz"}),
        ("h = :h AND a > :a AND z = :z", {":h": "o1", ":a": "A", ":z": "zz"}),
        ("h = :h AND a = :a AND b = :b AND z > :z", {":h": "o1", ":a": "T", ":b": "live", ":z": "zz"}),
        ("h = :h AND b = :b AND z = :z", {":h": "o1", ":b": "x", ":z": "x"}),
        ("h = :h AND z = :z AND b = :b", {":h": "o1", ":b": "x", ":z": "x"}),
        ("h = :h AND PK = :p", {":h": "o1", ":p": "p1"}),
        ("h = :h AND PK = :p", {":h": "o1", ":p": N1}),
        ("h = :h AND r = :r", {":h": "o1", ":r": "1"}),
        ("h = :h AND a = :a AND b = :b AND c = :c AND d = :d AND z = :z", {":h": "o1", ":a": "T", ":b": "l", ":c": "a", ":d": "r1", ":z": "zz"}),
        ("h = :h AND a = :a AND b = :b AND c = :c AND d = :d AND z > :z", {":h": "o1", ":a": "T", ":b": "l", ":c": "a", ":d": "r1", ":z": "zz"}),
        ("a = :a AND b = :b AND c = :c AND d = :d AND z = :z AND y = :y", {":a": "x", ":b": "x", ":c": "x", ":d": "x", ":z": "x", ":y": "x"}),
        ("h = :h AND a = :a AND b = :b AND c = :c AND d = :d AND y = :y", {":h": N1, ":a": "x", ":b": "x", ":c": "x", ":d": "x", ":y": "x"}),
        ("h = :h", {":h": N1}),
        ("h = :h AND a = :a", {":h": "o1", ":a": N1}),
        ("h = :h AND a = :a AND b = :b", {":h": "o1", ":a": "T", ":b": N1}),
        ("h = :h AND a = :a AND b > :b", {":h": "o1", ":a": "T", ":b": N1}),
        ("h = :h AND a = :a AND b > :b", {":h": "o1", ":a": N1, ":b": "x"}),
        ("h = :h AND a > :a AND b = :b", {":h": "o1", ":a": N1, ":b": "x"}),
        ("h = :h AND a = :a AND b = :b AND c = :c AND begins_with(d, :d)", {":h": "o1", ":a": "T", ":b": "l", ":c": "a", ":d": {"B": "cg=="}}),
        ("h = :h AND z = :z", {":h": N1, ":z": "zz"}),
        ("h = :h AND a = :a AND z = :z", {":h": "o1", ":a": N1, ":z": "x"}),
        ("h = :h AND b = :b", {":h": N1, ":b": "x"}),
        ("h > :h AND b = :b", {":h": N1, ":b": "x"}),
        ("h = :h AND c = :c AND a = :a", {":h": "o1", ":a": N1, ":c": "x"}),
        ("h = :h AND b = :b AND a = :a", {":h": "o1", ":a": N1, ":b": "x"}),
        ("h = :h AND a = :a AND b BETWEEN :x AND :y", {":h": "o1", ":a": "T", ":x": "z", ":y": "a"}),
        ("h = :h AND #q = :a", {":h": "o1", ":a": "T"}),
        ("h = :h AND a = :a OR b = :b", {":h": "o1", ":a": "T", ":b": "x"}),
        ("h = :h AND a <> :a", {":h": "o1", ":a": "T"}),
        ("h = :h AND a.x = :a", {":h": "o1", ":a": "T"}),
        ("h = :h AND contains(a, :a)", {":h": "o1", ":a": "T"}),
        # Values: empty, sizes.
        ("h = :h", {":h": ""}),
        ("h = :h AND a = :a", {":h": "o1", ":a": ""}),
        ("h = :h AND a = :a", {":h": "", ":a": ""}),
        ("h = :h AND a = :a AND b = :b", {":h": "o1", ":a": "x", ":b": ""}),
        ("h = :h AND a = :a AND b = :b", {":h": "o1", ":a": BIG(1025), ":b": ""}),
        ("h = :h AND a = :a", {":h": "o1", ":a": BIG(1025)}),
        ("h = :h AND a = :a", {":h": "o1", ":a": BIG(1024)}),
        ("h = :h AND a = :a AND b > :b", {":h": "o1", ":a": "a", ":b": BIG(1025, "b")}),
        ("h = :h AND a = :a AND b = :b", {":h": "o1", ":a": BIG(512, "a"), ":b": BIG(512, "b")}),
        ("h = :h AND a = :a AND b BETWEEN :l AND :u", {":h": "o1", ":a": BIG(600, "a"), ":l": "b", ":u": BIG(424, "b")}),
        ("h = :h", {":h": BIG(2049)}),
    ]:
        q("idx", kce, v)
    # The real service adds up the RANGE values (ExtendDB suite); DynamoDB
    # Local only checks the last one.
    q("idx", "h = :h AND a = :a AND b = :b", {":h": "o1", ":a": BIG(1025), ":b": "x"}, diff="range aggregate")
    q("idx", "h = :h AND a = :a AND b = :b", {":h": "o1", ":a": BIG(600), ":b": BIG(600)}, diff="range aggregate")
    q("idx", "h = :h AND a = :a AND b = :b", {":h": "o1", ":a": BIG(512), ":b": BIG(513)}, diff="range aggregate")
    q("idx", "h = :h AND a = :a AND b BETWEEN :l AND :u", {":h": "o1", ":a": BIG(600, "a"), ":l": "b", ":u": BIG(600, "b")},
      diff="range aggregate")

    # Two HASH attributes. Entries with equal index keys (q3, q4, q5 at
    # r = 3) come in an opaque order on DynamoDB Local (keys doc.go): those
    # results compare as sets.
    for index in ("two-hash", "keys-only"):
        for kce, v, cmp in [
            ("h1 = :x AND h2 = :y", {":x": "1", ":y": "2"}, "set"),
            ("h2 = :y AND h1 = :x", {":x": "1", ":y": "2"}, "set"),
            ("h1 = :x AND h2 = :y AND r > :z", {":x": "1", ":y": "2", ":z": n(0)}, "set"),
            ("h1 = :x AND h2 = :y AND r < :z", {":x": "1", ":y": "2", ":z": n(3)}, "exact"),
            ("h1 = :x AND h2 = :y AND r BETWEEN :l AND :u", {":x": "1", ":y": "2", ":l": n(-5), ":u": n(2)}, "exact"),
            ("h1 = :x AND h2 = :y AND r = :z", {":x": "1", ":y": "2", ":z": n(10)}, "exact"),
            ("h1 = :x AND h2 = :y", {":x": "a", ":y": "x"}, "exact"),
        ]:
            q(index, kce, v, cmp=cmp)
            q(index, kce, v, cmp=cmp, ScanIndexForward=False)
    q("two-hash", "h1 = :x AND h2 = :y AND r = :z", {":x": "1", ":y": "2", ":z": n(3)}, cmp="set")
    q("two-hash-n", "h1 = :x AND n2 = :y", {":x": "1", ":y": n(0)}, cmp="set")
    q("two-hash-n", "h1 = :x AND n2 = :y AND r < :z", {":x": "a", ":y": n(0), ":z": n(5)})
    q("hh-only", "h1 = :x AND h2 = :y", {":x": "1", ":y": "2"}, cmp="set")
    for kce, v in [
        ("h1 = :x", {":x": "1"}), ("h2 = :x", {":x": "1"}), ("h1 = :x AND r = :y", {":x": "1", ":y": N1}),
        ("r = :y", {":y": N1}), ("h1 = :x AND h2 > :y", {":x": "1", ":y": "2"}),
        ("h1 = :x AND h2 = :y AND z = :z", {":x": "1", ":y": "2", ":z": "3"}),
        ("h1 = :x AND h2 = :y AND a = :a", {":x": "1", ":y": "2", ":a": N1}),
        ("h1 = :x AND h2 = :y AND begins_with(r, :r)", {":x": "1", ":y": "2", ":r": N1}),
        ("h1 > :x", {":x": "1"}), ("h2 > :x", {":x": "1"}), ("r > :x", {":x": N1}), ("z > :x", {":x": "1"}),
        ("h1 > :x AND h2 > :y", {":x": "1", ":y": "2"}), ("h1 > :x AND r = :y", {":x": "1", ":y": N1}),
        ("begins_with(h1, :x) AND h2 = :y", {":x": "1", ":y": "2"}),
        ("h1 = :x AND h2 = :y", {":x": "1", ":y": N1}), ("h1 = :x AND h2 = :y", {":x": N1, ":y": "1"}),
        ("h1 = :x", {":x": N1}), ("h2 = :x", {":x": N1}),
        ("h1 = :x AND h2 = :y AND r = :r", {":x": "1", ":y": "2", ":r": "s"}),
        ("h1 = :x AND h2 = :y AND r = :r AND z = :z", {":x": "1", ":y": "2", ":r": N1, ":z": "s"}),
        ("h1 = :x AND h2 = :y AND r = :r AND z = :z AND y = :w", {":x": "1", ":y": "2", ":r": N1, ":z": "s", ":w": "s"}),
        ("h1 = :x AND h1 = :y", {":x": "1", ":y": "2"}),
        ("h1 = :x AND h2 = :y AND h2 = :z", {":x": "1", ":y": "2", ":z": "3"}),
        ("h1 = :x AND h2 = :y AND r > :r AND r < :s", {":x": "1", ":y": "2", ":r": N1, ":s": N1}),
        ("h1 = :x AND z = :z AND y = :w", {":x": "1", ":z": "2", ":w": "3"}),
        ("h1 = :x AND h2 = :y AND z = :z", {":x": N1, ":y": "2", ":z": "3"}),
        ("h1 = :x AND h2 > :y", {":x": N1, ":y": "2"}),
        ("h1 = :x AND h2 = :y", {":x": "", ":y": "x"}), ("h1 = :x AND h2 = :y", {":x": "x", ":y": ""}),
        ("h1 = :x AND h2 = :y", {":x": BIG(1025), ":y": BIG(1024)}),
        ("h1 = :x AND h2 = :y", {":x": BIG(1024), ":y": BIG(1024)}),
        ("h1 = :x AND h2 = :y AND r = :r", {":x": BIG(1024), ":y": BIG(1024), ":r": N1}),
    ]:
        q("two-hash", kce, v)
    for kce, v in [("h1 = :x", {":x": "1"}), ("h1 = :x AND h2 = :y AND z = :z", {":x": "1", ":y": "2", ":z": "3"}),
                   ("h1 = :x AND h2 = :y AND z > :z", {":x": "1", ":y": "2", ":z": "3"}),
                   ("h1 = :x AND h2 > :y", {":x": "1", ":y": "2"}), ("h1 = :x AND z = :z", {":x": "1", ":z": "2"}),
                   ("h1 = :x AND z = :z AND y = :w", {":x": "1", ":z": "2", ":w": "3"}),
                   ("h1 = :x AND h2 = :y AND z = :z", {":x": N1, ":y": "2", ":z": "3"})]:
        q("hh-only", kce, v)
    # Mixed types: N and B HASH values, then N and S RANGE values.
    for kce, v in [
        ("gn = :n AND gb = :b", {":n": n(0), ":b": b("AA==")}),
        ("gn = :n AND gb = :b AND r = :r", {":n": n(1), ":b": b("/w=="), ":r": n(1)}),
        ("gn = :n AND gb = :b AND r = :r AND a > :a", {":n": n(0), ":b": b("YQ=="), ":r": n(0), ":a": "a"}),
        ("gn = :n AND gb = :b AND r >= :r", {":n": n(1), ":b": b("YQ=="), ":r": n(0)}),
        ("gn = :n AND gb = :b AND begins_with(r, :r)", {":n": n(1), ":b": b("YQ=="), ":r": n(0)}),
        ("gn = :n AND gb = :b AND r = :r AND begins_with(a, :a)", {":n": n(0), ":b": b("AA=="), ":r": n(0), ":a": "a"}),
        ("gn = :n AND gb = :b", {":n": n(0), ":b": s("AA==")}),
        ("gn = :n AND gb = :b", {":n": n(0), ":b": b("")}),
    ]:
        q("mixed", kce, v)
        q("mixed", kce, v, ScanIndexForward=False)
    # The table key reused in a multi-attribute index key.
    for kce, v in [("pk = :p AND h = :h", {":p": "k0", ":h": "hx"}),
                   ("pk = :p AND h = :h AND sk > :s", {":p": "k1", ":h": "hx", ":s": n(1)}),
                   ("pk = :p AND h = :h AND sk = :s AND a = :a", {":p": "k0", ":h": "hx", ":s": n(2), ":a": "a3"}),
                   ("pk = :p", {":p": "k0"})]:
        rec("Query", {"TableName": TC, "IndexName": "pkreuse", "KeyConditionExpression": kce,
                      "ExpressionAttributeValues": vals(v)})
    # Single-attribute indexes and the table keep their rules.
    for kce, v in [("g = :g AND z = :z", {":g": "1", ":z": "2"}), ("g = :g AND z = :z AND y = :y", {":g": "1", ":z": "2", ":y": "3"}),
                   ("g > :g", {":g": "1"}), ("g = :g AND z = :z", {":g": N1, ":z": "2"}),
                   ("g > :g AND s = :s", {":g": "1", ":s": "2"}), ("z = :z AND s = :s", {":z": "1", ":s": "2"})]:
        q("single", kce, v)
    # Single-attribute keys (tables mgsi_c and mgsi_h): the check order of
    # CheckKeyCondition and legacyKeyCondition.
    for t, kce, v in [
        (TC, "pk = :p AND zz = :v", {":p": N1, ":v": N1}), (TC, "pk > :p AND zz = :v", {":p": "a", ":v": N1}),
        (TC, "pk > :p AND zz = :v", {":p": N1, ":v": N1}), (TC, "zz = :v AND sk = :s", {":v": N1, ":s": N1}),
        (TC, "pk = :p AND sk = :s", {":p": N1, ":s": "x"}), (TC, "pk > :p AND sk = :s", {":p": "a", ":s": "x"}),
        (TC, "pk = :p AND zz = :v", {":p": "a", ":v": N1}), (TC, "begins_with(pk, :p) AND zz = :v", {":p": "a", ":v": N1}),
        (TC, "pk > :p", {":p": N1}),
        (TH, "pk = :p AND zz = :v", {":p": N1, ":v": N1}), (TH, "pk > :p AND zz = :v", {":p": N1, ":v": N1}),
        (TH, "zz = :v AND sk = :s", {":v": N1, ":s": N1}), (TH, "pk = :p AND zz = :v", {":p": "a", ":v": N1}),
        (TH, "pk > :p", {":p": N1}), (TH, "pk > :p", {":p": "a"}), (TH, "zz = :v", {":v": "a"}),
    ]:
        rec("Query", {"TableName": t, "KeyConditionExpression": kce, "ExpressionAttributeValues": vals(v)})
    for t, conds in [
        (TC, {"zz": ("EQ", N1), "sk": ("EQ", N1)}), (TC, {"pk": ("EQ", N1), "zz": ("EQ", N1)}),
        (TC, {"pk": ("GT", "a"), "zz": ("EQ", N1)}), (TC, {"pk": ("EQ", "a"), "zz": ("EQ", N1)}),
        (TH, {"zz": ("EQ", N1), "sk": ("EQ", N1)}), (TH, {"pk": ("EQ", N1), "zz": ("EQ", N1)}),
        (TH, {"pk": ("GT", "a"), "zz": ("EQ", N1)}), (TH, {"pk": ("EQ", "a"), "zz": ("EQ", N1)}),
    ]:
        kc = {a: {"ComparisonOperator": op, "AttributeValueList": [x if isinstance(x, dict) else s(x) for x in vs]}
              for a, (op, *vs) in conds.items()}
        rec("Query", {"TableName": t, "KeyConditions": kc})
    # Legacy KeyConditions.
    for index, conds in [
        ("idx", {"h": ("EQ", "o1"), "a": ("EQ", "T"), "b": ("EQ", "live")}),
        ("idx", {"h": ("EQ", "o1"), "a": ("EQ", "T"), "b": ("GT", "draft")}),
        ("idx", {"h": ("EQ", "o1"), "a": ("BEGINS_WITH", "T")}),
        ("idx", {"h": ("EQ", "o1"), "a": ("BETWEEN", "A", "Z")}),
        ("idx", {"h": ("EQ", "o1"), "b": ("EQ", "live")}),
        ("idx", {"h": ("EQ", "o1"), "a": ("GT", "A"), "b": ("GT", "a")}),
        ("idx", {"h": ("EQ", "o1"), "z": ("EQ", "zz")}),
        ("idx", {"a": ("EQ", "T")}),
        ("idx", {"h": ("GT", "o")}),
        ("idx", {"h": ("NE", "o")}),
        ("idx", {"h": ("EQ", N1)}),
        ("idx", {"h": ("EQ", "o"), "a": ("EQ", N1)}),
        ("idx", {"h": ("EQ", "o"), "a": ("EQ", "x"), "b": ("EQ", "x"), "c": ("EQ", "x"), "d": ("EQ", "x"), "z": ("EQ", "x")}),
        ("idx", {"h": ("EQ", "o"), "a": ("CONTAINS", "x")}),
        ("idx", {"h": ("EQ", "o"), "a": ("IN", "x")}),
        ("idx", {"h": ("EQ", "o"), "a": ("BETWEEN", "x")}),
        ("idx", {"h": ("EQ", "o"), "a": ("EQ",)}),
        ("idx", {"h": ("EQ", "o"), "a": ("EQ", "")}),
        ("idx", {"h": ("EQ", "o", "p")}),
        ("idx", {"h": ("EQ", "o"), "a": ("NULL",)}),
        ("idx", {"h": ("EQ", "o"), "a": ("EQ", "x"), "b": ("LT", N1)}),
        ("idx", {"h": ("EQ", "o"), "PK": ("EQ", "x")}),
        ("two-hash", {"h1": ("EQ", "1")}),
        ("two-hash", {"h1": ("EQ", "1"), "h2": ("EQ", "2"), "r": ("GE", n(2))}),
        ("two-hash", {"h1": ("EQ", "1"), "h2": ("EQ", "2"), "z": ("EQ", "3")}),
        ("two-hash", {"h1": ("EQ", "1"), "h2": ("GT", "2")}),
        ("two-hash", {"h1": ("EQ", N1), "h2": ("EQ", "2")}),
        ("two-hash", {"h1": ("EQ", "1"), "h2": ("EQ", "2"), "r": ("EQ", N1), "z": ("EQ", "3")}),
        ("hh-only", {"h1": ("EQ", "1"), "h2": ("EQ", "2"), "z": ("EQ", "3")}),
    ]:
        lq(index, conds)


def pages_and_start_keys():
    for index, kce, v in [
        ("idx", "h = :h", {":h": "o1"}),
        ("idx", "h = :h AND a = :a", {":h": "o1", ":a": "T"}),
        ("two-hash", "h1 = :x AND h2 = :y AND r <> :z", None),
        ("two-hash", "h1 = :x AND h2 = :y AND r > :z", {":x": "1", ":y": "2", ":z": n(3)}),
        ("keys-only", "h1 = :x AND h2 = :y AND r < :z", {":x": "1", ":y": "2", ":z": n(3)}),
        ("mixed", "gn = :n AND gb = :b", {":n": n(0), ":b": b("AA==")}),
        ("inc", "h = :h AND a = :a", {":h": "o1", ":a": "T"}),
    ]:
        if v is None:
            continue
        for limit in (1, 2):
            for fwd in (True, False):
                body = {"TableName": TQ, "IndexName": index, "KeyConditionExpression": kce,
                        "ExpressionAttributeValues": vals(v), "Limit": limit, "ScanIndexForward": fwd}
                # inc holds equal index keys (p1, p2, p3, p6): union only.
                drain("Query", body, "sdrain" if index == "inc" else "qdrain")
    lek = {"PK": s("p3"), "h": s("o1"), "a": s("T"), "b": s("live"), "c": s("a"), "d": s("r1")}
    base = {"TableName": TQ, "IndexName": "idx", "KeyConditionExpression": "h = :h AND a = :a",
            "ExpressionAttributeValues": vals({":h": "o1", ":a": "T"})}
    for esk, note in [
        (lek, "valid"),
        ({k: v for k, v in lek.items() if k != "d"}, "missing d"),
        ({k: v for k, v in lek.items() if k != "PK"}, "missing PK"),
        (dict(lek, z=s("x")), "extra attribute"),
        (dict(lek, c=n(1)), "c of type N"),
        (dict(lek, a=s("F")), "a outside the condition"),
        (dict(lek, h=s("o2")), "other partition"),
        (dict(lek, d=s("")), "empty d"),
        ({"PK": s("p3")}, "table key only"),
    ]:
        rec("Query", dict(base, ExclusiveStartKey=esk), note=note)
        rec("Query", dict(base, ExclusiveStartKey=esk, ScanIndexForward=False), note=note + " reverse")
    two = {"TableName": TQ, "IndexName": "two-hash", "KeyConditionExpression": "h1 = :x AND h2 = :y AND r > :z",
           "ExpressionAttributeValues": vals({":x": "1", ":y": "2", ":z": n(0)})}
    for esk, note in [
        ({"PK": s("q2"), "h1": s("1"), "h2": s("2"), "r": n(2)}, "valid"),
        ({"PK": s("q2"), "h1": s("1"), "h2": s("2"), "r": n(-3)}, "r outside the condition"),
        ({"PK": s("q2"), "h1": s("1"), "r": n(2)}, "missing h2"),
        ({"PK": s("q2"), "h1": s("1"), "h2": s("3"), "r": n(2)}, "other h2"),
    ]:
        rec("Query", dict(two, ExclusiveStartKey=esk), cmp="set", note=note)
    # Filters and projections on the index key attributes, Select, capacity.
    for kw in [
        {"FilterExpression": "b = :b", "ExpressionAttributeValues": vals({":h": "o1", ":b": "live"})},
        {"FilterExpression": "d = :b", "ExpressionAttributeValues": vals({":h": "o1", ":b": "r1"})},
        {"FilterExpression": "x = :b", "ExpressionAttributeValues": vals({":h": "o1", ":b": "x-p1"})},
        {"FilterExpression": "PK = :b", "ExpressionAttributeValues": vals({":h": "o1", ":b": "p1"})},
        {"FilterExpression": "b.y = :b", "ExpressionAttributeValues": vals({":h": "o1", ":b": "p1"})},
        {"ProjectionExpression": "c.y"},
        {"ProjectionExpression": "PK, d"},
        {"QueryFilter": {"c": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}}},
        {"ReturnConsumedCapacity": "INDEXES"},
        {"Select": "COUNT"},
    ]:
        body = {"TableName": TQ, "IndexName": "idx", "KeyConditionExpression": "h = :h",
                "ExpressionAttributeValues": vals({":h": "o1"})}
        body.update(kw)
        rec("Query", body)
    for index, kw in [
        ("keys-only", {"Select": "ALL_ATTRIBUTES"}),
        ("keys-only", {"ProjectionExpression": "v, r, h1"}),
        ("keys-only", {"ProjectionExpression": "PK, h2"}),
        ("keys-only", {"FilterExpression": "v = :v", "ExpressionAttributeValues": vals({":x": "1", ":y": "2", ":v": N1})}),
        ("keys-only", {"ReturnConsumedCapacity": "INDEXES"}),
        ("two-hash", {"FilterExpression": "h2 = :y"}),
        ("two-hash", {"FilterExpression": "r = :v", "ExpressionAttributeValues": vals({":x": "1", ":y": "2", ":v": N1})}),
        ("two-hash", {"ConsistentRead": True}),
    ]:
        body = {"TableName": TQ, "IndexName": index, "KeyConditionExpression": "h1 = :x AND h2 = :y",
                "ExpressionAttributeValues": vals({":x": "1", ":y": "2"})}
        body.update(kw)
        rec("Query", body, cmp="set")
    body = {"TableName": TQ, "IndexName": "inc", "KeyConditionExpression": "h = :h",
            "ExpressionAttributeValues": vals({":h": "o1"}), "ProjectionExpression": "PK, x, y"}
    rec("Query", body, cmp="set")
    rec("Query", dict(body, ProjectionExpression="PK, x, b"), cmp="set")
    del body["ProjectionExpression"]
    rec("Query", dict(body, ReturnConsumedCapacity="INDEXES"), cmp="set")


def scans():
    for index in ("idx", "two-hash", "two-hash-n", "hh-only", "keys-only", "mixed", "inc"):
        drain("Scan", {"TableName": TQ, "IndexName": index}, "sdrain")
        drain("Scan", {"TableName": TQ, "IndexName": index, "Limit": 1}, "sdrain")
        drain("Scan", {"TableName": TQ, "IndexName": index, "Limit": 3, "FilterExpression": "v = :one",
                       "ExpressionAttributeValues": {":one": n(1)}}, "sdrain")
        segdrain({"TableName": TQ, "IndexName": index, "Limit": 1}, 3)
    drain("Scan", {"TableName": TC, "IndexName": "pkreuse", "Limit": 2}, "sdrain")
    rec("Scan", {"TableName": TQ, "IndexName": "idx", "Limit": 2}, cmp="counts")
    rec("Scan", {"TableName": TQ, "IndexName": "two-hash", "Limit": 2}, cmp="counts")
    rec("Scan", {"TableName": TQ, "IndexName": "idx", "ReturnConsumedCapacity": "INDEXES", "Select": "COUNT"}, cmp="counts")
    lek = {"PK": s("p3"), "h": s("o1"), "a": s("T"), "b": s("live"), "c": s("a"), "d": s("r1")}
    for esk, note in [({k: v for k, v in lek.items() if k != "b"}, "missing b"), (dict(lek, b=n(1)), "b of type N"),
                      (dict(lek, z=s("z")), "extra")]:
        rec("Scan", {"TableName": TQ, "IndexName": "idx", "ExclusiveStartKey": esk}, note=note)


def writes():
    """Index key checks of written items (mgsi_q's indexes)."""
    def put(c, diff=""):
        it = {"PK": s("wp")}
        it.update(c)
        rec("PutItem", {"TableName": TQ, "Item": it}, diff=diff)
    S = lambda k, ch="x": s(ch * k)
    for c in [
        {"h1": S(1), "h2": N1}, {"h1": N1, "h2": S(1)}, {"h1": S(1), "h2": S(0)}, {"h1": S(0), "h2": S(1)},
        {"h1": S(2049), "h2": S(1)}, {"h1": S(1025), "h2": S(1024)}, {"h1": S(2048), "h2": S(2048), "r": N1},
        {"h1": S(1024), "h2": S(1024)},
        {"h": S(1), "a": S(1025)}, {"h": S(1), "a": S(600), "b": S(600)}, {"h": S(1), "a": S(512), "b": S(512)},
        {"h": S(1), "a": S(1024), "b": S(1024), "c": S(1024), "d": S(1024)},
        {"h": S(1), "a": N1}, {"h": S(1), "b": N1}, {"h": S(1), "a": S(1), "b": N1, "c": S(0)},
        {"h": S(1), "a": S(1), "b": S(0), "c": N1}, {"h": S(1), "d": {"SS": ["x"]}},
        {"h1": {"L": []}, "h2": N1}, {"h1": S(1), "h2": {"L": []}}, {"h1": S(1), "h2": S(1), "r": S(1)},
        {"h": S(0), "a": N1},
        {"h": S(1), "a": S(600), "b": S(600), "c": S(0)}, {"h": S(1), "a": S(600), "c": S(600)},
        {"a": S(600), "c": S(600)}, {"h": S(1), "b": S(600), "d": S(600)},
        {"h": S(1), "a": S(600), "b": S(600), "c": S(1025)},
        {"h1": S(1025), "h2": S(1024), "r": S(1)}, {"h1": S(1025), "h2": S(1024), "h": N1},
        {"h1": S(1025), "h2": S(1024), "h": S(1), "a": S(600), "b": S(600)},
        {"gn": N1, "gb": b("")}, {"gn": N1, "gb": s("x")}, {"gn": N1, "gb": b("eHg="), "r": N1, "a": S(1025)},
        {"h1": S(2048)}, {"h2": S(2048), "r": N1},
    ]:
        put(c)
    rec("PutItem", {"TableName": TQ, "Item": {"PK": s("wu"), "h": s("u"), "a": S(600), "h1": S(1025)}})
    def upd(ue, v, diff=""):
        rec("UpdateItem", {"TableName": TQ, "Key": {"PK": s("wu")}, "UpdateExpression": ue,
                           "ExpressionAttributeValues": v}, diff=diff)
    upd("SET b = :v", {":v": N1})
    upd("SET b = :v", {":v": S(0)})
    upd("SET h2 = :v", {":v": N1})
    upd("SET h2 = :v", {":v": S(0)})
    upd("SET h2 = :v", {":v": S(2049)})
    upd("SET b = :v", {":v": S(1025)})
    # DynamoDB Local does not add up the key sizes on UpdateItem; we refuse
    # as PutItem does.
    upd("SET b = :v", {":v": S(600)}, diff="aggregate on update")
    upd("SET h2 = :v", {":v": S(1024)}, diff="aggregate on update")
    rec("DeleteItem", {"TableName": TQ, "Key": {"PK": s("wu")}})
    # Writes keep the index: a moved entry, a removed attribute, a delete.
    rec("PutItem", {"TableName": TQ, "Item": {"PK": s("mv"), "h": s("mv"), "a": s("1"), "b": s("1")}})
    rec("UpdateItem", {"TableName": TQ, "Key": {"PK": s("mv")}, "UpdateExpression": "SET b = :v",
                       "ExpressionAttributeValues": {":v": s("2")}})
    rec("Query", {"TableName": TQ, "IndexName": "inc", "KeyConditionExpression": "h = :h",
                  "ExpressionAttributeValues": vals({":h": "mv"})})
    rec("UpdateItem", {"TableName": TQ, "Key": {"PK": s("mv")}, "UpdateExpression": "REMOVE a"})
    rec("Query", {"TableName": TQ, "IndexName": "inc", "KeyConditionExpression": "h = :h",
                  "ExpressionAttributeValues": vals({":h": "mv"})})
    rec("DeleteItem", {"TableName": TQ, "Key": {"PK": s("mv")}})
    # Write units charged to multi-attribute indexes.
    wc = {"PK": s("wc"), "h": s("c"), "a": s("1"), "b": s("2"), "c": s("3"), "d": s("4"), "h1": s("c"), "h2": s("d"),
          "r": n(5), "x": s("x" * 1500), "y": s("y" * 100)}
    rec("PutItem", {"TableName": TQ, "Item": wc, "ReturnConsumedCapacity": "INDEXES"})
    rec("UpdateItem", {"TableName": TQ, "Key": {"PK": s("wc")}, "UpdateExpression": "SET y = :v",
                       "ExpressionAttributeValues": {":v": s("z")}, "ReturnConsumedCapacity": "INDEXES"})
    rec("UpdateItem", {"TableName": TQ, "Key": {"PK": s("wc")}, "UpdateExpression": "SET x = :v",
                       "ExpressionAttributeValues": {":v": s("w")}, "ReturnConsumedCapacity": "INDEXES"})
    rec("UpdateItem", {"TableName": TQ, "Key": {"PK": s("wc")}, "UpdateExpression": "SET d = :v, h2 = :w",
                       "ExpressionAttributeValues": {":v": s("5"), ":w": s("e")}, "ReturnConsumedCapacity": "INDEXES"})
    rec("UpdateItem", {"TableName": TQ, "Key": {"PK": s("wc")}, "UpdateExpression": "REMOVE c",
                       "ReturnConsumedCapacity": "INDEXES"})
    rec("DeleteItem", {"TableName": TQ, "Key": {"PK": s("wc")}, "ReturnConsumedCapacity": "INDEXES"})


def main():
    setup_reqs = setup()
    key_conditions()
    pages_and_start_keys()
    scans()
    writes()
    for t in TABLES:
        call("DeleteTable", {"TableName": t["TableName"]})
    with open(os.path.join(HERE, "oracle_mgsi.json"), "w") as f:
        json.dump({"setup": setup_reqs, "cases": CASES}, f, ensure_ascii=False, indent=0)
        f.write("\n")
    print(len(setup_reqs), "setup requests,", len(CASES), "cases")


if __name__ == "__main__":
    main()
