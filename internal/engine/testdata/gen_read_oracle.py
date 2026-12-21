#!/usr/bin/env python3
"""Records DynamoDB Local's answers to Query, Scan, BatchGetItem and
BatchWriteItem requests.

    ~/Dev/perso/dynafdb-tools/.venv/bin/python internal/engine/testdata/gen_read_oracle.py

writes oracle_read.json, replayed in order by read_oracle_test.go: the
"setup" requests (CreateTable, PutItem) build the same tables, then every
case is sent to the engine and compared according to its "cmp" mode:

  exact     whole response (Query: items in order)
  error     status, error type and message only (200 when Local said 200)
  set       Items as a multiset, Count, ScannedCount, ConsumedCapacity,
            LastEvaluatedKey (Scan order differs: hash order is ours)
  counts    Count, ScannedCount and LastEvaluatedKey presence/attribute names
  qdrain    a Query paginated to the end: every page exact
  sdrain    a Scan paginated to the end: union of the items, total
            ScannedCount (segments: union over every segment)
  bget      BatchGetItem: Responses per table as multisets, UnprocessedKeys,
            ConsumedCapacity
  bwrite    BatchWriteItem: whole response, then the tables' contents
"""
import copy, itertools, json, os, requests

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

TH, TC, TS, TB, TI, TW, TG = "qsb_hash", "qsb_comp", "qsb_str", "qsb_bin", "qsb_idx", "qsb_bw", "qsb_big"
TABLES = [
    {"TableName": TH, "AttributeDefinitions": [SD("pk")], "KeySchema": [H("pk")], "BillingMode": "PAY_PER_REQUEST"},
    {"TableName": TC, "AttributeDefinitions": [SD("pk"), ND("sk")], "KeySchema": [H("pk"), R("sk")], "BillingMode": "PAY_PER_REQUEST"},
    {"TableName": TS, "AttributeDefinitions": [SD("pk"), SD("sk")], "KeySchema": [H("pk"), R("sk")], "BillingMode": "PAY_PER_REQUEST"},
    {"TableName": TB, "AttributeDefinitions": [SD("pk"), BD("sk")], "KeySchema": [H("pk"), R("sk")], "BillingMode": "PAY_PER_REQUEST"},
    {"TableName": TI, "AttributeDefinitions": [SD("pk"), ND("sk"), SD("lsk"), SD("gpk"), ND("gsk")], "KeySchema": [H("pk"), R("sk")],
     "BillingMode": "PAY_PER_REQUEST",
     "LocalSecondaryIndexes": [
         {"IndexName": "lsi_all", "KeySchema": [H("pk"), R("lsk")], "Projection": {"ProjectionType": "ALL"}},
         {"IndexName": "lsi_keys", "KeySchema": [H("pk"), R("lsk")], "Projection": {"ProjectionType": "KEYS_ONLY"}}],
     "GlobalSecondaryIndexes": [
         {"IndexName": "gsi_all", "KeySchema": [H("gpk"), R("gsk")], "Projection": {"ProjectionType": "ALL"}},
         {"IndexName": "gsi_keys", "KeySchema": [H("gpk")], "Projection": {"ProjectionType": "KEYS_ONLY"}},
         {"IndexName": "gsi_inc", "KeySchema": [H("gpk"), R("gsk")], "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["a"]}}]},
    {"TableName": TW, "AttributeDefinitions": [SD("pk"), ND("sk")], "KeySchema": [H("pk"), R("sk")], "BillingMode": "PAY_PER_REQUEST"},
    {"TableName": TG, "AttributeDefinitions": [SD("pk")], "KeySchema": [H("pk")], "BillingMode": "PAY_PER_REQUEST"},
]

def items():
    out = []
    for i in range(30):
        it = {"pk": s("h%02d" % i), "n": n(i), "odd": {"BOOL": i % 2 == 1}, "s": s("v%d" % (i % 4))}
        if i % 5 == 0:
            it["m"] = {"M": {"x": n(i), "l": {"L": [s("a"), n(1)]}}}
        out.append((TH, it))
    for i in range(1, 11):
        out.append((TC, {"pk": s("a"), "sk": n(i), "v": s("x" * (100 * i)), "n": n(i % 3), "t": s("t%d" % (i % 2))}))
    for x in ["-5", "-1.5", "-0.5", "0", "0.25", "1", "1.5", "2", "10", "1e3", "12345678901234567890"]:
        out.append((TC, {"pk": s("b"), "sk": n(x), "w": s(x)}))
    for i in range(1, 7):
        out.append((TC, {"pk": s("big"), "sk": n(i), "v": s("x" * 300000)}))
    for i, L in [(1, 349515), (2, 349515), (3, 349516), (4, 10)]:
        out.append((TC, {"pk": s("ex2"), "sk": n(i), "v": s("y" * L)}))
    for x in ["a", "ab", "abc", "abd", "b", "ba", "z", "é", "été", "￿", "\U0001F600", "A", "0", " a"]:
        out.append((TS, {"pk": s("p"), "sk": s(x), "x": s(x)}))
    for x in ["AA==", "AAE=", "AQ==", "AQI=", "AQID", "/w==", "//8=", "gA=="]:
        out.append((TB, {"pk": s("p"), "sk": b(x)}))
    for i in range(1, 9):
        it = {"pk": s("p%d" % (i % 2)), "sk": n(i), "a": s("A%d" % i), "c": s("C" * (50 * i))}
        if i != 3:
            it["lsk"] = s("l%d" % ((i * 7) % 5))
        if i % 4 != 0:
            it["gpk"] = s("g%d" % (i % 3))
        if i not in (2, 5):
            it["gsk"] = n(10 - i)
        out.append((TI, it))
    out.append((TI, {"pk": s("p0"), "sk": n(20), "a": s("big"), "c": s("C" * 9000), "lsk": s("l9"), "gpk": s("g0"), "gsk": n(-1)}))
    for i in range(45):
        out.append((TG, {"pk": s("k%02d" % i), "v": s("z" * 399000)}))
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
    b = copy.deepcopy(body)
    while True:
        st, j = call(op, b)
        assert st == 200, (body, j)
        pages.append(compact(j))
        if "LastEvaluatedKey" not in j or len(pages) > 200:
            break
        b["ExclusiveStartKey"] = j["LastEvaluatedKey"]
    return pages

def drain(op, body, cmp):
    """Paginates on Local; records every page."""
    CASES.append({"n": len(CASES) + 1, "op": op, "request": compact(body), "status": 200, "cmp": cmp, "pages": pages_of(op, body)})

def segdrain(body, total):
    """Drains every segment of a parallel scan; records all the pages (our
    hash does not put items in the same segments: only the union compares)."""
    pages = []
    for seg in range(total):
        b = dict(body, Segment=seg, TotalSegments=total)
        pages += pages_of("Scan", b)
    CASES.append({"n": len(CASES) + 1, "op": "Scan", "request": compact(dict(body, TotalSegments=total)), "status": 200, "cmp": "segdrain", "pages": pages})

# --- pairwise precedence of validation errors ---

def setk(k, v):
    def f(x): x[k] = v
    return f

def pairs(op, base, mods):
    names = list(mods)
    for a in names:
        x = copy.deepcopy(base); mods[a](x); rec(op, x, "error", a)
    for a, c in itertools.combinations(names, 2):
        x = copy.deepcopy(base); mods[a](x); mods[c](x); rec(op, x, "error", a + "+" + c)

def query_pairs():
    base = {"TableName": TI, "IndexName": "gsi_inc", "KeyConditionExpression": "gpk = :p", "ExpressionAttributeValues": {":p": s("a")}}
    def nokc(x):
        del x["KeyConditionExpression"]; x.pop("ExpressionAttributeValues", None)
    def unused(x): x.setdefault("ExpressionAttributeValues", {})[":x"] = s("x")
    def kctype(x): x.setdefault("ExpressionAttributeValues", {})[":p"] = n(1)
    pairs("Query", base, {
        "limit": setk("Limit", 0), "noidx": setk("IndexName", "nope"), "nokc": nokc, "mix": setk("AttributesToGet", ["a"]),
        "selbad": setk("Select", "FOO"), "selspec": setk("Select", "SPECIFIC_ATTRIBUTES"), "selall": setk("Select", "ALL_ATTRIBUTES"),
        "consist": setk("ConsistentRead", True), "unused": unused, "kctype": kctype,
        "filtkey": setk("FilterExpression", "gsk = :p"), "filtsyn": setk("FilterExpression", "a = = b"),
        "projsyn": setk("ProjectionExpression", "a,,"), "projnot": setk("ProjectionExpression", "zz"),
        "esksize": setk("ExclusiveStartKey", {"pk": s("a")}),
        "eskpred": setk("ExclusiveStartKey", {"pk": s("a"), "sk": n(1), "gpk": s("b"), "gsk": n(1)}),
        "kcsyn": setk("KeyConditionExpression", "gpk = = :p"), "kcmiss": setk("KeyConditionExpression", "pk = :p"),
    })
    base = {"TableName": TI, "IndexName": "gsi_inc", "KeyConditionExpression": "gpk = :v", "ExpressionAttributeValues": {":v": s("a")}}
    def unusedv(x): x["ExpressionAttributeValues"][":x"] = s("x")
    def noexpr(x):
        x.pop("KeyConditionExpression"); x["KeyConditions"] = {"gpk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}}
    pairs("Query", base, {
        "limit": setk("Limit", 0), "noidx": setk("IndexName", "nope"), "consist": setk("ConsistentRead", True),
        "unusedv": unusedv, "unusedn": setk("ExpressionAttributeNames", {"#q": "q"}),
        "eavempty": setk("ExpressionAttributeValues", {}), "eanbad": setk("ExpressionAttributeNames", {"q": "q"}),
        "selbad": setk("Select", "FOO"), "selall": setk("Select", "ALL_ATTRIBUTES"),
        "filtsyn": setk("FilterExpression", "a = = :v"), "filtkey": setk("FilterExpression", "gpk.x = :v"),
        "filtundef": setk("FilterExpression", "a = :zz"), "filtnp": setk("FilterExpression", "c = :v"),
        "projkey": setk("ProjectionExpression", "gpk.x"), "projnot": setk("ProjectionExpression", "zz"),
        "projsyn": setk("ProjectionExpression", "a,,"),
        "esksize": setk("ExclusiveStartKey", {"pk": s("a")}),
        "esktype": setk("ExclusiveStartKey", {"pk": s("a"), "sk": n(1), "gpk": n(1), "gsk": n(1)}),
        "kcsyn": setk("KeyConditionExpression", "gpk = = :v"), "kcmiss": setk("KeyConditionExpression", "pk = :v"),
        "kckey": setk("KeyConditionExpression", "gpk.x = :v"), "filtgsk": setk("FilterExpression", "gsk = :v"),
        "eskpred": setk("ExclusiveStartKey", {"pk": s("a"), "sk": n(1), "gpk": s("b"), "gsk": n(1)}),
        "noexpr": noexpr,
    })

def scan_pairs():
    base = {"TableName": TI, "IndexName": "gsi_inc"}
    def unused(x): x.setdefault("ExpressionAttributeValues", {})[":x"] = s("x")
    def segpair(x): x["Segment"] = 7; x["TotalSegments"] = 2
    def tot(x): x["Segment"] = 1; x["TotalSegments"] = 2000000
    pairs("Scan", base, {
        "limit": setk("Limit", 0), "noidx": setk("IndexName", "nope"), "mix": setk("AttributesToGet", ["a"]),
        "selbad": setk("Select", "FOO"), "selspec": setk("Select", "SPECIFIC_ATTRIBUTES"), "selall": setk("Select", "ALL_ATTRIBUTES"),
        "consist": setk("ConsistentRead", True), "unused": unused,
        "filtsyn": setk("FilterExpression", "a = = b"), "projsyn": setk("ProjectionExpression", "a,,"),
        "projnot": setk("ProjectionExpression", "zz"), "projkey": setk("ProjectionExpression", "gpk.x"),
        "esksize": setk("ExclusiveStartKey", {"pk": s("a")}),
        "esktype": setk("ExclusiveStartKey", {"pk": s("a"), "sk": n(1), "gpk": n(1), "gsk": n(1)}),
        "segonly": setk("Segment", 0), "totonly": setk("TotalSegments", 2), "segbig": setk("Segment", 7),
        "segrange": segpair, "totbig": tot,
    })
    base = {"TableName": TI, "IndexName": "gsi_inc", "FilterExpression": "a = :v", "ExpressionAttributeValues": {":v": s("a")}}
    def unusedv(x): x["ExpressionAttributeValues"][":x"] = s("x")
    def eskseg(x):
        x["Segment"] = 0; x["TotalSegments"] = 1000000
        x["ExclusiveStartKey"] = {"pk": s("a"), "sk": n(1), "gpk": s("a"), "gsk": n(1)}
    pairs("Scan", base, {
        "limit": setk("Limit", 0), "noidx": setk("IndexName", "nope"), "consist": setk("ConsistentRead", True),
        "unusedv": unusedv, "unusedn": setk("ExpressionAttributeNames", {"#q": "q"}),
        "eavempty": setk("ExpressionAttributeValues", {}), "eanbad": setk("ExpressionAttributeNames", {"q": "q"}),
        "selbad": setk("Select", "FOO"), "selall": setk("Select", "ALL_ATTRIBUTES"),
        "filtsyn": setk("FilterExpression", "a = = :v"), "filtkey": setk("FilterExpression", "gpk.x = :v"),
        "filtundef": setk("FilterExpression", "a = :zz"),
        "projkey": setk("ProjectionExpression", "gpk.x"), "projnot": setk("ProjectionExpression", "zz"),
        "projsyn": setk("ProjectionExpression", "a,,"),
        "esksize": setk("ExclusiveStartKey", {"pk": s("a")}),
        "esktype": setk("ExclusiveStartKey", {"pk": s("a"), "sk": n(1), "gpk": n(1), "gsk": n(1)}),
        "segrange": lambda x: (x.update(Segment=7, TotalSegments=2)), "eskseg": eskseg,
    })

# --- single validation cases ---

def query_errors():
    KC = {"KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": s("a")}}
    def Q(t=TC, cmp="error", diff="", **kw):
        x = {"TableName": t}; x.update(kw); rec("Query", x, cmp, diff=diff)
    Q(); Q(Select="FOO"); Q(Limit=0); Q(Limit=-1); Q(IndexName="nope"); Q(IndexName="")
    Q(**KC, Select="FOO"); Q(**KC, Select="SPECIFIC_ATTRIBUTES")
    Q(**KC, Select="ALL_ATTRIBUTES", ProjectionExpression="a"); Q(**KC, Select="COUNT", ProjectionExpression="a")
    Q(**KC, Select="ALL_PROJECTED_ATTRIBUTES"); Q(**KC, Select="ALL_PROJECTED_ATTRIBUTES", ProjectionExpression="a")
    Q(**KC, FilterExpression="sk = :p"); Q(**KC, FilterExpression="pk = :p")
    Q(**KC, FilterExpression="sk = :p AND pk = :p"); Q(**KC, FilterExpression="a = :p OR (pk = :p AND sk = :p)")
    Q(**KC, AttributesToGet=["a"]); Q(**KC, ConditionalOperator="AND")
    Q(**KC, QueryFilter={"a": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}})
    Q(**KC, KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}})
    Q(**KC, KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}}, AttributesToGet=["a"])
    Q(**KC, KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}}, ProjectionExpression="a", AttributesToGet=["a"])
    Q(KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}}, FilterExpression="a = :x",
      ExpressionAttributeValues={":x": s("a")}, AttributesToGet=["a"], QueryFilter={"a": {"ComparisonOperator": "NULL"}}, ConditionalOperator="OR")
    Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("a")}, ProjectionExpression="a", FilterExpression="b = :p",
      AttributesToGet=["a"], ConditionalOperator="OR")
    Q(**KC, AttributesToGet=[])
    Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("a"), ":x": s("a")})
    Q(KeyConditionExpression="sk = :p", ExpressionAttributeValues={":p": n(1)})
    Q(KeyConditionExpression="pk = :p AND sk BETWEEN :s AND :t", ExpressionAttributeValues={":p": s("a"), ":s": n(5), ":t": n(1)})
    Q(KeyConditionExpression="pk = :p AND begins_with(sk, :s)", ExpressionAttributeValues={":p": s("a"), ":s": n(5)})
    Q(KeyConditionExpression="pk = :p AND sk <> :s", ExpressionAttributeValues={":p": s("a"), ":s": n(5)})
    Q(KeyConditionExpression="pk = :p OR sk = :s", ExpressionAttributeValues={":p": s("a"), ":s": n(5)})
    Q(KeyConditionExpression="pk = :p AND sk = :s AND sk = :s", ExpressionAttributeValues={":p": s("a"), ":s": n(5)})
    Q(KeyConditionExpression="pk = :p AND sk = :s", ExpressionAttributeValues={":p": s("a"), ":s": s("5")})
    Q(KeyConditionExpression="pk > :p", ExpressionAttributeValues={":p": s("a")})
    Q(t=TH, KeyConditionExpression="pk = :p AND sk = :s", ExpressionAttributeValues={":p": s("a"), ":s": n(5)})
    Q(t="nope_table"); Q(t="x"); Q(t="nope_table", Limit=0)
    # ExclusiveStartKey
    for esk in [{"pk": s("a")}, {"pk": s("a"), "sk": s("1")}, {"pk": s("b"), "sk": n(1)}, {"pk": s("a"), "sk": n(1), "x": s("1")},
                {}, {"pk": s("a"), "zz": n(1)}, {"pk": s("a"), "sk": {"NULL": True}}, {"pk": s(""), "sk": n(1)},
                {"pk": s("a"), "sk": {"SS": ["1"]}}, {"pk": s("a" * 3000), "sk": n(1)}]:
        Q(**KC, ExclusiveStartKey=esk)
    for esk in [{"pk": s("a"), "sk": n(1)}, {"pk": s("a"), "sk": n(2)}, {"pk": s("a"), "sk": n(9)}, {"pk": s("a"), "sk": n("1.5")}]:
        Q(KeyConditionExpression="pk = :p AND sk > :s", ExpressionAttributeValues={":p": s("a"), ":s": n(2)}, ExclusiveStartKey=esk, Select="COUNT", cmp="exact")
    for esk in [{"pk": s("a")}, {"pk": s("b")}, {"pk": n(1)}, {"zz": s("a")}, {"pk": s("a"), "sk": n(1)}, {"pk": s("")}]:
        Q(t=TH, KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("a")}, ExclusiveStartKey=esk, Select="COUNT", cmp="exact")
    L = dict(IndexName="lsi_all", KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("p1")}, Select="COUNT")
    G = dict(IndexName="gsi_all", KeyConditionExpression="gpk = :p", ExpressionAttributeValues={":p": s("g1")}, Select="COUNT")
    for esk in [{"pk": s("p1"), "sk": n(1)}, {"pk": s("p1"), "sk": n(1), "zz": s("x")}, {"pk": s("p1"), "zz": n(1), "lsk": s("x")},
                {"pk": s("p1"), "sk": n(1), "lsk": s("x"), "q": s("x")}, {"pk": s("p1"), "sk": n(1), "lsk": n(1)},
                {"pk": s("p1"), "sk": n(1), "lsk": s("")}, {"pk": s(""), "sk": n(1), "lsk": s("x")}, {"pk": s("b"), "sk": n(1), "lsk": s("x")},
                {"pk": s("p1"), "sk": n(1), "lsk": s("l2")}]:
        Q(t=TI, **L, ExclusiveStartKey=esk, cmp="exact")
    for esk in [{"pk": s("a"), "sk": n(1)}, {"pk": s("a"), "sk": n(1), "gpk": s("g1")}, {"pk": s("a"), "sk": n(1), "gpk": s("g1"), "gsk": n(1), "zz": s("q")},
                {"pk": s("a"), "zz": n(1), "gpk": s("g1"), "gsk": n(1)}, {"pk": s("a"), "gpk": s("g1"), "gsk": n(1)},
                {"pk": n(1), "sk": n(1), "gpk": s("g1"), "gsk": n(1)}, {"pk": s(""), "sk": n(1), "gpk": s("g1"), "gsk": n(1)},
                {"pk": s("a"), "sk": n(1), "gpk": s(""), "gsk": n(1)}, {"pk": s("a"), "sk": n(1), "gpk": s("g1"), "gsk": {"NULL": True}},
                {"pk": s("a"), "sk": n(1), "gpk": s("g2"), "gsk": n(1)}, {"pk": s("p1"), "sk": n(7), "gpk": s("g1"), "gsk": n(3)}]:
        Q(t=TI, **G, ExclusiveStartKey=esk, cmp="exact")
    Q(t=TI, IndexName="gsi_keys", KeyConditionExpression="gpk = :p", ExpressionAttributeValues={":p": s("g1")}, Select="COUNT",
      ExclusiveStartKey={"pk": s("p1"), "sk": n(1), "gpk": s("g1")}, cmp="exact")
    Q(t=TI, IndexName="gsi_keys", KeyConditionExpression="gpk = :p", ExpressionAttributeValues={":p": s("g1")}, Select="COUNT",
      ExclusiveStartKey={"pk": s("p1"), "sk": n(1), "gpk": s("g1"), "zz": s("q")})
    # index specific
    GI = dict(IndexName="gsi_inc", KeyConditionExpression="gpk = :p", ExpressionAttributeValues={":p": s("g1")})
    Q(t=TI, **GI, ProjectionExpression="a, c, pk"); Q(t=TI, **GI, ProjectionExpression="zz, c, yy, a, b")
    Q(t=TI, **GI, FilterExpression="c = :p"); Q(t=TI, **GI, FilterExpression="zz = :p AND c = :p OR attribute_exists(b)")
    Q(t=TI, **GI, FilterExpression="c = :p", ProjectionExpression="zz")
    Q(t=TI, **GI, FilterExpression="c = :p", Select="ALL_ATTRIBUTES")
    Q(t=TI, IndexName="lsi_keys", KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("p1")}, FilterExpression="c = :p")
    Q(t=TI, IndexName="lsi_all", KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("p1")}, FilterExpression="lsk = :p")
    Q(t=TI, IndexName="lsi_all", KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("p1")}, FilterExpression="sk = :p", cmp="exact")
    Q(t=TI, IndexName="gsi_all", KeyConditionExpression="gpk = :p", ExpressionAttributeValues={":p": s("g1")}, FilterExpression="pk = :p", cmp="exact")
    Q(t=TI, IndexName="gsi_all", KeyConditionExpression="gpk = :p", ExpressionAttributeValues={":p": s("g1")}, FilterExpression="gpk = :p")
    for kce in ["gpk.x = :p", "gpk = :p AND pk.x = :p", "pk.x = :p AND gpk.x = :p", "gpk = :p AND gsk.x = :p"]:
        Q(t=TI, IndexName="gsi_all", KeyConditionExpression=kce, ExpressionAttributeValues={":p": s("g1")}, ConsistentRead=True)
    Q(t=TI, KeyConditionExpression="pk = :p AND gpk.x = :p", ExpressionAttributeValues={":p": s("a")})
    Q(t=TI, KeyConditionExpression="pk = :p AND lsk.x = :p", ExpressionAttributeValues={":p": s("a")})
    Q(t=TI, IndexName="gsi_all", KeyConditionExpression="gpk = :p", ExpressionAttributeValues={":p": s("g1")}, FilterExpression="pk.x = :p", ProjectionExpression="gpk.y")
    Q(t=TI, IndexName="gsi_all", KeyConditionExpression="gpk = :p", ExpressionAttributeValues={":p": s("g1")}, FilterExpression="gpk.x = :p", ProjectionExpression="pk.y")
    Q(t=TI, IndexName="gsi_all", KeyConditionExpression="gpk = :p", ExpressionAttributeValues={":p": s("g1")}, ProjectionExpression="gsk.x, gpk.y")
    Q(t=TI, IndexName="lsi_all", KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("p1")}, FilterExpression="lsk.x = :p")
    Q(t=TI, IndexName="gsi_all", KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("p1")})
    # no expressions
    Q(FilterExpression="a = :v", ExpressionAttributeValues={":v": s("a"), ":x": s("b")})
    Q(FilterExpression="a = :v", ExpressionAttributeValues={":v": s("a")})
    Q(ExpressionAttributeValues={":v": s("a")}); Q(ExpressionAttributeNames={"#v": "a"})
    Q(ExpressionAttributeNames={"#v": "a"}, ExpressionAttributeValues={":v": s("a")})
    Q(ProjectionExpression="a", ExpressionAttributeValues={":v": s("a")}); Q(ProjectionExpression="a", ExpressionAttributeValues={})
    # legacy
    KCL = {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}}
    Q(KeyConditions=KCL, cmp="exact")
    Q(KeyConditions=KCL, ExpressionAttributeValues={":v": s("a")}); Q(KeyConditions=KCL, ExpressionAttributeNames={"#v": "a"})
    Q(KeyConditions=KCL, FilterExpression="n = :v", ExpressionAttributeValues={":v": n(1)}, cmp="exact")
    Q(KeyConditions=KCL, ProjectionExpression="sk, n", cmp="exact")
    Q(KeyConditions=KCL, ConditionalOperator="OR"); Q(KeyConditions=KCL, ConditionalOperator="FOO")
    Q(KeyConditions=KCL, ConditionalOperator="FOO", QueryFilter={"a": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}})
    Q(KeyConditions=KCL, ConditionalOperator="AND", QueryFilter={"a": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}})
    Q(KeyConditions=KCL, ConditionalOperator="FOO", QueryFilter={"a": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}, "b": {"ComparisonOperator": "NULL"}},
      diff="DynamoDB Local answers 500 InternalFailure; we answer the ConditionalOperator enum ValidationException")
    Q(KeyConditions=KCL, ConditionalOperator="OR", QueryFilter={"n": {"ComparisonOperator": "EQ", "AttributeValueList": [n(1)]}, "t": {"ComparisonOperator": "EQ", "AttributeValueList": [s("t0")]}}, cmp="exact")
    Q(KeyConditions=KCL, QueryFilter={"n": {"ComparisonOperator": "GE", "AttributeValueList": [n(1)]}, "t": {"ComparisonOperator": "EQ", "AttributeValueList": [s("t0")]}}, cmp="exact")
    Q(KeyConditions=KCL, QueryFilter={"sk": {"ComparisonOperator": "EQ", "AttributeValueList": [n(1)]}})
    Q(KeyConditions=KCL, QueryFilter={"a": {"ComparisonOperator": "NE"}}); Q(KeyConditions=KCL, QueryFilter={"a": {"AttributeValueList": [s("a")]}})
    Q(KeyConditions=KCL, AttributesToGet=["a", "a"]); Q(KeyConditions=KCL, AttributesToGet=[], cmp="exact")
    Q(KeyConditions=KCL, AttributesToGet=["sk", "v"], Limit=2, cmp="exact")
    Q(KeyConditions=KCL, AttributesToGet=["a"], Select="ALL_ATTRIBUTES"); Q(KeyConditions=KCL, AttributesToGet=["a"], Select="COUNT")
    Q(KeyConditions=KCL, Select="SPECIFIC_ATTRIBUTES"); Q(KeyConditions=KCL, AttributesToGet=["a"], Select="ALL_PROJECTED_ATTRIBUTES")
    Q(KeyConditions={}); Q(KeyConditions={"pk": {"ComparisonOperator": "NE", "AttributeValueList": [s("a")]}})
    Q(KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [n(1)]}})
    for op, vals in [("IN", [n(1)]), ("BEGINS_WITH", [n(1)]), ("BETWEEN", [n(5), n(1)]), ("GT", [n(5), n(1)]), ("NE", [n(1)]),
                     ("NULL", []), ("NOT_NULL", []), ("CONTAINS", [n(1)]), ("NOT_CONTAINS", [n(1)]), ("EQ", [s("1")]), ("LE", [n(3)]),
                     ("BETWEEN", [n(2), n(4)]), ("GE", [n(9)]), ("LT", [n(2)]), ("EQ", [n(4)])]:
        Q(KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}, "sk": {"ComparisonOperator": op, "AttributeValueList": vals}},
          cmp="exact", diff="DynamoDB Local answers 500 InternalFailure; we answer that the operator is not indexable" if op in ("NE", "CONTAINS", "NOT_CONTAINS") else "")
    Q(KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}, "zz": {"ComparisonOperator": "GT", "AttributeValueList": [n(5)]}})
    Q(KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}, "sk": {"ComparisonOperator": "GT", "AttributeValueList": [n(5)]},
                     "zz": {"ComparisonOperator": "GT", "AttributeValueList": [n(5)]}})
    Q(KeyConditions={"sk": {"ComparisonOperator": "GT", "AttributeValueList": [n(5)]}})
    Q(KeyConditions={"pk": {"ComparisonOperator": "EQ"}}); Q(KeyConditions={"pk": {"AttributeValueList": [s("a")]}})
    Q(KeyConditions={"pk": {"ComparisonOperator": "NE", "AttributeValueList": [s("a")]}, "zz": {"ComparisonOperator": "IN", "AttributeValueList": [n(1)]}})
    Q(KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [n(1)]}, "sk": {"ComparisonOperator": "IN", "AttributeValueList": [n(1)]}})
    Q(KeyConditions={"pk": {"ComparisonOperator": "IN", "AttributeValueList": [s("a")]}, "sk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("1")]}})
    Q(t=TH, KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}, "sk": {"ComparisonOperator": "EQ", "AttributeValueList": [n(1)]}})
    Q(t=TI, IndexName="gsi_keys", KeyConditions={"gpk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("g1")]}}, AttributesToGet=["zz"])
    Q(t=TI, IndexName="gsi_keys", KeyConditions={"gpk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("g1")]}}, QueryFilter={"c": {"ComparisonOperator": "NULL"}})
    Q(t=TI, IndexName="lsi_all", KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("p1")]}}, QueryFilter={"lsk": {"ComparisonOperator": "NULL"}})

def attribute_value_errors():
    """Invalid attribute values against the checks DynamoDB makes first."""
    bad = {"N": "abc"}
    for op, x in [
        ("Query", {"TableName": TC, "KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": bad}, "Limit": 0}),
        ("Query", {"TableName": TC, "KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": bad}, "IndexName": "nope"}),
        ("Query", {"TableName": "nope_table", "KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": bad}}),
        ("Query", {"TableName": "x", "KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": bad}}),
        ("Query", {"TableName": TC, "KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": bad}}),
        ("Query", {"TableName": TC, "KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": bad}, "Select": "FOO"}),
        ("Query", {"TableName": TC, "KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": s("a")},
                   "ExclusiveStartKey": {"pk": bad, "sk": n(1)}, "Limit": 0}),
        ("Query", {"TableName": TC, "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [bad]}}, "Limit": 0}),
        ("Query", {"TableName": TI, "IndexName": "gsi_all", "ConsistentRead": True, "KeyConditionExpression": "gpk = :p", "ExpressionAttributeValues": {":p": bad}}),
        ("Scan", {"TableName": TC, "FilterExpression": "a = :p", "ExpressionAttributeValues": {":p": bad}, "Limit": 0}),
        ("Scan", {"TableName": TC, "FilterExpression": "a = :p", "ExpressionAttributeValues": {":p": bad}, "IndexName": "nope"}),
        ("Scan", {"TableName": TI, "FilterExpression": "a = :p", "ExpressionAttributeValues": {":p": bad}, "IndexName": "gsi_all", "ConsistentRead": True}),
        ("Scan", {"TableName": "nope_table", "FilterExpression": "a = :p", "ExpressionAttributeValues": {":p": bad}}),
        ("Scan", {"TableName": TC, "ExclusiveStartKey": {"pk": bad, "sk": n(1)}, "Segment": 3}),
        ("Scan", {"TableName": TC, "FilterExpression": "a = :p", "ExpressionAttributeValues": {":p": bad}, "Select": "FOO"}),
        ("BatchWriteItem", {"RequestItems": {TW: [{"PutRequest": {"Item": {"pk": s("w%d" % i), "sk": n(1), "x": bad}}} for i in range(26)]}}),
        ("BatchWriteItem", {"RequestItems": {TW: [{"PutRequest": {"Item": {"pk": s("w"), "sk": n(1)}}}, {"PutRequest": {"Item": {"pk": s("w"), "sk": n(1), "x": bad}}}]}}),
        ("BatchWriteItem", {"RequestItems": {"nope_table": [{"PutRequest": {"Item": {"pk": s("w"), "sk": n(1), "x": bad}}}]}}),
        ("BatchGetItem", {"RequestItems": {TC: {"Keys": [{"pk": bad, "sk": n(1)}] * 2}}}),
        ("BatchGetItem", {"RequestItems": {"nope_table": {"Keys": [{"pk": bad, "sk": n(1)}]}}}),
        ("BatchGetItem", {"RequestItems": {TC: {"Keys": [{"pk": s("a"), "sk": n(1)}] * 101}}}),
    ]:
        rec(op, x, "error")
    rec("Query", {"TableName": TC, "KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": s("a")}, "Limit": 2,
                  "ReturnConsumedCapacity": "FOO", "ProjectionExpression": "sk"})
    rec("Scan", {"TableName": TH, "Select": "COUNT", "ReturnConsumedCapacity": "FOO"}, "set")
    rec("BatchGetItem", {"RequestItems": {TC: {"Keys": [{"pk": s("a"), "sk": n(1)}], "ProjectionExpression": "sk"}}, "ReturnConsumedCapacity": "FOO"}, "bget")

def query_data():
    def Q(t=TC, cmp="exact", diff="", **kw):
        x = {"TableName": t}; x.update(kw)
        if x.get("IndexName") == "gsi_keys" and cmp == "exact":
            cmp = "set"  # entries with equal index keys: DynamoDB Local's order is opaque
        rec("Query", x, cmp, diff=diff)
    P = lambda **e: {":p": s("a"), **e}
    for fwd in [True, False]:
        Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues=P(), ScanIndexForward=fwd, ProjectionExpression="sk, n")
        for kce, ev in [("sk = :s", {":s": n(3)}), ("sk < :s", {":s": n(3)}), ("sk <= :s", {":s": n(3)}), ("sk > :s", {":s": n(8)}),
                        ("sk >= :s", {":s": n(8)}), ("sk BETWEEN :s AND :t", {":s": n(2), ":t": n(5)}), (":s < sk", {":s": n(8)}),
                        (":s >= sk", {":s": n(2)}), ("sk = :s", {":s": n(11)}), ("sk BETWEEN :s AND :t", {":s": n(4), ":t": n(4)})]:
            Q(KeyConditionExpression="pk = :p AND " + kce, ExpressionAttributeValues=P(**ev), ScanIndexForward=fwd, ProjectionExpression="sk")
        Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("b")}, ScanIndexForward=fwd)
        for kce, ev in [("sk < :s", {":s": n(0)}), ("sk BETWEEN :s AND :t", {":s": n("-1.5"), ":t": n("1.5")}), ("sk > :s", {":s": n("1e2")}),
                        ("sk >= :s", {":s": n("12345678901234567890")}), ("sk = :s", {":s": n("1.0")}), ("sk = :s", {":s": n("1000")})]:
            Q(KeyConditionExpression="pk = :p AND " + kce, ExpressionAttributeValues={":p": s("b"), **ev}, ScanIndexForward=fwd, ProjectionExpression="w")
        Q(t=TS, KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("p")}, ScanIndexForward=fwd, ProjectionExpression="sk")
        for kce, v in [("begins_with(sk, :s)", s("a")), ("begins_with(sk, :s)", s("ab")), ("begins_with(sk, :s)", s("é")),
                       ("sk > :s", s("b")), ("sk < :s", s("a")), ("sk BETWEEN :s AND :t", s("a")), ("begins_with(sk, :s)", s("zz"))]:
            ev = {":p": s("p"), ":s": v}
            if ":t" in kce:
                ev[":t"] = s("é")
            Q(t=TS, KeyConditionExpression="pk = :p AND " + kce, ExpressionAttributeValues=ev, ScanIndexForward=fwd, ProjectionExpression="sk")
        Q(t=TB, KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("p")}, ScanIndexForward=fwd)
        for kce, v in [("begins_with(sk, :s)", b("AQ==")), ("sk > :s", b("AQ==")), ("sk <= :s", b("AQI=")), ("begins_with(sk, :s)", b("/w=="))]:
            Q(t=TB, KeyConditionExpression="pk = :p AND " + kce, ExpressionAttributeValues={":p": s("p"), ":s": v}, ScanIndexForward=fwd)
    # Limit, filters, Select, capacity
    for lim in [1, 3, 9, 10, 11]:
        Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues=P(), Limit=lim, Select="COUNT", ReturnConsumedCapacity="TOTAL")
    Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues=P(), Limit=2, ScanIndexForward=False, ProjectionExpression="sk")
    Q(KeyConditionExpression="pk = :p", FilterExpression="n = :o", ExpressionAttributeValues=P(**{":o": n(1)}), Limit=5,
      ProjectionExpression="sk, n", ReturnConsumedCapacity="TOTAL", ConsistentRead=True)
    Q(KeyConditionExpression="pk = :p", FilterExpression="n = :o", ExpressionAttributeValues=P(**{":o": n(7)}), Limit=3, ReturnConsumedCapacity="TOTAL")
    Q(KeyConditionExpression="pk = :p", FilterExpression="n = :o", ExpressionAttributeValues=P(**{":o": n(7)}), ReturnConsumedCapacity="INDEXES")
    Q(KeyConditionExpression="pk = :p", FilterExpression="begins_with(t, :t) AND n <> :o", ExpressionAttributeValues=P(**{":o": n(0), ":t": s("t1")}),
      ProjectionExpression="#s, t", ExpressionAttributeNames={"#s": "sk"}, Select="SPECIFIC_ATTRIBUTES")
    Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues=P(), Select="ALL_ATTRIBUTES", Limit=2)
    Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("zz")}, ReturnConsumedCapacity="TOTAL")
    Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("zz")}, ReturnConsumedCapacity="INDEXES", ConsistentRead=True)
    for cr in [False, True]:
        Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues=P(), Select="COUNT", ReturnConsumedCapacity="TOTAL", ConsistentRead=cr)
    # 1 MB pages
    Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("big")}, Select="COUNT", ReturnConsumedCapacity="TOTAL")
    Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("big")}, ProjectionExpression="sk", ScanIndexForward=False)
    Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("big")}, Select="COUNT", ExclusiveStartKey={"pk": s("big"), "sk": n(2)})
    Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("big")}, Select="COUNT", ExclusiveStartKey={"pk": s("big"), "sk": n(5)}, ScanIndexForward=False)
    Q(KeyConditionExpression="pk = :p AND sk <= :s", ExpressionAttributeValues={":p": s("big"), ":s": n(5)}, Select="COUNT")
    Q(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("ex2")}, Select="COUNT", ConsistentRead=True, ReturnConsumedCapacity="TOTAL")
    Q(KeyConditionExpression="pk = :p", FilterExpression="sk = :o", ExpressionAttributeValues={":p": s("ex2"), ":o": n(9)}, Select="COUNT") if False else None
    # indexes
    G = lambda ix, g="g1": dict(IndexName=ix, KeyConditionExpression="gpk = :g", ExpressionAttributeValues={":g": s(g)})
    L = lambda ix, p="p0": dict(IndexName=ix, KeyConditionExpression="pk = :g", ExpressionAttributeValues={":g": s(p)})
    for ix in ["gsi_all", "gsi_keys", "gsi_inc"]:
        for g in ["g0", "g1", "g2"]:
            Q(t=TI, **G(ix, g), ReturnConsumedCapacity="INDEXES")
        Q(t=TI, **G(ix), Limit=1, ScanIndexForward=False)
        Q(t=TI, **G(ix), Select="COUNT", ReturnConsumedCapacity="TOTAL")
    Q(t=TI, IndexName="gsi_all", KeyConditionExpression="gpk = :g AND gsk > :k", ExpressionAttributeValues={":g": s("g1"), ":k": n(3)})
    Q(t=TI, IndexName="gsi_inc", KeyConditionExpression="gpk = :g AND gsk BETWEEN :k AND :l", ExpressionAttributeValues={":g": s("g1"), ":k": n(3), ":l": n(9)}, ScanIndexForward=False)
    Q(t=TI, **G("gsi_all"), ProjectionExpression="a, pk", Limit=1, ReturnConsumedCapacity="INDEXES")
    Q(t=TI, **G("gsi_inc"), ProjectionExpression="a, gsk", FilterExpression="a <> :g")
    Q(t=TI, **G("gsi_all"), Select="ALL_ATTRIBUTES")
    Q(t=TI, **G("gsi_all"), Select="ALL_PROJECTED_ATTRIBUTES")
    for ix in ["lsi_all", "lsi_keys"]:
        for p in ["p0", "p1"]:
            Q(t=TI, **L(ix, p), ReturnConsumedCapacity="INDEXES")
            Q(t=TI, **L(ix, p), ReturnConsumedCapacity="INDEXES", ScanIndexForward=False, Limit=2)
        Q(t=TI, **L(ix), Select="ALL_ATTRIBUTES", ReturnConsumedCapacity="INDEXES")
        Q(t=TI, **L(ix), ProjectionExpression="c", ReturnConsumedCapacity="INDEXES")
        Q(t=TI, **L(ix), ProjectionExpression="lsk, sk", ReturnConsumedCapacity="INDEXES", ConsistentRead=True,
          diff="" if ix == "lsi_all" else "DynamoDB Local charges a base item fetch for any ProjectionExpression on a KEYS_ONLY LSI; we only fetch when an attribute is not projected")
        Q(t=TI, IndexName=ix, KeyConditionExpression="pk = :g AND lsk > :l", ExpressionAttributeValues={":g": s("p1"), ":l": s("l1")})
        Q(t=TI, IndexName=ix, KeyConditionExpression="pk = :g AND begins_with(lsk, :l)", ExpressionAttributeValues={":g": s("p0"), ":l": s("l")}, Select="COUNT")
    Q(t=TI, KeyConditionExpression="pk = :g", ExpressionAttributeValues={":g": s("p0")}, ReturnConsumedCapacity="INDEXES")

def query_drains():
    def D(t=TC, **kw):
        x = {"TableName": t}; x.update(kw); drain("Query", x, "qdrain")
    D(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("a")}, Limit=3, ProjectionExpression="sk")
    D(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("a")}, Limit=4, ScanIndexForward=False, ReturnConsumedCapacity="TOTAL")
    D(KeyConditionExpression="pk = :p AND sk BETWEEN :s AND :t", ExpressionAttributeValues={":p": s("a"), ":s": n(2), ":t": n(8)}, Limit=2, Select="COUNT")
    D(KeyConditionExpression="pk = :p", FilterExpression="n = :o", ExpressionAttributeValues={":p": s("a"), ":o": n(2)}, Limit=3)
    D(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("big")}, ProjectionExpression="sk", ReturnConsumedCapacity="TOTAL")
    D(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("big")}, ProjectionExpression="sk", ScanIndexForward=False)
    D(KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("ex2")}, Select="COUNT")
    D(t=TS, KeyConditionExpression="pk = :p", ExpressionAttributeValues={":p": s("p")}, Limit=4)
    D(t=TI, IndexName="gsi_all", KeyConditionExpression="gpk = :g", ExpressionAttributeValues={":g": s("g1")}, Limit=1)
    drain("Query", {"TableName": TI, "IndexName": "gsi_keys", "KeyConditionExpression": "gpk = :g", "ExpressionAttributeValues": {":g": s("g2")},
                    "Limit": 1, "ScanIndexForward": False}, "sdrain")
    D(t=TI, IndexName="lsi_keys", KeyConditionExpression="pk = :g", ExpressionAttributeValues={":g": s("p0")}, Limit=2)
    D(t=TI, IndexName="lsi_all", KeyConditionExpression="pk = :g", ExpressionAttributeValues={":g": s("p1")}, Limit=1, ScanIndexForward=False)
    D(KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}, "sk": {"ComparisonOperator": "GT", "AttributeValueList": [n(4)]}},
      Limit=2, AttributesToGet=["sk"])

def scan_errors():
    def S(t=TC, cmp="error", **kw):
        x = {"TableName": t}; x.update(kw); rec("Scan", x, cmp)
    S(Segment=0); S(TotalSegments=2); S(Segment=2, TotalSegments=2); S(Segment=-1, TotalSegments=2); S(Segment=0, TotalSegments=0)
    S(Segment=0, TotalSegments=1000001); S(Segment=1000000, TotalSegments=1000000); S(Segment=1000001, TotalSegments=1000001)
    S(Segment=5, TotalSegments=1000001); S(Segment=0, TotalSegments=-1); S(Segment=3, TotalSegments=2, Limit=0)
    S(Segment=0, TotalSegments=1000000, Select="COUNT", cmp="counts"); S(Segment=999999, TotalSegments=1000000, Select="COUNT", cmp="counts")
    S(Limit=0); S(Select="FOO"); S(Select="SPECIFIC_ATTRIBUTES"); S(Select="ALL_PROJECTED_ATTRIBUTES")
    S(Select="ALL_ATTRIBUTES", ProjectionExpression="a"); S(ProjectionExpression="pk.x", Select="COUNT"); S(ProjectionExpression="pk.x")
    S(FilterExpression="pk.x = :p", ExpressionAttributeValues={":p": s("a")})
    S(ConsistentRead=True, IndexName="gsi_all", t=TI); S(Select="ALL_ATTRIBUTES", IndexName="gsi_keys", t=TI)
    S(ProjectionExpression="zz", IndexName="gsi_keys", t=TI); S(ProjectionExpression="zz, c, yy, a, b", IndexName="gsi_inc", t=TI)
    S(ProjectionExpression="gpk.x", IndexName="gsi_keys", t=TI)
    S(FilterExpression="gpk.x = :p", ExpressionAttributeValues={":p": s("a")}, IndexName="gsi_keys", t=TI)
    S(FilterExpression="c = :p", ExpressionAttributeValues={":p": s("a")}, IndexName="gsi_inc", t=TI, Select="COUNT", cmp="counts")
    for esk in [{"pk": s("a")}, {}, {"pk": s("a"), "sk": s("1")}, {"pk": s("a"), "zz": n(1)}, {"pk": s(""), "sk": n(1)}]:
        S(ExclusiveStartKey=esk)
    S(t=TH, ExclusiveStartKey={"pk": s("a"), "sk": n(1)}); S(t=TH, ExclusiveStartKey={"pk": s("")}); S(t=TH, ExclusiveStartKey={"pk": n(1)})
    S(t=TI, IndexName="lsi_all", ExclusiveStartKey={"pk": s("a"), "sk": n(1)}); S(t=TI, IndexName="gsi_all", ExclusiveStartKey={"pk": s("a"), "sk": n(1)})
    S(t=TI, IndexName="gsi_keys", ExclusiveStartKey={"pk": s("a"), "sk": n(1), "gpk": s("x"), "gsk": n(2)})
    S(ScanFilter={"a": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}}, FilterExpression="a = :v", ExpressionAttributeValues={":v": s("a")})
    S(ScanFilter={"a": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}}, ProjectionExpression="a")
    S(AttributesToGet=["a"], ProjectionExpression="a")
    S(AttributesToGet=["a"], FilterExpression="a = :v", ProjectionExpression="b", ExpressionAttributeValues={":v": s("a")}, ConditionalOperator="OR",
      ScanFilter={"a": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}})
    S(ExpressionAttributeValues={":v": s("a")}); S(ProjectionExpression="a", ExpressionAttributeValues={":v": s("a")})
    S(ExpressionAttributeNames={"#v": "a"}); S(t=TH, ProjectionExpression="#v", ExpressionAttributeNames={"#v": "s"}, cmp="set")
    S(t=TH, ExpressionAttributeNames={}, cmp="set"); S(t=TH, ExpressionAttributeValues={}, Select="COUNT", cmp="set")
    S(ScanFilter={"a": {"ComparisonOperator": "EQ", "AttributeValueList": [s("a")]}}, ConditionalOperator="AND")
    S(ConditionalOperator="AND"); S(AttributesToGet=["a", "a"])

def scan_data():
    def S(t=TH, cmp="set", **kw):
        x = {"TableName": t}; x.update(kw); rec("Scan", x, cmp)
    S(); S(ReturnConsumedCapacity="TOTAL"); S(ReturnConsumedCapacity="INDEXES", ConsistentRead=True)
    S(Select="COUNT", ReturnConsumedCapacity="TOTAL")
    S(FilterExpression="odd = :t AND n > :n", ExpressionAttributeValues={":t": {"BOOL": True}, ":n": n(10)}, ProjectionExpression="pk, n")
    S(FilterExpression="attribute_exists(m.l[1])", ProjectionExpression="m.x, pk")
    S(FilterExpression="pk = :p", ExpressionAttributeValues={":p": s("h03")})
    S(ScanFilter={"s": {"ComparisonOperator": "IN", "AttributeValueList": [s("v1"), s("v2")]}, "n": {"ComparisonOperator": "LT", "AttributeValueList": [n(20)]}},
      ConditionalOperator="AND", AttributesToGet=["pk", "s"])
    S(ScanFilter={"s": {"ComparisonOperator": "EQ", "AttributeValueList": [s("v1")]}, "n": {"ComparisonOperator": "LT", "AttributeValueList": [n(3)]}},
      ConditionalOperator="OR", Select="COUNT")
    S(ScanFilter={"m": {"ComparisonOperator": "NOT_NULL"}}, Select="COUNT")
    S(Limit=7, Select="COUNT", cmp="counts"); S(Limit=30, Select="COUNT", cmp="counts"); S(Limit=31, Select="COUNT", cmp="counts")
    drain("Scan", {"TableName": TC, "Select": "COUNT"}, "sdrain")
    S(t=TI, IndexName="gsi_all"); S(t=TI, IndexName="gsi_keys"); S(t=TI, IndexName="gsi_inc", ProjectionExpression="a, gpk")
    S(t=TI, IndexName="lsi_keys"); S(t=TI, IndexName="lsi_keys", Select="ALL_ATTRIBUTES"); S(t=TI, IndexName="lsi_all", Select="COUNT")
    S(t=TI, IndexName="gsi_keys", FilterExpression="a = :a", ExpressionAttributeValues={":a": s("A1")})

def scan_drains():
    def D(t=TH, **kw):
        x = {"TableName": t}; x.update(kw); drain("Scan", x, "sdrain")
    D(Limit=7); D(Limit=4, FilterExpression="odd = :t", ExpressionAttributeValues={":t": {"BOOL": True}}, ProjectionExpression="pk")
    D(t=TC, ProjectionExpression="pk, sk"); D(t=TC, Limit=5, Select="COUNT")
    D(t=TI, IndexName="gsi_all", Limit=2); D(t=TI, IndexName="lsi_keys", Limit=3); D(t=TI, IndexName="gsi_inc")
    for total in [1, 2, 3, 7]:
        segdrain({"TableName": TH, "Limit": 5}, total)
    segdrain({"TableName": TI, "IndexName": "gsi_keys"}, 4)
    segdrain({"TableName": TC, "Select": "COUNT"}, 3)
    segdrain({"TableName": TI, "IndexName": "lsi_all", "ProjectionExpression": "pk, sk, lsk"}, 2)

def batch_cases():
    K = lambda p, sk: {"pk": s(p), "sk": n(sk)}
    def BG(ri, cmp="bget", **kw):
        x = {"RequestItems": ri}; x.update(kw); rec("BatchGetItem", x, cmp)
    rec("BatchGetItem", {}, "error"); BG({}, "error"); BG({TC: {}}, "error"); BG({TC: {"Keys": []}}, "error")
    BG({TC: {"Keys": [K("a", 1), K("a", 1)]}}, "error")
    BG({TC: {"Keys": [K("a", i) for i in range(101)]}}, "error")
    BG({TC: {"Keys": [K("a", i) for i in range(60)]}, TH: {"Keys": [{"pk": s("h%02d" % i)} for i in range(41)]}}, "error")
    BG({"nope_table": {"Keys": [K("a", 1)]}}, "error"); BG({"x": {"Keys": [K("a", 1)]}}, "error")
    BG({"nope_table": {"Keys": []}}, "error"); BG({TC: {"Keys": [K("a", 1), K("a", 1)]}, "nope_table": {"Keys": [K("a", 1)]}}, "error")
    BG({TC: {"Keys": [K("a", 1)]}, "nope_table": {"Keys": [K("a", 1)]}}, "error")
    BG({TC: {"Keys": [{"pk": s("a")}]}}, "error"); BG({TC: {"Keys": [{"pk": s("a"), "sk": s("1")}]}}, "error")
    BG({TC: {"Keys": [{"pk": s("a"), "sk": n(1), "x": n(1)}]}}, "error"); BG({TC: {"Keys": [{"pk": s(""), "sk": n(1)}]}}, "error")
    BG({TC: {"Keys": [K("a", 1)], "ProjectionExpression": "sk, v", "AttributesToGet": ["a"]}}, "error")
    BG({TC: {"Keys": [K("a", 1)], "ProjectionExpression": "#s", "ExpressionAttributeNames": {"#s": "sk", "#t": "t"}}}, "error")
    BG({TC: {"Keys": [K("a", 1)], "ExpressionAttributeNames": {"#s": "sk"}}}, "error")
    BG({TC: {"Keys": [K("a", 1)], "ProjectionExpression": "sk.x"}}, "error")
    BG({TC: {"Keys": [K("a", 1), {"pk": s("a")}], "ProjectionExpression": "sk.x"}}, "error")
    BG({TC: {"Keys": [K("a", 1), K("a", 1)], "ProjectionExpression": "sk.x"}}, "error")
    BG({TC: {"Keys": [K("a", 1)], "AttributesToGet": ["sk"]}})
    BG({TC: {"Keys": [K("a", 1), K("a", 2), K("zz", 1)], "ProjectionExpression": "sk", "ConsistentRead": True}, TH: {"Keys": [{"pk": s("nope")}]}},
       ReturnConsumedCapacity="INDEXES")
    BG({TC: {"Keys": [K("a", i) for i in range(1, 11)] + [K("b", 1), K("b", "1.5")]}, TH: {"Keys": [{"pk": s("h%02d" % i)} for i in range(25)]},
        TS: {"Keys": [{"pk": s("p"), "sk": s("a")}], "ProjectionExpression": "x"}}, ReturnConsumedCapacity="TOTAL")
    BG({TC: {"Keys": [K("zz", 1)]}}, ReturnConsumedCapacity="TOTAL")
    BG({TG: {"Keys": [{"pk": s("k%02d" % i)} for i in range(45)], "ProjectionExpression": "pk"}}, ReturnConsumedCapacity="TOTAL")
    BG({TG: {"Keys": [{"pk": s("k%02d" % i)} for i in range(45)]}}, "bget_big")

    P = lambda it: {"PutRequest": {"Item": it}}
    D = lambda k: {"DeleteRequest": {"Key": k}}
    def BW(ri, cmp="bwrite", **kw):
        x = {"RequestItems": ri}; x.update(kw); rec("BatchWriteItem", x, cmp)
    rec("BatchWriteItem", {}, "error"); BW({}, "error"); BW({TW: []}, "error"); BW({TW: [{}]}, "error")
    BW({TW: [{"PutRequest": {}}]}, "error"); BW({TW: [{"DeleteRequest": {}}]}, "error")
    BW({TW: [{"PutRequest": {"Item": K("w", 1)}, "DeleteRequest": {"Key": K("w", 1)}}]}, "error")
    BW({TW: [P(K("w", 1)), P(K("w", 1))]}, "error"); BW({TW: [P(K("w", 1)), D(K("w", 1))]}, "error")
    BW({TW: [D(K("w", 1)), D(K("w", 1))]}, "error"); BW({TW: [P(dict(K("w", 1), a=s("x"))), P(dict(K("w", 1), a=s("y")))]}, "error")
    BW({TW: [P(K("w", i)) for i in range(26)]}, "error")
    BW({TW: [P(K("w", i)) for i in range(13)], TH: [P({"pk": s(str(i))}) for i in range(13)]}, "error")
    BW({"nope_table": [P(K("w", 1))]}, "error"); BW({"x": [P(K("w", 1))]}, "error"); BW({"nope_table": []}, "error")
    BW({TW: [P({"pk": s("w")})]}, "error"); BW({TW: [P({"pk": s("w"), "sk": s("1")})]}, "error"); BW({TW: [P({})]}, "error")
    BW({TW: [D({"pk": s("w")})]}, "error"); BW({TW: [D({"pk": s("w"), "sk": s("1")})]}, "error")
    BW({TW: [D(dict(K("w", 1), x=s("1")))]}, "error"); BW({TW: [P({"pk": s(""), "sk": n(1)})]}, "error")
    BW({TW: [D({"pk": s(""), "sk": n(1)})]}, "error"); BW({TW: [P(dict(K("w", 1), x=s("a" * 409600)))]}, "error")
    BW({TI: [P(dict(K("w", 1), gpk=n(1)))]}, "error"); BW({TI: [P(dict(K("w", 1), lsk=s("")))]}, "error")
    BW({TW: [P(K("w", 1))], "nope_table": [P(K("w", 1))]}, "error")
    BW({TW: [P({"pk": s("w")}), P(K("w", 1)), P(K("w", 1))]}, "error"); BW({TW: [P(K("w", 1)), P(K("w", 1)), P({"pk": s("w")})]}, "error")
    BW({TW: [P(K("w", i)) for i in range(26)], "nope_table": [P(K("w", 1))]}, "error")
    BW({TW: [P(K("w", 1)), P(K("w", 1))], "nope_table": [P(K("w", 1))]}, "error")
    BW({"nope_table": [P(K("w", 1))], TW: [P(K("w", 1)), P(K("w", 1))]}, "error")
    BW({TW: [P(dict(K("w", i), v=s("v%d" % i))) for i in range(25)]}, ReturnConsumedCapacity="TOTAL")
    BW({TW: [D(K("w", i)) for i in range(3)] + [P(K("w", 30)), P(dict(K("w", 4), v=s("x" * 5000)))]}, ReturnConsumedCapacity="INDEXES",
       ReturnItemCollectionMetrics="SIZE")
    BW({TW: [P(dict(K("big", i), v=s("q" * 390000))) for i in range(25)]}, ReturnConsumedCapacity="TOTAL")
    BW({TW: [D(K("big", i)) for i in range(20)], TH: [P({"pk": s("bw1")}), D({"pk": s("h29")})]}, ReturnConsumedCapacity="TOTAL")
    BW({TW: [P(K("w", 1))]}, ReturnItemCollectionMetrics="FOO"); BW({TW: [P(K("w", 2))]}, ReturnConsumedCapacity="FOO")
    BW({TW: [P(dict(K("w", 7), x=s("")))]})
    drain("Scan", {"TableName": TW, "ProjectionExpression": "pk, sk, v, x"}, "sdrain")
    drain("Scan", {"TableName": TH, "Select": "COUNT"}, "sdrain")

def main():
    setup_reqs = setup()
    query_pairs(); scan_pairs(); query_errors(); attribute_value_errors(); query_data(); query_drains()
    scan_errors(); scan_data(); scan_drains(); batch_cases()
    with open(os.path.join(HERE, "oracle_read.json"), "w") as f:
        json.dump({"setup": setup_reqs, "cases": CASES}, f, ensure_ascii=False, indent=0)
    print(len(setup_reqs), "setup requests,", len(CASES), "cases")

if __name__ == "__main__":
    main()
