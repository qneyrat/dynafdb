"""Records DynamoDB Local's answers on secondary indexes into oracle.json,
replayed by oracle_test.go:

  validate  index key checks of PutItem and UpdateItem (type, empty value,
            size, order between indexes and attributes)
  reads     validation of Query and Scan on an index (ConsistentRead,
            Select, projection and filter attributes, unknown index)
  writes    a random sequence of PutItem, UpdateItem and DeleteItem on a
            table with five indexes, with ConsumedCapacity INDEXES, then a
            Scan of every index (the entries and their projections)

Run against DynamoDB Local on :8001:
  ~/Dev/perso/dynafdb-tools/.venv/bin/python gen_oracle.py
"""
import json, random, uuid, requests

URL = "http://localhost:8001"
H = {"Content-Type": "application/x-amz-json-1.0",
     "Authorization": "AWS4-HMAC-SHA256 Credential=x/20261221/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-date;x-amz-target, Signature=00",
     "X-Amz-Date": "20261221T000000Z"}


def call(op, body):
    h = dict(H)
    h["X-Amz-Target"] = "DynamoDB_20120810." + op
    r = requests.post(URL, data=json.dumps(body), headers=h)
    return r.status_code, r.json()


def outcome(st, j):
    if st == 200:
        return {"status": 200}
    return {"status": st, "type": j.get("__type", "").split("#")[-1], "message": j.get("message", j.get("Message"))}


R = uuid.uuid4().hex[:6]
S = lambda n: {"AttributeName": n, "AttributeType": "S"}
B = lambda n: {"AttributeName": n, "AttributeType": "B"}
N = lambda n: {"AttributeName": n, "AttributeType": "N"}
HK = lambda n: {"AttributeName": n, "KeyType": "HASH"}
RK = lambda n: {"AttributeName": n, "KeyType": "RANGE"}
TKS = [HK("pk"), RK("sk")]


def lsi(name, attr, proj="ALL", nonkey=None):
    p = {"ProjectionType": proj}
    if nonkey:
        p["NonKeyAttributes"] = nonkey
    return {"IndexName": name, "KeySchema": [HK("pk"), RK(attr)], "Projection": p}


def gsi(name, hk, rk=None, proj="ALL", nonkey=None):
    p = {"ProjectionType": proj}
    if nonkey:
        p["NonKeyAttributes"] = nonkey
    ks = [HK(hk)] + ([RK(rk)] if rk else [])
    return {"IndexName": name, "KeySchema": ks, "Projection": p}


def table(name, defs, lsis=(), gsis=()):
    req = {"TableName": name, "KeySchema": TKS, "AttributeDefinitions": [S("pk"), S("sk")] + defs, "BillingMode": "PAY_PER_REQUEST"}
    if lsis:
        req["LocalSecondaryIndexes"] = list(lsis)
    if gsis:
        req["GlobalSecondaryIndexes"] = list(gsis)
    st, j = call("CreateTable", req)
    assert st == 200, j
    return req


out = {"tables": {}, "validate": [], "reads": [], "writes": [], "scans": []}

# --- validate -------------------------------------------------------------
big, mid = "x" * 2049, "x" * 1025
V1 = "ixv1_" + R
out["tables"][V1] = table(V1, [S("l"), S("g"), B("h"), N("n")], [lsi("lall", "l")],
                          [gsi("gzz", "g", "h", "KEYS_ONLY"), gsi("gaa", "h", "g"), gsi("gnn", "n")])
V2 = "ixv2_" + R
out["tables"][V2] = table(V2, [S("l1"), S("l2"), S("a"), S("b")], [lsi("lone", "l1"), lsi("ltwo", "l2")],
                          [gsi("gaa", "a", proj="KEYS_ONLY"), gsi("gbb", "b")])
V3 = "ixv3_" + R
LN, GN = ["lone", "lthree", "ltwo"], ["gone", "gthree", "gtwo"]
out["tables"][V3] = table(V3, [S("x" + n) for n in LN + GN], [lsi(n, "x" + n) for n in LN], [gsi(n, "x" + n) for n in GN])
cases = {
    V1: [("g empty", {"g": {"S": ""}}), ("h empty", {"h": {"B": ""}}), ("g empty h empty", {"g": {"S": ""}, "h": {"B": ""}}),
         ("g wrong", {"g": {"N": "1"}}), ("g BOOL", {"g": {"BOOL": True}}), ("g L", {"g": {"L": []}}),
         ("l wrong, g big", {"l": {"N": "1"}, "g": {"S": big}}), ("g big, l wrong", {"g": {"S": big}, "l": {"N": "1"}}),
         ("g empty, l wrong", {"g": {"S": ""}, "l": {"N": "1"}}), ("g 1025", {"g": {"S": mid}}), ("g 1024", {"g": {"S": "x" * 1024}}),
         ("g 2048 h", {"g": {"S": "x" * 1024}, "h": {"B": "eHh4"}}), ("n 38 digits", {"n": {"N": "1" + "0" * 37}}),
         ("l 1024", {"l": {"S": "x" * 1024}}), ("l 1025", {"l": {"S": mid}}), ("g wrong, l big", {"g": {"N": "1"}, "l": {"S": mid}}),
         ("g empty, n wrong", {"g": {"S": ""}, "n": {"S": "1"}}), ("l empty", {"l": {"S": ""}}), ("l BOOL", {"l": {"BOOL": True}})],
    V2: [("a wrong, b empty", {"a": {"N": "1"}, "b": {"S": ""}}), ("b empty, a wrong", {"b": {"S": ""}, "a": {"N": "1"}}),
         ("a big, b empty", {"a": {"S": big}, "b": {"S": ""}}), ("b wrong, a empty", {"b": {"N": "1"}, "a": {"S": ""}}),
         ("a BOOL, b empty", {"a": {"BOOL": True}, "b": {"S": ""}}), ("b BOOL, a wrong", {"b": {"BOOL": True}, "a": {"N": "1"}}),
         ("l1 wrong, l2 empty", {"l1": {"N": "1"}, "l2": {"S": ""}}), ("l2 wrong, l1 empty", {"l2": {"N": "1"}, "l1": {"S": ""}}),
         ("l1 empty, a wrong", {"l1": {"S": ""}, "a": {"N": "1"}}), ("l2 big, l1 wrong", {"l2": {"S": mid}, "l1": {"N": "1"}}),
         ("l1 BOOL, a empty", {"l1": {"BOOL": True}, "a": {"S": ""}}), ("a NULL", {"a": {"NULL": True}}), ("a SS", {"a": {"SS": ["x"]}})],
    V3: [("all LSI empty", {"x" + n: {"S": ""} for n in LN}), ("all GSI empty", {"x" + n: {"S": ""} for n in GN})]
         + [("%s empty, other LSIs wrong" % e, {"x" + n: ({"S": ""} if n == e else {"N": "1"}) for n in LN}) for e in LN]
         + [("%s empty, other GSIs wrong" % e, {"x" + n: ({"S": ""} if n == e else {"N": "1"}) for n in GN}) for e in GN],
}
K = {"pk": {"S": "k"}, "sk": {"S": "s"}}
for tname, cs in cases.items():
    for label, extra in cs:
        req = {"TableName": tname, "Item": dict(K, **extra)}
        out["validate"].append(dict({"table": tname, "name": label, "op": "PutItem", "request": req}, **outcome(*call("PutItem", req))))
        req = {"TableName": tname, "Key": K, "UpdateExpression": "SET " + ", ".join("%s = :%s" % (a, a) for a in extra),
               "ExpressionAttributeValues": {":" + a: v for a, v in extra.items()}}
        out["validate"].append(dict({"table": tname, "name": label, "op": "UpdateItem", "request": req}, **outcome(*call("UpdateItem", req))))
        call("DeleteItem", {"TableName": tname, "Key": K})

# --- reads ----------------------------------------------------------------
RT = "ixr_" + R
out["tables"][RT] = table(RT, [S("l"), S("g")],
                          [lsi("lkeys", "l", "KEYS_ONLY"), lsi("linc", "l", "INCLUDE", ["v"])],
                          [gsi("gkeys", "g", proj="KEYS_ONLY"), gsi("ginc", "g", "l", "INCLUDE", ["zeta", "alpha"]), gsi("gall", "g")])
G = {"KeyConditionExpression": "g = :g", "ExpressionAttributeValues": {":g": {"S": "G"}}}
P = {"KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": {"S": "p"}}}
reads = [
    ("Query", "consistent gsi", dict(G, IndexName="gkeys", ConsistentRead=True)),
    ("Scan", "consistent gsi scan", dict(IndexName="gall", ConsistentRead=True)),
    ("Query", "consistent lsi", dict(P, IndexName="lkeys", ConsistentRead=True)),
    ("Query", "select all gsi keys", dict(G, IndexName="gkeys", Select="ALL_ATTRIBUTES")),
    ("Scan", "select all gsi inc scan", dict(IndexName="ginc", Select="ALL_ATTRIBUTES")),
    ("Query", "select all gsi all", dict(G, IndexName="gall", Select="ALL_ATTRIBUTES")),
    ("Query", "select all lsi keys", dict(P, IndexName="lkeys", Select="ALL_ATTRIBUTES")),
    ("Query", "projection missing", dict(G, IndexName="gkeys", ProjectionExpression="w, v, pk")),
    ("Query", "projection order", dict(G, IndexName="gkeys", ProjectionExpression="zeta, alpha, mid, b, aa, Zed")),
    ("Query", "projection nested", dict(G, IndexName="ginc", ProjectionExpression="w[0], x.y, zeta.a")),
    ("Query", "projection included", dict(G, IndexName="ginc", ProjectionExpression="zeta, alpha, g, pk, sk, l")),
    ("Scan", "projection missing scan", dict(IndexName="gkeys", ProjectionExpression="w")),
    ("Query", "projection lsi missing", dict(P, IndexName="lkeys", ProjectionExpression="w")),
    ("Query", "filter order", dict(G, IndexName="gkeys", FilterExpression="zeta = :g AND alpha = :g AND mid = :g AND b = :g AND aa = :g")),
    ("Query", "filter included", dict(G, IndexName="ginc", FilterExpression="zeta = :g")),
    ("Query", "filter lsi", dict(P, IndexName="lkeys", FilterExpression="g = :p")),
    ("Query", "filter size arg", dict(G, IndexName="ginc", FilterExpression="size(w) > :g OR attribute_exists(zeta.q)")),
    ("Scan", "filter scan", dict(IndexName="gkeys", FilterExpression="zeta = :z", ExpressionAttributeValues={":z": {"S": "x"}})),
    ("Query", "projection and filter", dict(G, IndexName="gkeys", ProjectionExpression="zeta", FilterExpression="alpha = :g")),
    ("Query", "consistent and projection", dict(G, IndexName="gkeys", ConsistentRead=True, ProjectionExpression="zeta")),
    ("Query", "consistent and filter", dict(G, IndexName="gkeys", ConsistentRead=True, FilterExpression="alpha = :g")),
    ("Query", "select all and filter", dict(G, IndexName="gkeys", Select="ALL_ATTRIBUTES", FilterExpression="alpha = :g")),
    ("Query", "consistent and select all", dict(G, IndexName="gkeys", ConsistentRead=True, Select="ALL_ATTRIBUTES")),
    ("Query", "unknown index", dict(G, IndexName="nope")),
    ("Scan", "unknown index scan", dict(IndexName="nope")),
]
for op, label, body in reads:
    body = dict(body, TableName=RT)
    out["reads"].append(dict({"table": RT, "name": label, "op": op, "request": body}, **outcome(*call(op, body))))

# --- writes ---------------------------------------------------------------
WT = "ixw_" + R
out["tables"][WT] = table(WT, [S("g"), S("h"), S("l"), N("n")],
                          [lsi("lall", "l"), lsi("lkeys", "n", "KEYS_ONLY")],
                          [gsi("gall", "g"), gsi("gkeys", "h", "n", "KEYS_ONLY"), gsi("ginc", "g", "l", "INCLUDE", ["v"])])
rnd = random.Random(7)


def rand_item(key):
    it = dict(key)
    for a in ("g", "h", "l"):
        if rnd.random() < 0.7:
            it[a] = {"S": rnd.choice(["A", "B", "C" * rnd.choice([1, 300, 1000])])}
    if rnd.random() < 0.6:
        it["n"] = {"N": str(rnd.choice([1, 2, 30, 1.5]))}
    for a in ("v", "w"):
        if rnd.random() < 0.7:
            it[a] = {"S": "x" * rnd.choice([1, 10, 900, 1000, 1100, 2500, 5000])}
    return it


for i in range(40):
    key = {"pk": {"S": "p%d" % (i % 7)}, "sk": {"S": "s%02d" % i}}
    exists = False
    for step in range(rnd.choice([1, 3, 5])):
        op = rnd.choice(["PutItem", "PutItem", "UpdateItem", "UpdateItem", "DeleteItem"]) if exists else rnd.choice(["PutItem", "UpdateItem"])
        if op == "PutItem":
            body = {"Item": rand_item(key)}
        elif op == "DeleteItem":
            body = {"Key": key}
        else:
            sets, rems, vals = [], [], {}
            for a in ("g", "h", "l", "n", "v", "w"):
                r = rnd.random()
                if r < 0.3:
                    val = {"N": str(rnd.choice([1, 7]))} if a == "n" else {"S": rnd.choice(["A", "B", "Z" * rnd.choice([1, 800, 1020])])}
                    sets.append("%s = :%s" % (a, a))
                    vals[":" + a] = val
                elif r < 0.45:
                    rems.append(a)
            if not sets and not rems:
                sets.append("w = :w")
                vals[":w"] = {"S": "w"}
            expr = ("SET " + ", ".join(sets) if sets else "") + (" REMOVE " + ", ".join(rems) if rems else "")
            body = {"Key": key, "UpdateExpression": expr.strip()}
            if vals:
                body["ExpressionAttributeValues"] = vals
        body = dict(body, TableName=WT, ReturnConsumedCapacity="INDEXES")
        st, j = call(op, body)
        assert st == 200, j
        out["writes"].append({"op": op, "request": body, "consumed": j.get("ConsumedCapacity")})
        exists = op != "DeleteItem"

for ix in ("lall", "lkeys", "gall", "gkeys", "ginc"):
    items, start = [], None
    while True:
        body = {"TableName": WT, "IndexName": ix}
        if start:
            body["ExclusiveStartKey"] = start
        st, j = call("Scan", body)
        assert st == 200, j
        items += j["Items"]
        start = j.get("LastEvaluatedKey")
        if not start:
            break
    out["scans"].append({"index": ix, "items": items})

for name in out["tables"]:
    call("DeleteTable", {"TableName": name})
# Table names carry a random suffix: store them without it.
s = json.dumps(out, indent=1, sort_keys=True).replace("_" + R, "")
open("oracle.json", "w").write(s + "\n")
print(len(out["validate"]), len(out["reads"]), len(out["writes"]), [len(x["items"]) for x in out["scans"]])
