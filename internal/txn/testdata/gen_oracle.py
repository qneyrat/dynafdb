"""Records TransactWriteItems and TransactGetItems requests on DynamoDB Local
(http://localhost:8001) and writes oracle_txn.json, replayed in order by
internal/server/transact_test.go against dynafdb.

Run: ~/Dev/perso/dynafdb-tools/.venv/bin/python internal/txn/testdata/gen_oracle.py

Tables (recreated empty first): txn_a (pk S), txn_b (pk S, sk N),
txn_l (pk S, sk S, LSI lix on l). Tokens get a random suffix so that the
script can be rerun within DynamoDB's 10 minute token window.

A case has "request" (a JSON object) or "raw" (the exact body, when member
order matters). Long runs of one character are stored as
{"__repeat__": [c, n]}. "quirk" marks an answer of DynamoDB Local that
dynafdb does not reproduce (see internal/txn/doc.go); the test then checks
that the answers still differ in the documented way.
"""
import json, os, sys, time, uuid
import requests

URL = "http://localhost:8001"
H = {"Content-Type": "application/x-amz-json-1.0",
     "Authorization": "AWS4-HMAC-SHA256 Credential=x/20261221/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-date;x-amz-target, Signature=00",
     "X-Amz-Date": "20261221T000000Z"}
R = uuid.uuid4().hex[:8]
cases = []


def post(op, data):
    h = dict(H)
    h["X-Amz-Target"] = "DynamoDB_20120810." + op
    r = requests.post(URL, data=data.encode() if isinstance(data, str) else data, headers=h)
    try:
        j = r.json()
    except Exception:
        j = {"raw": r.text}
    return r.status_code, j


def compress(v):
    if isinstance(v, str) and len(v) > 64 and v == v[0] * len(v):
        return {"__repeat__": [v[0], len(v)]}
    if isinstance(v, dict):
        return {k: compress(x) for k, x in v.items()}
    if isinstance(v, list):
        return [compress(x) for x in v]
    return v


def case(name, op, body=None, raw=None, quirk=None, record=True):
    st, j = post(op, raw if raw is not None else json.dumps(body))
    if record:
        c = {"name": name, "op": op, "status": st, "response": compress(j)}
        if raw is not None:
            c["raw"] = raw
        else:
            c["request"] = compress(body)
        if quirk:
            c["quirk"] = quirk
        cases.append(c)
    short = j.get("__type", "OK").split("#")[-1] + " " + str(j.get("Message", j.get("message", "")))[:150]
    print("%-45s %d %s" % (name, st, short if st != 200 else json.dumps(j)[:150]))
    return st, j


def table(name, keys, attrs, lsi=None):
    st, _ = post("DeleteTable", json.dumps({"TableName": name}))
    for _ in range(50):
        st, _ = post("DescribeTable", json.dumps({"TableName": name}))
        if st != 200:
            break
        time.sleep(0.1)
    body = {"TableName": name, "KeySchema": keys, "AttributeDefinitions": attrs, "BillingMode": "PAY_PER_REQUEST"}
    if lsi:
        body["LocalSecondaryIndexes"] = lsi
    st, j = post("CreateTable", json.dumps(body))
    assert st == 200, j


A, B, L = "txn_a", "txn_b", "txn_l"
table(A, [{"AttributeName": "pk", "KeyType": "HASH"}], [{"AttributeName": "pk", "AttributeType": "S"}])
table(B, [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
      [{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "N"}])
table(L, [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
      [{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "S"}, {"AttributeName": "l", "AttributeType": "S"}],
      [{"IndexName": "lix", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "l", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "ALL"}}])

S = lambda v: {"S": v}
N = lambda v: {"N": v}
TW, TG = "TransactWriteItems", "TransactGetItems"
LIM = 4 * 1024 * 1024


def put(t, item, **kw):
    return {"Put": dict({"TableName": t, "Item": item}, **kw)}


def upd(t, key, ue, vals=None, **kw):
    d = {"TableName": t, "Key": key, "UpdateExpression": ue}
    if vals:
        d["ExpressionAttributeValues"] = vals
    d.update(kw)
    return {"Update": d}


def dele(t, key, **kw):
    return {"Delete": dict({"TableName": t, "Key": key}, **kw)}


def cc(t, key, ce, **kw):
    return {"ConditionCheck": dict({"TableName": t, "Key": key, "ConditionExpression": ce}, **kw)}


def get(t, key, **kw):
    return {"Get": dict({"TableName": t, "Key": key}, **kw)}


def tw(name, items, quirk=None, **kw):
    return case(name, TW, dict({"TransactItems": items}, **kw), quirk=quirk)


def tg(name, items, quirk=None, **kw):
    return case(name, TG, dict({"TransactItems": items}, **kw), quirk=quirk)


# --- setup items (recorded: the replay needs the same state)
case("setup e", "PutItem", {"TableName": A, "Item": {"pk": S("e"), "v": N("1")}})
case("setup r1", "PutItem", {"TableName": A, "Item": {"pk": S("r1"), "s": S("str"), "n": N("5"), "l": {"L": [N("1")]}, "ss": {"SS": ["a"]}, "m": {"M": {"x": N("1")}}}})
case("setup near", "PutItem", {"TableName": A, "Item": {"pk": S("near"), "d": S("x" * (400 * 1024 - 20))}})
case("setup g1", "PutItem", {"TableName": A, "Item": {"pk": S("g1"), "a": N("1"), "b": {"M": {"c": S("x")}}, "d": {"L": [N("1"), N("2")]}}})
case("setup b g1", "PutItem", {"TableName": B, "Item": {"pk": S("g1"), "sk": N("1"), "a": N("1")}})

# --- TransactWriteItems: structure and validation order
case("absent", TW, {})
tw("empty", [])
tw("101", [put(A, {"pk": S("k%d" % i)}) for i in range(101)])
tw("no action", [{}])
tw("two actions", [{"Put": {"TableName": A, "Item": {"pk": S("a")}}, "Delete": {"TableName": A, "Key": {"pk": S("a")}}}])
tw("no action then null name", [{}, {"Put": {"Item": {"pk": S("a")}}}])
tw("null name then no action", [{"Put": {"Item": {"pk": S("a")}}}, {}])
tw("put null name", [{"Put": {"Item": {"pk": S("a")}}}])
tw("put all null", [{"Put": {}}])
tw("update all null", [{"Update": {}}])
tw("delete all null", [{"Delete": {}}])
tw("check all null", [{"ConditionCheck": {}}])
tw("put null item", [{"Put": {"TableName": A}}])
tw("delete null key", [{"Delete": {"TableName": A}}])
tw("check null key", [{"ConditionCheck": {"TableName": A}}])
tw("update null key", [{"Update": {"TableName": A}}])
tw("check null condition", [{"ConditionCheck": {"TableName": A, "Key": {"pk": S("a")}}}])
tw("update null key, bad expression", [{"Update": {"TableName": A, "UpdateExpression": "SET a = :v"}}])
tw("update without expression but values", [{"Update": {"TableName": A, "Key": {"pk": S("r1")}, "ExpressionAttributeValues": {":v": N("1")}}}])
tw("bad table name then null name", [put("t", {"pk": S("a")}), {"Put": {"Item": {"pk": S("a")}}}])
tw("bad table name", [put("t", {"pk": S("a")})])
tw("missing table", [put(A, {"pk": S("a")}), put("nosuch", {"pk": S("a")})])
tw("put missing key", [put(A, {"x": S("a")})])
tw("put empty item", [put(A, {})])
tw("put empty key", [put(A, {"pk": S("u1")}), put(A, {"pk": S("")})])
tw("delete empty key", [put(A, {"pk": S("u1")}), dele(A, {"pk": S("")})])
tw("delete extra key attribute", [dele(A, {"pk": S("a"), "x": S("b")})])
tw("missing key then bad table name", [put(A, {"x": S("a")}), put("t", {"pk": S("a")})])
tw("unused value", [put(A, {"pk": S("a")}, ExpressionAttributeValues={":v": S("x")}, ConditionExpression="attribute_exists(pk)")])
tw("unused name", [cc(A, {"pk": S("r1")}, "attribute_exists(pk)", ExpressionAttributeNames={"#x": "y"})])
tw("nested key path", [upd(A, {"pk": S("r1")}, "SET n = :v", {":v": N("1")}, ConditionExpression="pk.x = :v")])
tw("bad expression", [put(A, {"pk": S("a")}, ConditionExpression="foo(")])
tw("missing key + bad expression", [put(A, {"x": S("a")}, ConditionExpression="foo(")])
tw("bad expression then missing table", [put(A, {"pk": S("a")}, ConditionExpression="foo("), put("nosuch", {"pk": S("a")})])
tw("missing table then bad expression", [put("nosuch", {"pk": S("a")}), put(A, {"pk": S("a")}, ConditionExpression="foo(")])
tw("duplicate", [put(A, {"pk": S("a")}), dele(A, {"pk": S("a")})])
tw("duplicate with check", [put(A, {"pk": S("a")}), cc(A, {"pk": S("a")}, "attribute_exists(pk)")])
tw("duplicate, numbers 1 and 1.0", [put(B, {"pk": S("a"), "sk": N("1")}), put(B, {"pk": S("a"), "sk": N("1.0")})])
tw("duplicate then missing table", [put(A, {"pk": S("a")}), put(A, {"pk": S("a")}), put("nosuch", {"pk": S("a")})])
tw("missing table then duplicate", [put("nosuch", {"pk": S("a")}), put(A, {"pk": S("a")}), put(A, {"pk": S("a")})])
tw("duplicate then bad expression", [put(A, {"pk": S("a")}), put(A, {"pk": S("a")}), put(A, {"pk": S("b")}, ConditionExpression="foo(")])
tw("same key in two tables", [put(A, {"pk": S("a")}), put(L, {"pk": S("a"), "sk": S("1")})])
tw("token too long", [put(A, {"pk": S("a")})], ClientRequestToken="x" * 37)
tw("token too long + empty", [], ClientRequestToken="x" * 40)
tw("token too long + no action", [{}], ClientRequestToken="x" * 40)
tw("token too long + null name", [{"Put": {}}], ClientRequestToken="x" * 40)
tw("token too long + missing key", [put(A, {"x": S("a")})], ClientRequestToken="x" * 40)
tw("empty token", [put(A, {"pk": S("a")})], ClientRequestToken="")
tw("bad ReturnValuesOnConditionCheckFailure", [put(A, {"pk": S("a")}, ReturnValuesOnConditionCheckFailure="FOO")],
   quirk="DynamoDB Local accepts any ReturnValuesOnConditionCheckFailure in a transaction")
tw("bad ReturnConsumedCapacity", [put(A, {"pk": S("a")})], ReturnConsumedCapacity="FOO",
   quirk="DynamoDB Local answers an empty ConsumedCapacity list for an unknown ReturnConsumedCapacity")
tw("bad ReturnItemCollectionMetrics", [put(A, {"pk": S("a")})], ReturnItemCollectionMetrics="FOO")
tw("update without expression", [{"Update": {"TableName": A, "Key": {"pk": S("newu")}}}])
case("get newu", "GetItem", {"TableName": A, "Key": {"pk": S("newu")}})

# sizes
tw("put too large", [put(A, {"pk": S("big"), "d": S("x" * (400 * 1024))})])


def puts(total, n=11, tag="p"):
    per, acc, items = total // n, 0, []
    for i in range(n):
        size = per if i < n - 1 else total - acc
        k = "%s%02d" % (tag, i)
        items.append(put(A, {"pk": S(k), "d": S("x" * (size - 2 - len(k) - 1))}))
        acc += size
    return items


tw("payload 4MB", puts(LIM))
tw("payload 4MB + 1", puts(LIM + 1))
tw("payload + check", puts(LIM - 1) + [cc(A, {"pk": S("zz")}, "attribute_not_exists(pk)")])
tw("payload + delete", puts(LIM - 1) + [dele(A, {"pk": S("zz")})])
tw("payload + update", puts(LIM - 1) + [upd(A, {"pk": S("zz")}, "SET a = :v", {":v": S("x")})])
tw("payload + names", puts(LIM - 1) + [upd(A, {"pk": S("zz")}, "SET #aaaa = :vvvv", {":vvvv": S("xyz")}, ExpressionAttributeNames={"#aaaa": "bbbbbbbb"})])
tw("payload + number value", puts(LIM - 1) + [upd(A, {"pk": S("zz")}, "SET a = :v", {":v": N("12345")})])
tw("payload + missing table", [put("nosuch", {"pk": S("a")})] + puts(LIM + 100))
tw("payload + missing key", [put(A, {"x": S("a")})] + puts(LIM + 100))
tw("payload + bad expression", [put(A, {"pk": S("a")}, ConditionExpression="foo(")] + puts(LIM + 100))
tw("payload + duplicate", [put(A, {"pk": S("p00")})] + puts(LIM + 100))
tw("payload + item too large", [put(A, {"pk": S("a"), "d": S("x" * 410000)})] + puts(LIM + 100))

# --- cancellations
F = "attribute_not_exists(pk)"
K = {"pk": S("e")}
for rv in [None, "ALL_OLD", "NONE"]:
    ex = {"ReturnValuesOnConditionCheckFailure": rv} if rv else {}
    tw("put fails %s" % rv, [put(A, {"pk": S("e"), "w": N("2")}, ConditionExpression=F, **ex)])
    tw("update fails %s" % rv, [upd(A, K, "SET w = :w", {":w": N("2")}, ConditionExpression=F, **ex)])
    tw("delete fails %s" % rv, [dele(A, K, ConditionExpression=F, **ex)])
    tw("check fails %s" % rv, [cc(A, K, F, **ex)])
tw("check fails on missing item ALL_OLD", [cc(A, {"pk": S("nope")}, "attribute_exists(pk)", ReturnValuesOnConditionCheckFailure="ALL_OLD")])
tw("put fails on missing item ALL_OLD", [put(A, {"pk": S("nope")}, ConditionExpression="attribute_exists(pk)", ReturnValuesOnConditionCheckFailure="ALL_OLD")])
tw("second item fails", [put(A, {"pk": S("b")}), cc(A, {"pk": S("e")}, F, ReturnValuesOnConditionCheckFailure="ALL_OLD")])
tw("two items fail", [dele(A, K, ConditionExpression=F), upd(A, {"pk": S("zz")}, "SET v = :v", {":v": N("1")}, ConditionExpression="attribute_exists(pk)", ReturnValuesOnConditionCheckFailure="ALL_OLD")])
case("b not written", "GetItem", {"TableName": A, "Key": {"pk": S("b")}})
tw("condition on type mismatch", [put(A, {"pk": S("r2")}), upd(A, {"pk": S("r1")}, "SET n = :n", {":n": N("1")}, ConditionExpression="size(n) > :n")])
tw("update grows too large", [put(A, {"pk": S("other")}), upd(A, {"pk": S("near")}, "SET e = :v", {":v": S("y" * 100)})])
tw("check fails + too large", [cc(A, {"pk": S("r1")}, F), upd(A, {"pk": S("near")}, "SET e = :v", {":v": S("y" * 100)})])
tw("too large, own condition fails", [upd(A, {"pk": S("near")}, "SET e = :v", {":v": S("y" * 100)}, ConditionExpression=F)])
tw("key type mismatch", [put(A, {"pk": S("u1")}), put(A, {"pk": S("u2")}), dele(A, {"pk": N("1")}), put(A, {"pk": S("u3")})])
tw("put key type mismatch", [put(A, {"pk": S("u1")}), put(A, {"pk": N("1")})])
tw("check key type mismatch", [put(A, {"pk": S("u1")}), cc(A, {"pk": N("1")}, "attribute_exists(pk)")])
tw("update key type mismatch", [put(A, {"pk": S("u1")}), upd(A, {"pk": N("1")}, "SET a = :v", {":v": S("b")})])
tw("check fails + key type mismatch", [cc(A, {"pk": S("r1")}, F), dele(A, {"pk": N("1")})])
tw("key type mismatch + check fails", [dele(A, {"pk": N("1")}), cc(A, {"pk": S("r1")}, F)])
tw("key type mismatch + missing table", [dele(A, {"pk": N("1")}), put("nosuch", {"pk": S("a")})])
tw("key type mismatch + duplicate", [dele(A, {"pk": N("1")}), put(A, {"pk": S("a")}), put(A, {"pk": S("a")})])
tw("key type mismatch + missing key", [dele(A, {"pk": N("1")}), put(A, {"x": S("a")})])
KU = lambda: upd(A, {"pk": S("r1")}, "SET pk = :v", {":v": S("b")})
LEN = "DynamoDB Local stops at an update of a key attribute and answers that reason alone; dynafdb still validates the other items and lists one reason per item"
tw("key update", [KU()])
tw("key update second", [put(A, {"pk": S("u1")}), KU()], quirk=LEN)
tw("key update + missing table", [KU(), put("nosuch", {"pk": S("a")})], quirk=LEN)
tw("key update + duplicate", [KU(), upd(A, {"pk": S("r1")}, "SET pk = :v", {":v": S("b")})], quirk=LEN)
tw("key update + missing key", [KU(), put(A, {"x": S("a")})], quirk=LEN)
tw("missing key + key update", [put(A, {"x": S("a")}), KU()])
tw("check fails + key update", [cc(A, {"pk": S("r1")}, F), KU()], quirk=LEN)
tw("key update, own condition fails", [upd(A, {"pk": S("r1")}, "SET pk = :v", {":v": S("b")}, ConditionExpression=F)])
OK = put(A, {"pk": S("r2")})
tw("ADD string to number", [OK, upd(A, {"pk": S("r1")}, "ADD v :v", {":v": S("x")})])
tw("plus string", [OK, upd(A, {"pk": S("r1")}, "SET v = v + :v", {":v": S("x")})])
tw("list_append on number", [OK, upd(A, {"pk": S("r1")}, "SET n = list_append(n, :l)", {":l": {"L": [N("1")]}})])
tw("ADD number to string", [OK, upd(A, {"pk": S("r1")}, "ADD s :n", {":n": N("1")})])
tw("DELETE NS from SS", [OK, upd(A, {"pk": S("r1")}, "DELETE ss :n", {":n": {"NS": ["1"]}})])
tw("path into string", [OK, upd(A, {"pk": S("r1")}, "SET s.x = :n", {":n": N("1")})])
tw("index into map", [OK, upd(A, {"pk": S("r1")}, "SET m[0] = :n", {":n": N("1")})])
tw("missing operand", [OK, upd(A, {"pk": S("r1")}, "SET z = zz + :n", {":n": N("1")})])
tw("overflow", [OK, upd(A, {"pk": S("r1")}, "SET n = n + :n", {":n": N("9.9999999999999999999999999999999999999E+125")})])
tw("missing operand + check fails", [cc(A, {"pk": S("r1")}, F), upd(A, {"pk": S("r1x")}, "SET z = zz + :n", {":n": N("1")})])
tw("too large + missing operand", [upd(A, {"pk": S("near")}, "SET e = :v", {":v": S("y" * 100)}), upd(A, {"pk": S("r1")}, "SET z = zz + :v", {":v": N("1")})])

# --- successes and capacity
tw("two tables", [put(A, {"pk": S("a"), "v": N("1")}), put(B, {"pk": S("a"), "sk": N("1")})], ReturnConsumedCapacity="INDEXES", ReturnItemCollectionMetrics="SIZE")
tw("capacity kinds", [put(A, {"pk": S("c1"), "d": S("x" * 3000)}), upd(A, {"pk": S("r1")}, "SET w = :w", {":w": S("w" * 1500)}),
                       dele(A, {"pk": S("g1")}), cc(A, {"pk": S("e")}, "attribute_exists(pk)"), put(B, {"pk": S("c1"), "sk": N("2"), "d": S("x" * 5000)})],
   ReturnConsumedCapacity="TOTAL", quirk="DynamoDB Local counts equal per-item units once per table")
case("g1 deleted", "GetItem", {"TableName": A, "Key": {"pk": S("g1")}})
case("restore g1", "PutItem", {"TableName": A, "Item": {"pk": S("g1"), "a": N("1"), "b": {"M": {"c": S("x")}}, "d": {"L": [N("1"), N("2")]}}})
tw("LSI table", [put(L, {"pk": S("a"), "sk": S("1"), "l": S("x")}), put(L, {"pk": S("a"), "sk": S("2"), "v": S("y" * 2000)}), put(L, {"pk": S("b"), "sk": S("2")}),
                 put(A, {"pk": S("b")})], ReturnConsumedCapacity="INDEXES", ReturnItemCollectionMetrics="SIZE",
   quirk="DynamoDB Local never returns ItemCollectionMetrics and counts equal per-item units once per table")
case("setup lsi item", "PutItem", {"TableName": L, "Item": {"pk": S("ix"), "sk": S("1"), "l": S("a")}})
tw("LSI key of the wrong type in a put", [put(A, {"pk": S("zz1")}), put(L, {"pk": S("ix"), "sk": S("2"), "l": N("1")})])
tw("LSI key of the wrong type in an update", [put(A, {"pk": S("zz1")}), upd(L, {"pk": S("ix"), "sk": S("1")}, "SET l = :n", {":n": N("1")})],
   quirk="DynamoDB Local does not check the index keys of an Update in a transaction")
tw("LSI key empty in an update", [put(A, {"pk": S("zz1")}), upd(L, {"pk": S("ix"), "sk": S("1")}, "SET l = :n", {":n": S("")})])
tw("LSI key too large in an update", [put(A, {"pk": S("zz1")}), upd(L, {"pk": S("ix"), "sk": S("1")}, "SET l = :n", {":n": S("x" * 1100)})],
   quirk="DynamoDB Local does not check the index keys of an Update in a transaction")
tw("LSI table, check only", [cc(L, {"pk": S("a"), "sk": S("1")}, "attribute_exists(pk)")], ReturnItemCollectionMetrics="SIZE")

# --- ClientRequestToken
T1 = "t1-" + R
b1 = {"ClientRequestToken": T1, "ReturnConsumedCapacity": "TOTAL",
      "TransactItems": [upd(A, {"pk": S("cnt")}, "ADD n :one", {":one": N("1")})]}
case("token first", TW, b1)
case("token replay", TW, b1)
case("token counter", "GetItem", {"TableName": A, "Key": {"pk": S("cnt")}})
case("token replay, capacity NONE", TW, dict(b1, ReturnConsumedCapacity="NONE"))
case("token replay, capacity INDEXES", TW, dict(b1, ReturnConsumedCapacity="INDEXES"))
case("token replay, item collection metrics", TW, dict(b1, ReturnItemCollectionMetrics="SIZE"))
b = json.loads(json.dumps(b1)); b["TransactItems"][0]["Update"]["ExpressionAttributeValues"][":one"]["N"] = "2"
case("token, other value", TW, b)
b = json.loads(json.dumps(b1)); b["TransactItems"][0]["Update"]["UpdateExpression"] = "ADD  n :one"
case("token, other whitespace", TW, b)
case("token counter unchanged", "GetItem", {"TableName": A, "Key": {"pk": S("cnt")}})
T2 = "t2-" + R
bf = {"ClientRequestToken": T2, "TransactItems": [put(A, {"pk": S("tf")}, ConditionExpression="attribute_exists(pk)")]}
case("token, cancelled", TW, bf)
case("token, cancelled again", TW, bf)
case("token, make it pass", "PutItem", {"TableName": A, "Item": {"pk": S("tf")}})
case("token, now passes", TW, bf)
T3 = "t3-" + R
case("token, validation error", TW, {"ClientRequestToken": T3, "TransactItems": [put(A, {"pk": S("x")}), put(A, {"pk": S("x")})]})
case("token, other request after validation error", TW, {"ClientRequestToken": T3, "TransactItems": [put(A, {"pk": S("x")})]})
T4 = "t4-" + R
PA, PB = put(A, {"pk": S("o1")}), put(A, {"pk": S("o2")})
case("token, two puts", TW, {"ClientRequestToken": T4, "TransactItems": [PA, PB]})
case("token, swapped", TW, {"ClientRequestToken": T4, "TransactItems": [PB, PA]})
T5 = "t5-" + R
X3 = "x" * 3000
b5 = {"ClientRequestToken": T5, "ReturnConsumedCapacity": "INDEXES", "TransactItems": [put(A, {"pk": S("big3k"), "a": S(X3), "b": N("1")})]}
case("token 3k first", TW, b5)
case("token 3k replay", TW, b5)
case("token 3k replay, attribute order", TW, raw='{"ClientRequestToken": "%s", "ReturnConsumedCapacity":"INDEXES", "TransactItems":[{"Put":{"TableName":"%s","Item":{"b":{"N":"1"},"a":{"S":"%s"},"pk":{"S":"big3k"}}}}]}' % (T5, A, X3))
case("token 3k replay, member order", TW, raw='{"TransactItems":[{"Put":{"Item":{"b":{"N":"1"},"a":{"S":"%s"},"pk":{"S":"big3k"}},"TableName":"%s"}}], "ReturnConsumedCapacity":"INDEXES", "ClientRequestToken": "%s"}' % (X3, A, T5))
b = json.loads(json.dumps(b5)); b["TransactItems"][0]["Put"]["Item"]["b"] = N("1.0")
case("token 3k, number 1.0", TW, b)
T6 = "t6-" + R
b6 = {"ClientRequestToken": T6, "ReturnConsumedCapacity": "TOTAL", "TransactItems": [put(A, {"pk": S("k9"), "a": S("x" * 9000)}), put(B, {"pk": S("k9"), "sk": N("1")})]}
case("token 9k first", TW, b6)
case("token 9k replay", TW, b6)
case("token 9k, delete it", "DeleteItem", {"TableName": A, "Key": {"pk": S("k9")}})
case("token 9k replay after delete", TW, b6)
T7 = "t7-" + R
b7 = {"ClientRequestToken": T7, "ReturnConsumedCapacity": "TOTAL", "TransactItems": [put(A, {"pk": S("k5a"), "a": S("x" * 5000)}), put(A, {"pk": S("k5b"), "a": S("y" * 5000)})]}
case("token 5k+5k first", TW, b7, quirk="DynamoDB Local counts equal per-item units once per table")
case("token 5k+5k replay", TW, b7, quirk="DynamoDB Local counts equal per-item units once per table")

# --- TransactGetItems
G = get
case("get absent", TG, {})
tg("get empty", [])
tg("get 101", [G(A, {"pk": S("k%d" % i)}) for i in range(101)])
tg("get no Get", [{}])
tg("get null name", [{"Get": {"Key": {"pk": S("a")}}}])
tg("get null key", [{"Get": {"TableName": A}}])
tg("get bad table name", [G("t", {"pk": S("a")})])
tg("get missing table", [G("nosuch", {"pk": S("a")})])
KEYQ = "DynamoDB Local answers TransactionCanceledException with the key message and no CancellationReasons"
tg("get missing key attribute", [G(A, {"x": S("a")})], quirk=KEYQ)
tg("get extra key attribute", [G(A, {"pk": S("a"), "x": S("a")})], quirk=KEYQ)
tg("get key type mismatch", [G(A, {"pk": N("1")})], quirk=KEYQ)
tg("get duplicate", [G(A, {"pk": S("g1")}), G(A, {"pk": S("g1")})])
tg("get three", [G(B, {"pk": S("g1"), "sk": N("1")}), G(A, {"pk": S("g1")}), G(A, {"pk": S("missing")})], ReturnConsumedCapacity="INDEXES")
tg("get missing item", [G(A, {"pk": S("missing")})], ReturnConsumedCapacity="TOTAL")
tg("get projection", [G(A, {"pk": S("g1")}, ProjectionExpression="a, b.c, d[1], #n", ExpressionAttributeNames={"#n": "zz"})])
tg("get bad projection", [G(A, {"pk": S("g1")}, ProjectionExpression="a,,")])
tg("get unused name", [G(A, {"pk": S("g1")}, ProjectionExpression="a", ExpressionAttributeNames={"#n": "zz"})])
tg("get names without projection", [G(A, {"pk": S("g1")}, ExpressionAttributeNames={"#n": "zz"})])
tg("get projection, missing item", [G(A, {"pk": S("nope")}, ProjectionExpression="a")])
tg("get projection matches nothing", [G(A, {"pk": S("g1")}, ProjectionExpression="zzz")])
tg("get missing table then bad projection", [G("nosuch", {"pk": S("a")}), G(A, {"pk": S("g1")}, ProjectionExpression="a,,")])
tg("get bad key then missing table", [G(A, {"x": S("a")}), G("nosuch", {"pk": S("a")})], quirk=KEYQ)
tg("get null name then no Get", [{"Get": {"Key": {"pk": S("a")}}}, {}])
tg("get bad ReturnConsumedCapacity", [G(A, {"pk": S("g1")})], ReturnConsumedCapacity="FOO",
   quirk="DynamoDB Local treats an unknown ReturnConsumedCapacity as INDEXES")


def mk(total, n, tag):
    per, acc, ks = total // n, 0, []
    for i in range(n):
        size = per if i < n - 1 else total - acc
        k = "%s%02d" % (tag, i)
        case("setup %s" % k, "PutItem", {"TableName": A, "Item": {"pk": S(k), "d": S("x" * (size - 2 - len(k) - 1))}})
        ks.append(k)
        acc += size
    return ks


ks = mk(LIM - 44, 11, "q1_")
tg("get 4MB response", [G(A, {"pk": S(k)}) for k in ks])
tg("get 4MB response + missing", [G(A, {"pk": S(k)}) for k in ks] + [G(A, {"pk": S("nope")})])
tg("get 4MB response, projected", [G(A, {"pk": S(k)}, ProjectionExpression="pk") for k in ks] + [G(A, {"pk": S("nope")})])
ks = mk(LIM - 43, 11, "q2_")
tg("get 4MB response + 1", [G(A, {"pk": S(k)}) for k in ks])

out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "oracle_txn.json")
with open(out, "w") as f:
    json.dump({"source": "DynamoDB Local (%s), internal/txn/testdata/gen_oracle.py" % URL, "cases": cases}, f, indent=1, sort_keys=True)
print("wrote", out, len(cases), "cases")
