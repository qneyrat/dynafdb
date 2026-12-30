#!/usr/bin/env python3
"""Records DynamoDB Local's answers to PartiQL requests (ExecuteStatement,
BatchExecuteStatement, ExecuteTransaction).

    ~/Dev/perso/dynafdb-tools/.venv/bin/python internal/partiql/testdata/gen_oracle.py

writes oracle.json, replayed in order by internal/server/partiql_oracle_test.go:
the "setup" requests (CreateTable, PutItem) build the tables, then every case
is sent to a server and compared according to its "cmp" mode:

  exact   whole response (status, error type and message, or body)
  error   status, error type and message only
  items   Items as a multiset (scan order is ours)

Volatile members are dropped before comparing: NextToken (opaque),
ConsumedCapacity (DynamoDB Local never returns it for these operations, we
do, as the real service documents). A case with "quirk" records a known
difference with DynamoDB Local: it is kept for the record and not compared.
The tables are deleted at the end (prefix partiql_o).
"""
import json, os, sys, requests

URL = os.environ.get("DDB_LOCAL", "http://localhost:8001")
HERE = os.path.dirname(os.path.abspath(__file__))


def call(op, body):
    h = {"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "DynamoDB_20120810." + op,
         "Authorization": "AWS4-HMAC-SHA256 Credential=x/20261221/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=00"}
    r = requests.post(URL, data=json.dumps(body), headers=h)
    return r.status_code, r.json()


def SD(a): return {"AttributeName": a, "AttributeType": "S"}
def ND(a): return {"AttributeName": a, "AttributeType": "N"}
def H(a): return {"AttributeName": a, "KeyType": "HASH"}
def R(a): return {"AttributeName": a, "KeyType": "RANGE"}


TH, TC, TS, TI = "partiql_oh", "partiql_oc", "partiql_os", "partiql_oi"
TABLES = [
    {"TableName": TH, "AttributeDefinitions": [SD("pk")], "KeySchema": [H("pk")], "BillingMode": "PAY_PER_REQUEST"},
    {"TableName": TC, "AttributeDefinitions": [SD("pk"), ND("sk")], "KeySchema": [H("pk"), R("sk")], "BillingMode": "PAY_PER_REQUEST"},
    {"TableName": TS, "AttributeDefinitions": [SD("pk"), SD("sk")], "KeySchema": [H("pk"), R("sk")], "BillingMode": "PAY_PER_REQUEST"},
    {"TableName": TI, "AttributeDefinitions": [SD("pk"), SD("sk"), SD("g"), ND("gs"), SD("lsk")],
     "KeySchema": [H("pk"), R("sk")], "BillingMode": "PAY_PER_REQUEST",
     "GlobalSecondaryIndexes": [{"IndexName": "gix", "KeySchema": [H("g"), R("gs")], "Projection": {"ProjectionType": "KEYS_ONLY"}}],
     "LocalSecondaryIndexes": [{"IndexName": "lix", "KeySchema": [H("pk"), R("lsk")], "Projection": {"ProjectionType": "KEYS_ONLY"}}]},
]

ITEMS = []
for i in range(6):
    ITEMS.append((TC, {"pk": {"S": "a"}, "sk": {"N": str(i)}, "m": {"M": {"b": {"N": str(i)}, "l": {"L": [{"S": "x"}, {"S": "y"}]}}},
                       "n": {"NULL": True} if i % 2 else {"S": "s"}}))
ITEMS.append((TC, {"pk": {"S": "b"}, "sk": {"N": "1"}, "x": {"N": "7"}}))
for k in ["h1", "h2", "h3"]:
    ITEMS.append((TH, {"pk": {"S": k}, "a": {"N": "1"}, "s": {"SS": ["p", "q"]}}))
for i in range(3):
    ITEMS.append((TS, {"pk": {"S": "p"}, "sk": {"S": "r%d" % i}, "v": {"S": "x%d" % i}}))
ITEMS.append((TI, {"pk": {"S": "a"}, "sk": {"S": "1"}, "g": {"S": "red"}, "gs": {"N": "1"}, "lsk": {"S": "l1"}, "note": {"S": "n1"}}))
ITEMS.append((TI, {"pk": {"S": "a"}, "sk": {"S": "2"}, "g": {"S": "red"}, "gs": {"N": "2"}, "lsk": {"S": "l2"}, "note": {"S": "n2"}}))

CASES = []


def es(stmt, params=None, cmp="exact", quirk=None, **kw):
    body = {"Statement": stmt}
    if params is not None:
        body["Parameters"] = params
    body.update(kw)
    CASES.append({"op": "ExecuteStatement", "body": body, "cmp": cmp, "quirk": quirk})


def bes(stmts, cmp="exact", quirk=None, **kw):
    body = {"Statements": stmts}
    body.update(kw)
    CASES.append({"op": "BatchExecuteStatement", "body": body, "cmp": cmp, "quirk": quirk})


def et(stmts, cmp="exact", quirk=None, **kw):
    body = {"TransactStatements": stmts}
    body.update(kw)
    CASES.append({"op": "ExecuteTransaction", "body": body, "cmp": cmp, "quirk": quirk})


S = lambda s, **kw: dict(Statement=s, **kw)

# ---- reads -----------------------------------------------------------------
es(f"SELECT * FROM {TC} WHERE pk = 'a' AND sk = 1")
es(f"SELECT * FROM {TC} WHERE pk = 'a'")
es(f"SELECT sk FROM {TC} WHERE pk = 'a' AND sk > 2 AND sk < 9")
es(f"SELECT sk FROM {TC} WHERE pk = 'a' AND sk BETWEEN 1 AND 3")
es(f"SELECT sk FROM {TC} WHERE pk = 'a' AND sk IN [3, 1]")
es(f"SELECT sk FROM {TC} WHERE pk = 'b' OR pk = 'a'")
es(f"SELECT sk FROM {TC} WHERE pk = 'a' AND n IS NULL")
es(f"SELECT sk FROM {TC} WHERE pk = 'a' AND n IS NOT NULL")
es(f"SELECT sk FROM {TC} WHERE pk = 'a' AND zz IS MISSING")
es(f"SELECT sk FROM {TC} WHERE pk = 'a' AND n IS MISSING")
es(f"SELECT sk FROM {TC} WHERE pk = 'a' AND n = NULL")
es(f"SELECT sk FROM {TC} WHERE pk = 'a' AND n <> 's'")
es(f"SELECT sk FROM {TC} WHERE pk = 'a' AND n IS STRING")
es(f"SELECT sk FROM {TC} WHERE pk = 'a' AND m.b >= 4")
es(f"SELECT sk FROM {TC} WHERE pk = 'a' AND m.l[1] = 'y' AND sk < 2")
es(f"SELECT m.b, m.l[1] FROM {TC} WHERE pk = 'a' AND sk = 2")
es(f"SELECT * FROM {TC} WHERE pk = 'a' AND sk = ?", [{"N": "2"}])
es(f"SELECT * FROM {TC} WHERE pk = 'a' ORDER BY sk", cmp="exact")
es(f"SELECT * FROM {TC} WHERE x = 7", cmp="items")
es(f"SELECT pk FROM {TH}", cmp="items")
es(f"SELECT pk FROM {TH} WHERE pk IN ['h1', 'h3']", cmp="items")
es(f"SELECT pk FROM {TH} WHERE contains(s, 'p') AND pk = 'h2'")
es(f"SELECT pk FROM {TH} WHERE size(s) = 2 AND pk = 'h2'")
es(f"SELECT pk FROM {TH} WHERE attribute_type(s, 'SS') AND pk = 'h2'")
es(f"SELECT * FROM \"{TI}\".\"gix\" WHERE g = 'red'")
es(f"SELECT * FROM \"{TI}\".\"lix\" WHERE pk = 'a'")
es(f"SELECT * FROM \"{TI}\".\"nope\" WHERE pk = 'a'", cmp="error")
es(f"SELECT * FROM {TS} WHERE pk = 'p' AND begins_with(sk, 'r')")
es(f"SELECT * FROM \"{TI}\".\"gix\" WHERE g = 'red' AND note = 'n1'")
es(f"SELECT note FROM \"{TI}\".\"gix\" WHERE g = 'red'", cmp="error")
es(f"SELECT * FROM {TS} WHERE pk = 'p' AND b = attribute_exists(sk.x)", cmp="error")
es(f"UPDATE {TS} SET q = 1 WHERE pk = 'p' AND sk = 'r0' AND b = attribute_exists(pk.x)", cmp="error")
bes([S("SELECT * FROM " + TS + " WHERE " + "(" * 5000 + "a = 1" + ")" * 5000)], cmp="error")
et([S("SELECT * FROM " + TS + " WHERE " + "(" * 5000 + "a = 1" + ")" * 5000)], cmp="error")
# ---- read and statement errors --------------------------------------------
for stmt in [
    f"SELEC * FROM {TC}",
    f"SELECT * FROM {TC} WHERE",
    f"SELECT * FROM {TC} WHERE pk = ",
    f"SELECT * FROM {TC} WHERE pk LIKE 'a'",
    f"SELECT COUNT(*) FROM {TC}",
    f"SELECT * FROM {TC} AS t WHERE pk = 'a'",
    f"SELECT * FROM {TC} WHERE pk = 'a' LIMIT 1",
    f"SELECT * FROM {TC} WHERE pk = 'a' ORDER BY x",
    f"SELECT * FROM {TC} ORDER BY sk DESC",
    f"SELECT * FROM {TC} WHERE x = 1 ORDER BY sk",
    f"SELECT * FROM {TC} WHERE pk = 'a' ORDER BY sk.x",
    f"SELECT * FROM {TC} WHERE x = 1e999",
    f"SELECT * FROM {TC} WHERE x = <<1, 1>>",
    f"SELECT * FROM {TC} WHERE x = `1`",
    f"SELECT * FROM {TC} WHERE x = -0.0",
    f"SELECT * FROM {TC} WHERE foo(x)",
    f"SELECT * FROM {TC} WHERE foo([?])",
    f"SELECT * FROM {TC} WHERE x = MISSING",
    f"SELECT * FROM {TC} WHERE x",
    f"SELECT * FROM {TC} WHERE x IN ?",
    f"SELECT * FROM {TC} WHERE begins_with(x, 1)",
    f"SELECT * FROM {TC} WHERE attribute_type(x, 'Q')",
    f"SELECT * FROM {TC} WHERE x[?] = 1",
    f"SELECT * FROM {TC} WHERE a = a",
    f"SELECT * FROM {TC} WHERE a > true",
    f"SELECT * FROM {TC} WHERE size(a, b) = 1",
    f"SELECT * FROM {TC} WHERE pk = 'a' AND sk BETWEEN 1 AND 'b'",
    f"SELECT * FROM {TC} WHERE pk = 'a' AND sk BETWEEN 9 AND 1",
    f"SELECT x y FROM {TC}",
    f"SELECT * FROM \"{TC}\".\"a\".\"b\"",
    f"SELECT * FROM \"{TC}\"[0]",
    f"SELECT * FROM \"xx\"",
    f"SELECT * FROM {TC} GROUP BY x",
    f"SELECT DISTINCT * FROM {TC}",
    f"SELECT VALUE x FROM {TC}",
    f"SELECT x.* FROM {TC}",
    f"SELECT size(x) FROM {TC}",
    f"SELECT m.b, m.l[1], m.l[1] FROM {TC}",
    f"SELECT m.b, m FROM {TC}",
    "x",
    "1 + 1",
    "CREATE TABLE foo",
    f"EXISTS(SELECT * FROM {TC} WHERE pk = 'a' AND sk = 1)",
    f"SELECT * FROM partiql_o_missing",
    f"SELECT * FROM {TC} WHERE pk = 1",
    f"SELECT * FROM {TC} WHERE pk = 'a' AND sk = 'x'",
]:
    es(stmt, cmp="error")
es(f"SELECT * FROM {TS} WHERE pk = 'p' AND sk = a", cmp="error",
   quirk="Local reads by key and filters; the real service refuses a key attribute in the filter of a read by key (ExtendDB suite), as we do")
es(f"SELECT * FROM {TC} WHERE pk = ?", cmp="error")
es(f"SELECT * FROM {TC} WHERE pk = 'a'", cmp="error", Limit=0)
es(f"SELECT * FROM {TC} WHERE pk = 'a'", cmp="error", NextToken="abc")
es("x" * 9000, cmp="error")
# ---- writes ---------------------------------------------------------------
es(f"INSERT INTO {TS} VALUE {{'pk': 'w', 'sk': '1', 'x': 5, 'l': [1, 'x', null, true], 's': <<'a', 'b'>>, 'ns': <<1, 2>>}}")
es(f"INSERT INTO {TS} VALUE {{'pk': 'w', 'sk': '1'}}", cmp="error", quirk="DuplicateItem: Local's code; the real service (and we) answer DuplicateItemException")
es(f"SELECT * FROM {TS} WHERE pk = 'w' AND sk = '1'")
es(f"UPDATE {TS} SET x = x + 1 WHERE pk = 'w' AND sk = '1' RETURNING ALL NEW *")
es(f"UPDATE {TS} SET q = 1 SET r = 2 REMOVE l WHERE pk = 'w' AND sk = '1' RETURNING MODIFIED OLD *")
es(f"UPDATE {TS} SET q = 2 WHERE pk = 'w' AND sk = '1' RETURNING MODIFIED NEW *")
es(f"UPDATE {TS} SET q = 3 WHERE pk = 'w' AND sk = '1' RETURNING ALL OLD *")
es(f"UPDATE {TS} SET s = set_add(s, <<'c'>>) WHERE pk = 'w' AND sk = '1' RETURNING ALL NEW *")
es(f"UPDATE {TS} SET s = set_delete(s, <<'a'>>) WHERE pk = 'w' AND sk = '1' RETURNING ALL NEW *")
es(f"UPDATE {TS} SET l2 = list_append([0], [1]), y = if_not_exists(y, 4) WHERE pk = 'w' AND sk = '1' RETURNING ALL NEW *")
es(f"UPDATE {TS} SET x = 1 WHERE pk = 'w' AND sk = '1' AND x = 99", cmp="error")
es(f"UPDATE {TS} SET x = 1 WHERE pk = 'w' AND sk = '1' AND x = 99", cmp="exact", ReturnValuesOnConditionCheckFailure="ALL_OLD")
es(f"UPDATE {TS} SET x = 1 WHERE pk = 'zz' AND sk = '1'", cmp="error")
es(f"DELETE FROM {TS} WHERE pk = 'zz' AND sk = '1'")
es(f"DELETE FROM {TS} WHERE pk = 'zz' AND sk = '1' AND x = 3")
es(f"DELETE FROM {TS} WHERE pk = 'w' AND sk = '1' AND x = 99", cmp="error")
es(f"DELETE FROM {TS} WHERE pk = 'w' AND sk = '1' RETURNING ALL OLD *")
for stmt in [
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': 1e999}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': 123456789012345678901234567890123456789}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': <<1, 'a'>>}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': <<true>>}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': <<>>}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': x}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': 1+1}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', \"x\": 1}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 1: 1}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', '': 1}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': {{'a': 1, 'a': 2}}}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': size(a)}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': `{{a:1}}`}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': MISSING}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'mm': {{'x': MISSING}}}}",
    f"INSERT INTO {TS} VALUE {{'pk': -0.0, 'sk': '1'}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'pk': 'b'}}",
    f"INSERT INTO {TS} VALUE [1]",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2'}}",
    f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': 1}}",
    f"UPDATE {TS} SET x = 1e999 WHERE pk = 'w' AND sk = '1'",
    f"UPDATE {TS} SET x = <<1, 1>> WHERE pk = 'w' AND sk = '1'",
    f"UPDATE {TS} SET x = MISSING WHERE pk = 'w' AND sk = '1'",
    f"UPDATE {TS} SET x = -0.0 WHERE pk = 'w' AND sk = '1'",
    f"UPDATE {TS} SET x = x * 2 WHERE pk = 'w' AND sk = '1'",
    f"UPDATE {TS} SET x = x + 'a' WHERE pk = 'w' AND sk = '1'",
    f"UPDATE {TS} SET x = size(y) WHERE pk = 'w' AND sk = '1'",
    f"UPDATE {TS} SET x = foo(y) WHERE pk = 'w' AND sk = '1'",
    f"UPDATE {TS} SET x = set_add(z, 1) WHERE pk = 'w' AND sk = '1'",
    f"UPDATE {TS} SET x = set_add(x, 1) WHERE pk = 'w' AND sk = '1'",
    f"UPDATE {TS} SET x = y || 'a' WHERE pk = 'w' AND sk = '1'",
    f"UPDATE {TS} SET x = 1, x = 2 WHERE pk = 'w' AND sk = '1'",
    f"UPDATE {TS} SET pk = 'z' WHERE pk = 'w9' AND sk = '1'",
    f"UPDATE {TS} SET x = 1 WHERE pk = 'w' AND sk = '1' AND pk = 'c'",
    f"UPDATE {TS} SET x = 1 WHERE pk = 'w' OR sk = '1'",
    f"UPDATE {TS} SET x = 1 WHERE pk = 'w' AND sk > '1'",
    f"UPDATE {TS} SET x = 1 WHERE pk = 'w' AND sk = 1",
    f"UPDATE {TS} SET x = 1 WHERE pk = 'w'",
    f"UPDATE \"{TS}\".\"gix\" SET x = 1 WHERE pk = 'w' AND sk = '1'",
    f"DELETE FROM {TS} WHERE pk = 'w'",
    f"DELETE FROM {TS}",
    f"DELETE FROM {TS} WHERE pk = 'w' AND sk = '1' RETURNING ALL NEW *",
]:
    es(stmt, cmp="error")
# ---- BatchExecuteStatement ------------------------------------------------
bes([S(f"SELECT * FROM {TS} WHERE pk = 'p' AND sk = 'r0'"), S(f"SELECT * FROM {TS} WHERE pk = 'p' AND sk = 'r9'"),
     S(f"SELECT v FROM {TS} WHERE pk = 'p' AND sk = 'r1'")])
bes([S(f"SELECT * FROM {TS} WHERE pk = 'p'")])
bes([S(f"SELECT * FROM partiql_o_missing WHERE pk = 'p' AND sk = 'r0'")])
bes([S(f"SELEC * FROM {TS}")])
bes([S(f"SELECT * FROM {TS} WHERE pk = 'p' AND sk = 'r0'"), S(f"INSERT INTO {TS} VALUE {{'pk': 'b1', 'sk': '1'}}")], cmp="error")
bes([S(f"SELECT * FROM {TS} WHERE pk = 'p' AND sk = 'r0'"), S(f"SELECT * FROM {TS} WHERE pk = 'p' AND sk = 'r0'")], cmp="error")
bes([], cmp="error")
bes([S(f"SELECT * FROM {TS} WHERE pk = 'p' AND sk = 'r0'")] * 26, cmp="error")
bes([S(f"INSERT INTO {TS} VALUE {{'pk': 'p', 'sk': 'r0'}}"), S(f"INSERT INTO {TS} VALUE {{'pk': 'b1', 'sk': '1'}}"),
     S(f"UPDATE {TS} SET y = 1 WHERE pk = 'zz' AND sk = '1'"),
     S(f"UPDATE {TS} SET y = 1 WHERE pk = 'p' AND sk = 'r1' AND v = 'no'", ReturnValuesOnConditionCheckFailure="ALL_OLD"),
     S(f"UPDATE {TS} SET y = 1 WHERE pk = 'p' AND sk = 'r2' RETURNING ALL NEW *"),
     S(f"DELETE FROM {TS} WHERE pk = 'c' AND sk = '3'"), S(f"UPDATE partiql_o_missing SET y = 1 WHERE pk = 'a' AND sk = '1'"),
     S(f"UPDATE {TS} SET y = 1 WHERE pk = 'a'"), S("SELEC")],
    quirk="DuplicateItem: Local's message for the first INSERT matches; kept exact")
# ---- ExecuteTransaction ---------------------------------------------------
et([S(f"SELECT * FROM {TS} WHERE pk = 'p' AND sk = 'r0'"), S(f"SELECT v FROM {TS} WHERE pk = 'p' AND sk = 'r9'")])
et([S(f"SELECT * FROM {TS} WHERE pk = 'p'")], cmp="error")
et([S(f"INSERT INTO {TS} VALUE {{'pk': 't1', 'sk': '1'}}"), S(f"INSERT INTO {TS} VALUE {{'pk': 'p', 'sk': 'r0'}}")], cmp="exact",
   quirk="Local cancels with a ValidationError reason; the real service (and we) give DuplicateItem")
et([S(f"INSERT INTO {TS} VALUE {{'pk': 't1', 'sk': '1'}}"), S(f"UPDATE {TS} SET y = 2 WHERE pk = 'p' AND sk = 'r0' AND v = 'no'", ReturnValuesOnConditionCheckFailure="ALL_OLD"),
    S(f"EXISTS(SELECT * FROM {TS} WHERE pk = 'zz' AND sk = '1')")], cmp="error")
et([S(f"INSERT INTO {TS} VALUE {{'pk': 't1', 'sk': '1'}}"), S(f"UPDATE {TS} SET y = 2 WHERE pk = 'p' AND sk = 'r0' RETURNING ALL NEW *")], cmp="error")
et([S(f"INSERT INTO {TS} VALUE {{'pk': 't1', 'sk': '1'}}"), S(f"SELECT * FROM {TS} WHERE pk = 'p' AND sk = 'r0'")], cmp="error")
et([S(f"INSERT INTO {TS} VALUE {{'pk': 't2', 'sk': '1'}}"), S(f"UPDATE {TS} SET y = 3 WHERE pk = 'p' AND sk = 'r0'"),
    S(f"EXISTS(SELECT * FROM {TS} WHERE pk = 'p' AND sk = 'r1' AND v = 'x1')")])
et([S(f"INSERT INTO {TS} VALUE {{'pk': 't3', 'sk': '1'}}"), S(f"INSERT INTO {TS} VALUE {{'pk': 't3', 'sk': '1'}}")], cmp="error")
et([S("SELEC")], cmp="error")
et([S(f"INSERT INTO {TS} VALUE {{'pk': 't4', 'sk': '1'}}"), S(f"INSERT INTO partiql_o_missing VALUE {{'pk': 't4', 'sk': '1'}}")], cmp="error")
et([], cmp="error")
et([S(f"SELECT * FROM {TS} WHERE pk = 1 AND sk = '1'")])
et([S(f"UPDATE {TS} SET y = 1 WHERE pk = 'p'")])
et([S(f"INSERT INTO {TS} VALUE {{'pk': 't5', 'sk': '1', 'x': 1e999}}")], cmp="error")
et([S(f"INSERT INTO {TS} VALUE {{'pk': 't6', 'sk': '1'}}"), S(f"UPDATE {TS} SET x = x + 1 WHERE pk = 'zz' AND sk = '1'")])
et([S(f"DELETE FROM {TS} WHERE pk = 'nope' AND sk = '1' AND x = 3")])
es(f"SELECT * FROM {TS} WHERE pk = 't2' AND sk = '1'")
es(f"SELECT * FROM {TS} WHERE pk = 't6' AND sk = '1'")


# ---- where we answer as the real service, not as DynamoDB Local --------------
# Each entry: (operation, statements, substitutions on Local's response JSON
# text or a whole response, why). The recorded "response" stays Local's; the
# case gets an "ours" response, which the replay compares instead. Sources:
# the ExtendDB suite's expectations, measured on Amazon DynamoDB (not
# verified by us).
SYNTAX = "Statement wasn't well formed, can't be processed: "
RNF = {"Code": "ResourceNotFound", "Message": "Requested resource not found"}
KEY_SCHEMA = {"Code": "ValidationError", "Message": "The provided key element does not match the schema"}


def cancelled(*reasons):
    codes = ", ".join(r["Code"] for r in reasons)
    return {"__type": "com.amazonaws.dynamodb.v20120810#TransactionCanceledException",
            "Message": f"Transaction cancelled, please refer cancellation reasons for specific reasons [{codes}]",
            "CancellationReasons": list(reasons)}


def refused(message):
    return {"__type": "com.amazon.coral.validate#ValidationException", "Message": message}


OVERFLOW = "Number overflow. Attempting to store a number with magnitude larger than supported range"
DUPS = "One or more parameter values were invalid: Input collection [1, 1] contains duplicates! under root"
NO_TABLE = [("Cannot do operations on a non-existent table", "Requested resource not found")]
OURS = [
    ("ExecuteStatement", ["SELECT * FROM partiql_o_missing"], NO_TABLE, "missing table"),
    ("BatchExecuteStatement", ["SELECT * FROM partiql_o_missing WHERE pk = 'p' AND sk = 'r0'"], NO_TABLE, "missing table"),
    ("ExecuteStatement", [f"SELEC * FROM {TC}"], [(SYNTAX + f"SELEC * FROM {TC}", SYNTAX + "Expected data manipulation")], "syntax error reason"),
    ("ExecuteStatement", [f"SELECT * FROM {TC} WHERE"], [(SYNTAX + f"SELECT * FROM {TC} WHERE", SYNTAX + "Unexpected term")], "syntax error reason"),
    ("ExecuteStatement", [f"SELECT * FROM {TC} WHERE pk = "], [(SYNTAX + f"SELECT * FROM {TC} WHERE pk = ", SYNTAX + "Missing right-hand side expression of infix operator")], "syntax error reason"),
    ("ExecuteStatement", [f"SELECT * FROM {TC} WHERE pk = 'a' ORDER BY x"], [("Variable reference x", "Attribute x")], "ORDER BY wording"),
    ("ExecuteStatement", [f"SELECT * FROM {TC} WHERE pk = 'a' ORDER BY sk.x"], [("Type: PATH", "Type: PATH at 1:50:2")], "position of the path"),
    ("ExecuteStatement", [f"SELECT * FROM {TC} WHERE x = 1e999"], [(OVERFLOW, OVERFLOW + " under root")], "place of a literal"),
    ("ExecuteStatement", [f"SELECT * FROM {TC} WHERE x = <<1, 1>>"], [("Input collection contains duplicates", DUPS)], "members of a number set"),
    ("ExecuteStatement", [f"SELECT * FROM {TC} WHERE foo(x)"], [("Unrecognized function: foo", "Unrecognized function: foo at 1:32:3")], "position of the call"),
    ("ExecuteStatement", [f"SELECT * FROM {TC} WHERE foo([?])"], [("root.0", "root[0]")], "list positions in brackets"),
    ("ExecuteStatement", ["x"], [("VariableReference", "Id")], "bare name"),
    ("ExecuteStatement", [f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': 1e999}}"], [(OVERFLOW, OVERFLOW + " under root")], "place of a literal"),
    ("ExecuteStatement", [f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': 123456789012345678901234567890123456789}}"],
     [("DynamoDB only supports precision up to 38 digits", "Attempting to store more than 38 significant digits in a Number under root")], "precision of a literal"),
    ("ExecuteStatement", [f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', 'x': <<>>}}"], [(" at 1:59:2", "")], "empty bag, no position"),
    ("ExecuteStatement", [f"INSERT INTO {TS} VALUE {{'pk': 'w2', 'sk': '1', \"x\": 1}}"], [("Actual type: VariableReference", "Actual type: Id")], "name as a tuple key"),
    ("ExecuteStatement", [f"UPDATE {TS} SET x = 1e999 WHERE pk = 'w' AND sk = '1'"], [(OVERFLOW, OVERFLOW + " under root")], "place of a literal"),
    ("ExecuteStatement", [f"UPDATE {TS} SET x = <<1, 1>> WHERE pk = 'w' AND sk = '1'"], [("Input collection contains duplicates", DUPS)], "members of a number set"),
    ("ExecuteStatement", [f"UPDATE {TS} SET x = foo(y) WHERE pk = 'w' AND sk = '1'"], [("Unrecognized function: foo", "Unrecognized function: foo at 1:27:3")], "position of the call"),
    ("ExecuteStatement", [f"UPDATE {TS} SET x = set_add(z, 1) WHERE pk = 'w' AND sk = '1'"], [("assignment value", "assignment value at 1:27:7")], "position of the call"),
    ("BatchExecuteStatement", [f"SELECT * FROM {TS} WHERE pk = 'p'"],
     [("Only single item select is supported", "Select statements within BatchExecuteStatement must specify the primary key in the where clause.")], "partial key read"),
    ("BatchExecuteStatement", [f"SELEC * FROM {TS}"], [(SYNTAX + f"SELEC * FROM {TS}", SYNTAX + "Expected data manipulation")], "syntax error reason"),
    ("ExecuteTransaction", ["SELEC"], [("VariableReference", "Id")], "bare name"),
    ("ExecuteTransaction", [f"INSERT INTO {TS} VALUE {{'pk': 't4', 'sk': '1'}}", "INSERT INTO partiql_o_missing VALUE {'pk': 't4', 'sk': '1'}"],
     cancelled({"Code": "None"}, RNF), "a missing table is a cancellation reason"),
    ("ExecuteTransaction", [f"SELECT * FROM {TS} WHERE pk = 1 AND sk = '1'"],
     [("Key attribute's data type should match its data type in table's schema: Key pk", KEY_SCHEMA["Message"])], "key type reason"),
    ("ExecuteTransaction", [f"UPDATE {TS} SET y = 1 WHERE pk = 'p'"], cancelled(KEY_SCHEMA), "partial key is a cancellation reason"),
    ("ExecuteTransaction", [f"INSERT INTO {TS} VALUE {{'pk': 't5', 'sk': '1', 'x': 1e999}}"], [(OVERFLOW, OVERFLOW + " under root")], "place of a literal"),
    ("ExecuteStatement", [f"SELECT * FROM \"{TI}\".\"nope\" WHERE pk = 'a'"], [(": nope", "")], "missing index, no name"),
    ("ExecuteStatement", [f"SELECT sk FROM {TC} WHERE pk = 'b' OR pk = 'a'"],
     lambda c: {"Items": c["response"]["Items"][1:] + c["response"]["Items"][:1]}, "reads by key in the order of the partition key values"),
    ("ExecuteStatement", [f"SELECT * FROM \"{TI}\".\"gix\" WHERE g = 'red' AND note = 'n1'"],
     refused("One or more parameter values were invalid: Secondary index gix does not project one or more filter attributes: [note]"),
     "a filter on an attribute the index does not project"),
    ("ExecuteStatement", [f"UPDATE {TS} SET pk = 'z' WHERE pk = 'w9' AND sk = '1'"],
     refused("One or more parameter values were invalid: Cannot update attribute pk. This attribute is part of the key"),
     "an update of a key attribute is refused before the item is read"),
    ("BatchExecuteStatement", [], lambda c: constraint("[]", "statements", "Member must have length greater than or equal to 1"), "request constraints"),
    # The request model's constraints, reported as "N validation error(s)
    # detected: Value '...' at '<path>' failed to satisfy constraint: ...".
    ("ExecuteStatement", lambda ss: len(ss) == 1 and len(ss[0]) > 8192,
     lambda c: constraint(c["body"]["Statement"], "statement", "Member must have length less than or equal to 8192"), "request constraints"),
    ("BatchExecuteStatement", lambda ss: len(ss) == 1 and len(ss[0]) > 8192,
     lambda c: constraint(c["body"]["Statements"][0]["Statement"], "statements.1.member.statement", "Member must have length less than or equal to 8192"), "request constraints"),
    ("ExecuteTransaction", lambda ss: len(ss) == 1 and len(ss[0]) > 8192,
     lambda c: constraint(c["body"]["TransactStatements"][0]["Statement"], "transactStatements.1.member.statement", "Member must have length less than or equal to 8192"), "request constraints"),
    ("BatchExecuteStatement", lambda ss: len(ss) == 26,
     lambda c: constraint("[" + ", ".join(
         f"BatchStatementRequest(statement={x}, parameters=null, consistentRead=null, returnValuesOnConditionCheckFailure=null)"
         for x in statements(c)) + "]", "statements", "Member must have length less than or equal to 25"), "request constraints"),
    ("ExecuteTransaction", [], lambda c: constraint("[]", "transactStatements", "Member must have length greater than or equal to 1"), "request constraints"),
]


def constraint(value, path, rule):
    return {"__type": "com.amazon.coral.validate#ValidationException",
            "Message": f"1 validation error detected: Value '{value}' at '{path}' failed to satisfy constraint: {rule}"}


def statements(c):
    b = c["body"]
    if "Statement" in b:
        return [b["Statement"]]
    return [s["Statement"] for s in b.get("Statements", b.get("TransactStatements", []))]


def apply_ours(cases):
    """Sets "ours" (and "ours_why") on the cases OURS names; every entry must
    match one case."""
    for op, stmts, change, why in OURS:
        match = stmts if callable(stmts) else (lambda ss, want=stmts: ss == want)
        hits = [c for c in cases if c["op"] == op and match(statements(c))]
        assert len(hits) == 1, (op, stmts, len(hits))
        c = hits[0]
        if callable(change):
            ours = change(c)
        elif isinstance(change, dict):
            ours = change
        else:
            text = json.dumps(c["response"])
            for old, new in change:
                assert json.dumps(old)[1:-1] in text, (stmts, old)
                text = text.replace(json.dumps(old)[1:-1], json.dumps(new)[1:-1])
            ours = json.loads(text)
        c["ours"], c["ours_why"] = ours, why


def main():
    if "--ours" in sys.argv:
        # Recompute "ours" from the recorded responses, without Local.
        path = os.path.join(HERE, "oracle.json")
        with open(path) as f:
            o = json.load(f)
        for c in o["cases"]:
            c.pop("ours", None)
            c.pop("ours_why", None)
        apply_ours(o["cases"])
        with open(path, "w") as f:
            json.dump(o, f, indent=1, sort_keys=True)
            f.write("\n")
        print(f"{len(OURS)} cases answered as the real service")
        return
    for t in TABLES:
        call("DeleteTable", {"TableName": t["TableName"]})
    setup = []
    for t in TABLES:
        code, out = call("CreateTable", t)
        assert code == 200, out
        setup.append({"op": "CreateTable", "body": t})
    for table, item in ITEMS:
        code, out = call("PutItem", {"TableName": table, "Item": item})
        assert code == 200, out
        setup.append({"op": "PutItem", "body": {"TableName": table, "Item": item}})
    cases = []
    for c in CASES:
        code, out = call(c["op"], c["body"])
        out.pop("NextToken", None)
        out.pop("ConsumedCapacity", None)
        cases.append({**c, "status": code, "response": out})
    apply_ours(cases)
    for t in TABLES:
        call("DeleteTable", {"TableName": t["TableName"]})
    with open(os.path.join(HERE, "oracle.json"), "w") as f:
        json.dump({"setup": setup, "cases": cases}, f, indent=1, sort_keys=True)
        f.write("\n")
    print(f"{len(cases)} cases")


if __name__ == "__main__":
    main()
