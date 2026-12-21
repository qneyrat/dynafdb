"""Expression corpus: runs every case against DynamoDB Local (http://localhost:8001,
tables exprprobe_h and exprprobe_r, created on first use) and writes oracle.json next
to this file. The Go tests replay oracle.json; they never call the oracle.

Run: AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=x ~/Dev/perso/dynafdb-tools/.venv/bin/python corpus.py
Then: go test ./internal/expr/ -update   (refreshes valid.golden, the printed ASTs)
"""
import json, os, re, sys, itertools
import boto3, botocore

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "oracle.json")
c = boto3.client("dynamodb", endpoint_url="http://localhost:8001", region_name="us-east-1",
                 aws_access_key_id="x", aws_secret_access_key="x")

V = {":v": {"S": "x"}, ":v2": {"S": "y"}, ":w": {"N": "1"}, ":w2": {"N": "2"}, ":wd": {"N": "1.50"},
     ":we": {"N": "1E2"}, ":b": {"BOOL": True}, ":l": {"L": [{"S": "a"}]}, ":l0": {"L": []},
     ":ss": {"SS": ["a"]}, ":ns": {"NS": ["1"]}, ":bs": {"BS": ["AQ=="]}, ":m": {"M": {"k": {"S": "v"}}},
     ":nl": {"NULL": True}, ":bin": {"B": "AQ=="}, ":bin2": {"B": "Ag=="}, ":bin3": {"B": "AQID"},
     ":bin4": {"B": "AQIDBA=="}, ":tS": {"S": "S"}, ":tN": {"S": "N"}, ":tx": {"S": "x"}, ":ts": {"S": "s"},
     ":tBOOL": {"S": "BOOL"}}
N = {"#n": "n", "#p": "pk", "#s": "sk", "#a": "a", "#st": "status", "#dot": "a.b", "#u": "é"}

cases = []

def add(op, expr, table="hash", names=None, values=None, keep=False, **extra):
    cs = {"op": op, "table": table, "expr": expr}
    cs.update(extra)
    txt = " ".join([expr] + [extra.get(k, "") for k in ("cond", "filter", "proj")])
    if keep:
        # explicit maps only, sent as given (an empty map is sent as empty)
        if names is not None:
            cs["names"] = list(names.items())
        if values is not None:
            cs["values"] = list(values.items())
    else:
        names = N if names is None else names
        values = V if values is None else values
        used_n = set(re.findall(r"#[A-Za-z0-9_]+", txt))
        used_v = set(re.findall(r":[A-Za-z0-9_]+", txt))
        names = {k: v for k, v in names.items() if k in used_n}
        values = {k: v for k, v in values.items() if k in used_v}
        if names:
            cs["names"] = list(names.items())
        if values:
            cs["values"] = list(values.items())
    cases.append(cs)

def C(*exprs, **kw):
    for e in exprs:
        add("cond", e, **kw)

def U(*exprs, **kw):
    for e in exprs:
        add("update", e, **kw)

def P(*exprs, **kw):
    for e in exprs:
        add("proj", e, **kw)

def K(*exprs, **kw):
    kw.setdefault("table", "range")
    for e in exprs:
        add("key", e, **kw)

def F(*exprs, **kw):
    for e in exprs:
        add("filter", e, **kw)

# ---------------------------------------------------------------- valid conditions
C("a = :v", "a <> :v", "a < :w", "a <= :w", "a > :w", "a >= :w", "a = :v AND b = :v OR c = :v AND NOT d = :v",
  "NOT NOT a = :v", "(a = :v) AND (b = :v)", "(a = :v)", "((a = :v) AND b = :v)", "(NOT (a = :v))",
  "a BETWEEN :w AND :w2", "a BETWEEN :v AND :v2", "a BETWEEN :bin AND :bin2", "a IN (:v)", "a IN (:v, :w, :b)",
  "a IN ((:v), :v)", "attribute_exists(a)", "attribute_not_exists(a.b[1])", "attribute_type(a, :tS)",
  "attribute_type(:v, :tN)", "begins_with(a, :v)", "begins_with(a, :bin)", "begins_with(:v, :v)",
  "contains(a, :v)", "contains(a, :l)", "contains(:w, :v)", "contains(size(a), :w)", "size(a) = :w",
  "size(a) = :v", "size(:l) = :w", "size(:v) < :w", "size(:ss) = :w", "size(a) BETWEEN :w AND :w2",
  "a BETWEEN :w AND size(b)", "a < size(b)", ":v < size(b)", "size(a) = size(a)", "size(a) = a",
  "a IN (size(b))", "size(a) IN (:w)", ":v = :v", ":v = :w", ":w2 < :w", ":v IN (:v)",
  ":v BETWEEN :v AND :v", "a = :b", "a <> :l", "a = :m", "a = :nl", "a.b[1].#n = :v", "a[1][2] = :v",
  "a[ 1 ] = :v", "a [1] = :v", "a. b = :v", "a .b = :v", "#n.#n = :v", "#st = :v", "#dot = :v", "#u = :v",
  "a1 = :v", "a_b = :v", "SIZE = :v", "size = :v", "a.size = :v", "contains = :v", "begins_with = :v",
  "attribute_exists = :v", "if_not_exists = :v", "list_append = :v", "convert = :v",
  "a = :v and b = :v", "a = :v AnD b = :v", "a\t=\n:v", "  a = :v  ", "(a) = :v", "a = (:v)",
  "(a) BETWEEN :v AND :v", "(a) IN (:v)", "size((a)) = :w", "(size(a)) = :w", "begins_with((a), :v)",
  "attribute_exists((a))", "a BETWEEN (:v) AND (:v)", "a IN (b, c)", "begins_with(a, b)",
  "a < :v AND NOT b > :v OR c >= :v", "attribute_exists(a) AND attribute_not_exists(b) OR contains(c, :v)",
  "a = :v OR b = :v AND c = :v", "NOT a = :v AND b = :v", "a.#n[0].b = :w")
# ---------------------------------------------------------------- syntax errors
C("a = ", "a = :v AND", "a = = :v", "(a = :v", "a = :v)", "a = 3", "a != :v", "a == :v", "a BETWEEN :v",
  "a IN ()", "a IN :v", "a", "a.b", "attribute_exists()", "a[01] = :v", "a[-1] = :v", "a[1.5] = :v",
  "a[] = :v", "a[b] = :v", "a[:v] = :v", "é = :v", "a = :", "a = #", " ", "a = :v;", "_a = :v", "1a = :v",
  "a-b = :v", "a$ = :v", "a a $", "a = :v AND b = = c", "abcdefgh = :v AND b == ccccccc",
  "a = :v AND (b = :v OR c = :v", "a IN (:v, :v,)", "a IN (:v :v)", "a BETWEEN :v :v", "a BETWEEN :v OR :v",
  "NOT", "NOT (a)", "(a)", "()", "a = :v)(", "a = :v b", ":v", "size() = :w", "  _a = :v", "a = 3  ",
  "  a = = :v  ", "a =   3   b", "a\t=\t3", "a < > :v", "a =< :v", "a >< :v", "add = :v", "a.add = :v",
  "AND = :v", "not = :v", "a.NOT = :v", "set = :v", "remove = :v", "a.in = :v", "between = :v",
  "or = :v", "delete = :v", "status = :v $", "a = :v AND", "attribute_exists(a", "attribute_exists(a,)",
  "begins_with(a :v)", "a IN (:v", "a IN (:v,", "a BETWEEN AND :v", "a = :v OR", "(a = :v))", "((a = :v)",
  "a = :v NOT", "NOT NOT", "a.", "a[", "a[1", "#", "#n.", ":v.a = :v", "a = :v.b", "a = :v[1]",
  "a = size", "size(a) =", "a IN (size(b)", "(a = :v) = :w", "a = (b = :v)", "😀 = :v", "a = :v 😀",
  "a = :v ", "a[99999999999999999999] = :v", "a[2147483648] = :v", "a[2147483647] = :v")
# ---------------------------------------------------------------- semantic errors (conditions)
C("a = :zz", "#zz = :v", "a = :v2x", "status = :v", "Status = :v", "a.status = :v", "a.b.name = :v",
  "size(a)", "foo(a)", "SIZE(a) = :v", "Begins_With(a, :v)", "ATTRIBUTE_EXISTS(a)", "attribute_exists(a, b)",
  "attribute_exists(:v)", "begins_with(a)", "contains(a, :v, b)", "size(size(a)) = :w", "attribute_type(a, :tx)",
  "attribute_type(a, :ts)", "if_not_exists(a, :v) = :v", "list_append(a, :l) = :v", "a = a", "a.b = a.b",
  "#a = a", "((a)) = :v", "((a = :v))", "(((a = :v)))", "NOT ((a = :v))", "((NOT a = :v))",
  "size(((a))) = :w", "attribute_exists(((a)))", "(a) BETWEEN ((:v)) AND :v", "((size(a))) = :w",
  "a IN (((:v)))", "a < :b", "a < :l", "a < :ss", "a < :m", "a < :nl", "a <= :ns", "a > :bs", "a >= :l0",
  ":b < a", "a BETWEEN :w AND :v", "a BETWEEN :v AND :w", "a BETWEEN :b AND :b", "a BETWEEN :w AND :b",
  "a BETWEEN :b AND :w", "a BETWEEN :ss AND :ss", "a BETWEEN :l AND :w", ":b BETWEEN a AND b",
  "a BETWEEN b AND :b", "a BETWEEN :w2 AND :w", "a BETWEEN :v2 AND :v", "a BETWEEN :bin2 AND :bin",
  "a BETWEEN :bin AND :w", "a BETWEEN :bin3 AND :w", "a BETWEEN :bin4 AND :w", "a BETWEEN :wd AND :v",
  "a BETWEEN :we AND :v", "a BETWEEN :we AND :wd", "a IN (a)", "a IN (:b, b, a)", "a BETWEEN a AND :w",
  "a BETWEEN b AND a", "begins_with(a, :w)", "begins_with(:w, a)", "begins_with(a, a)",
  "begins_with(size(a), :v)", "begins_with(a, size(b))", "contains(a, a)", "attribute_type(a, :w)",
  "attribute_type(:v, :ss)", "attribute_type(a, :ss)", "attribute_type(a, b)", "attribute_type(a, size(b))",
  "attribute_type(a)", "attribute_type(a, :tS, :tS)", "contains(a)", "attribute_not_exists(a, b)",
  "attribute_not_exists(:v)", "attribute_exists(size(a))", "attribute_exists(a) = :v", "a = attribute_exists(b)",
  "a = begins_with(b, :v)", "begins_with(a, :v) = :v", "NOT size(a)", "a = :v AND size(b)", "foo(a) = :v",
  "a = foo(b)", "size(a, b) = :w", "size(:w) = :w", "size(:b) = :w", "size(:nl) = :w", "size(a) < :b",
  "size(:l) < :b", "a = :v AND if_not_exists(a, :v) = :v", "begins_with(a) = :v", "if_not_exists(a) = :v",
  "attribute_exists(:v, b)", "begins_with(:w)")
# ---------------------------------------------------------------- precedence between checks
C("status = :zz", ":zz = status", "#x = :zz", ":zz = #x", "status = #x", "#x = status", "foo(:zz)",
  ":zz = foo(a)", "foo(status)", "foo(#x)", "begins_with(:zz)", "begins_with(status)", "attribute_exists(:zz)",
  "size(:zz)", "size(status)", "a < :b AND b = :zz", "b = :zz AND a < :b", "((a = :zz))", "((status = :v))",
  "a = a AND b = :zz", "b = :zz AND a = a", "a = :zz AND foo(a)", "foo(a) AND a = :zz", "a = a AND foo(b)",
  "foo(b) AND a = a", "a < :b AND foo(b)", "foo(b) AND a < :b", "a < :b AND begins_with(a)",
  "begins_with(a) AND a < :b", "attribute_exists(a, b) AND foo(c)", "foo(c) AND attribute_exists(a, b)",
  "size(a) AND foo(c)", "foo(c) AND size(a)", "((a = :v)) AND foo(c)", "foo(c) AND ((a = :v))",
  "((a = :v)) AND :zz = a", "a = :zz AND ((a = :v))", "a = :zz AND b = :yy", "a = :yy AND b = :zz",
  "a = #y AND #x = :v", "a < :b AND a BETWEEN :v AND :w", "a BETWEEN :v AND :w AND a < :b",
  "a < :b AND b = b", "b = b AND a < :b", "a = :v AND status = :v", "status = :v AND a = :zz",
  "a = :zz AND status = :v", "status = :v AND name = :v", "name = :v AND status = :v", "#x = :v AND #y = :v",
  "status = foo(a)", "status = :v AND size(a)", "size(a) AND status = :v", "foo(a) = size(b)",
  "size(a) AND if_not_exists(a, :v) = :v", "size(:b) = :zz", ":zz = size(:b)", "begins_with(size(:b), :zz)",
  "attribute_exists(:v, :zz)", "a IN (:v, :zz, :b)", "a BETWEEN :zz AND :b", "a BETWEEN :b AND :zz",
  "attribute_exists(a) AND attribute_type(a, b) AND attribute_exists(:v, b)")
# ---------------------------------------------------------------- limits
many = {f":v{i}": {"S": "x"} for i in range(101)}
C("a IN (" + ", ".join(f":v{i}" for i in range(100)) + ")", values=many)
C("a IN (" + ", ".join(f":v{i}" for i in range(101)) + ")", values=many)
C("a IN (" + ", ".join(f":v{i}" for i in range(101)) + ") AND foo(b)", values=many)
C("a IN (" + ", ".join(":zz" for i in range(101)) + ")")
C("a IN (" + ", ".join("a" for i in range(101)) + ")")
C("a IN (" + ", ".join("status" for i in range(101)) + ")")
C("a IN (" + ",".join([":v"] * 101) + ") AND a = :zz", "a = :zz AND a IN (" + ",".join([":v"] * 101) + ")")
deep = lambda d: ".".join(["a"] * d)
C(deep(32) + " = :v", deep(33) + " = :v", deep(34) + " = :v", "a" + "[0]" * 32 + " = :v", "a" + "[0]" * 31 + " = :v",
  deep(33) + " = :zz", "status = :v AND " + deep(33) + " = :v", "foo(b) AND " + deep(33) + " = :v",
  "((a = :v)) AND " + deep(33) + " = :v", deep(33) + " = :v AND status = :v",
  deep(33) + " = :v AND a IN (" + ",".join([":v"] * 101) + ")",
  "a IN (" + ",".join([":v"] * 101) + ") AND " + deep(33) + " = :v")
C(" AND ".join(["a = :v"] * 150), " AND ".join(["a = :v"] * 151), " OR ".join(["a=:v"] * 151),
  "NOT " * 299 + "a = :v", "NOT " * 300 + "a = :v", " AND ".join(["attribute_exists(a)"] * 150),
  " AND ".join(["attribute_exists(a)"] * 151), " AND ".join(["size(a) = :w"] * 100),
  " AND ".join(["size(a) = :w"] * 101), " AND ".join(["a BETWEEN :v AND :v"] * 151),
  " AND ".join(["a IN (:v, :v)"] * 151), " AND ".join(["a=:v"] * 151) + " AND status = :v",
  " AND ".join(["a=:v"] * 151) + " AND foo(a)", " AND ".join(["a=:v"] * 151) + " AND a = :zz",
  " AND ".join(["a=:v"] * 151) + " AND ((a = :v))", " AND ".join(["a=:v"] * 151) + " AND a = a",
  " AND ".join(["a=:v"] * 151) + " AND a < :l", " AND ".join(["a=:v"] * 151) + " AND #x = :v",
  " AND ".join(["a = :v"] * 151) + " AND a IN (" + ",".join([":v"] * 101) + ")",
  " AND ".join(["a = :v"] * 151) + " AND " + deep(33) + " = :v")
C("a" * 4092 + " = :v", "a" * 4091 + " = :v", "a" * 4093 + " = :v $", "é" * 2049, "a" * 4090 + "é = :v",
  "a = :v OR " * 410 + "a = :v", "😀" * 1025, "", "😀" * 2048 + " = :v")
F("a = :v", "a = ", "a = :zz", "status = :v", "a" * 4097, "", "((a = :v))")
# redundant parentheses versus a syntax error (which one DynamoDB reports first)
C("((a)) = = :w", "((a) = = :w", "((a = :v)) AND", "a = :v AND ((b = :v)) )", "a = = :v AND ((b = :v))",
  "((a = :v) AND", "(((a)) = :v", "size(((a))) = = :w", "((a)) $", "((a = :v)) b", "NOT ((a)) = = :w",
  "((a)).b = :v", "((a) $", "((a) = :v", "((a)) = :v AND (b = :v", "((a)) IN (:v", "a IN (((:v)), ", "((:v",
  "(((a = :v)", "((a = :v))) = :v", "((a)) == :w", "(((a)) = :v)", "((size(a))) = = :w", "(((a))) $")
U("SET a = ((:v)) REMOVE", "SET a = ((:v)), = :w", "SET a = ((:w)) + :w", "SET a = ((:w) + :w",
  "SET a = (((:w) + :w)", "SET a = list_append(((:w)), ", "SET a = ((:w)) +", "SET a = ((:w))#a+ :w)",
  "SET a = if_not_exists(b, ((:w))) +", "SET a = (((:w))) REMOVE")
# key attributes read through nested paths, and updates of key attributes
C("pk.x = :v", "pk[0] = :v", "attribute_exists(pk.x)", "a.pk = :v", "pk.x = :zz", "pk.x = :v AND a = a",
  "size(pk.x) = :w", "pk[2147483647] = :v", "pk = :v", "#p.x = :v")
C("sk.x = :v", "sk.x = :v AND pk.y = :v", "pk.y = :v AND sk.x = :v", table="range")
F("pk.x = :v", "pk = :v")
F("sk.x = :v", table="range")
P("pk.x", "a, pk[1]", "pk")
U("SET a = pk.x", "SET pk.x = :v", "REMOVE pk.x", "SET pk = :v", "ADD pk :w", "DELETE pk.x :ss", "SET pk = :v, a = pk.x",
  "SET a = pk.x, pk = :v", "SET a = sk.x REMOVE pk", "SET a = if_not_exists(pk.x, :v)", "SET a = pk + :w")
U("SET a = sk.x, b = pk.y", "SET b = pk.y, a = sk.x", "SET sk = :w REMOVE pk", "REMOVE pk SET sk = :w", "SET sk = :w",
  "SET a = sk[0]", table="range")
add("update", "SET pk = :v", cond="pk.x = :v")
add("update", "SET a = :v", cond="a = :v AND pk.x = :v")
add("update", "SET a = pk.x", cond="pk.y = :v")
add("key", "pk = :v", table="range", filter="sk.x = :v", proj="pk.y")
add("key", "pk.z = :v", table="range", filter="sk.x = :v", proj="pk.y")
add("key", "pk = :v", table="range", filter="a = :v", proj="pk.y, sk.x")
add("key", "pk = :v AND sk.y = :w", table="range", filter="a = :v")
add("key", "sk.y = :w AND pk.x = :v", table="range")
add("cond", "pk.x = :v", values={":v": V[":v"], ":q": V[":v"]}, keep=True)
# ---------------------------------------------------------------- placeholder maps and unused
add("cond", "a = :v", values={":k13": V[":v"], ":k9": V[":v"], ":v": V[":v"]}, keep=True)
add("cond", "a = :v", values={":k9": V[":v"], ":k13": V[":v"], ":v": V[":v"]}, keep=True)
for n in (9, 10, 11, 22, 23):
    used = [f":v{i}" for i in range(1, n + 1)]
    vals = {":k14": V[":v"], ":k20": V[":v"]}
    for u in used:
        vals[u] = V[":v"]
    add("cond", "a IN (%s)" % ", ".join(used), values=vals, keep=True)
add("cond", "#v = :v", names={"#k13": "x", "#k9": "y", "#v": "z"}, keep=True)
add("cond", "#v = :v", names={"#k9": "x", "#k13": "y", "#v": "z"}, keep=True)
add("cond", "a = :v", names={"#x": "x"}, values={":v": V[":v"], ":w": V[":w"]}, keep=True)
add("cond", "(a) = :v", values=V, keep=True)
add("cond", "a = :v", names={"#a.b": "x"}, keep=True)
add("cond", "a = :v", names={"a": "x"}, keep=True)
add("cond", "a = :v", names={"#": "x"}, keep=True)
add("cond", "a = :v", names={"#a": ""}, keep=True)
add("cond", "#a = :v", names={"#a": ""}, keep=True)
add("cond", "a = :v", names={}, values={"v": V[":v"]}, keep=True)
add("cond", "a = :v", values={"v": V[":v"]}, keep=True)
add("cond", "a = :v", values={":": V[":v"]}, keep=True)
add("cond", "a = :v", values={":v-": V[":v"]}, keep=True)
add("cond", "a = :v", values={":v": V[":v"], "w": V[":v"]}, keep=True)
add("cond", "a = :v", names={"a": "x", "#b": "y"}, values={"v": V[":v"]}, keep=True)
add("cond", "a = :zz", names={"#x": "x"}, keep=True)
add("cond", "#n = :v", names={"#n": "x", "#q": "q"}, values={":v": V[":v"], ":w": V[":w"]}, keep=True)
add("cond", "a = :v", values={":v": V[":v"], ":a": V[":v"], ":q": V[":v"], ":b": V[":v"]}, keep=True)
# ---------------------------------------------------------------- update expressions
U("SET a = :v", "SET a = :v, b = :v", "SET a = :v REMOVE b, c ADD d :w DELETE e :ss",
  "DELETE e :ss ADD d :w REMOVE b SET a = :v", "set a = :v", "Set a = :v remove b", "SET a[1] = :v, a[2] = :v",
  "SET a.b = :v, a.c = :v", "SET a = :w + :w", "SET a = :w - :w", "SET a = a + :w", "SET a = b + c",
  "SET a = (:w + :w)", "SET a = :w + (:w)", "SET a = ((:w) + :w)", "SET a = (:w) + (:w)", "SET a = (:v)",
  "SET a = if_not_exists(a, :v)", "SET a = if_not_exists(a, :w) + :w", "SET a = :w + if_not_exists(a, :w)",
  "SET a = list_append(a, :l)", "SET a = list_append(:l, a)", "SET a = list_append(:l, :l0)",
  "SET a = list_append(if_not_exists(a, :l), :l)", "SET a = (if_not_exists(a, :w))", "SET a = list_append((:l), :l)",
  "SET a = b", "SET a = a", "REMOVE a[1]", "ADD a :ss", "ADD a :ns", "ADD a :bs", "ADD a :w", "ADD a.b :w",
  "ADD a[1] :w", "DELETE a :ss", "DELETE a :ns", "DELETE a :bs", "DELETE a.b :ss", "SET pk.x = :v",
  "SET a = size", "SET a = if_not_exists(b, c)", "SET a = if_not_exists(b, if_not_exists(c, :v))",
  "SET a = if_not_exists(b, :v) + :w", "SET a = if_not_exists(b, :ss) + :w",
  "SET a = list_append(if_not_exists(b, :v), :l)", "REMOVE a, b, c[0], d.e", "SET #n = :v, #a.#n = :w",
  "SET #dot = :v REMOVE a.b", "SET a = :v, a1 = :v", "SET a[0] = :v, a[0][0] = :v" if False else "SET a[0].b = :v, a[1].b = :v",
  "SET a = :v", "SET\ta\n=\n:v")
U("SET a = :v,", "SET a = :v b = :v", "SET", "", " ", "SET a", "SET a =", "SET a = :v SET", "SET :v = a",
  "SET a = :v = :v", "REMOVE :v", "REMOVE a = :v", "ADD a b", "ADD a :w + :w", "ADD a, :w", "DELETE a b",
  "ADD :w a", "SET a = :v, REMOVE b", "SET a = :v WHERE", "SET (a) = :v", "ADD a (:w)",
  "SET a = :w + :w + :w", "SET a = list_append(a + :w, :l)", "SET a = (:w + :w) + :w", "SET a = :w + -:w",
  "SET a = if_not_exists(a, :w + :w)", "UPDATE a = :v", "SET a = :v;", "SET a.b. = :v", "SET a[x] = :v",
  "REMOVE", "REMOVE a,", "ADD", "ADD a", "DELETE a", "SET a = :v ADD", "SET a = +:w", "SET a = :w +",
  "SET a = (:w", "SET a = :w)", "SET a = ()", "SET a = foo(", "SET a = foo()", "SET a == :v",
  "SET a = :v, , b = :v", "a = :v", "SET a = :v, b", "SET status = :v $")
U("REMOVE a REMOVE b", "ADD a :w ADD b :w", "DELETE a :ss DELETE b :ss", "REMOVE a SET b = :v REMOVE c",
  "SET a = :v SET b = :v", "SET a = :v, a = :v", "SET a = :v REMOVE a", "SET a.b = :v REMOVE a.b.c",
  "SET a.b = :v REMOVE a", "SET a[1] = :v, a.b = :v", "SET a.b = :v, a[1] = :v", "SET a[1] = :v, a[1] = :v",
  "SET a.b.c = :v, a.b = :v", "SET a.b = :v, a.b.c = :v", "SET a.b = :v, a[1].c = :v", "SET a[1].c = :v, a.b = :v",
  "REMOVE a, a.b", "REMOVE a.b, a", "ADD a :w REMOVE a", "REMOVE a ADD a :w", "ADD a :w DELETE a :ss",
  "SET a = :v + :w", "SET a = :b + :w", "SET a = :ns + :w", "SET a = :w - :v", "SET a = :ss - :ss",
  "SET a = if_not_exists(:v, a)", "SET a = if_not_exists(a)", "SET a = if_not_exists(a, :v, :v)",
  "SET a = list_append(:v, a)", "SET a = list_append(a, :v)", "SET a = list_append(a)",
  "SET a = list_append(:v, :w)", "SET a = list_append(:w, :v)", "SET a = list_append(:l, :l, :l)",
  "SET a = size(b)", "SET a = attribute_exists(b)", "SET a = foo(b)", "SET a = begins_with(b, :v)",
  "SET a = contains(b, :v)", "SET a = attribute_type(b, :tS)", "SET a = attribute_not_exists(b)",
  "SET a = ((:v))", "SET a = ((list_append(:l, :l)))", "SET a = list_append(:l, :l) + :w",
  "SET a = :w + list_append(:l, :l)", "SET a = if_not_exists(b, :v) + list_append(:l, :l)", "SET a = if_not_exists(b, b)",
  "ADD a :v", "ADD a :b", "ADD a :l", "ADD a :m", "ADD a :nl", "ADD a :bin", "DELETE a :v", "DELETE a :w",
  "DELETE a :l", "DELETE a :bin", "DELETE a :b", "DELETE a :nl", "DELETE a :m", "SET status = :v",
  "REMOVE a.name", "SET a = :zz", "SET #zz = :v", "SET a = #zz", "ADD a :zz", "DELETE a :zz", "REMOVE #zz",
  "SET a = :w + :zz", "SET a = if_not_exists(b, :zz)", "SET a = list_append(:zz, :l)",
  "SET " + deep(33) + " = :v", "SET a = " + deep(33), "SET Size = :v, SIZE = :v")
U("SET a = :zz REMOVE a", "REMOVE a SET a = :zz", "SET a = :zz SET b = :v", "SET a = :v SET b = :zz",
  "SET a = :v SET b = :v REMOVE a", "SET a = :v REMOVE a REMOVE b", "SET a = :v + :w REMOVE a",
  "REMOVE a SET a = :v + :w", "SET a = foo(b) REMOVE a", "REMOVE a SET a = foo(b)", "SET a = :zz, b = foo(c)",
  "SET b = foo(c), a = :zz", "SET status = :v REMOVE status", "REMOVE status SET status = :zz",
  "SET a = ((:v)) REMOVE a", "SET a = ((:zz))", "SET a = :v + :w, b = :zz", "SET b = :zz, a = :v + :w",
  "ADD a :v SET b = :zz", "SET b = :zz ADD a :v", "SET a = :zz, b = :yy", "SET a = :zz REMOVE b ADD c :yy",
  "ADD c :yy SET a = :zz", "ADD c :yy DELETE d :xx", "DELETE d :xx ADD c :yy", "SET a = ((:v)) SET b = :v",
  "SET a = foo(b) SET b = :v", "SET status = :v SET b = :v", "SET #x = :v REMOVE #x", "SET #x = :v REMOVE a",
  "SET a = :v REMOVE #x", "SET a = :zz, a.b = :v", "SET a = status, b = :v", "SET a = :w + :v, b = :b + :w",
  "SET a = if_not_exists(:zz, b)", "SET a = if_not_exists(:v, :zz)", "SET a = if_not_exists(b, :v, :zz)",
  "SET a = if_not_exists(:zz)", "SET a = list_append(:zz)", "ADD a :w, b :zz", "ADD a :v, b :zz",
  "ADD a :w, a :w", "ADD a :w, b :v, c :b", "DELETE a :w, b :v", "SET a = foo(b), c = bar(d)",
  "SET status = :v, b = name", "SET b = name, status = :v", "SET #x = :v REMOVE #y", "SET a = #x, b = #y",
  "SET a = #x REMOVE status", "SET a = :zz REMOVE #x", "SET a = :v REMOVE a, #x", "SET a = ((:v)), b = foo(c)",
  "SET a = foo(c), b = ((:v))", "SET #x = :v SET b = :v", "SET a = #x, b = :v, b.c = :v",
  "SET a = #x REMOVE b ADD c :zz", "SET a = :v REMOVE b ADD c :zz, b :w", "SET a = size(b) REMOVE status",
  "SET a = list_append(a, :l), b = list_append(c)", "SET a = :b + :w, b = list_append(c)",
  "SET b = list_append(c), a = :b + :w", "SET a = if_not_exists(:v, b), c = if_not_exists(d)",
  "SET c = if_not_exists(d), a = if_not_exists(:v, b)", "SET a = :w + size(b)", "SET a = size(b) + :w",
  "SET a = attribute_exists(b) + :w", "REMOVE a.#x, b", "SET a = :v REMOVE b, b", "SET #a = #b",
  "SET a = #x + #y", "SET #a = list_append(#b, #c)", "SET #a = :zz", "SET a = :zz + :yy",
  "SET a = :v, a = :zz", "SET " + deep(33) + " = :v REMOVE #y", "SET #y = :v REMOVE " + deep(33),
  "SET b = " + deep(33) + ", c = :v, c = :v")
# overlap reporting
U("SET a = :v, a.b = :v, a.c = :v", "SET a = :v, a.c = :v, a.b = :v", "SET a.b = :v, a.c = :v, a = :v",
  "SET a.c = :v, a.b = :v, a = :v", "SET a.b = :v, a = :v, a.c = :v", "SET a.c = :v, a = :v, a.b = :v",
  "SET x = :v, a.b = :v, a = :v", "SET a.b = :v, x = :v, a = :v, a.b.c = :v", "REMOVE b, c, b", "REMOVE c, b, b",
  "REMOVE b, b, c", "REMOVE c, c, b", "REMOVE b, c, c", "REMOVE x, b, x", "REMOVE b, x, x", "REMOVE x, x, b",
  "REMOVE b, x, b", "REMOVE a, a", "REMOVE a, b, a", "REMOVE a, b, c, a", "REMOVE a, b, c, d, a",
  "REMOVE a, d, c, b, a", "REMOVE z, y, a, a", "REMOVE a.b, a.b", "REMOVE a.b, a.c, a.b", "REMOVE a.b, x.c, a.b",
  "REMOVE x.c, a.b, a.b", "REMOVE a.b, a.b, x.c", "REMOVE a.b.c, a", "REMOVE a, a.b.c", "REMOVE a.b.c, a.b.d, a",
  "REMOVE a.b.d, a.b.c, a", "REMOVE a.x, a.b.c, a", "REMOVE a.b.c, a.x, a", "REMOVE a, a.x, a.b.c",
  "REMOVE a[1], a.b", "REMOVE a.b, a[1]", "REMOVE a[1], a[1]", "REMOVE a[1], a[2], a.b", "REMOVE a.b, a[1], a[2]",
  "REMOVE a.b, a.c, a[1]", "REMOVE a[1].b, a[1][2]", "REMOVE a[1][2], a[1].b", "REMOVE a.b, a[1], a",
  "REMOVE a, a.b, a[1]", "REMOVE a, z.q, a.b", "REMOVE a, a.b.y, a.c.x", "REMOVE a, a.c.x, a.b.y", "REMOVE q, a, q",
  "REMOVE a, q, a", "REMOVE a[1], a[17], a[1]", "REMOVE a[17], a[1], a[17]", "REMOVE a.b, z, a", "REMOVE b, a.x, b",
  "REMOVE b, z.x, b", "REMOVE b, z.x.y, z.w, b", "REMOVE z.w, z.x.y, b, b", "REMOVE a.b, a.z.q, a.b",
  "REMOVE a, z.q, a.b.c", "REMOVE a.b, a[1], a.c", "REMOVE a[1], z.x, a.b", "REMOVE a[1].x, a.b", "REMOVE a, p, a",
  "REMOVE p, a, p", "REMOVE x[0], x[15], x[0]", "REMOVE x[15], x[0], x[15]", "REMOVE x[16], x[0], x[16]",
  "REMOVE x[0], x[16], x[0]", "REMOVE aa, b, aa", "REMOVE x.a, x.p, x.a", "REMOVE a, b, c, d, e, f, g, a",
  "REMOVE g, f, e, d, c, b, a, g", "SET #dot = :v REMOVE #dot", "SET #n = :v REMOVE n",
  "REMOVE x[3], x[1], x[2], x[3]", "REMOVE x.b, x.c, x[0]", "REMOVE m.k1, m.k2, m.k3, m.k1",
  "REMOVE " + ", ".join(f"r{i}" for i in range(14)) + ", r0")
names2 = ["".join(p) for p in itertools.product("abcdefghijklmnopqrstuvwxyz", repeat=2)
          if "".join(p).upper() not in ("AS", "AT", "BY", "DO", "GO", "IF", "IN", "IS", "NO", "OF", "ON", "OR", "TO", "UP")]
U("SET " + ",".join([f"a{i}=:w+:w" for i in range(150)]), "SET " + ",".join([f"a{i}=:w+:w" for i in range(301)]),
  "SET " + ",".join([f"a{i}=:w" for i in range(301)]), "SET " + ",".join([f"{names2[i]}=if_not_exists(b,:w)+:w" for i in range(151)]),
  "SET " + ",".join([f"{names2[i]}=if_not_exists(b,:w)" for i in range(151)]),
  "SET " + "a" * 4088 + " = :v", "SET " + "a" * 4087 + " = :v")
add("update", "SET a = :v", cond="a = = :v")
add("update", "SET a = = :v", cond="a = = :v")
add("update", "SET a = :zz", cond="a = = :v")
add("update", "SET #x = :v", cond="#y = :v")
add("update", "SET a = :v", cond="a = a")
add("update", "SET a = :v, a = :v", cond="#y = :v")
add("update", "SET a = :v SET b = :v", cond="a = = :v")
add("update", "SET a = :v", cond="a = :v", values={":v": V[":v"], ":w": V[":w"]}, keep=True)
add("update", "SET a = :v, b = :v", values={":v": V[":v"]}, keep=True)
# ---------------------------------------------------------------- projections
P("a, b.c, d[1], #n", "a,b", "a[1][2].b", "#dot, a.b", "a, #a.b", "size", "a.b, a.c", "x, a.b[0], a.b[1]")
P("a, a", "a, a.b", "a.b, a", "a[1], a.b", "a.b, a.c, a", "a, ", ",a", " ", "", "a b", "size(a)", "(a)", "status",
  "#x", "foo(a)", "a.status", "a.b, status, foo", "status, #x", "#x, status", "a, b, a", "b, a, b",
  "c, a.b, a.c, a", "#x, #y", "#x." + deep(32), deep(33) + ", #y", "#y, " + deep(33), deep(33) + ", status",
  ":v", "a = :v", "a.", "a[", "a[0", "a[0]]", "a;", "a, #st, #st", "a.#dot, a.b", "a" * 4097, "a" * 4096,
  "a, b, c, a.b")
add("proj", "a, #x", names={"#x": "y", "#z": "q"}, keep=True)
# ---------------------------------------------------------------- key conditions
K("pk = :v", "pk = :v AND sk = :w", "sk = :w AND pk = :v", "pk = :v AND sk < :w", "pk = :v AND sk <= :w",
  "pk = :v AND sk > :w", "pk = :v AND sk >= :w", "pk = :v AND sk BETWEEN :w AND :w2", ":v = pk",
  "pk = :v AND :w = sk", "pk = :v AND :w < sk", "pk = :v AND :w >= sk", "(pk = :v)", "(pk = :v) AND (sk = :w)",
  "(pk = :v AND sk = :w)", "pk = (:v)", "#p = :v", "#p = :v AND #s = :w", "pk = :v AND (sk = :w)")
K("pk = :v", table="hash")
K("pk = :v AND sk <> :w", "pk = :v AND sk IN (:w)", "pk = :v AND contains(sk, :w)", "pk = :v AND attribute_exists(sk)",
  "pk = :v AND NOT sk = :w", "NOT pk = :v", "pk = :v OR sk = :w", "pk < :v", "pk <> :v", "pk BETWEEN :v AND :v",
  "begins_with(pk, :v)", "sk = :w", "sk = :w AND sk = :w", "pk = :v AND pk = :v", "pk = :v AND sk = :w AND sk = :w",
  "pk = :v AND sk = :w AND pk = :v", "pk = :v AND x = :w", "x = :v", "x = :v AND pk = :v", "pk = :v AND sk = :v",
  "pk = :w", "pk = :v AND sk = :b", "pk = :v AND sk = :l", "pk = :v AND begins_with(sk, :v)", "pk = sk",
  "pk = :v AND sk = pk", "pk.x = :v", "pk[0] = :v", "pk = :v AND sk.x = :w", "size(pk) = :w",
  "pk = :v AND size(sk) = :w", "pk = :v AND :v = :v", ":v = :v", "pk = :v AND sk = :w AND x = :w",
  "pk = :v AND (sk = :w AND x = :w)", "pk = :v AND sk < size(x)", "pk = :v AND sk = x", "pk = x",
  "sk = :w AND x = :v", "x = :v AND y = :w", "pk = :v AND (sk = :w OR sk = :w)", "pk = :v AND NOT (sk = :w)",
  "NOT (pk = :v AND sk = :w)", "pk IN (:v)", "attribute_exists(pk)", "attribute_exists(pk) AND sk = :w",
  "pk = :v AND attribute_type(sk, :tx)", "pk = :v AND attribute_type(sk, :tN)", "pk = :v AND attribute_not_exists(sk)",
  "contains(pk, :v)", "pk = :v AND begins_with(sk, :w)", "pk = :zz", "status = :v", "pk = :v AND foo(sk)", "",
  "pk = :v AND", "pk = pk", "pk = :v AND sk BETWEEN :w2 AND :w", "pk = :v AND sk BETWEEN :v AND :w",
  "pk = :v AND begins_with(sk, :b)", "pk = :v AND begins_with(sk, :bin)", "pk = :v AND begins_with(:w, sk)",
  "pk = :v AND sk BETWEEN :w AND sk", "pk = :v AND x = :w AND other = :w")
K("pk = :v AND sk = :w AND x <> :w", "x <> :w AND pk = :v AND sk = :w", "size(pk) = :w AND sk <> :w",
  "sk <> :w AND size(pk) = :w", "pk = sk AND x <> :w", "x <> :w AND pk = sk",
  "pk = :v AND sk = :w AND x = :w AND y = :w", "pk = :v AND pk = :v AND x = :w", "pk = :v AND x = :w AND pk = :v",
  "x = :w AND pk = :v AND pk = :v", "pk.x = :v AND pk = sk", "pk = sk AND pk.x = :v", "pk = sk AND pk = :v",
  "pk = :v AND pk = sk", ":v = :v AND pk = sk", "pk = sk AND :v = :v", "pk < :v AND sk = :w AND x = :w", "pk < :w",
  "sk = :v", "sk < :w AND pk < :v", "pk < :v AND sk = :v", "pk = :w AND sk = :v", "pk.x = :v AND size(sk) = :w",
  "size(sk) = :w AND pk.x = :v", "pk = :w AND sk.x = :w", "sk.x = :w", "x.y = :v AND pk = :v", "pk = :v AND x.y = :v",
  "pk = :v AND x = :v", "pk = :v AND sk BETWEEN :v AND :v", "pk = :v AND sk BETWEEN :w AND :v",
  "pk = :v AND sk BETWEEN x AND :w", "pk = :v AND sk BETWEEN :w AND x", "pk = :v AND sk BETWEEN :w AND size(x)",
  "pk = :v AND :w BETWEEN sk AND :w", "pk = :v AND begins_with(sk, x)", "pk = :v AND begins_with(sk, size(x))",
  "pk = :v AND sk = :ss", "pk = :ss", "pk = :v AND sk <> :w AND x = :w", "(pk = :v AND sk = :w) AND x = :w",
  "pk = :v AND sk = :w AND (x = :w OR y = :w)", "pk = :v AND sk = :w AND NOT x = :w", "pk = size(x)",
  ":v = size(x)", "size(x) = size(y)", "pk = :v AND x = :w AND y = :w", "x = :v AND y = :w AND z = :w",
  "x = :v AND x = :v", "pk = :v AND sk = sk", "x <> :w AND pk.x = :v", "x <> :w AND y.z = :v",
  "size(sk) = :w AND x.y = :v", "pk = :v AND size(sk.x) = :w", "x.y = :v AND pk.x = :v", "pk.x = :v AND x.y = :v",
  "x.y = :v AND pk = sk", "pk = sk AND x.y = :v", "x[1] = :v", "pk[1] = :v", "#p.x = :v", "#dot = :v",
  "pk = :v AND :w BETWEEN :w AND sk", "pk = :v AND :w BETWEEN :w AND :w", "pk = :v AND begins_with(:v, :v)",
  "pk = :v AND sk BETWEEN x AND y", "pk = sk AND sk = :w", "sk = :w AND pk = :v AND x = :w", "x.y = z",
  ":w BETWEEN sk AND x", "size(x.y) = :w", "x.y BETWEEN :w AND z", "begins_with(x.y, z)",
  "pk = :v AND pk = :v AND x <> :w", "pk = :v AND pk = :v AND x = :w AND y = :w", "pk = :v AND sk = :nl",
  "pk = :bin", "pk = :v AND sk BETWEEN :w AND :w")
K("pk = :v AND sk = :w", "pk = :v AND sk < :w", "pk = :v AND x = :w", "x = :w AND pk = :v", "pk = :v AND pk = :v",
  "pk = :w", "sk = :v", table="hash")
# sort keys of type S and B, partition key of type N
K("pk = :v AND begins_with(sk, :v)", "pk = :v AND begins_with(sk, :v2)", "pk = :v AND sk BETWEEN :v AND :v2",
  "pk = :v AND sk BETWEEN :v2 AND :v", "pk = :v AND sk = :w", "pk = :v AND sk BETWEEN :w AND :w2",
  "pk = :v AND begins_with(sk, :bin)", "pk = :v AND sk < :v2", "pk = :v AND :v2 > sk", "pk = :v AND sk >= :bin",
  "pk = :v AND begins_with(sk, :w)", "pk = :v AND sk = :ss", table="srange")
K("pk = :w AND begins_with(sk, :bin)", "pk = :w AND sk BETWEEN :bin AND :bin2", "pk = :w AND sk BETWEEN :bin2 AND :bin",
  "pk = :w AND sk = :v", "pk = :v AND sk = :bin", "pk = :w2 AND sk < :bin3", "pk = :w AND begins_with(sk, :v)",
  "pk = :we", "pk = :w AND sk = :bs", table="brange")
add("key", "pk = = :v", table="range", filter="a = = :v", proj="a b")
add("key", "pk = :v", table="range", filter="a = = :v", proj="a b")
add("key", "pk = :v", table="range", filter="#x = :v", proj="a b")
add("key", "pk = :v", table="range", filter="a = = :v", proj="#x")
add("key", "#y = :v", table="range", filter="#x = :v", proj="#z")
add("key", "pk = :zz", table="range", filter="a = = :v")
add("key", "pk = :v AND sk <> :w", table="range", filter="a = = :v")
add("key", "pk = :v AND sk <> :w", table="range", filter="a = :zz")
add("key", "pk = :v AND sk <> :w", table="range", filter="pk = :v")
add("key", "pk = :v AND sk <> :w", table="range", filter="a = :v", proj="a, a")
add("key", "pk = :v", table="range", filter="a = :zz", proj="a, a")
add("key", "pk = :v", table="range", filter="((a = :v))", proj="status")
add("key", "pk = :v", table="range", filter="status = :v", proj="#q")
add("key", "pk = :v AND sk = :v", table="range", filter="a = :v", proj="a, a")
add("key", "pk = = :v", table="range", proj="a b")
add("key", "pk = :zz", table="range", proj="#q")
add("key", "pk = = :v", table="range", proj="a, a")
add("key", "pk = = :v", table="range", filter="a = :v")
add("key", "pk = :v AND sk <> :w", table="range", proj="#q")
add("key", "pk = :v AND sk = :v", table="range", filter="a = :v", proj="a", values=V, keep=True)
add("key", "pk = :v AND sk <> :w", table="range", names={"#q": "x"}, values={":v": V[":v"], ":w": V[":w"]}, keep=True)
add("key", "pk = :v AND sk = :w", table="range", filter="a = :v2", proj="#n, b")
add("key", "pk = :v", table="range", filter="a = :v", proj="#n", names={"#n": "x", "#m": "y"}, keep=True)


TABLES = {  # corpus table name -> (DynamoDB Local table, key of the probe item)
    "hash": ("exprprobe_h", {"pk": {"S": "probe"}}),
    "range": ("exprprobe_r", {"pk": {"S": "probe"}, "sk": {"N": "1"}}),
    "srange": ("exprprobe_s", {"pk": {"S": "probe"}, "sk": {"S": "1"}}),
    "brange": ("exprprobe_b", {"pk": {"N": "1"}, "sk": {"B": "AQ=="}}),
}


def run(cs):
    table, key = TABLES[cs["table"]]
    kw = {"TableName": table}
    if "names" in cs:
        kw["ExpressionAttributeNames"] = dict(cs["names"])
    if "values" in cs:
        kw["ExpressionAttributeValues"] = dict(cs["values"])
    op = cs["op"]
    c.delete_item(TableName=table, Key=key)
    if op == "cond":
        kw.update(Key=key, ConditionExpression=cs["expr"]); f = c.delete_item
    elif op == "filter":
        kw.update(FilterExpression=cs["expr"]); f = c.scan
    elif op == "update":
        kw.update(Key=key, UpdateExpression=cs["expr"])
        if cs.get("cond"):
            kw["ConditionExpression"] = cs["cond"]
        f = c.update_item
    elif op == "proj":
        kw.update(Key=key, ProjectionExpression=cs["expr"]); f = c.get_item
    elif op == "key":
        kw["KeyConditionExpression"] = cs["expr"]
        if cs.get("filter"):
            kw["FilterExpression"] = cs["filter"]
        if cs.get("proj"):
            kw["ProjectionExpression"] = cs["proj"]
        f = c.query
    try:
        f(**kw)
        return {"ok": True}
    except botocore.exceptions.ClientError as e:
        return {"code": e.response["Error"]["Code"], "error": e.response["Error"]["Message"]}
    except botocore.exceptions.ParamValidationError as e:
        return {"code": "ParamValidation", "error": str(e)}


def ensure_tables():
    existing = c.list_tables()["TableNames"]
    if "exprprobe_h" not in existing:
        c.create_table(TableName="exprprobe_h", KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                       AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                       BillingMode="PAY_PER_REQUEST")
    if "exprprobe_r" not in existing:
        c.create_table(TableName="exprprobe_r", KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"},
                                                          {"AttributeName": "sk", "KeyType": "RANGE"}],
                       AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"},
                                             {"AttributeName": "sk", "AttributeType": "N"}],
                       BillingMode="PAY_PER_REQUEST")


def ensure_s_b_tables():
    existing = c.list_tables()["TableNames"]
    for name, pkt, skt in (("exprprobe_s", "S", "S"), ("exprprobe_b", "N", "B")):
        if name not in existing:
            c.create_table(TableName=name, KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"},
                                                      {"AttributeName": "sk", "KeyType": "RANGE"}],
                           AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": pkt},
                                                 {"AttributeName": "sk", "AttributeType": skt}],
                           BillingMode="PAY_PER_REQUEST")


def main():
    ensure_tables()
    ensure_s_b_tables()
    out = []
    seen = set()
    for cs in cases:
        k = json.dumps(cs, sort_keys=True)
        if k in seen:
            continue
        seen.add(k)
        r = run(cs)
        if r.get("code") == "ParamValidation":
            print("skip (client-side validation):", cs["expr"][:60], file=sys.stderr)
            continue
        cs["result"] = r
        out.append(cs)
    with open(OUT, "w") as fh:
        json.dump(out, fh, indent=0, ensure_ascii=True)
        fh.write("\n")
    bad = sum(1 for x in out if "error" in x["result"] and x["result"]["error"] != "The conditional request failed")
    print(f"{len(out)} cases, {bad} errors", file=sys.stderr)


if __name__ == "__main__":
    main()
