"""Evaluation corpus: runs condition, update and projection cases against DynamoDB Local
(http://localhost:8001, tables evalprobe_h and evalprobe_r, created on first use) and
writes eval.json next to this file. The Go tests (eval_test.go) replay eval.json; they
never call the oracle.

Each case stores the item before the operation (with its key; null when no item has
the key), the expression, the placeholders actually sent, and what DynamoDB Local did:
  cond   PutItem of the same item with ConditionExpression (result true/false or
         error) and, for an existing item, Scan with the same FilterExpression;
  update UpdateItem: the stored item afterwards, the UPDATED_OLD and UPDATED_NEW
         attributes, or the error;
  proj   GetItem with ProjectionExpression: the returned item or the error.

Binary values are base64 strings. A string "@@rep:<c>:<n>" stands for <c> repeated n
times (large items); the Go test expands it the same way.

Run: AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=x ~/Dev/perso/dynafdb-tools/.venv/bin/python eval_corpus.py
"""
import base64, json, os, re
import boto3, botocore

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "eval.json")
c = boto3.client("dynamodb", endpoint_url="http://localhost:8001", region_name="us-east-1",
                 aws_access_key_id="x", aws_secret_access_key="x")
TABLES = {"hash": "evalprobe_h", "range": "evalprobe_r", "srange": "evalprobe_rs", "brange": "evalprobe_rb"}


def ensure():
    existing = c.list_tables()["TableNames"]
    for name, pkt, skt in (("evalprobe_rs", "S", "S"), ("evalprobe_rb", "N", "B")):
        if name not in existing:
            c.create_table(TableName=name,
                           KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
                           AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": pkt},
                                                 {"AttributeName": "sk", "AttributeType": skt}],
                           BillingMode="PAY_PER_REQUEST")
    if "evalprobe_h" not in existing:
        c.create_table(TableName="evalprobe_h", KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                       AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                       BillingMode="PAY_PER_REQUEST")
    if "evalprobe_r" not in existing:
        c.create_table(TableName="evalprobe_r",
                       KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
                       AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"},
                                             {"AttributeName": "sk", "AttributeType": "N"}],
                       BillingMode="PAY_PER_REQUEST")


def key(table):
    k = {"pk": {"S": "k"}}
    if table == "range":
        k["sk"] = {"N": "1"}
    return k


# ------------------------------------------------------------------ value helpers
def S(s): return {"S": s}
def N(n): return {"N": n}
def B(b): return {"B": b}
def SS(*v): return {"SS": list(v)}
def NS(*v): return {"NS": list(v)}
def BS(*v): return {"BS": list(v)}
def L(*v): return {"L": list(v)}
def M(**kw): return {"M": kw}
def BOOL(v): return {"BOOL": v}
NULL = {"NULL": True}


def deep(k):
    v = S("x")
    for _ in range(k):
        v = L(v)
    return v


REP = re.compile(r"^@@rep:(.):(\d+)$")


def expand(v):
    """Wire form for boto3: expands @@rep strings."""
    if isinstance(v, dict):
        return {k: expand(x) for k, x in v.items()}
    if isinstance(v, list):
        return [expand(x) for x in v]
    if isinstance(v, str):
        m = REP.match(v)
        if m:
            return m.group(1) * int(m.group(2))
    return v


def golden(v):
    """Golden form: bytes as base64, long repeated strings as @@rep."""
    if isinstance(v, dict):
        return {k: golden(x) for k, x in v.items()}
    if isinstance(v, list):
        return [golden(x) for x in v]
    if isinstance(v, (bytes, bytearray)):
        return base64.b64encode(bytes(v)).decode()
    if isinstance(v, str) and len(v) > 1000 and len(set(v)) == 1:
        return "@@rep:%s:%d" % (v[0], len(v))
    return v


ITEM = {
    "s": S("abc"), "e": S(""), "u": S("é"), "u2": S("z"), "emoji": S("\U0001F600"), "hw": S("｡"),
    "n": N("5"), "n2": N("10"), "nneg": N("-3.5"), "nbig": N("9.9E125"), "z0": N("0"),
    "b": B(b"\x01\x02\x03"), "b2": B(b"\xff"), "b80": B(b"\x80"),
    "ss": SS("a", "b"), "ss2": SS("b", "a"), "ns": NS("1", "2"), "bs": BS(b"\x01", b"\x02"),
    "l": L(S("a"), N("1"), M(x=S("y"), z=N("2")), L(N("7"), N("8")), SS("a")),
    "m": M(x=S("y"), mm=M(), ll=L(N("0"), N("9")), q=SS("a"), n=N("3")),
    "t": BOOL(True), "f": BOOL(False), "nu": NULL, "nu2": NULL,
}

VALUES = {
    ":s": S("a"), ":s2": S("abc"), ":e": S(""), ":sz": S("z"), ":u": S("é"), ":emoji": S("\U0001F600"),
    ":hw": S("｡"), ":sb": S("b"), ":sab": S("ab"), ":sbc": S("bc"),
    ":w": N("1"), ":n5": N("5"), ":n50": N("5.0"), ":n9": N("9"), ":n10": N("10"), ":neg": N("-3.5"),
    ":n3": N("3"), ":n2": N("2"), ":n0": N("0"),
    ":big": N("9.9999999999999999999999999999999999999E+125"),
    ":nbig": N("-9.9999999999999999999999999999999999999E+125"),
    ":b1e125": N("1E125"), ":tiny": N("1E-130"), ":tiny2": N("1.5E-130"),
    ":p": N("12345678901234567890123456789012345678"),
    ":bin": B(b"\x01"), ":mid": B(b"\x02"), ":b123": B(b"\x01\x02\x03"), ":bff": B(b"\xff"), ":b80": B(b"\x80"),
    ":b23": B(b"\x02\x03"),
    ":ss": SS("a"), ":ssab": SS("b", "a"), ":ssbc": SS("b", "c"), ":ssz": SS("z"),
    ":ns": NS("2", "1"), ":ns23": NS("2", "3"), ":nsw": NS("1"), ":ns10": NS("1.0"),
    ":bs": BS(b"\x01"), ":bs12": BS(b"\x02", b"\x01"), ":bs3": BS(b"\x03"),
    ":l": L(S("a")), ":lq": L(S("q")), ":l0": L(), ":l1": L(N("1")),
    ":lfull": L(S("a"), N("1"), M(x=S("y"), z=N("2")), L(N("7"), N("8")), SS("a")),
    ":m": M(x=S("y"), mm=M(), ll=L(N("0"), N("9")), q=SS("a"), n=N("3")), ":mx": M(x=S("y")),
    ":tt": BOOL(True), ":ff": BOOL(False), ":nl": NULL,
    ":tS": S("S"), ":tN": S("N"), ":tB": S("B"), ":tSS": S("SS"), ":tNS": S("NS"), ":tBS": S("BS"),
    ":tL": S("L"), ":tM": S("M"), ":tBOOL": S("BOOL"), ":tNULL": S("NULL"),
    ":d31": deep(31), ":d30": deep(30), ":d32": deep(32), ":ld30": L(deep(30)), ":ld31": L(deep(31)),
    ":big200k": S("@@rep:b:200000"), ":big100k": S("@@rep:c:100000"),
}
NAMES = {"#n": "n", "#s": "s", "#dot": "a.b", "#m": "m", "#x": "x", "#pk": "pk", "#sk": "sk"}

cases = []


def add(op, expr, item=ITEM, table="hash", values=None, names=None):
    txt = expr
    used = lambda k: re.search(re.escape(k) + r"(?![A-Za-z0-9_])", txt) is not None
    vals = {k: v for k, v in (values or VALUES).items() if used(k)}
    nms = {k: v for k, v in (names or NAMES).items() if used(k)}
    full = None
    if item is not None:
        full = dict(item)
        full.update(key(table))
    cases.append({"op": op, "table": table, "item": full, "expr": expr, "names": nms or None, "values": vals or None})


def C(*exprs, **kw):
    for e in exprs:
        add("cond", e, **kw)


def U(*exprs, **kw):
    for e in exprs:
        add("update", e, **kw)


def P(*exprs, **kw):
    for e in exprs:
        add("proj", e, **kw)


# ------------------------------------------------------------------ conditions
C(  # equality and inequality, all types
  "s = :s2", "s = :s", "s <> :s", "s <> :s2", "n = :n5", "n = :n50", "n = :w", "n <> :n5", "n2 = :n10",
  "b = :b123", "b = :bin", "ss = :ssab", "ss2 = :ssab", "ss = :ss", "ns = :ns", "ns = :nsw", "bs = :bs12",
  "l = :lfull", "l = :l", "m = :m", "m = :mx", "t = :tt", "t = :ff", "f <> :tt", "nu = :nl", "nu = nu2",
  "s = n", "n <> s", "n = :s", "e = :e", "ss = ss2", "l = l", "zz = :s", "zz <> :s", "zz = yy", "zz <> yy",
  "n = :nl", "nu <> :tt", "#n = :n5", "#dot = :s", "m.#x = :s", "#m.x = :s",
)
C(  # ordering
  "s < :sz", "s > :s", "s >= :s2", "s <= :s2", "s < :s", "e < :s", "u > u2", "u2 < u", "hw < emoji", "emoji > hw",
  "hw < :emoji", "emoji < :hw", "n < n2", "n2 < n", "nneg < z0", "nneg < :neg", "nneg <= :neg", "n > :n50",
  "n >= :n50", "nbig > :p", ":big > nbig", "b < b2", "b2 > b80", "b80 > :bin", "b < :bff", "b80 < :bff",
  "b < :b123", "b <= :b123", "s < n", "n < s", "b < s", "t < f", "t > f", "ss < ss2", "l < m", "nu < nu2",
  "zz < :s", "NOT zz < :s", "zz > yy", ":w < :n9", ":n9 < :w", "m.n < :n5", "l[1] < :n2", "m.ll[1] > m.ll[0]",
)
C(  # BETWEEN, IN
  "n BETWEEN :w AND :n9", "n BETWEEN :n5 AND :n9", "n BETWEEN :n50 AND :n50", "n BETWEEN :n9 AND :n10",
  "s BETWEEN :s AND :sz", "s BETWEEN :e AND :s", "b BETWEEN :bin AND :bff", "b80 BETWEEN :bin AND :b80",
  "n BETWEEN n2 AND :w", "n BETWEEN :w AND n2", "n BETWEEN zz AND :n9", "NOT n BETWEEN zz AND :n9",
  "n BETWEEN s AND s", "s BETWEEN :s AND n", "emoji BETWEEN :hw AND :emoji", "size(s) BETWEEN :n2 AND :n3",
  "n IN (:s, :w, :n9)", "n IN (:s, :n50)", "s IN (:s2)", "ss IN (:ss, :ssab)", "l IN (:l, :lfull)",
  "zz IN (yy)", "NOT zz IN (:s)", "nu IN (:nl)", "m IN (:m)", "size(l) IN (:n5, n)", "n IN (n2, m.n, l[1])",
)
C(  # functions
  "attribute_exists(s)", "attribute_exists(zz)", "attribute_not_exists(zz)", "attribute_not_exists(s)",
  "attribute_exists(m.ll[1])", "attribute_exists(m.ll[2])", "attribute_exists(l[2].x)", "attribute_exists(l[2].q)",
  "attribute_not_exists(s.x)", "attribute_exists(s[0])", "attribute_exists(m.mm)", "attribute_exists(#dot)",
  "attribute_type(s, :tS)", "attribute_type(n, :tN)", "attribute_type(b, :tB)", "attribute_type(ss, :tSS)",
  "attribute_type(ns, :tNS)", "attribute_type(bs, :tBS)", "attribute_type(l, :tL)", "attribute_type(m, :tM)",
  "attribute_type(t, :tBOOL)", "attribute_type(nu, :tNULL)", "attribute_type(s, :tN)", "attribute_type(zz, :tS)",
  "NOT attribute_type(zz, :tS)", "attribute_type(l[2], :tM)", "attribute_type(:s, :tS)", "attribute_type(m.q, :tSS)",
  "begins_with(s, :s)", "begins_with(s, :sab)", "begins_with(s, :sb)", "begins_with(s, :e)", "begins_with(s, s)",
  "begins_with(b, :bin)", "begins_with(b, :mid)", "begins_with(b, :b123)", "begins_with(s, :bin)",
  "begins_with(zz, :s)", "NOT begins_with(zz, :s)", "begins_with(l[0], :s)", "begins_with(:s2, :sab)",
  "begins_with(emoji, :emoji)", "begins_with(ss, :s)", "begins_with(n, :s)",
  "contains(s, :sbc)", "contains(s, :sz)", "contains(s, :e)", "contains(u, :u)", "contains(b, :mid)",
  "contains(b, :b23)", "contains(b, :bff)", "contains(ss, :s)", "contains(ss, :sz)", "contains(ss, :ss)",
  "contains(ns, :w)", "contains(ns, :n9)", "contains(bs, :bin)", "contains(bs, :bff)", "contains(l, :s)",
  "contains(l, :w)", "contains(l, :l)", "contains(l, l[3])", "contains(l, :ss)", "contains(m, :s)",
  "contains(n, :w)", "contains(s, n)", "contains(zz, :s)", "NOT contains(zz, :s)", "contains(:ss, :s)",
  "contains(:s2, s)", "contains(:lfull, m.x)", "contains(m.q, :s)", "contains(s, :w)", "contains(ns, :n50)",
)
C(  # size
  "size(s) = :n3", "size(u) = :w", "size(emoji) = :n2", "size(emoji) = :w", "size(e) = :n0", "size(b) = :n3",
  "size(ss) = :n2", "size(ns) = :n2", "size(bs) = :n2", "size(l) = :n5", "size(m) = :n5", "size(m.mm) = :n0",
  "size(n) = :w", "size(n) <> :w", "NOT size(n) = :w", "size(t) = :w", "size(nu) = :w", "size(zz) = :w",
  "size(zz) <> :w", "size(:s2) = :n3", "size(:lfull) = :n5", "size(l[3]) = :n2", "size(s) < size(l)",
  "size(s) > :n2", "contains(:ns, size(ns))", "size(hw) = :w",
  "size(:w) = :w", "size(:tt) = :w", "attribute_type(s, :s)", "attribute_type(s, :e)", "attribute_type(s, s)",
)
C(  # logic
  "s = :s2 AND n = :n5", "s = :s2 AND n = :w", "s = :s OR n = :n5", "s = :s OR n = :w", "NOT s = :s",
  "NOT (s = :s2 AND n = :w)", "s = :s OR n = :w OR attribute_exists(m)", "NOT NOT attribute_exists(s)",
  "(s = :s OR n = :n5) AND NOT attribute_exists(zz)", "s = :s2 AND (n = :w OR n2 = :n10)",
)
C("attribute_not_exists(pk)", "attribute_exists(pk)", "pk = :s", "pk <> :s", "NOT pk = :s", "size(pk) = :w",
  "attribute_not_exists(s)", "s = :s", "s <> :s", "zz < :s", "NOT zz < :s", "contains(zz, :s)",
  "attribute_type(zz, :tS)", "zz IN (:s)", "NOT zz IN (:s)", "n BETWEEN :w AND :n9", item=None)
C("sk = :w", "sk > :n0", "sk BETWEEN :w AND :n2", "attribute_exists(sk)", "pk = :s AND sk = :w", "s = :s2",
  table="range")

# ------------------------------------------------------------------ updates
U(  # SET
  "SET a = :s", "SET s = :w", "SET a = s", "SET a = m.x", "SET a = l[2]", "SET a = :lfull", "SET #dot = :s",
  "SET m.a = :w", "SET m.x = :w", "SET m.mm.a = :s", "SET m.ll[0] = :s", "SET m.ll[2] = :s", "SET m.ll[9] = :s",
  "SET l[0] = :w", "SET l[4] = :w", "SET l[5] = :w", "SET l[100] = :w", "SET l[7] = :sz, l[5] = :s",
  "SET l[2].x = :w", "SET l[2].a = :w", "SET l[3][0] = :s", "SET l[3][5] = :s", "SET a = :s, b = :w",
  "SET s = n, n = s", "SET l[0] = l[1], l[1] = l[0]", "SET a = pk", "SET m.x = :m", "SET a = :nl, b = :tt",
  "SET a = :e", "SET a = :ss, b = :ns, c = :bs",
)
U(  # SET invalid paths
  "SET zz.a = :w", "SET s.a = :w", "SET s[0] = :w", "SET zz[0] = :w", "SET l[1].x = :w", "SET m.x[0] = :w",
  "SET m.zz.a = :w", "SET l.x = :w", "SET m[0] = :w", "SET l[9].x = :w", "SET m.mm.a.b = :w",
)
U(  # arithmetic
  "SET a = n + :w", "SET n = n - :w", "SET a = n + n", "SET a = :w - n", "SET a = nneg + :neg", "SET a = n - :n50",
  "SET a = :p + :w", "SET a = n - :p", "SET a = :big - :big", "SET a = :big + :nbig", "SET a = :big + :w",
  "SET a = :big + :big", "SET a = :big - :nbig", "SET a = nbig + :b1e125", "SET a = :tiny2 - :tiny",
  "SET a = :tiny + :tiny", "SET a = m.n + l[1]", "SET l[1] = l[1] + :w", "SET a = if_not_exists(zz, :w) + :w",
  "SET a = if_not_exists(n, :w) + :w", "SET a = s + :w", "SET a = :w + s", "SET a = zz + :w", "SET a = :w - zz",
  "SET a = zz + s", "SET a = s + zz", "SET a = ss + :w", "SET a = t + :w", "SET a = if_not_exists(zz, s) + :w",
)
U(  # functions
  "SET a = list_append(l, :lq)", "SET a = list_append(:lq, l)", "SET l = list_append(l, :l0)",
  "SET a = list_append(l, l)", "SET a = list_append(zz, :lq)", "SET a = list_append(:lq, zz)",
  "SET a = list_append(s, :lq)", "SET a = list_append(m, :lq)", "SET a = list_append(s, zz)",
  "SET a = list_append(zz, s)", "SET m.ll = list_append(m.ll, :l1)", "SET a = list_append(if_not_exists(zz, :l0), :lq)",
  "SET a = list_append(if_not_exists(l, :l0), :lq)", "SET a = if_not_exists(zz, :w)", "SET a = if_not_exists(n, :w)",
  "SET a = if_not_exists(m.zz, l)", "SET n = if_not_exists(n, :w)", "SET a = if_not_exists(zz, yy)",
  "SET a = if_not_exists(l[9], :s)", "SET a = if_not_exists(pk, :s)",
)
U(  # missing operands
  "SET a = zz", "SET a = m.zz", "SET a = l[9]", "SET a = s.x", "SET a = l[0].x", "SET a = zz, b = :w",
)
U(  # REMOVE
  "REMOVE s", "REMOVE zz", "REMOVE s, n, b", "REMOVE m.x", "REMOVE m.zz", "REMOVE l[0]", "REMOVE l[4]",
  "REMOVE l[10]", "REMOVE l[0], l[2]", "REMOVE l[2], l[0]", "REMOVE l[2].x", "REMOVE m.ll[0], m.ll[1]",
  "REMOVE l[3][0]", "REMOVE s.x", "REMOVE s[0]", "REMOVE zz.a", "REMOVE zz[0]", "REMOVE l[2].x.y",
  "REMOVE m.mm.a.b", "REMOVE m[0]", "REMOVE l.x", "REMOVE #dot",
)
U(  # ADD
  "ADD n :w", "ADD n :neg", "ADD zz :w", "ADD zz :ss", "ADD ss :ssbc", "ADD ss :ss", "ADD ns :ns23", "ADD ns :ns10",
  "ADD bs :bs3", "ADD bs :bs12", "ADD s :w", "ADD ss :ns", "ADD ns :w", "ADD n :ss", "ADD l :w", "ADD m.n :w",
  "ADD m.x :w", "ADD m.q :ssbc", "ADD m.new :w", "ADD l[1] :w", "ADD l[4] :ssbc", "ADD l[9] :w", "ADD l[0] :w",
  "ADD zz.q :w", "ADD n :big", "ADD nbig :b1e125", "ADD nbig :nbig", "ADD z0 :tiny", "ADD n :w, zz :ss",
  "ADD t :w", "ADD nu :ss",
)
U(  # DELETE
  "DELETE ss :ss", "DELETE ss :ssab", "DELETE ss :ssz", "DELETE ns :nsw", "DELETE ns :ns10", "DELETE ns :ns",
  "DELETE bs :bs", "DELETE bs :bs12", "DELETE zz :ss", "DELETE s :ss", "DELETE ns :ss", "DELETE n :ns",
  "DELETE m.q :ss", "DELETE l[4] :ss", "DELETE l[9] :ss", "DELETE m.zz :ss", "DELETE m.x.y :ss", "DELETE zz.q :ss",
  "DELETE l :ss",
)
U(  # several clauses
  "SET a = :w REMOVE s ADD n :w DELETE ss :ss", "SET l[1] = :s REMOVE l[0]", "SET l[1] = :w, l[6] = :w REMOVE l[0]",
  "ADD l[6] :w SET l[5] = :ss", "SET l[0] = :w, l[9] = :w, l[6] = :ss REMOVE l[1], l[2]",
  "REMOVE l[1] SET l[0] = l[1]", "SET m.ll[5] = :w, m.ll[3] = :s REMOVE m.ll[0]",
)
U(  # error order
  "SET a = zz, b = s + :w", "SET b = s + :w, a = zz", "SET s.x = :w, a = zz", "SET a = zz, s.x = :w",
  "SET a = s + :w, s.x = :w", "SET a = :big + :big, b = zz", "SET b = zz, a = :big + :big",
  "SET a = :big + :big, b = s + :w", "SET a = s + :w REMOVE s.x", "REMOVE s.x SET a = zz", "ADD s :w SET a = zz",
  "SET a = zz ADD s :w", "SET a = zz DELETE s :ss", "ADD n :big SET b = s + :w", "SET b = s + :w ADD n :big",
  "SET b = zz ADD n :big", "ADD n :big, s :w", "ADD s :w, n :big", "SET a = :tiny2 - :tiny, b = :big + :big",
  "SET b = :big + :big, a = :tiny2 - :tiny", "ADD nbig :b1e125, n :big", "ADD nbig :b1e125 SET c = :big + :w",
  "SET c = :big + :w ADD nbig :b1e125", "SET a = nbig + :b1e125, b = zz", "SET a = zz + :w, b = s + :w",
  "SET a = list_append(zz, :lq), b = s + :w", "SET a = :big + :big DELETE ss :ns", "DELETE s :ss ADD n :big",
)
U(*["SET a = :big + :big %s %s %s" % (op, t, v) for op in ("ADD", "DELETE") for t in ("ss", "ns", "bs")
     for v in (":ss", ":ns", ":bs")])
U("SET a = zz DELETE ss :ns", "SET a = zz ADD ss :ns", "SET m.a = :d31 DELETE ss :ns", "SET a = nbig + :b1e125 DELETE ss :ns",
  "ADD nbig :b1e125 DELETE ss :ns", "ADD ss :ns", "DELETE ss :bs", "SET a = s + :w DELETE ss :ns",
  "SET a = :big + :big ADD ss :w", "SET a = zz ADD ss :w", "SET a = :big + :big ADD ss :ss, n :ss",
  "SET a = :big + :big ADD m :ss", "SET a = zz ADD l :ss", "SET a = zz ADD ss :w, s :ss", "ADD ss :w")
U(  # limits of the new item
  "SET a = :d31", "SET a = :d32", "SET m.a = :d30", "SET m.a = :d31", "SET l[9] = :d31", "SET l[9] = :d30",
  "SET a = list_append(:ld30, l)", "SET a = list_append(:ld31, l)", "SET m.a = :d31, b = zz",
  "SET m.a = :d31, b = nbig + :b1e125", "SET a = :big200k", "SET a = :big200k, b = :big200k",
  "SET a = :big200k, b = :big200k, c = zz", "SET a = :big200k, b = :big200k, m.a = :d31",
)
U("SET a = :s", "SET a = pk", "SET a = if_not_exists(pk, :w)", "SET a = if_not_exists(zz, :w)", "REMOVE zz",
  "DELETE zz :ss", "ADD zz :w", "ADD zz :ss", "SET a = zz", "SET a.b = :w", "REMOVE a.b", "SET l[0] = :w",
  "SET a = list_append(:l0, :lq)", "SET a = :w + :w", item=None)
U("SET a = sk", "SET a = sk + :w", "SET pk = :s", "SET sk = :w", "REMOVE sk", "ADD sk :w", "SET #sk = :w",
  "SET a = :s REMOVE #pk", table="range")
U("SET a = :big100k", "SET a = :big100k, b = :big100k", "SET a = :big100k, b = :big100k, c = :big100k, d = :big100k",
  "SET a = :big100k, b = :big100k, c = :big100k, d = :big100k, e = :big100k",
  item={"x": S("@@rep:a:9000")})

# ------------------------------------------------------------------ projections
P("s", "zz", "s, n", "m.x", "m.zz", "m.mm", "m.mm.q", "l[1]", "l[3], l[0]", "l[9]", "l[2].x", "l[2].x, l[1]",
  "l[3][1]", "l[3][1], l[2].z", "s[0]", "s.x", "m.ll[1], m.x", "ss[0]", "l[2].q", "pk", "m.x, m.ll",
  "l[2].x, l[2].z", "l[3][1], l[3][0]", "l[0], l[9], l[2].x", "l[9], l[10]", "#dot", "#m.#x, #n", "m, l",
  "m.ll[0], m.ll[5]", "l[4]", "nu, t, b, bs, ns", "emoji, e", "m.q, m.n, m.mm", "l[2], l[3][0]", "m.ll[1], l[3][1]")
P("s, n", "zz", item=None)
P("sk, s", "pk, sk", table="range")


# ------------------------------------------------------------------ key conditions
# Query over a fixed set of items per table; the result is the list of returned items.
QITEMS = {
    "range": [{"pk": S(p), "sk": N(n)} for p in ("k", "j") for n in ("-10", "-1.5", "0", "1", "1.5", "2", "10", "100")],
    "srange": [{"pk": S(p), "sk": S(x)} for p in ("k", "j") for x in
               ("a", "ab", "abc", "b", "z", "A", "\u00e9", "\uff61", "\U0001F600", "a\u00e9", "ab\U0001F600")],
    "brange": [{"pk": N(p), "sk": B(x)} for p in ("1", "2") for x in
               (b"\x00", b"\x01", b"\x01\x02", b"\x01\xff", b"\x02", b"\x7f", b"\x80", b"\xff", b"\xff\x00")],
}
QV = {":k": S("k"), ":one": N("1"), ":n0": N("0"), ":n15": N("1.5"), ":nneg": N("-1.5"), ":n10": N("10"), ":n100": N("100"),
      ":a": S("a"), ":ab": S("ab"), ":b": S("b"), ":e": S("\u00e9"), ":hw": S("\uff61"), ":emoji": S("\U0001F600"),
      ":p1": N("1"), ":x01": B(b"\x01"), ":x02": B(b"\x02"), ":x80": B(b"\x80"), ":xff": B(b"\xff"), ":x00": B(b"\x00")}


def Q(table, *exprs):
    for e in exprs:
        add("query", e, item=None, table=table, values=QV)


Q("range", "pk = :k", "pk = :k AND sk = :one", "pk = :k AND sk < :one", "pk = :k AND sk <= :one", "pk = :k AND sk > :n15",
  "pk = :k AND sk >= :n15", "pk = :k AND sk BETWEEN :nneg AND :n10", "pk = :k AND sk BETWEEN :n0 AND :n0",
  "pk = :k AND :one < sk", "pk = :k AND :n10 >= sk", "sk > :n0 AND pk = :k", "pk = :k AND sk = :n100")
Q("srange", "pk = :k AND sk = :a", "pk = :k AND begins_with(sk, :a)", "pk = :k AND begins_with(sk, :ab)",
  "pk = :k AND sk < :b", "pk = :k AND sk > :e", "pk = :k AND sk >= :hw", "pk = :k AND sk < :emoji",
  "pk = :k AND sk BETWEEN :a AND :b", "pk = :k AND sk BETWEEN :e AND :emoji", "pk = :k AND begins_with(sk, :e)",
  "pk = :k AND sk > :hw")
Q("brange", "pk = :p1", "pk = :p1 AND sk = :x01", "pk = :p1 AND begins_with(sk, :x01)", "pk = :p1 AND begins_with(sk, :xff)",
  "pk = :p1 AND sk < :x80", "pk = :p1 AND sk >= :x80", "pk = :p1 AND sk BETWEEN :x01 AND :x80",
  "pk = :p1 AND sk > :x00", "pk = :p1 AND sk <= :x02", "pk = :p1 AND begins_with(sk, :x00)")

# ------------------------------------------------------------------ run
def err(e):
    r = e.response["Error"]
    return {"code": r["Code"], "error": r.get("Message", "")}


def reset(table, item):
    t = TABLES[table]
    c.delete_item(TableName=t, Key=key(table))
    if item is not None:
        c.put_item(TableName=t, Item=expand(item))


def kw(case):
    out = {"TableName": TABLES[case["table"]]}
    if case["names"]:
        out["ExpressionAttributeNames"] = case["names"]
    if case["values"]:
        out["ExpressionAttributeValues"] = expand(case["values"])
    return out


def run(case):
    table, item = case["table"], case["item"]
    k = kw(case)
    op = case["op"]
    res = {}
    if op == "cond":
        reset(table, item)
        full = item if item is not None else key(table)
        try:
            c.put_item(Item=expand(full), ConditionExpression=case["expr"], **k)
            res["cond"] = True
        except botocore.exceptions.ClientError as e:
            r = err(e)
            res["cond"] = False if r["code"] == "ConditionalCheckFailedException" else r
        if item is not None:
            reset(table, item)
            try:
                r = c.scan(FilterExpression=case["expr"], **k)
                res["filter"] = r["Count"] == 1
            except botocore.exceptions.ClientError as e:
                res["filter"] = err(e)
    elif op == "update":
        out = {}
        for rv in ("UPDATED_OLD", "UPDATED_NEW"):
            reset(table, item)
            try:
                r = c.update_item(Key=key(table), UpdateExpression=case["expr"], ReturnValues=rv, **k)
                out[rv] = r.get("Attributes")
                out["item"] = c.get_item(TableName=TABLES[table], Key=key(table)).get("Item")
            except botocore.exceptions.ClientError as e:
                out = err(e)
                break
        if "error" in out:
            res = out
        else:
            res = {"item": out["item"], "updated_old": out["UPDATED_OLD"], "updated_new": out["UPDATED_NEW"]}
    elif op == "query":
        t = TABLES[table]
        for it in c.scan(TableName=t)["Items"]:
            c.delete_item(TableName=t, Key={"pk": it["pk"], "sk": it["sk"]})
        for it in QITEMS[table]:
            c.put_item(TableName=t, Item=it)
        case["items"] = QITEMS[table]
        try:
            r = c.query(KeyConditionExpression=case["expr"], **k)
            res["items"] = r["Items"]
        except botocore.exceptions.ClientError as e:
            res = err(e)
        empty_tables()
        return res
    elif op == "proj":
        reset(table, item)
        try:
            r = c.get_item(Key=key(table), ProjectionExpression=case["expr"], **k)
            res["item"] = r.get("Item")
        except botocore.exceptions.ClientError as e:
            res = err(e)
    reset(table, None)
    return res


def empty_tables():
    for t in TABLES.values():
        for it in c.scan(TableName=t)["Items"]:
            k = {"pk": it["pk"]}
            if "sk" in it:
                k["sk"] = it["sk"]
            c.delete_item(TableName=t, Key=k)


def main():
    ensure()
    empty_tables()
    out = []
    for case in cases:
        case = dict(case)
        case["result"] = golden(run(case))
        out.append(golden(case))
    with open(OUT, "w") as f:
        f.write("[\n")
        f.write(",\n".join(json.dumps(x, ensure_ascii=False, sort_keys=True) for x in out))
        f.write("\n]\n")
    print(len(out), "cases written to", OUT)


if __name__ == "__main__":
    main()
