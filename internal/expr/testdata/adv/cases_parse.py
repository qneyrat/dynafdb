"""Parse/validation cases (oracle.json format)."""


def define(pc):
    C, U, P, F, K, add = pc.C, pc.U, pc.P, pc.F, pc.K, pc.add
    V = dict(pc.V)
    V.update({":ss2": {"SS": ["a", "b"]}, ":n0": {"N": "0"}, ":neg": {"N": "-1"}, ":e": {"S": ""},
              ":l2": {"L": [{"S": "a"}, {"N": "1"}]}, ":bs2": {"BS": ["AQ==", "Ag=="]}})
    kw = dict(values=V)
    # --- syntax errors: token / near
    C("a = :v :v", "a = ", "a =", "a == :v", "a = :v AND", "a = :v OR", "AND a = :v", "NOT", "NOT NOT",
      "a IN ()", "a IN (:v,)", "a IN :v", "a IN (,:v)", "a BETWEEN :v", "a BETWEEN :v AND", "a BETWEEN AND :v",
      "a BETWEEN :v OR :v2", "a = :v)", "(a = :v", "a = :v ;", "a = :v @", "a = 'x'", 'a = "x"', "a = 1",
      "a = -1", "a = :v -", "a[] = :v", "a[-1] = :v", "a[1.5] = :v", "a[01] = :v", "a[ :w ] = :v", "a.[1] = :v",
      "a..b = :v", "# = :v", "a = :", "a = #", ".a = :v", "a. = :v", "a[1 = :v", "a1] = :v", "a = :v{", "a <> > :v",
      "a < = :v", "a ! = :v", "a != :v", "a =< :v", "a => :v", "a >< :v", "size a = :v", "size() = :w",
      "size(a, b) = :w", "size(a = :w", "attribute_exists()", "attribute_exists(a, b)", "attribute_exists(:v)",
      "attribute_exists(size(a))", "attribute_not_exists(:v)", "begins_with(a)", "begins_with(a, :v, :v)",
      "contains(a)", "contains()", "foo(a)", "foo()", "ATTRIBUTE_EXISTS(a)", "Size(a) = :w", "Contains(a, :v)",
      "a = :v and b = :v", "a = :v And b = :v", "not a = :v", "a between :w and :w2", "a in (:v)",
      "a = :v AND (b = :v OR)", "a = :v AND () ", "()", "(())", "a", "a AND b", "(a)", "size(a)", ":v",
      "a = :v AND b", "a IN (:v) AND", "a = :v,", "a = :v, b = :v", "a = b = c", "a < b < c", "a = :v = :v",
      "a BETWEEN :w AND :w2 AND :w", "a BETWEEN (:w) AND :w2", "a BETWEEN :w AND (:w2)", "(a) BETWEEN :w AND :w2",
      "a IN (:v) IN (:v)", "NOT a IN (:v)", "a NOT IN (:v)", "a NOT BETWEEN :w AND :w2", "a IS NULL",
      "a = NULL", "a = true", "a = :v + :v", "a + :w = :w", "a = :w - :w", "a = list_append(b, c)",
      "a = if_not_exists(b, :v)", "list_append(a, b)", "if_not_exists(a, :v)", "a = size(b) + :w",
      "\ta\n=\r:v", "a = :v", "a = :v\u0000", "a = :é", "é = :v", "a_b = :v", "_a = :v",
      "a1 = :v", "1a = :v", "a-b = :v", "a$ = :v", "#a.#a = :v", "#a[0] = :v", "#a [0] = :v", ":v[0] = :v",
      ":v.a = :v", "a[0][0][0] = :v", "a[2147483647] = :v", "a[2147483648] = :v", "a[99999999999] = :v",
      "a[0x1] = :v", "a[+1] = :v", "a[1e2] = :v", **kw)
    U("", " ", "SET", "SET a", "SET a =", "SET a = :v,", "SET , a = :v", "SET a = :v SET b = :v", "REMOVE",
      "REMOVE a,", "REMOVE ,a", "ADD a", "ADD a :w :w", "ADD a :w,", "ADD :w a", "DELETE a", "DELETE a :ss :ss",
      "SET a = b +", "SET a = + :w", "SET a = :w - - :w", "SET a = -:w", "SET a = :w * :w", "SET a = (:w)",
      "SET a = (b + :w)", "SET a = b + c + d", "SET a = :w + :w + :w", "SET a = b + list_append(c, :l)",
      "SET a = list_append(b)", "SET a = list_append(b, :l, :l)", "SET a = list_append()", "SET a = foo(b)",
      "SET a = size(b)", "SET a = if_not_exists(b)", "SET a = if_not_exists(:v, b)", "SET a = if_not_exists(b, :v, :v)",
      "SET a = if_not_exists(if_not_exists(b, :w), :w)", "SET a = if_not_exists(b, if_not_exists(c, :w))",
      "SET a = list_append(if_not_exists(b, :l), if_not_exists(c, :l))", "SET a = if_not_exists(b, list_append(c, :l))",
      "SET a = if_not_exists(b, c + :w)", "SET a = list_append(b + :w, c)", "SET a = b + if_not_exists(c, :w) - :w",
      "SET a = if_not_exists(b, :w) + if_not_exists(c, :w)", "SET a = list_append(list_append(b, :l), :l)",
      "SET a = if_not_exists(b.c[1], :w)", "SET a = if_not_exists(#a, :w)", "SET a = if_not_exists(b, c)",
      "SET a = if_not_exists(b, size(c))", "SET a = attribute_exists(b)", "SET a = begins_with(b, :v)",
      "SET a = contains(b, :v)", "SET a = list_append(:v, :l)", "SET a = list_append(:l, :v)",
      "SET a = list_append(:l, :ss)", "SET a = list_append(:w, :w)", "SET a = list_append(:m, :l)",
      "SET a = list_append(:l0, :l0)", "SET a = :ss + :w", "SET a = :v + :w", "SET a = :w + :l", "SET a = :b - :w",
      "SET a = :nl + :w", "SET a = :w + :bin", "SET a = if_not_exists(b, :v) + :w", "SET a = list_append(:l, :l) + :w",
      "SET a = list_append(b, :l) + :w", "ADD a :v", "ADD a :l", "ADD a :m", "ADD a :nl", "ADD a :b", "ADD a :bin",
      "ADD a :e", "DELETE a :w", "DELETE a :v", "DELETE a :l", "DELETE a :m", "DELETE a :nl", "DELETE a :bin",
      "ADD a b", "DELETE a b", "ADD a.b[1] :w", "DELETE a[1] :ss", "ADD #a :w", "ADD a :w, b :ss2, c :bs2",
      "ADD a :w DELETE b :ss ADD c :w", "DELETE a :ss DELETE b :ss", "ADD a list_append(:l, :l)",
      "ADD a if_not_exists(b, :w)", "ADD a :w + :w", "DELETE a :ss + :ss",
      # overlaps / conflicts
      "SET a = :v REMOVE a", "SET a = :v, a = :w", "SET a.b = :v, a = :w", "SET a = :v, a.b = :w",
      "SET a[1] = :v, a[1] = :w", "SET a[1] = :v, a[2] = :w", "SET a[1] = :v REMOVE a[1]", "REMOVE a[1], a[1]",
      "REMOVE a[1], a[2]", "ADD a :w, a :w", "ADD a :ss DELETE a :ss", "SET a = :v ADD a.b :w", "SET #a = :v, a = :w",
      "SET #dot = :v, a.b = :w", "SET a = :v, A = :w", "SET a.b = :v, a[1] = :w", "SET a[1] = :v, a.b = :w",
      "SET a[1].b = :v, a[1][2] = :w", "SET a[1][2] = :v, a[1].b = :w", "REMOVE a.b, a[0]", "REMOVE a[0], a.b",
      "SET a.b.c = :v REMOVE a.b", "REMOVE a.b SET a.b.c = :v", "SET a.b = :v REMOVE a.c", "SET a[0] = :v REMOVE a[1]",
      "SET a = a + :w", "SET a = list_append(a, :l)", "SET a.b = a.b", "REMOVE a, b, c, a", "REMOVE a, b.c, b",
      "REMOVE b, a, b.c", "SET a.b[1].c = :v, a.b[1] = :w", "SET a.b = :v, a.c = :w, a = :v2",
      "SET x = :v, y = :v, x.z = :w", "SET #a.b = :v, a.b = :w", "SET a[1] = :v, a[01] = :w",
      "SET a = :v, b = :v REMOVE c ADD d :w DELETE e :ss", "REMOVE a SET b = :v ADD c :w DELETE d :ss",
      "DELETE d :ss ADD c :w REMOVE a SET b = :v", "set a = :v", "Set a = :v Remove b", "remove a add b :w delete c :ss",
      "SET a = :v REMOVE b SET c = :v", "SET a=:v,b=:v", "SET a = :v REMOVE b, SET c = :v",
      "SET size = :v", "SET a = size", "SET SIZE = :v", "REMOVE convert", "SET a = status", "SET a = #a",
      "SET a[0] = :v, a[0][0] = :w", "SET a = :v, b = a", "SET a = b, b = a", "SET a.b = :v, a.bb = :w",
      **kw)
    P("a,", ",a", "a b", "a,,b", "a, a", "a, a.b", "a.b, a", "a[1], a", "a[1], a[1]", "a[1], a[01]",
      "a.b, a.c", "a[0], a[0].b", "a[0].b, a[0]", "a.b[1], a.b", "size(a)", "a = :v", ":v", "a.b.c, a.b.d, a.b",
      "#a, a", "#dot, a.b", "a[2147483647]", "a[2147483648]", "a, b, c, d, b", "a.b, a.c, a.b.c",
      "status", "a.status", "a[0].status", "#st, status", "a[-1]", "a[1.0]", "a .b", "(a)", "a AND b",
      **kw)
    # placeholders unused / undefined
    C("a = :v", values={":v": V[":v"], ":z": V[":w"]}, keep=True)
    C("a = :v", values={":v": V[":v"], ":z": V[":w"], ":y": V[":w"]}, keep=True)
    C("a = :v", names={"#q": "x"}, values={":v": V[":v"], ":z": V[":w"]}, keep=True)
    C("#q = :v", names={"#q": "x", "#r": "y"}, values={":v": V[":v"]}, keep=True)
    C("#q = :zz", names={"#q": "x", "#r": "y"}, values={":v": V[":v"]}, keep=True)
    C("#zz = :v", names={"#q": "x"}, values={":v": V[":v"], ":z": V[":w"]}, keep=True)
    C("a = :v", names={}, values={":v": V[":v"]}, keep=True)
    C("a = :v", values={}, keep=True)
    C("a = b", names={"#q": "x"}, keep=True)
    C("a = b", values={":v": V[":v"]}, keep=True)
    U("SET a = :v", values={":v": V[":v"], ":w": V[":w"]}, cond="b = :w", keep=True)
    U("SET a = :v", values={":v": V[":v"], ":w": V[":w"], ":x": V[":w"]}, cond="b = :w", keep=True)
    U("SET #q = :v", names={"#q": "x", "#r": "y"}, values={":v": V[":v"]}, cond="#r = :v", keep=True)
    U("SET #q = :v", names={"#q": "x", "#r": "y", "#s": "z"}, values={":v": V[":v"]}, cond="#r = :v", keep=True)
    U("SET a = :v", values={":v": V[":v"]}, cond="b = :zz", keep=True)
    U("SET a = :zz", values={":v": V[":v"]}, cond="b = :v", keep=True)
    U("SET a = :v", values={":v": V[":v"]}, cond="a = = :v", keep=True)
    U("SET a = = :v", values={":v": V[":v"]}, cond="a = = :v", keep=True)
    U("SET a = :v", values={":v": V[":v"]}, cond="size(a) = :v2", keep=True)
    # static type checks in conditions
    C("a BETWEEN :v AND :w", "a BETWEEN :w AND :v", ":w BETWEEN :w2 AND :w", ":w2 BETWEEN :w AND :w",
      "a BETWEEN :w2 AND :w", "a BETWEEN :v2 AND :v", "a BETWEEN :bin2 AND :bin", "a BETWEEN :wd AND :w",
      "a BETWEEN :we AND :w2", "a BETWEEN :b AND :b", "a BETWEEN :ss AND :ss", "a BETWEEN :l AND :l",
      "a BETWEEN :nl AND :nl", "a BETWEEN :m AND :m", "a BETWEEN :e AND :v", "a BETWEEN :v AND :e",
      "begins_with(a, :w)", "begins_with(a, :ss)", "begins_with(a, :l)", "begins_with(a, :b)", "begins_with(a, :nl)",
      "begins_with(a, :m)", "begins_with(:w, :v)", "begins_with(:ss, :v)", "begins_with(a, size(b))",
      "begins_with(size(a), :v)", "contains(a, :m)", "contains(a, :nl)", "contains(a, :b)", "contains(a, :ss)",
      "contains(a, :bin)", "contains(:v, :w)", "contains(:l, :v)", "contains(:ss, :w)", "contains(:ss, :v)",
      "contains(:m, :v)", "contains(:nl, :v)", "contains(:b, :v)", "contains(a, size(b))", "contains(size(a), size(b))",
      "attribute_type(a, :w)", "attribute_type(a, :tx)", "attribute_type(a, :v2)", "attribute_type(a, :ts)",
      "attribute_type(a, :e)", "attribute_type(a, :ss)", "attribute_type(a, :l)", "attribute_type(a, size(b))",
      "attribute_type(size(a), :tS)", "attribute_exists(a) = :v", "size(:w) = :w", "size(:b) = :w", "size(:nl) = :w",
      "size(:m) = :w", "size(:bin) = :w", "size(:e) = :w", "size(size(a)) = :w", ":v < :w", ":v = :w", ":v < :v2",
      ":v2 < :v", ":b < :b", ":l < :l", ":ss < :ss", ":nl = :nl", ":m < :m", "a < :b", "a < :l", "a < :ss",
      "a < :m", "a < :nl", "a > :bs", "a <= :ns", "a >= :e", "size(a) < :v", "size(a) < :b", "size(a) = :l",
      "a IN (:v, :w)", "a IN (:l, :m, :nl)", "a IN (a)", "a IN (a, b)", "a IN (b, a)", "a = a", "a <> a", "a < a",
      "size(a) = size(a)", ":v IN (:w)", "a.b IN (a.b)", "a BETWEEN a AND b", "a BETWEEN b AND a",
      "a BETWEEN b AND b", "a BETWEEN :w AND a", "begins_with(a, a)", "contains(a, a)", "attribute_type(a, a)",
      "begins_with(:v, :v2)", "contains(:v, :v2)", "contains(:l, :w)", **kw)
    # nested paths and limits
    C("a" + ".b" * 31 + " = :v", "a" + "[0]" * 31 + " = :v", "a" + "[0]" * 32 + " = :v",
      "attribute_exists(a" + ".b" * 32 + ")", "size(a" + "[1]" * 32 + ") = :w", **kw)
    U("SET a" + ".b" * 31 + " = :v", "SET a" + ".b" * 32 + " = :v", "REMOVE a" + "[0]" * 32,
      "SET a = b" + ".c" * 32, "SET a = list_append(b" + ".c" * 32 + ", :l)", **kw)
    P("a" + ".b" * 31, "a" + ".b" * 32, "a" + "[1]" * 32, **kw)
    # key conditions with odd forms
    K("pk = :v AND sk = :w AND sk = :w", "pk = :v OR sk = :w", "(pk = :v) AND (sk = :w)", "pk = :v AND (sk = :w)",
      "((pk = :v)) AND sk = :w", "pk = :v AND sk BETWEEN :w2 AND :w", "pk = :v AND sk BETWEEN :w AND :w",
      "pk = :v AND sk IN (:w)", "pk = :v AND begins_with(sk, :w)", "pk = :v AND contains(sk, :w)",
      "pk = :v AND attribute_exists(sk)", "pk = :v AND size(sk) = :w", "pk = :v AND sk = sk", "pk = :v AND :w = sk",
      "pk = :v AND sk = pk", "pk = pk", "pk = :v AND NOT sk = :w", "pk BETWEEN :v AND :v2", "begins_with(pk, :v)",
      "pk = :v AND sk = :v", "pk = :w", "pk = :v AND sk > :w AND pk = :v", "pk = :v AND sk.a = :w",
      "pk = :v AND sk[0] = :w", "pk.a = :v", "pk = :v AND x = :w", "x = :v", "pk = :v AND sk < :wd",
      **kw)


def sibling_exprs():
    """REMOVE lists with one duplicate: which existing path DynamoDB names as path two."""
    import random
    exprs = []
    for n in range(2, 20):
        names = ["r%d" % i for i in range(n)]
        exprs.append("REMOVE " + ", ".join(names + ["r0"]))
        exprs.append("REMOVE " + ", ".join(["r0"] + names))
        exprs.append("REMOVE " + ", ".join(names + [names[-1]]))
    rng = random.Random(1)
    pool = ["a", "b", "c", "x", "y", "zz", "foo", "bar", "q1", "q2", "Aa", "BB", "m", "n", "o", "p", "s", "t", "u"]
    for _ in range(80):
        n = rng.randrange(2, 18)
        names = rng.sample(pool + ["k%d" % rng.randrange(100)], n)
        d = rng.choice(names)
        lst = names[:]
        lst.insert(rng.randrange(len(lst) + 1), d)
        exprs.append("REMOVE " + ", ".join(lst))
    # nested: duplicates under a common parent, and list indexes
    for _ in range(60):
        n = rng.randrange(2, 16)
        kind = rng.randrange(3)
        if kind == 0:
            names = ["p." + x for x in rng.sample(pool, n)]
        elif kind == 1:
            names = ["p[%d]" % i for i in rng.sample(range(40), n)]
        else:
            names = ["p.%s.%s" % (rng.choice("ab"), x) for x in rng.sample(pool, n)]
        d = rng.choice(names)
        if rng.randrange(2):
            d = d + rng.choice([".z", "[1]"])
        lst = names[:]
        lst.insert(rng.randrange(len(lst) + 1), d)
        exprs.append(rng.choice(["REMOVE ", "SET "]) + ", ".join(lst))
    return exprs


_orig_define = define


def define(pc):  # noqa: F811
    _orig_define(pc)
    for e in sibling_exprs():
        if e.startswith("SET "):
            e = "SET " + ", ".join(x + " = :v" for x in e[4:].split(", "))
        pc.U(e, values=pc.V)
    rng_proj(pc)


def rng_proj(pc):
    import random
    rng = random.Random(7)
    pool = ["a", "b", "c", "x", "y", "zz", "foo", "bar", "q1", "q2", "Aa", "BB", "m", "n", "o", "p", "s", "t", "u"]
    for _ in range(60):
        n = rng.randrange(2, 16)
        names = rng.sample(pool, n)
        if rng.randrange(2):
            names = ["p." + x for x in names]
        d = rng.choice(names) + rng.choice(["", ".z", "[0]"])
        lst = names[:]
        lst.insert(rng.randrange(len(lst) + 1), d)
        pc.P(", ".join(lst))


_define2 = define


def define(pc):  # noqa: F811
    """Adds the sibling probes (REMOVE lists with a duplicate: which path DynamoDB names
    as path two), generated by the sib*.py probes of tmp/exprverif."""
    import json, os
    _define2(pc)
    here = os.path.dirname(os.path.abspath(__file__))
    for e in json.load(open(os.path.join(here, "sibling_exprs.json"))):
        pc.U(e, values={})
