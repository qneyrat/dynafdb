"""Evaluation cases (eval.json format)."""


def define(ec):
    S, N, B, SS, NS, BS, L, M, BOOL, NULL = ec.S, ec.N, ec.B, ec.SS, ec.NS, ec.BS, ec.L, ec.M, ec.BOOL, ec.NULL
    item = dict(ec.ITEM)
    item.update({
        "nsf": NS("1.0", "2.50"), "lnum": L(N("1.0"), N("2")), "mnum": M(a=N("1.0")),
        "ll": L(L(S("a")), M(k=S("v")), SS("x"), NS("1"), NULL, BOOL(True), B(b"\x01")),
        "sx": SS("a", "b", "c"), "nx": NS("1", "2", "3"),
        "l3": L(N("0"), N("1"), N("2"), N("3"), N("4"), N("5")),
        "mm2": M(a=M(b=M(c=N("1"))), l=L(M(x=N("1")), M(x=N("2")))),
        "es": S(""), "b0": B(b"\x00"),
    })
    vals = dict(ec.VALUES)
    vals.update({
        ":nsf": NS("1", "2.5"), ":ns1": NS("1.00"), ":lnum": L(N("1"), N("2.0")), ":mnum": M(a=N("1")),
        ":l78": L(N("7"), N("8")), ":mxz": M(x=S("y"), z=N("2")), ":mzx": M(z=N("2.0"), x=S("y")),
        ":lx": L(S("x")), ":ssx": SS("x"), ":nsone": NS("1"), ":b1": B(b"\x01"), ":bn0": B(b"\x00"),
        ":n10s": N("1.0"), ":n7": N("7"), ":n4": N("4"), ":n6": N("6"), ":n100": N("100"), ":n1e2": N("1E2"),
        ":ss3": SS("a", "b", "c"), ":ssd": SS("c", "d"), ":ns3": NS("3", "4"), ":nsx": NS("1", "2", "3"),
        ":lm": L(M(x=N("1"))), ":lnull": L(NULL), ":lempty": L(L()), ":mempty": M(),
        ":nz": N("-0"), ":n00": N("0.000"), ":negbig": N("-1E-130"),
        ":ssbig": SS("@@rep:q:5"), ":s_a": S("a"), ":n_1": N("-1"),
    })
    kw = dict(item=item, values=vals)
    C_ = lambda *e: ec.C(*e, **kw)
    U_ = lambda *e: ec.U(*e, **kw)
    P_ = lambda *e: ec.P(*e, **kw)
    # comparisons between types / representations
    C_("nsf = :nsf", "nsf = :ns", "ns = :nsone", "lnum = :lnum", "mnum = :mnum", "l[2] = :mzx", "l[2] = :mxz",
       "l[3] = :l78", "l3[1] = :n10s", "l3[1] IN (:n10s)", "l3[0] = :nz", "z0 = :nz", "z0 = :n00", "z0 < :negbig",
       "z0 > :negbig", "ll[0] = :l", "ll[1] = :mempty", "ll[4] = :nl", "ll[5] = :tt", "ll[6] = :b1", "ll[2] = :ssx",
       "s = :sb", "s >= :sab", "s > :sab", "es < :s", "es = :e", "es BETWEEN :e AND :e", "b0 < :b1", "b0 > :bn0",
       "b0 >= :bn0", "b0 = :bn0", "nsf <> :nsf", "m <> :mempty", "m.mm = :mempty", "l <> l", "t <> f", "nu <> nu",
       "nu = :nl", "nu <> :nl", "t = t", "ss = :ss3", "sx = :ss3", "nx = :nsx", "nx <> :ns3", "n < :n10s",
       "n2 = :n1e2", "n2 < :n1e2", ":n100 = :n1e2", ":n10s = :w", ":lnum = :lnum", ":mxz = :mzx")
    C_("contains(l, :l78)", "contains(l, :mxz)", "contains(l, :mzx)", "contains(l, :ss)", "contains(l, :ssab)",
       "contains(l, :n10s)", "contains(lnum, :w)", "contains(lnum, :n2)", "contains(ll, :l)", "contains(ll, :mempty)",
       "contains(ll, :nl)", "contains(ll, :tt)", "contains(ll, :b1)", "contains(ll, :ssx)", "contains(ll, :nsone)",
       "contains(ll, :lnull)", "contains(ns, :n10s)", "contains(nsf, :n2)", "contains(nsf, :w)", "contains(ss, :ss)",
       "contains(ss, :ssab)", "contains(ss, :ns)", "contains(ns, :s)", "contains(bs, :b1)", "contains(bs, :bs)",
       "contains(s, :s2)", "contains(s, :sbc)", "contains(es, :e)", "contains(s, :e)", "contains(b, :b1)",
       "contains(b, :bn0)", "contains(b0, :bn0)", "contains(m, :sz)", "contains(m.q, :s)", "contains(l[4], :s)",
       "contains(ll[2], :s)", "contains(ll[0], :s)", "contains(l3, :n4)", "contains(l3, l3[2])",
       "contains(s, s)", "contains(ss, s)", "contains(l, s)", "contains(ns, n)", "contains(l, l)")
    C_("begins_with(s, :s2)", "begins_with(s, s)", "begins_with(es, :e)", "begins_with(s, :e)", "begins_with(b, :b1)",
       "begins_with(b0, :bn0)", "begins_with(b, :bn0)", "begins_with(s, :u)", "begins_with(u, :u)", "begins_with(ss, :ss)",
       "begins_with(l, :l)", "begins_with(s, :sz)", "begins_with(n, :w)", "begins_with(s, :w)", "begins_with(b, :s)")
    C_("size(es) = :n0", "size(b0) = :w", "size(ll) = :n7", "size(ll[1]) = :w", "size(ll[2]) = :w", "size(ll[0]) = :w",
       "size(ll[4]) = :n0", "size(ll[5]) = :w", "size(ll[6]) = :w", "size(l3) > size(l)", "size(sx) = size(nx)",
       "size(mm2) = :n2", "size(mm2.a) = :w", "size(mm2.l[1]) = :w", "size(mm2.l[1].x) = :w", "size(l[2].x) = :w",
       "size(s) = :n10s", "size(l) IN (:n5, :n6)", "size(l) BETWEEN :n4 AND :n6", "size(l) BETWEEN :n6 AND :n4",
       "size(zz) = size(yy)", "size(zz) <> size(yy)", "NOT size(zz) = size(yy)", "size(s) = size(:s2)")
    C_("n BETWEEN :n10s AND :n10", "n BETWEEN :n10 AND :w", "s BETWEEN :s2 AND :s2", "s BETWEEN :sz AND :s",
       "n BETWEEN s AND :n10", "s BETWEEN s AND s", "nu BETWEEN nu AND nu", "b BETWEEN b AND b", "l BETWEEN l AND l",
       "n BETWEEN l3[2] AND l3[5]", "n BETWEEN l3[5] AND n2")
    C_("attribute_type(ll[0], :tL)", "attribute_type(ll[4], :tNULL)", "attribute_type(ll[6], :tB)",
       "attribute_type(mm2.a.b.c, :tN)", "attribute_type(mm2.l[0], :tM)", "attribute_exists(mm2.l[1].x)",
       "attribute_exists(mm2.l[2].x)", "attribute_exists(ll[2][0])", "attribute_exists(ss[0])", "attribute_exists(m.q[0])",
       "attribute_exists(l3[5])", "attribute_exists(l3[6])", "attribute_not_exists(l3[6])", "attribute_exists(es)",
       "attribute_exists(nu)", "attribute_exists(l[2].x.y)", "attribute_not_exists(l[2].x.y)")
    # SET on lists out of bounds, ordering of appends
    U_("SET l3[10] = :s, l3[11] = :w", "SET l3[11] = :s, l3[10] = :w", "SET l3[9] = :w, l3[8] = :s, l3[7] = :sz",
       "SET l3[6] = :w", "SET l3[5] = :w, l3[7] = :s", "SET l3[2147483647] = :w", "SET mm2.l[5] = :mxz",
       "SET mm2.l[5].x = :w", "SET mm2.l[1].x = :n9", "SET mm2.l[1].y = :n9", "SET mm2.a.b.d = :w", "SET mm2.a.c.d = :w",
       "SET ll[0][0] = :w", "SET ll[0][3] = :w", "SET ll[2][0] = :w", "SET ll[1].k = :w", "SET ll[1][0] = :w",
       "SET ll[4].a = :w", "SET l3[1] = l3[0], l3[0] = l3[1]", "SET l3[6] = l3[0], l3[0] = :w",
       "SET l3[10] = :w REMOVE l3[0]", "SET l3[5] = :w REMOVE l3[0]", "SET l3[0] = :w REMOVE l3[5]",
       "SET l3[3] = :w REMOVE l3[1], l3[2]", "SET l3[6] = :s, l3[8] = :sz REMOVE l3[0], l3[1]",
       "SET es = :e", "SET a = es", "SET a = b0", "SET a = :lempty", "SET a = :mempty", "SET m.mm.z = :mempty")
    # REMOVE several indexes
    U_("REMOVE l3[0], l3[1], l3[2]", "REMOVE l3[5], l3[0]", "REMOVE l3[1], l3[3], l3[5]", "REMOVE l3[0], l3[6]",
       "REMOVE l3[6], l3[7]", "REMOVE l3[0], l3[1], l3[2], l3[3], l3[4], l3[5]", "REMOVE l3[2147483647]",
       "REMOVE mm2.l[0], mm2.l[1]", "REMOVE mm2.l[0].x, mm2.l[1]", "REMOVE mm2.l[1].x, mm2.l[0].x",
       "REMOVE ll[0][0], ll[1].k", "REMOVE ll[2][0]", "REMOVE ll[3][0]", "REMOVE ll[1].zz", "REMOVE ll[1].k.z",
       "REMOVE mm2.a.b.c", "REMOVE mm2.a.b", "REMOVE mm2.a.zz.c", "REMOVE l3[1], m.x, l[0]", "REMOVE es, b0, nu")
    # ADD / DELETE on sets
    U_("ADD nsf :ns1", "ADD nsf :nsf", "ADD ns :nsf", "ADD ss :ssd", "ADD sx :ss3", "ADD zz :nsf", "ADD zz :bs12",
       "DELETE nsf :ns1", "DELETE nsf :nsf", "DELETE nx :nsx", "DELETE sx :ss3", "DELETE sx :ssd", "DELETE nx :ns3",
       "DELETE bs :bs3", "DELETE ss :ss, sx :ss", "DELETE ss :ssab, sx :ssab", "ADD ss :ss, sx :ssd",
       "ADD ll[2] :ssx", "ADD ll[3] :nsone", "ADD ll[3] :ns23", "DELETE ll[2] :ssx", "DELETE ll[3] :nsone",
       "ADD ll[2] :ns", "DELETE ll[3] :ss", "ADD ll[0] :w", "ADD ll[4] :w", "ADD ll[9] :ss", "ADD m.q :ss3",
       "DELETE m.q :ss3", "ADD m.zz.q :ss", "DELETE m.zz.q :ss", "ADD n :n10s", "ADD n :nz", "ADD z0 :nz",
       "ADD n :n_1", "ADD nneg :neg", "ADD n :tiny", "ADD es :w", "ADD nu :w", "ADD t :ss", "ADD b :bs",
       "ADD l :l", "ADD m :mempty", "DELETE l :l", "DELETE nu :ss", "DELETE es :ss", "DELETE ss :e")
    # list_append
    U_("SET a = list_append(:l0, :l0)", "SET a = list_append(:lempty, :lempty)", "SET a = list_append(ll, :lnull)",
       "SET a = list_append(m.ll, m.ll)", "SET m.ll = list_append(:l1, m.ll)", "SET a = list_append(l3, l3)",
       "SET a = list_append(l[3], :l1)", "SET a = list_append(l[2], :l1)", "SET a = list_append(ss, :l1)",
       "SET a = list_append(:l1, ss)", "SET a = list_append(:l1, nu)", "SET a = list_append(:l1, m)",
       "SET a = list_append(:l1, :ss)", "SET a = list_append(:ss, :l1)", "SET a = list_append(:l1, :w)",
       "SET a = list_append(zz, yy)", "SET a = list_append(l, :l), b = list_append(a, :l)",
       "SET l = list_append(l, :l), a = l", "SET a = list_append(l3[9], :l1)", "SET a = list_append(:l1, l3[9])",
       "SET a = list_append(if_not_exists(zz, :l0), if_not_exists(yy, :l1))",
       "SET a = list_append(if_not_exists(l, :l0), if_not_exists(l3, :l1))",
       "SET mm2.l = list_append(mm2.l, :lm)", "SET mm2.l[5] = :w, a = list_append(mm2.l, :l1)")
    # if_not_exists (nested ones and odd operands)
    U_("SET a = if_not_exists(nu, :w)", "SET a = if_not_exists(es, :w)", "SET a = if_not_exists(s.x, :w)",
       "SET a = if_not_exists(l[2].x, :w)", "SET a = if_not_exists(l[9], l[0])", "SET a = if_not_exists(m.x, m)",
       "SET a = if_not_exists(zz, zz)", "SET a = if_not_exists(zz, yy.x)", "SET a = if_not_exists(zz, l[2])",
       "SET a = if_not_exists(zz, :w) + if_not_exists(yy, :w)", "SET a = if_not_exists(zz, :w) - if_not_exists(n, :w)",
       "SET a = if_not_exists(n, :s) + :w", "SET a = if_not_exists(zz, :s) + :w", "SET a = list_append(if_not_exists(s, :l), :l)",
       "SET zz = if_not_exists(zz, :w), yy = if_not_exists(zz, :n2)", "SET n = if_not_exists(n, :w) + :w",
       "SET n = if_not_exists(zz, n) + n", "SET a = if_not_exists(ll[4], :w)", "SET a = if_not_exists(ss[0], :w)")
    # arithmetic
    U_("SET a = :n50 + :n50", "SET a = n - n", "SET a = :nz + :nz", "SET a = :tiny - :tiny", "SET a = :n10s - :w",
       "SET a = :n00 + :n00", "SET a = :n1e2 + :w", "SET a = nsf + :w", "SET a = l3[5] + l3[4]", "SET a = l3[9] + :w",
       "SET a = mm2.a.b.c - :w", "SET a = ll[4] + :w", "SET a = ll[5] + :w", "SET a = es + :w", "SET a = b0 - :w")
    # projections (nested)
    P_("ll[0][0]", "ll[0][0], ll[0]", "ll[1].k, ll[0][0]", "ll[2][0]", "ll[9][0]", "l3[5], l3[0], l3[3]",
       "l3[6], l3[0]", "mm2.a.b.c", "mm2.a.b.zz", "mm2.l[1].x, mm2.l[0].x", "mm2.l[1].x, mm2.a.b",
       "mm2.l[0].zz", "mm2.l[2].x", "mm2.l[0].x, mm2.l[2].x", "mm2.zz.x, s", "m.mm.zz", "m.mm", "l[2].zz",
       "l[2].zz, l[0]", "es, b0, nu", "ll[1], ll[1].k", "ll[4], ll[5], ll[6]", "s.x, s", "l3[1], l3[1]",
       "l3[01]", "m.x, m.n, m.zz, m.q", "mm2.l[0], mm2.l[0].x", "ll[0][0][0]", "mm2.a.b.c.d")


_define_eval = define


def define(ec):  # noqa: F811
    """Adds run-time error precedence: two failing actions, both orders, nested paths."""
    import itertools
    _define_eval(ec)
    frags = {
        "invalid_path": ("SET", "s.x = :w"), "invalid_nested": ("SET", "m.zz.a = :w"),
        "invalid_list": ("SET", "l[1].x = :w"), "missing": ("SET", "a1 = zz"), "missing_nested": ("SET", "a2 = m.zz"),
        "missing_index": ("SET", "a3 = l[9]"), "arith_type": ("SET", "a4 = s + :w"),
        "arith_nested": ("SET", "a5 = m.x + :w"), "append_type": ("SET", "a6 = list_append(s, :l)"),
        "add_type": ("ADD", "s :w"), "add_nested": ("ADD", "m.x :w"), "delete_type": ("DELETE", "l[0] :ss"),
        "overflow": ("SET", "a7 = :big + :big"), "remove_invalid": ("REMOVE", "s.x"),
        "add_invalid": ("ADD", "m.zz.q :w"), "delete_invalid": ("DELETE", "s.q :ss"),
    }

    def join(f1, f2):
        (k1, i1), (k2, i2) = f1, f2
        if k1 == k2:
            return "%s %s, %s" % (k1, i1, i2)
        return "%s %s %s %s" % (k1, i1, k2, i2)
    for (n1, f1), (n2, f2) in itertools.permutations(frags.items(), 2):
        ec.U(join(f1, f2))
    for n, (k, i) in frags.items():
        ec.U("%s %s" % (k, i))


_define_eval2 = define


def define(ec):  # noqa: F811
    """Adds random pairs of failing actions on random top-level names (order of actions)."""
    import random, string
    _define_eval2(ec)
    S, N, SS = ec.S, ec.N, ec.SS
    rng = random.Random(4242)
    pool = list(dict.fromkeys(
        rng.choice(string.ascii_lowercase) + "".join(rng.choice(string.ascii_lowercase + string.digits)
                                                      for _ in range(rng.randrange(0, 6)))
        for _ in range(400)))
    pool = [p for p in pool if p.upper() not in ("AND", "OR", "NOT", "IN", "SET", "ADD", "REMOVE", "DELETE",
                                                 "BETWEEN", "SIZE") and len(p) > 1]
    import importlib.util, os
    spec = importlib.util.spec_from_file_location("reserved", os.path.join(os.path.dirname(os.path.abspath(__file__)), "reserved.py"))
    reserved = set()
    try:
        m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); reserved = m.WORDS
    except Exception:
        pass
    pool = [p for p in pool if not ({p.upper(), 'T' + p.upper(), 'U' + p.upper()} & reserved)]
    item = {"s0": S("abc"), "q": SS("a")}
    for p in pool:
        item["t" + p] = S("abc")
        item["u" + p] = SS("a")
    vals = dict(ec.VALUES)
    kinds = {
        "inv": lambda t: ("SET", "t%s.x = :w" % t),
        "bad": lambda t: ("SET", "%s = s0 + :w" % t),
        "miss": lambda t: ("SET", "%s = zz" % t),
        "prec": lambda t: ("SET", "%s = :big + :big" % t),
        "addbad": lambda t: ("ADD", "t%s :w" % t),
        "late": lambda t: ("ADD", "u%s :ns" % t),
        "rem": lambda t: ("REMOVE", "t%s.x" % t),
        "delinv": lambda t: ("DELETE", "t%s.x :ss" % t),
    }
    msg = {"inv": 0, "rem": 0, "delinv": 0, "bad": 1, "addbad": 1, "late": 1, "miss": 2, "prec": 3}
    for _ in range(260):
        k1, k2 = rng.sample(list(kinds), 2)
        if msg[k1] == msg[k2]:
            continue
        a, b = rng.sample(pool, 2)
        (c1, i1), (c2, i2) = kinds[k1](a), kinds[k2](b)
        e = "%s %s, %s" % (c1, i1, i2) if c1 == c2 else "%s %s %s %s" % (c1, i1, c2, i2)
        it = {"s0": item["s0"]}
        for x in (a, b):
            it["t" + x], it["u" + x] = item["t" + x], item["u" + x]
        ec.U(e, item=it, values=vals)


_define_eval3 = define


def define(ec):  # noqa: F811
    """Adds random conditions over the attributes and values of cases_eval's first item."""
    import random
    _define_eval3(ec)
    S, N, B, SS, NS, BS, L, M, BOOL, NULL = ec.S, ec.N, ec.B, ec.SS, ec.NS, ec.BS, ec.L, ec.M, ec.BOOL, ec.NULL
    rng = random.Random(9090)
    item = dict(ec.ITEM)
    item.update({"nsf": NS("1.0", "2.50"), "lnum": L(N("1.0"), N("2")), "es": S(""), "b0": B(b"\x00"),
                 "ll": L(L(S("a")), M(k=S("v")), SS("x"), NS("1"), NULL, BOOL(True), B(b"\x01"))})
    paths = [k for k in item] + ["zz", "m.x", "m.ll[1]", "m.q", "l[0]", "l[2]", "l[2].x", "l[3]", "l[3][1]", "l[4]",
                                 "ll[0]", "ll[1].k", "ll[2]", "ll[9]", "m.zz", "s.x", "l[1]"]
    vals = [k for k in ec.VALUES if not k.startswith((":d", ":big2", ":big1", ":ld"))]
    def operand():
        r = rng.random()
        if r < 0.45:
            return rng.choice(paths)
        if r < 0.85:
            return rng.choice(vals)
        return "size(%s)" % rng.choice(paths + vals[:10])
    def cond():
        k = rng.randrange(7)
        if k == 0:
            return "%s %s %s" % (operand(), rng.choice(["=", "<>", "<", "<=", ">", ">="]), operand())
        if k == 1:
            return "%s BETWEEN %s AND %s" % (operand(), operand(), operand())
        if k == 2:
            return "%s IN (%s)" % (operand(), ", ".join(operand() for _ in range(rng.randrange(1, 4))))
        if k == 3:
            return "begins_with(%s, %s)" % (rng.choice(paths + vals), rng.choice(vals + paths))
        if k == 4:
            return "contains(%s, %s)" % (rng.choice(paths + vals), rng.choice(vals + paths))
        if k == 5:
            return "attribute_type(%s, %s)" % (rng.choice(paths), rng.choice([v for v in vals if v.startswith(":t")]))
        return "%s(%s)" % (rng.choice(["attribute_exists", "attribute_not_exists"]), rng.choice(paths))
    for _ in range(400):
        e = cond()
        if rng.randrange(4) == 0:
            e = "%s %s %s" % (e, rng.choice(["AND", "OR"]), cond())
        if rng.randrange(6) == 0:
            e = "NOT " + e
        ec.C(e, item=item)


_define_eval4 = define


def define(ec):  # noqa: F811
    """Adds: two errors in one action, failing actions under one parent or among list
    indexes, three or more failing actions, and 13+ actions (table resize)."""
    import random
    _define_eval4(ec)
    S, N, L, M, SS = ec.S, ec.N, ec.L, ec.M, ec.SS
    U = ec.U
    U("SET s.x = zz", "SET s.x = s + :w", "SET s.x = :big + :big", "SET m.zz.a = list_append(s, :l)",
      "SET l[1].x = if_not_exists(zz, yy)", "ADD m.zz.q :ss", "DELETE s.q :w", "ADD s.q :ss", "SET zz.a = zz",
      "SET l[9].x = s + :w")
    item = dict(ec.ITEM)
    item.update({"l3": L(N("0"), N("1"), S("x"), N("3"), N("4")),
                 "mm": M(**{k: S("abc") for k in ("a", "b", "c", "d", "e", "f", "g", "h", "x", "y", "zz", "q1")})})
    frag = {
        "inv": lambda p: "%s.x = :w" % p, "bad": lambda p: "%s = s + :w" % p, "miss": lambda p: "%s = zz" % p,
        "prec": lambda p: "%s = :big + :big" % p,
    }
    rng = random.Random(55)
    sibs = ["mm.a", "mm.b", "mm.c", "mm.d", "mm.e", "mm.f", "mm.g", "mm.h", "mm.x", "mm.y", "mm.zz", "mm.q1"]
    for _ in range(40):
        a, b = rng.sample(sibs, 2)
        k1, k2 = rng.sample(list(frag), 2)
        U("SET %s, %s" % (frag[k1](a), frag[k2](b)), item=item)
    idx = ["l3[%d]" % i for i in range(5)]
    for _ in range(30):
        a, b = rng.sample(idx, 2)
        k1, k2 = rng.sample(["bad", "miss", "prec"], 2)
        U("SET %s, %s" % (frag[k1](a), frag[k2](b)), item=item)
    U("SET l3[0] = zz, l3[4] = s + :w", "SET l3[4] = s + :w, l3[0] = zz", "SET l3[1] = :big + :big, l3[3] = zz",
      "SET l3[3] = zz, l3[1] = :big + :big", item=item)
    tops = ["a%d" % i for i in range(30)] + ["b%d" % i for i in range(30)]
    for _ in range(40):
        n = rng.randrange(3, 6)
        ts = rng.sample(tops + sibs, n)
        ks = [rng.choice(["bad", "miss", "prec"]) for _ in ts]
        U("SET " + ", ".join(frag[k](t) for k, t in zip(ks, ts)), item=item)
    for _ in range(30):
        n = rng.randrange(13, 30)
        ts = rng.sample(tops, n)
        acts = []
        for t in ts:
            r = rng.random()
            acts.append(frag[rng.choice(["bad", "miss", "prec"])](t) if r < 0.15 else "%s = :w" % t)
        if not any("zz" in x or "+" in x for x in acts):
            acts[rng.randrange(len(acts))] = frag["miss"](ts[0])
        U("SET " + ", ".join(acts), item=item)
