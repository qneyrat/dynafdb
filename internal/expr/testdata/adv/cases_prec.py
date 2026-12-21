"""Error precedence: cross-products of two single-error fragments, in both orders."""
import itertools

DEEP = "a" + ".b" * 32

COND = {
    "syntax": "a = = :v", "undef_value": "b = :zz", "undef_name": "#zz = :v", "reserved": "status = :v",
    "bad_func": "foo(a)", "size_cond": "size(a)", "operand_type": "begins_with(a, :w)", "arity": "begins_with(a)",
    "depth": DEEP + " = :v", "between_types": "a BETWEEN :v AND :w", "between_order": "a BETWEEN :w2 AND :w",
    "redundant": "((a = :v))", "index_range": "a[2147483648] = :v", "type_name": "attribute_type(a, :tx)",
    "needs_path": "attribute_exists(:v)", "update_func": "a = list_append(b, c)", "distinct": "a BETWEEN a AND b",
    "in_distinct": "a IN (a)", "cmp_misused": "attribute_exists(a) = :v", "contains_type": "contains(a, :m)",
}
UPD = {
    "undef_value": ("SET", "a1 = :zz"), "undef_name": ("SET", "#zz = :v"), "reserved": ("SET", "status = :v"),
    "bad_func": ("SET", "a2 = foo(b)"), "size_upd": ("SET", "a3 = size(b)"),
    "la_misused": ("SET", "a4 = b + list_append(c, :l)"), "operand_type": ("SET", "a5 = list_append(:v, :l)"),
    "arity": ("SET", "a6 = if_not_exists(b)"), "needs_path": ("SET", "a7 = if_not_exists(:v, b)"),
    "depth": ("SET", DEEP.replace("a.", "d.", 1) + " = :v"), "overlap": ("SET", "x = :v, x = :w"),
    "conflict": ("SET", "y.b = :v, y[1] = :w"), "add_type": ("ADD", "c :v"), "delete_type": ("DELETE", "d :w"),
    "index_range": ("SET", "e[2147483648] = :v"), "arith_type": ("SET", "a8 = :ss + :w"),
    "remove_overlap": ("REMOVE", "r, r"), "add_overlap": ("ADD", "g :w, g :w"),
    "cond_func": ("SET", "a9 = attribute_exists(b)"), "redundant": ("SET", "a10 = ((:v))"),
    "delete_value_path": ("DELETE", "h i"),
}
PROJ = {"reserved": "status", "undef_name": "#zz", "depth": DEEP, "overlap": "p, p", "index_range": "q[2147483648]",
        "conflict": "s.t, s[0]", "syntax_tail": "u v"}


def join_upd(f1, f2):
    (k1, i1), (k2, i2) = f1, f2
    if k1 == k2:
        return "%s %s, %s" % (k1, i1, i2)
    return "%s %s %s %s" % (k1, i1, k2, i2)


def define(pc):
    V = dict(pc.V)
    V[":m"] = {"M": {"k": {"S": "v"}}}
    names = {"#a": "a"}
    for (n1, f1), (n2, f2) in itertools.permutations(COND.items(), 2):
        pc.C("%s AND %s" % (f1, f2), values=V)
    for (n1, f1), (n2, f2) in itertools.permutations(UPD.items(), 2):
        pc.U(join_upd(f1, f2), values=V)
    for (n1, f1), (n2, f2) in itertools.permutations(PROJ.items(), 2):
        pc.P("%s, %s" % (f1, f2))
    # update error with condition error
    for (n1, f1) in UPD.items():
        for n2, c2 in COND.items():
            if n2 in ("syntax", "undef_value", "reserved", "depth", "operand_type", "redundant", "between_order"):
                pc.U("%s %s" % f1, cond=c2, values=V)


_define_prec = define


def define(pc):  # noqa: F811
    """Adds a clause used twice against an out-of-range index, a reserved word or an
    invalid function."""
    _define_prec(pc)
    V = dict(pc.V)
    for e in ("SET e[2147483648] = :v SET a = :v", "SET a = :v SET e[2147483648] = :v",
              "REMOVE a REMOVE b[2147483648]", "REMOVE b[2147483648] REMOVE a", "ADD a :w ADD b[2147483648] :w",
              "SET a = :v REMOVE b SET status = :v", "SET status = :v REMOVE b SET a = :v",
              "SET a = :v SET b = foo(c)", "SET a = :v SET b = size(c)", "SET a = :v SET b = :zz",
              "SET a = :v SET " + "d" + ".b" * 32 + " = :v", "DELETE a :ss DELETE b[2147483648] :ss",
              "SET a = :v REMOVE b[2147483648] SET c = :v"):
        pc.U(e, values=V)
