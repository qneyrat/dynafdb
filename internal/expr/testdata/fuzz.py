"""Held-out differential corpus: single-token mutations of the valid expressions of
oracle.json, run against DynamoDB Local and written to fuzz.json (replayed by the Go
tests like oracle.json). The first batch (seed 20261221) revealed 7 mismatches, which were
fixed; FUZZ_SEED and FUZZ_OUT run a fresh batch elsewhere (replay it with
EXPR_FUZZ_JSON=path go test -run TestFuzzOracle ./internal/expr/).

Run: AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=x ~/Dev/perso/dynafdb-tools/.venv/bin/python fuzz.py
"""
import json, os, random, re, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import corpus  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
TOKEN = re.compile(r"\s+|[A-Za-z_][A-Za-z0-9_]*|#\w+|:\w+|\d+|<>|<=|>=|.", re.S)
ALPHABET = ["a", "b", "c", "#n", "#a", ":v", ":w", ":l", ":ss", ":b", "(", ")", "[", "]", "0", "3", ".", ",",
            "=", "<>", "<", ">=", "AND", "OR", "NOT", "BETWEEN", "IN", "SET", "REMOVE", "ADD", "DELETE",
            "+", "-", "size", "contains", "begins_with", "attribute_exists", "if_not_exists", "list_append",
            "status", "$", " ", "pk", "sk"]


def mutate(rng, expr):
    toks = [t for t in TOKEN.findall(expr)]
    if not toks:
        return None
    i = rng.randrange(len(toks))
    op = rng.randrange(5)
    if op == 0:
        del toks[i]
    elif op == 1:
        toks.insert(i, toks[i])
    elif op == 2 and i + 1 < len(toks):
        toks[i], toks[i + 1] = toks[i + 1], toks[i]
    elif op == 3:
        toks[i] = rng.choice(ALPHABET)
    else:
        toks.insert(i, rng.choice(ALPHABET) + rng.choice(["", " "]))
    return "".join(toks)


def main():
    rng = random.Random(int(os.environ.get("FUZZ_SEED", "20261221")))
    seeds = [c for c in json.load(open(os.path.join(HERE, "oracle.json")))
             if (c["result"].get("ok") or c["result"].get("error") == "The conditional request failed")
             and len(c["expr"]) < 200]
    corpus.ensure_tables()
    seen, out = set(), []
    while len(out) < 6000:
        s = rng.choice(seeds)
        e = mutate(rng, s["expr"])
        if e is not None and len(out) >= 3000:  # second half: two mutations
            e = mutate(rng, e)
        if e is None or e == "" or (s["op"], s["table"], e) in seen:
            continue
        seen.add((s["op"], s["table"], e))
        cs = {"op": s["op"], "table": s["table"], "expr": e}
        for k in ("cond", "filter", "proj"):
            if s.get(k):
                cs[k] = s[k]
        txt = " ".join([e] + [cs.get(k, "") for k in ("cond", "filter", "proj")])
        un = set(re.findall(r"#[A-Za-z0-9_]+", txt))
        uv = set(re.findall(r":[A-Za-z0-9_]+", txt))
        names = {k: v for k, v in corpus.N.items() if k in un}
        values = {k: v for k, v in corpus.V.items() if k in uv}
        if s["op"] == "proj":
            values = {}
        if names:
            cs["names"] = list(names.items())
        if values:
            cs["values"] = list(values.items())
        r = corpus.run(cs)
        if r.get("code") == "ParamValidation":
            continue
        cs["result"] = r
        out.append(cs)
    with open(os.environ.get("FUZZ_OUT", os.path.join(HERE, "fuzz.json")), "w") as fh:
        json.dump(out, fh, indent=0, ensure_ascii=True)
        fh.write("\n")
    print(len(out), "cases", file=sys.stderr)


if __name__ == "__main__":
    main()
