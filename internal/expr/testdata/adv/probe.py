"""Adversarial corpus for internal/expr: cases absent from oracle.json and eval.json,
sent to DynamoDB Local (http://localhost:8001).

Writes ../adv_oracle.json (syntax, placeholders, static checks, error precedence,
overlapping paths, the "path two" of overlap messages; oracle.json format) and
../adv_eval.json (evaluation: comparisons, functions, SET/REMOVE on lists, ADD/DELETE
on sets, list_append, if_not_exists, projections, order of run-time update errors;
eval.json format). Cases are defined in cases_parse.py, cases_prec.py and
cases_eval.py; the runners are those of ../corpus.py and ../eval_corpus.py.
oracle cases already in oracle.json are skipped.

Run: AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=x ~/Dev/perso/dynafdb-tools/.venv/bin/python probe.py [parse] [eval]
"""
import importlib.util, json, os, sys

TD = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
TD = os.path.abspath(TD)


def load(name):
    spec = importlib.util.spec_from_file_location(name, os.path.join(TD, name + ".py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


pc = load("corpus")
ec = load("eval_corpus")
existing_parse = {(x["op"], x["expr"], x.get("cond", ""), x.get("filter", ""), x.get("proj", ""))
                  for x in json.load(open(os.path.join(TD, "oracle.json")))}
existing_eval = {(x["op"], x["expr"], json.dumps(x["item"], sort_keys=True) if x["item"] else "")
                 for x in json.load(open(os.path.join(TD, "eval.json")))}

pc.cases.clear()
ec.cases.clear()
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cases_parse  # noqa: E402  defines cases through pc
import cases_eval  # noqa: E402
import cases_prec  # noqa: E402

cases_parse.define(pc)
cases_prec.define(pc)
cases_eval.define(ec)


def main():
    which = sys.argv[1:] or ["parse", "eval"]
    if "parse" in which:
        pc.ensure_tables(); pc.ensure_s_b_tables()
        out, seen = [], set()
        for cs in pc.cases:
            k = json.dumps(cs, sort_keys=True)
            if k in seen:
                continue
            seen.add(k)
            if (cs["op"], cs["expr"], cs.get("cond", ""), cs.get("filter", ""), cs.get("proj", "")) in existing_parse:
                continue
            r = pc.run(cs)
            if r.get("code") == "ParamValidation":
                print("skip:", cs["expr"][:60], file=sys.stderr)
                continue
            cs["result"] = r
            out.append(cs)
        with open(os.path.join(TD, "adv_oracle.json"), "w") as fh:
            json.dump(out, fh, indent=0, ensure_ascii=True)
            fh.write("\n")
        print(len(out), "parse cases", file=sys.stderr)
    if "eval" in which:
        ec.ensure(); ec.empty_tables()
        out, seen = [], set()
        for case in ec.cases:
            k = json.dumps(ec.golden(case), sort_keys=True)
            if k in seen:
                continue
            seen.add(k)
            case = dict(case)
            case["result"] = ec.golden(ec.run(case))
            out.append(ec.golden(case))
        with open(os.path.join(TD, "adv_eval.json"), "w") as f:
            f.write("[\n")
            f.write(",\n".join(json.dumps(x, ensure_ascii=False, sort_keys=True) for x in out))
            f.write("\n]\n")
        print(len(out), "eval cases", file=sys.stderr)


if __name__ == "__main__":
    main()
