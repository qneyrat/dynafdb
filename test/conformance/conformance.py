#!/usr/bin/env python3
"""Run external black-box DynamoDB test suites against several endpoints and
compare them, using DynamoDB Local as the reference.

    conformance.py run    --target local   --url http://localhost:8001 [--suites ...] [--files RE] [-j N]
    conformance.py run    --target dynafdb --url http://localhost:8000
    conformance.py report --ref local --target dynafdb [--markdown FILE] [--failures FILE]
                          [--service-markdown FILE] [--service-failures FILE]

`run` starts one pytest process per test file (junit XML in
OUT/<target>/<suite>/<file>.xml, output in .log next to it). A file that has
failures is run once more and a test counts as passed when one attempt
passed: DynamoDB Local and the FDB cluster are shared, and a few tests
(ListTables, timing) are sensitive to other clients.

`report` keeps as reference only the tests that passed on the reference
target (skipped, xfail and failed ones are dropped), then prints, per file,
how many of them pass and fail on the other target.

It then prints the service score: every test that ran on that target,
whatever it does on the reference, minus the skipped ones and those out of
scope (excluded/*.tsv). The suites' expectations were measured on the real
service, which is what dynafdb must answer like (decision D13).

The suites are expected under ROOT/tmp (see run.sh, which fetches them).
"""
import argparse
import concurrent.futures as cf
import os
import re
import subprocess
import sys
import time
import xml.etree.ElementTree as ET

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
TMP = os.environ.get("CONFORMANCE_TMP", os.path.join(ROOT, "tmp"))
OUT = os.environ.get("CONFORMANCE_OUT", os.path.join(TMP, "conformance"))
PY = os.environ.get("PY", sys.executable)

# Files that only test ExtendDB's own product (CLI, web console, IAM-style
# authorization, storage backends, backups, vector search, metrics...). They
# all fail or skip on DynamoDB Local anyway; they are left out to save time.
EXTENDDB_EXCLUDE = re.compile(
    r"^test_(cli_|console_|mongodb_|dev_mode_|backup_|abac|auth_|authz_|iam_|"
    r"fgac_|policy_|resource_policy|session_name|cross_account|idempotency_account|"
    r"management_|metrics|search_vectors|vector_|create_table_vector|"
    r"update_table_vector|vector_write|continuous_backups|restore_|import_|"
    r"gsi_async_queue|allow_credential|conftest_handshake|config_fields|"
    r"cache_coherence|partiql_authorization|partiql_authz|empty_expression_authorization|"
    r"legacy_filter_nesting_authorization|scan_checks_before_authorization|"
    r"arn_condition|tag_request|dynamodb_condition_key|dynamodb_attributes_|"
    r"stream_arn_scope|list_streams_start_arn_denied|rate_limiting|"
    r"request_outlives_client|resource_tag_migration|.*sqlite)")

# Alternator files about Scylla itself (CQL, REST API, tracing, metrics...).
ALTERNATOR_EXCLUDE = re.compile(
    r"^test_(cql_rbac|scylla|system_tables|tracing|metrics|cors|health|"
    r"authorization|service_levels|audit|logs|tablets|https)\.py$")


def suites(url):
    """name -> (cwd, files, env, extra pytest args)."""
    ext = os.path.join(TMP, "extenddb")
    alt = os.path.join(TMP, "alternator-agpl")
    res = {}
    d = os.path.join(ext, "tests")
    if os.path.isdir(d):
        files = sorted(f for f in os.listdir(d)
                       if f.startswith("test_") and f.endswith(".py") and not EXTENDDB_EXCLUDE.match(f))
        res["extenddb"] = (ext, [os.path.join("tests", f) for f in files],
                           {"EXTENDDB_TEST_ENDPOINT": url}, [])
    d = os.path.join(ext, "tests", "python")
    if os.path.isdir(d):
        files = sorted(f for f in os.listdir(d) if f.startswith("test_") and f.endswith(".py"))
        res["extenddb-py"] = (d, files, {"DYNAMODB_ENDPOINT": url}, [])
    d = os.path.join(alt, "test", "alternator")
    if os.path.isdir(d):
        files = sorted(f for f in os.listdir(d)
                       if f.startswith("test_") and f.endswith(".py") and not ALTERNATOR_EXCLUDE.match(f))
        # --runxfail: Alternator marks as xfail the DynamoDB behaviours Scylla
        # lacks; they must run to count as reference.
        res["alternator"] = (alt, [os.path.join("test", "alternator", f) for f in files],
                             {"PYTHONPATH": os.path.join(HERE, "stubs")},
                             ["--url", url, "--runxfail"])
    return res


def run_file(target, suite, cwd, f, env, extra, timeout, retries):
    base = os.path.join(OUT, target, suite, os.path.basename(f)[:-3])
    os.makedirs(os.path.dirname(base), exist_ok=True)
    e = dict(os.environ)
    e.update({"AWS_ACCESS_KEY_ID": os.environ.get("CONFORMANCE_ACCESS_KEY", "x"),
              "AWS_SECRET_ACCESS_KEY": os.environ.get("CONFORMANCE_SECRET_KEY", "x"),
              "AWS_DEFAULT_REGION": "us-east-1", "PYTHONDONTWRITEBYTECODE": "1"})
    for k, v in env.items():
        e[k] = v + (os.pathsep + e["PYTHONPATH"] if k == "PYTHONPATH" and e.get("PYTHONPATH") else "")
    merged = {}
    t0 = time.time()
    for attempt in range(retries + 1):
        xml = f"{base}.{attempt}.xml"
        if os.path.exists(xml):
            os.remove(xml)
        cmd = [PY, "-m", "pytest", "-q", "-rN", "-p", "no:cacheprovider", "-W", "ignore",
               f"--junitxml={xml}", "-o", "junit_family=xunit1", *extra, f]
        with open(f"{base}.{attempt}.log", "w") as log:
            try:
                subprocess.run(cmd, cwd=cwd, env=e, stdout=log, stderr=subprocess.STDOUT, timeout=timeout)
            except subprocess.TimeoutExpired:
                log.write(f"\n*** timeout after {timeout}s\n")
        res = parse(xml)
        if attempt == 0 and not res:
            res = {f"{f}::<collection>": "error"}
        for k, v in res.items():
            if merged.get(k) != "passed":
                merged[k] = v
        if not any(v in ("failed", "error") for v in merged.values()):
            break
    write_results(base + ".tsv", merged)
    n = sum(v == "passed" for v in merged.values())
    return suite, f, n, len(merged), time.time() - t0


def parse(xml):
    if not os.path.exists(xml):
        return {}
    res = {}
    try:
        tree = ET.parse(xml)
    except ET.ParseError:
        return {}
    for tc in tree.iter("testcase"):
        name = f"{tc.get('classname', '')}::{tc.get('name', '')}"
        out = "passed"
        for child in tc:
            if child.tag in ("failure", "error"):
                out = "failed" if child.tag == "failure" else "error"
                # an error in teardown after a pass still marks the test
                break
            if child.tag == "skipped":
                out = "xfail" if (child.get("type") == "pytest.xfail") else "skipped"
        res[name] = out
    return res


def write_results(path, res):
    with open(path, "w") as fh:
        for k in sorted(res):
            fh.write(f"{res[k]}\t{k}\n")


def read_results(target):
    """(suite, file) -> {test: outcome}"""
    res = {}
    d = os.path.join(OUT, target)
    if not os.path.isdir(d):
        return res
    for suite in sorted(os.listdir(d)):
        for f in sorted(os.listdir(os.path.join(d, suite))):
            if not f.endswith(".tsv"):
                continue
            m = {}
            with open(os.path.join(d, suite, f)) as fh:
                for line in fh:
                    out, name = line.rstrip("\n").split("\t", 1)
                    m[name] = out
            res[(suite, f[:-4])] = m
    return res


def cmd_run(a):
    ss = suites(a.url)
    want = a.suites.split(",") if a.suites else list(ss)
    rx = re.compile(a.files) if a.files else None
    jobs = []
    for s in want:
        if s not in ss:
            sys.exit(f"suite {s} not found under {TMP} (run.sh fetches it)")
        cwd, files, env, extra = ss[s]
        for f in files:
            if rx and not rx.search(os.path.basename(f)):
                continue
            done = os.path.join(OUT, a.target, s, os.path.basename(f)[:-3] + ".tsv")
            if a.resume and os.path.exists(done):
                continue
            jobs.append((a.target, s, cwd, f, env, extra, a.timeout, a.retries))
    print(f"{a.target}: {len(jobs)} files against {a.url}", flush=True)
    with cf.ThreadPoolExecutor(a.jobs) as ex:
        for suite, f, n, tot, dt in ex.map(lambda j: run_file(*j), jobs):
            print(f"  {suite:12s} {os.path.basename(f):55s} {n:4d}/{tot:<4d} {dt:6.1f}s", flush=True)


def read_exclusions():
    """[(file regexp, test regexp, reason, where)] from excluded/*.tsv."""
    d = os.path.join(HERE, "excluded")
    rules = []
    for f in sorted(os.listdir(d)) if os.path.isdir(d) else []:
        if not f.endswith(".tsv"):
            continue
        with open(os.path.join(d, f)) as fh:
            for n, line in enumerate(fh, 1):
                line = line.rstrip("\n")
                if not line.strip() or line.startswith("#"):
                    continue
                cols = line.split("\t")
                if len(cols) != 3 or not all(c.strip() for c in cols):
                    sys.exit(f"excluded/{f}:{n}: want file regexp, test regexp and reason, separated by tabs")
                rules.append((re.compile(cols[0]), re.compile(cols[1]), cols[2], f"excluded/{f}:{n}"))
    return rules


def service_score(tgt, rules):
    """Service score of a target: (markdown, failing tests)."""
    rows, fails = [], []
    reasons = {}
    used = set()
    skipped = 0
    for key in sorted(tgt):
        suite, f = key
        file_rules = [r for r in rules if r[0].search(f"{suite}/{f}")]
        p = n = x = 0
        for name, out in sorted(tgt[key].items()):
            if out not in ("passed", "failed", "error"):
                skipped += 1
                continue
            rule = next((r for r in file_rules if r[1].search(name)), None)
            if rule:
                used.add(rule[3])
                reasons[rule[2]] = reasons.get(rule[2], 0) + 1
                x += 1
            elif out == "passed":
                p += 1
            else:
                n += 1
                fails.append(f"{suite}\t{f}\t{name}\t{out}")
        rows.append((suite, f, p, n, x))
    p, n, x = (sum(r[i] for r in rows) for i in (2, 3, 4))
    lines = ["| suite | file | passed | failed | excluded |", "|---|---|---:|---:|---:|"]
    lines += [f"| {s} | {f} | {a} | {b} | {c} |" for s, f, a, b, c in rows]
    lines.append(f"| **total** | {len(rows)} files | {p} | {n} | {x} |")
    pct = 100 * p / (p + n) if p + n else 0
    lines += ["", f"service: {p} of {p + n} passed ({pct:.1f} %), {n} failed, {x} excluded, {skipped} skipped", ""]
    lines += ["| excluded because | tests |", "|---|---:|"]
    lines += [f"| {r} | {c} |" for r, c in sorted(reasons.items(), key=lambda i: (-i[1], i[0]))]
    unused = [r[3] for r in rules if r[3] not in used]
    if unused:
        lines += ["", "rules that match no test of this run: " + ", ".join(unused)]
    return "\n".join(lines) + "\n", fails


def write_list(path, lines):
    with open(path, "w") as fh:
        fh.write("\n".join(lines) + ("\n" if lines else ""))


def cmd_report(a):
    ref = read_results(a.ref)
    tgt = read_results(a.target)
    rows = []
    fails = []
    tot = [0] * 6
    for key in sorted(ref):
        r = ref[key]
        t = tgt.get(key)
        rp = sum(v == "passed" for v in r.values())
        rf = sum(v in ("failed", "error") for v in r.values())
        rs = len(r) - rp - rf
        refset = [k for k, v in r.items() if v == "passed"]
        if t is None:
            tp = tf = None
        else:
            tp = sum(t.get(k) == "passed" for k in refset)
            tf = len(refset) - tp
            fails += [f"{key[0]}\t{key[1]}\t{k}\t{t.get(k, 'missing')}" for k in sorted(refset)
                      if t.get(k) != "passed"]
        rows.append((key, len(r), rp, rf, rs, tp, tf))
        for i, v in enumerate((len(r), rp, rf, rs, tp or 0, tf or 0)):
            tot[i] += v
    lines = [f"| suite | file | tests | {a.ref} passed | {a.ref} failed | {a.ref} skipped/xfail | "
             f"{a.target} passed (of {a.ref} passed) | {a.target} failed |",
             "|---|---|---:|---:|---:|---:|---:|---:|"]
    for (suite, f), n, rp, rf, rs, tp, tf in rows:
        if a.only_failing and not tf:
            continue
        lines.append(f"| {suite} | {f} | {n} | {rp} | {rf} | {rs} | "
                     f"{'-' if tp is None else tp} | {'-' if tf is None else tf} |")
    lines.append(f"| **total** | {len(rows)} files | {tot[0]} | {tot[1]} | {tot[2]} | {tot[3]} | {tot[4]} | {tot[5]} |")
    text = "\n".join(lines) + "\n"
    print(text)
    if a.markdown:
        with open(a.markdown, "w") as fh:
            fh.write(text)
    if a.failures:
        write_list(a.failures, fails)
    text, fails = service_score(tgt, read_exclusions())
    print(text)
    if a.service_markdown:
        with open(a.service_markdown, "w") as fh:
            fh.write(text)
    if a.service_failures:
        write_list(a.service_failures, fails)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--target", required=True)
    r.add_argument("--url", required=True)
    r.add_argument("--suites", help="comma-separated: extenddb,extenddb-py,alternator")
    r.add_argument("--files", help="regexp on file names")
    r.add_argument("-j", "--jobs", type=int, default=8)
    r.add_argument("--timeout", type=int, default=900, help="seconds per file and attempt")
    r.add_argument("--retries", type=int, default=1)
    r.add_argument("--resume", action="store_true", help="skip files that already have results")
    q = sub.add_parser("report")
    q.add_argument("--ref", default="local")
    q.add_argument("--target", default="dynafdb")
    q.add_argument("--markdown")
    q.add_argument("--failures")
    q.add_argument("--service-markdown", help="write the service score")
    q.add_argument("--service-failures", help="write the tests the service score counts as failed")
    q.add_argument("--only-failing", action="store_true")
    a = p.parse_args()
    {"run": cmd_run, "report": cmd_report}[a.cmd](a)


if __name__ == "__main__":
    main()
