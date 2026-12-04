#!/usr/bin/env python3
"""Differential oracle: run SQL on fdb (fdb-sql CLI) and on SQLite, compare.
Usage: difftest.py <schema.sql> <queries.txt> [--bin PATH]"""
import subprocess, sqlite3, sys, os, shutil, tempfile, re

FDB = os.environ.get("FDB_BIN", "./target/debug/fdb-sql")

def run_fdb(dbdir, sql):
    p = subprocess.run([FDB, dbdir, "-c", sql], capture_output=True, text=True, timeout=120)
    return p.stdout, p.stderr, p.returncode

def parse_table(out):
    rows = []
    lines = [l for l in out.splitlines() if l.startswith("|")]
    if not lines:
        return None
    body = lines[1:]  # skip header
    for l in body:
        cells = [c.strip() for c in l.strip().strip("|").split("|")]
        rows.append(cells)
    return rows

def norm_cell(v):
    if v is None: return "NULL"
    if isinstance(v, bool): return "true" if v else "false"
    if isinstance(v, float):
        if v != v: return "NaN"
        if v == int(v) and abs(v) < 1e15: return str(int(v))
        return repr(v)
    return str(v)

def main():
    schema = open(sys.argv[1]).read()
    queries = [q.strip() for q in open(sys.argv[2]).read().split("\n") if q.strip() and not q.strip().startswith("--")]
    tmp = tempfile.mkdtemp(prefix="difftest_")
    dbdir = os.path.join(tmp, "fdb")
    # fdb setup
    p = subprocess.run([FDB, dbdir], input=schema, capture_output=True, text=True)
    if p.returncode != 0:
        print("FDB SCHEMA FAILED:", p.stdout[-2000:], p.stderr[-2000:]); return 2
    lite = sqlite3.connect(":memory:")
    lite.executescript(schema)
    mismatches = 0
    for q in queries:
        fo, fe, rc = run_fdb(dbdir, q)
        frows = parse_table(fo)
        ferr = (rc != 0) or frows is None
        try:
            cur = lite.execute(q)
            lrows = [[norm_cell(c) for c in r] for r in cur.fetchall()]
            lerr = None
        except Exception as e:
            lrows, lerr = None, str(e)
        ordered = " order by " in q.lower()
        def bnorm(rs):
            return [["1" if c=="true" else "0" if c=="false" else c for c in r] for r in rs]
        if frows is not None: frows = bnorm(frows)
        if lrows is not None: lrows = bnorm(lrows)
        if ferr and lerr:
            continue
        if ferr != (lerr is not None):
            print(f"### STATUS MISMATCH: {q}")
            print(f"  fdb rc={rc} err={fe.strip()[:300]}")
            print(f"  sqlite err={lerr}")
            if lerr is None:
                print(f"  sqlite rows={lrows[:8]}")
            mismatches += 1
            continue
        # Compare as multisets first (fdb sorts NULLs last ASC like PostgreSQL;
        # SQLite sorts NULLs first, so ordered sequences legitimately differ when NULLs present).
        a, b = sorted(frows), sorted(lrows)
        has_null = any("NULL" in r for r in frows) or any("NULL" in r for r in lrows)
        if a == b and ordered and not has_null and frows != lrows:
            print(f"### ORDER MISMATCH (no NULLs involved): {q}")
            print(f"  fdb   : {frows[:12]}")
            print(f"  sqlite: {lrows[:12]}")
            mismatches += 1
            continue
        if a != b:
            print(f"### RESULT MISMATCH: {q}")
            print(f"  fdb   : {a[:12]}")
            print(f"  sqlite: {b[:12]}")
            mismatches += 1
    print(f"\n{len(queries)} queries, {mismatches} mismatches")
    shutil.rmtree(tmp, ignore_errors=True)
    return 1 if mismatches else 0

sys.exit(main())
