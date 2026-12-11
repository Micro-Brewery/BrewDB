"""Collect and compare complete TPC-DS answers using querybrew's selected SQL.

The harness comparator compares formatted cells exactly and has no LIMIT tie proof.
This tool preserves decimal values, bounds floating error, retains duplicate rows and
verifies visible ORDER BY tie groups. Unresolved truncation ties fail comparison.
Use querybrew's virtual environment; timing belongs to benchmark.py, never this tool.
"""

import argparse
from collections import Counter
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
import unittest

import sqlparse

REL = Decimal("1e-9")
ABS = Decimal("1e-7")
DECODER = json.JSONDecoder(object_pairs_hook=list, parse_float=Decimal,
                          parse_int=Decimal, parse_constant=Decimal)

def documents(path):
    s = path.read_text()
    out = []
    at = 0
    while at < len(s):
        if s[at].isspace():
            at += 1
            continue
        value, at = DECODER.raw_decode(s, at)
        out.append(value)
    return out

def table(path):
    docs = documents(path)
    if len(docs) != 2:
        raise ValueError(f'{path} has {len(docs)} documents, expected description and result')
    schema = [dict(row) for row in docs[0]]
    return (schema, [[value for _, value in row] for row in docs[1]])

def normalized(value, ty):
    if value is None:
        return None
    if ty.startswith('DECIMAL(') or ty in ['TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'HUGEINT', 'UTINYINT', 'USMALLINT', 'UINTEGER', 'UBIGINT', 'UHUGEINT']:
        return Decimal(str(value))
    return value

def same_cell(left, right, ty):
    left, right = (normalized(left, ty), normalized(right, ty))
    if left is None or right is None:
        return left is None and right is None
    if ty in ['DOUBLE', 'FLOAT', 'REAL']:
        left, right = (Decimal(str(left)), Decimal(str(right)))
        if left.is_nan() or right.is_nan():
            return left.is_nan() and right.is_nan()
        if left.is_infinite() or right.is_infinite():
            return left == right
        return abs(left - right) <= max(ABS, REL * max(abs(left), abs(right)))
    return type(left) == type(right) and left == right

def same_row(left, right, types):
    return len(left) == len(right) == len(types) and all((same_cell(a, b, t) for a, b, t in zip(left, right, types)))

def same_bag(left, right, types):
    if len(left) != len(right):
        return False

    def key(row):
        return tuple((normalized(value, ty) for value, ty in zip(row, types) if ty not in ['DOUBLE', 'FLOAT', 'REAL']))
    buckets = {}
    for row in right:
        buckets.setdefault(key(row), []).append(row)
    for row in left:
        bucket = buckets.get(key(row), [])
        match = next((i for i, value in enumerate(bucket) if same_row(row, value, types)), None)
        if match is None:
            return False
        bucket.pop(match)
    return True

def order_limit(sql):
    stmt = sqlparse.parse(sql)[0]
    keywords = [token.normalized for token in stmt.tokens if token.ttype in sqlparse.tokens.Keyword]
    return ('ORDER BY' in keywords, 'LIMIT' in keywords or 'FETCH' in keywords)

def selected_order_columns(sql, schema):
    stmt = sqlparse.parse(sql)[0]
    collecting = False
    tokens = []
    for token in stmt.tokens:
        if token.ttype in sqlparse.tokens.Keyword and token.normalized == 'ORDER BY':
            collecting = True
            continue
        if collecting:
            if token.ttype in sqlparse.tokens.Keyword and token.normalized in ['LIMIT', 'OFFSET', 'FETCH']:
                break
            if str(token).strip() not in ['', ';']:
                tokens.append(token)
    text = ''.join((str(token) for token in tokens))
    names = [row['column_name'].casefold() for row in schema]
    aliases = {}
    in_select = False
    targets = []
    for token in stmt.tokens:
        if token.ttype is sqlparse.tokens.DML and token.normalized == 'SELECT':
            in_select = True
            continue
        if in_select:
            if token.ttype in sqlparse.tokens.Keyword and token.normalized == 'FROM':
                break
            if isinstance(token, sqlparse.sql.IdentifierList):
                targets.extend(token.get_identifiers())
            elif not token.is_whitespace:
                targets.append(token)
    if len(targets) == len(schema):
        for at, target in enumerate(targets):
            match = re.fullmatch('\\s*(?:[a-zA-Z_]\\w*\\.)?("?[a-zA-Z_]\\w*"?)(?:\\s+(?:AS\\s+)?"?[a-zA-Z_]\\w*"?)?\\s*', str(target), flags=re.I)
            if match:
                aliases.setdefault(match[1].strip('"').casefold(), []).append(at)
    positions = []
    for item in text.split(','):
        item = re.sub('\\s+NULLS\\s+(?:FIRST|LAST)\\s*$', '', item.strip(), flags=re.I)
        item = re.sub('\\s+(?:ASC|DESC)\\s*$', '', item.strip(), flags=re.I)
        if item.isdecimal():
            position = int(item) - 1
            if position < 0 or position >= len(names):
                return None
        elif re.fullmatch('(?:[a-zA-Z_]\\w*\\.)?(?:[a-zA-Z_]\\w*|"[^"]+")', item):
            name = item.rsplit('.', 1)[-1].strip('"').casefold()
            if names.count(name) == 1:
                position = names.index(name)
            elif len(aliases.get(name, [])) == 1:
                position = aliases[name][0]
            else:
                return None
        else:
            return None
        positions.append(position)
    return positions or None

def same_ordered_tie_groups(left, right, types, positions):
    if positions is None or len(left) != len(right):
        return False

    def key(row):
        return tuple((normalized(row[i], types[i]) for i in positions))
    i = j = 0
    while i < len(left) and j < len(right):
        held = key(left[i])
        if held != key(right[j]):
            return False
        end_i = i + 1
        end_j = j + 1
        while end_i < len(left) and key(left[end_i]) == held:
            end_i += 1
        while end_j < len(right) and key(right[end_j]) == held:
            end_j += 1
        if not same_bag(left[i:end_i], right[j:end_j], types):
            return False
        i, j = (end_i, end_j)
    return i == len(left) and j == len(right)


def compare_tables(sql, reference, candidate):
    schema_a, left = reference
    schema_b, right = candidate
    types = [column["column_type"] for column in schema_a]
    ordered, limited = order_limit(sql)
    record = {"reference_rows": len(left), "candidate_rows": len(right),
              "ordered": ordered, "limited": limited}
    columns_a = [(column["column_name"], column["column_type"]) for column in schema_a]
    columns_b = [(column["column_name"], column["column_type"]) for column in schema_b]
    if columns_a != columns_b:
        record.update(status="schema_difference", reference_schema=columns_a,
                      candidate_schema=columns_b)
    elif len(left) == len(right) and all(same_row(a, b, types) for a, b in zip(left, right)):
        record["status"] = "correct_ordered" if ordered else "correct_multiset"
    elif not ordered and same_bag(left, right, types):
        record["status"] = "correct_multiset"
    elif ordered and same_ordered_tie_groups(
            left, right, types, positions := selected_order_columns(sql, schema_a)):
        record.update(status="correct_ordered_ties",
                      sort_output_positions=positions)
    else:
        record["same_multiset"] = same_bag(left, right, types)
        record["status"] = ("pending_tie_order" if record["same_multiset"] and ordered
                            else "mismatch_or_limit_tie" if limited else "mismatch")
        for row, (a, b) in enumerate(zip(left, right)):
            if not same_row(a, b, types):
                record["first_different_row"] = {"row": row, "reference": a, "candidate": b}
                break
    return record


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def selected_queries(querybrew):
    sys.path.insert(0, str(querybrew.resolve()))
    from benchmarks.tpcds.tpcds import TPCDS
    # Selection is independent of scale; dataset identity is supplied in --database and manifest.
    suite = TPCDS(str(querybrew / "data"), {"scale": 10, "data_format": "parquet"})
    queries = [(Path(name).stem, suite.read_query(name, "brewdb")) for name in suite.query_names()]
    if len(queries) != 103 or len({qid for qid, _ in queries}) != 103:
        raise ValueError("expected all 103 distinct querybrew TPC-DS query IDs")
    return queries


def collect(args):
    queries = selected_queries(args.querybrew)
    args.output.mkdir(parents=True, exist_ok=False)
    database = args.database.resolve()
    if not database.is_file():
        raise ValueError(f"database does not exist: {database}")
    manifest = {"purpose": "full fetched correctness outputs; not benchmark samples",
                "validator": str(Path(__file__).resolve()), "validator_sha256": sha256(Path(__file__)),
                "database": str(database), "database_bytes": database.stat().st_size,
                "database_mtime_ns": database.stat().st_mtime_ns, "threads": args.threads,
                "timeout_seconds": args.timeout,
                "querybrew_revision": subprocess.check_output(
                    ["git", "-C", str(args.querybrew), "rev-parse", "HEAD"], text=True).strip(),
                "floating_policy": {"absolute": str(ABS), "relative": str(REL)}}
    if args.brew_binary:
        binary = args.brew_binary.resolve()
        manifest.update(binary=str(binary), binary_sha256=sha256(binary), engine=args.engine,
                        graph_sections=args.graph_sections)
        command = [str(binary), "-readonly", str(database), "-batch", "-bail", "-json"]
    else:
        image = subprocess.check_output(["docker", "image", "inspect", "--format", "{{.Id}}",
                                         args.duckdb_image], text=True).strip()
        manifest["image_id"] = image
        command = ["docker", "run", "--pull=never", "--rm", "--network", "none", "--read-only",
                   "-i", "--tmpfs", "/tmp:rw,mode=1777", "--mount",
                   f"type=bind,src={database},dst=/db.duckdb,readonly", image,
                   "duckdb", "-readonly", "/db.duckdb", "-batch", "-bail", "-json"]
    (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    records = []
    for qid, sql in queries:
        (args.output / f"{qid}.sql").write_text(sql + "\n")
        record = {"id": qid, "sha256_sql": hashlib.sha256(sql.encode()).hexdigest()}
        request = f"SET threads={args.threads};\n"
        running = list(command)
        container = None
        if args.brew_binary:
            request += f"SET engine='{args.engine}';\n"
            if args.graph_sections:
                request += f"SET graph_sections='{args.graph_sections}';\n"
            running += ["--metrics", str((args.output / f"{qid}.metrics.jsonl").resolve())]
        else:
            container = f"codex-tpcds-validate-{os.getpid()}-{qid}"
            running[2:2] = ["--name", container]
        request += "DESCRIBE " + sql + "\n;\n" + sql + "\n;\n"
        started = time.monotonic()
        process = subprocess.Popen(running, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, text=True, start_new_session=True)
        try:
            stdout, stderr = process.communicate(request, timeout=args.timeout)
            record.update(exit_code=process.returncode,
                          status="collected" if process.returncode == 0 and not stderr else "error")
        except subprocess.TimeoutExpired:
            # Stop the compiler's children too; a timed-out CLI must not leave work behind.
            if os.name == "posix":
                os.killpg(process.pid, signal.SIGKILL)
            else:
                process.kill()
            stdout, stderr = process.communicate()
            if container:
                subprocess.run(["docker", "rm", "-f", container], capture_output=True)
            record["status"] = "timeout"
        (args.output / f"{qid}.stdout").write_text(stdout)
        (args.output / f"{qid}.stderr").write_text(stderr)
        record["elapsed_seconds_not_benchmark"] = time.monotonic() - started
        records.append(record)
        (args.output / "queries.json").write_text(json.dumps(records, indent=2) + "\n")
        print(qid, record["status"], flush=True)
    return 0 if all(row["status"] == "collected" for row in records) else 1


def compare(args):
    queries = selected_queries(args.querybrew)
    reference = {row["id"]: row for row in json.loads((args.reference / "queries.json").read_text())}
    candidate = {row["id"]: row for row in json.loads((args.candidate / "queries.json").read_text())}
    records = []
    for qid, sql in queries:
        record = {"id": qid}
        expected_sha = hashlib.sha256(sql.encode()).hexdigest()
        if qid not in reference or qid not in candidate:
            record["status"] = "unmeasured"
        elif any(row["status"] != "collected" for row in [reference[qid], candidate[qid]]):
            record.update(status="execution_failure", reference=reference[qid], candidate=candidate[qid])
        elif any(row["sha256_sql"] != expected_sha for row in [reference[qid], candidate[qid]]):
            record["status"] = "query_identity_mismatch"
        else:
            try:
                record.update(compare_tables(sql, table(args.reference / f"{qid}.stdout"),
                                              table(args.candidate / f"{qid}.stdout")))
            except (ValueError, KeyError, TypeError, ArithmeticError) as error:
                record.update(status="comparison_error", error=str(error))
        records.append(record)
    summary = {"query_count": len(records), "status_counts": dict(Counter(row["status"] for row in records)),
               "float_absolute": str(ABS), "float_relative": str(REL),
               "limitation": "Unresolved ORDER/LIMIT ties fail; changed truncation bags need an untruncated-reference proof."}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps({"summary": summary, "queries": records}, indent=2, default=str) + "\n")
    print(json.dumps(summary, indent=2))
    return 0 if all(row["status"].startswith("correct_") for row in records) else 1


class ComparatorTests(unittest.TestCase):
    def test_decimal_is_exact_beyond_binary_float_precision(self):
        self.assertTrue(same_cell(Decimal("12345678901234567890.12"),
                                  "12345678901234567890.120", "DECIMAL(38,2)"))
        self.assertFalse(same_cell(Decimal("12345678901234567890.12"),
                                   "12345678901234567890.13", "DECIMAL(38,2)"))

    def test_strings_nulls_and_booleans_do_not_coerce(self):
        self.assertFalse(same_cell("1", Decimal(1), "VARCHAR"))
        self.assertFalse(same_cell(None, Decimal(0), "INTEGER"))
        self.assertFalse(same_cell(True, Decimal(1), "BOOLEAN"))

    def test_float_policy_and_nonfinite_values_are_fixed(self):
        self.assertTrue(same_cell(Decimal("100.00000001"), Decimal(100), "DOUBLE"))
        self.assertFalse(same_cell(Decimal("100.01"), Decimal(100), "DOUBLE"))
        self.assertTrue(same_cell(Decimal("NaN"), Decimal("NaN"), "DOUBLE"))
        self.assertFalse(same_cell(Decimal("Infinity"), Decimal("-Infinity"), "DOUBLE"))

    def test_multisets_retain_duplicate_occurrences(self):
        self.assertTrue(same_bag([[1], [2], [1]], [[1], [1], [2]], ["INTEGER"]))
        self.assertFalse(same_bag([[1], [1]], [[1], [2]], ["INTEGER"]))
        self.assertTrue(same_bag([[Decimal("1.0")]], [["1.00"]], ["DECIMAL(38,2)"]))

    def test_only_equal_order_keys_allow_a_permutation(self):
        types = ["INTEGER", "VARCHAR"]
        rows = [[1, "b"], [1, "a"], [2, "c"]]
        self.assertTrue(same_ordered_tie_groups(rows, [[1, "a"], [1, "b"], [2, "c"]], types, [0]))
        self.assertFalse(same_ordered_tie_groups(rows, [[2, "c"], [1, "a"], [1, "b"]], types, [0]))
        self.assertFalse(same_ordered_tie_groups(rows, [[1, "a"], [2, "c"], [1, "b"]], types, [0]))

    def test_nested_order_does_not_make_the_outer_query_ordered(self):
        self.assertEqual(order_limit("SELECT * FROM (SELECT 1 ORDER BY 1) t"), (False, False))
        self.assertEqual(order_limit("WITH t AS (SELECT 1 ORDER BY 1) SELECT * FROM t LIMIT 1"), (False, True))

    def test_order_columns_resolve_aliases_ordinals_and_source_names(self):
        schema = [{"column_name": "brand_id"}, {"column_name": "ext_price"}]
        self.assertEqual(selected_order_columns(
            "SELECT i_brand_id brand_id, sum(x) ext_price FROM t GROUP BY i_brand_id ORDER BY ext_price DESC, i_brand_id", schema), [1, 0])
        self.assertEqual(selected_order_columns("SELECT x brand_id,y ext_price FROM t ORDER BY 2,1", schema), [1, 0])
        self.assertIsNone(selected_order_columns("SELECT x brand_id,y ext_price FROM t ORDER BY hidden", schema))
        self.assertIsNone(selected_order_columns("SELECT x brand_id,y ext_price FROM t ORDER BY CASE WHEN x=1 THEN y END", schema))

    def test_a_different_limit_boundary_bag_needs_auxiliary_proof(self):
        schema = [{"column_name": "key", "column_type": "INTEGER"},
                  {"column_name": "value", "column_type": "VARCHAR"}]
        result = compare_tables("SELECT key,value FROM t ORDER BY key LIMIT 1",
                                (schema, [[1, "a"]]), (schema, [[1, "b"]]))
        self.assertEqual(result["status"], "mismatch_or_limit_tie")

    def test_column_type_and_name_are_part_of_the_contract(self):
        left = [{"column_name": "x", "column_type": "INTEGER"}]
        for right in [[{"column_name": "y", "column_type": "INTEGER"}],
                      [{"column_name": "x", "column_type": "DOUBLE"}]]:
            self.assertEqual(compare_tables("SELECT x FROM t", (left, [[1]]),
                                             (right, [[1]]))["status"], "schema_difference")

    def test_json_keeps_duplicate_names_and_decimal_digits(self):
        import tempfile
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "answer"
            path.write_text('[{"column_name":"x","column_type":"DECIMAL(38,2)"},'
                            '{"column_name":"x","column_type":"DECIMAL(38,2)"}]\n'
                            '[{"x":12345678901234567890.12,"x":"1.20"}]')
            schema, rows = table(path)
            self.assertEqual(len(schema), 2)
            self.assertEqual(rows, [[Decimal("12345678901234567890.12"), "1.20"]])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="operation", required=True)
    gather = subparsers.add_parser("collect", help="Fetch every result row with DESCRIBE metadata")
    gather.add_argument("--querybrew", type=Path, required=True)
    gather.add_argument("--database", type=Path, required=True)
    gather.add_argument("--output", type=Path, required=True, help="New output directory")
    backend = gather.add_mutually_exclusive_group(required=True)
    backend.add_argument("--brew-binary", type=Path)
    backend.add_argument("--duckdb-image", help="Existing Docker image; pinned by immutable ID before execution")
    gather.add_argument("--threads", type=int, default=40)
    gather.add_argument("--timeout", type=float, default=180)
    gather.add_argument("--engine", choices=["vectorized", "compiled"], default="vectorized")
    gather.add_argument("--graph-sections", choices=["on", "off"])
    diff = subparsers.add_parser("compare", help="Fail unless all 103 query identities, schemas and answers agree")
    diff.add_argument("--querybrew", type=Path, required=True)
    diff.add_argument("--reference", type=Path, required=True)
    diff.add_argument("--candidate", type=Path, required=True)
    diff.add_argument("--output", type=Path, required=True)
    subparsers.add_parser("test", help="Adversarial comparator tests")
    args = parser.parse_args()
    if args.operation == "test":
        result = unittest.TextTestRunner(verbosity=2).run(
            unittest.defaultTestLoader.loadTestsFromTestCase(ComparatorTests))
        return 0 if result.wasSuccessful() else 1
    if args.operation == "collect":
        if args.threads < 1 or args.timeout <= 0:
            parser.error("threads and timeout must be positive")
        return collect(args)
    return compare(args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"tpcds validation: {error}", file=sys.stderr)
        sys.exit(1)
