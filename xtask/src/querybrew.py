"""Bind this brew build into a querybrew configuration, then launch its runner."""

import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile


DEFAULT_CONFIGS = {"clickbench": "clickbench-local.json", "tpch": "tpch-sf10.json", "tpcds": "tpcds-sf10.json"}


def suite_position(arguments):
    takes_value = {"--data", "--work-dir", "--db", "--env"}
    index = 0
    while index < len(arguments):
        argument = arguments[index]
        if argument in takes_value:
            index += 2
        elif argument.startswith("-"):
            index += 1
        else:
            return index
    return None


def suite_parser(suite):
    # Use querybrew's own option definitions rather than copying its suite CLI.
    sys.path.insert(0, str(Path.cwd()))
    from benchmarks.benchmark import benchmarks
    parser = argparse.ArgumentParser(prog=f"benchmark.py {suite}")
    benchmarks()[suite].add_arguments(parser)
    return parser


def configured_arguments(definition, arguments):
    index = suite_position(arguments)
    suite = arguments[index]
    benchmarks = [entry for entry in definition.get("benchmarks", [])
                  if entry.get("name") == suite]
    if not benchmarks:
        raise ValueError(f"querybrew configuration has no {suite} benchmark")
    overrides = arguments[index + 1:]
    if overrides:
        parser = suite_parser(suite)
        for entry in benchmarks:
            parser.set_defaults(**entry)
            for key, value in vars(parser.parse_args(overrides)).items():
                if isinstance(value, Decimal):
                    value = int(value) if value == value.to_integral_value() else float(value)
                entry[key] = value
    definition["benchmarks"] = benchmarks
    # 'default' makes querybrew use the configured SF, generator and query filters.
    return [*arguments[:index], "default"]


def prepare(binary, output_root, source, arguments=None):
    if source.suffix.lower() in {".yaml", ".yml"}:
        import yaml
        definition = yaml.safe_load(source.read_text())
    else:
        definition = json.loads(source.read_text())

    if not isinstance(definition, dict) or not isinstance(definition.get("systems"), list):
        raise ValueError("querybrew configuration must contain a systems list")
    current = []
    for system in definition["systems"]:
        if system.get("disabled", False):
            continue
        params = system.get("parameter", {})
        if (system.get("dbms") == "brewdb"
                and (arguments is not None or params.get("binary_path") == "${BREW_BINARY}")):
            params["binary_path"] = str(binary)
            current.append(params)
    if not current:
        raise ValueError('mark the current brew system with parameter.binary_path: "${BREW_BINARY}"')
    if arguments is not None:
        arguments[:] = configured_arguments(definition, arguments)

    output_root.mkdir(parents=True, exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix="run-", dir=output_root))
    for index, params in enumerate(current):
        params.setdefault("database_path", str(run / "databases" / f"brew-{index}.brew"))
    # Querybrew resumes existing CSV files. Each invocation must have a fresh output directory.
    definition["output"] = str(run / "results")
    config = run / "config.json"
    config.write_text(json.dumps(definition, indent=2, allow_nan=False) + "\n")
    digest = hashlib.sha256()
    with binary.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    manifest = {
        "binary": str(binary), "binary_sha256": digest.hexdigest(),
        "querybrew": str(Path.cwd()), "source_config": str(source),
    }
    (run / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return config


def main():
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output_root", type=Path)
    parser.add_argument("caller", type=Path)
    parser.add_argument("-j", "--json", "--config", dest="config", type=Path)
    args, forwarded = parser.parse_known_args()
    source = args.config
    defaults = source is None
    if defaults:
        index = suite_position(forwarded)
        suite = forwarded[index] if index is not None else None
        if suite not in DEFAULT_CONFIGS:
            raise ValueError("select clickbench, tpch or tpcds, or supply --config for another suite")
        source = Path.cwd() / "conf" / DEFAULT_CONFIGS[suite]
    elif not source.is_absolute():
        source = args.caller / source
    config = prepare(args.binary.resolve(), args.output_root.resolve(), source,
                     forwarded if defaults else None)
    python = Path(sys.executable)
    command = ["uv", "run", "--python", str(python), "benchmark.py", "-j", str(config), *forwarded]
    manifest_path = config.with_name("manifest.json")
    manifest = json.loads(manifest_path.read_text())
    manifest["command"] = command
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    print(f"querybrew config: {config}", flush=True)
    print(f"querybrew results: {config.parent / 'results'}", flush=True)
    print(shlex.join(command), flush=True)
    return subprocess.run(command, check=False).returncode


def run_tests():
    """Run configuration and subprocess checks alongside their implementation."""
    import importlib.util
    import os
    import unittest
    from unittest.mock import patch

    script = Path(__file__).resolve()
    bridge = sys.modules[__name__]

    class QuerybrewTests(unittest.TestCase):
        def setUp(self):
            temporary = tempfile.TemporaryDirectory(prefix="brew querybrew ")
            self.addCleanup(temporary.cleanup)
            self.root = Path(temporary.name)
            self.binary = self.root / ('brew candidate' if os.name == 'nt' else 'brew "candidate"')
            self.binary.write_bytes(b"candidate executable")
            (self.root / "conf").mkdir()
            for suite, filename in bridge.DEFAULT_CONFIGS.items():
                benchmark = {"name": suite}
                if suite == "tpch":
                    benchmark.update(scale=10, data_format="parquet", generator_path="configured-generator")
                definition = {
                    "title": suite, "repetitions": 10, "warmup": 3,
                    "systems": [
                        {"title": "elosdb", "dbms": "elosdb", "parameter": {"binary_path": "/reference/elosdb"}},
                        {"title": "DuckDB", "dbms": "duckdb", "parameter": {"binary_path": "/reference/duckdb"}},
                        {"title": "BrewDB", "dbms": "brewdb", "parameter": {"binary_path": "/old/brew"}},
                    ],
                    "parameter": {"worker_threads": 40}, "benchmarks": [benchmark],
                }
                (self.root / "conf" / filename).write_text(json.dumps(definition))

        def test_only_current_binary_is_rebound_and_config_is_preserved(self):
            source = self.root / "comparison.json"
            original = {
                "systems": [
                    {"dbms": "brewdb", "parameter": {"binary_path": "/baseline/brew"}},
                    {"dbms": "brewdb", "parameter": {"binary_path": "${BREW_BINARY}", "worker_threads": 4},
                     "settings": {"engine": "compiled"}},
                    {"dbms": "duckdb", "parameter": {"binary_path": "/reference/duckdb"}},
                ],
                "repetitions": 7, "output": "old-results",
            }
            source.write_text(json.dumps(original))
            config = bridge.prepare(self.binary, self.root / "runs", source)
            data = json.loads(config.read_text())
            self.assertEqual(data["systems"][0], original["systems"][0])
            self.assertEqual(data["systems"][2], original["systems"][2])
            self.assertEqual(data["systems"][1]["parameter"]["binary_path"], str(self.binary))
            self.assertEqual(data["systems"][1]["settings"], {"engine": "compiled"})
            self.assertEqual(data["repetitions"], 7)
            self.assertEqual(json.loads(source.read_text()), original)

        def test_each_run_gets_fresh_results_and_default_database(self):
            source = self.root / "conf/clickbench-local.json"
            first, second = [bridge.prepare(self.binary, self.root / "runs", source, ["clickbench"])
                             for _ in range(2)]
            a, b = [json.loads(p.read_text()) for p in (first, second)]
            self.assertNotEqual(a["output"], b["output"])
            self.assertNotEqual(a["systems"][2]["parameter"]["database_path"],
                                b["systems"][2]["parameter"]["database_path"])

        def test_default_config_preserves_other_engines_and_sf10(self):
            source = self.root / "conf/tpch-sf10.json"
            original = json.loads(source.read_text())
            arguments = ["--data", "tpch", "tpch"]
            config = bridge.prepare(self.binary, self.root / "runs", source, arguments)
            data = json.loads(config.read_text())
            self.assertEqual(data["benchmarks"], original["benchmarks"])
            self.assertEqual(data["repetitions"], 10)
            self.assertEqual(data["warmup"], 3)
            self.assertEqual(data["parameter"], {"worker_threads": 40})
            self.assertEqual(data["systems"][:2], original["systems"][:2])
            self.assertEqual(data["systems"][2]["parameter"]["binary_path"], str(self.binary))
            self.assertEqual(arguments, ["--data", "tpch", "default"])
            self.assertEqual(json.loads(source.read_text()), original)

        def test_query_override_retains_configured_scale_and_generator(self):
            for options, scale in [(["--queries", "1.sql"], 10), (["-s", "0.01"], 0.01),
                                   (["-s", "100"], 100)]:
                with self.subTest(options=options):
                    parser = argparse.ArgumentParser()
                    parser.add_argument("-s", dest="scale", type=Decimal, default=1)
                    parser.add_argument("--queries", nargs="*")
                    with patch.object(bridge, "suite_parser", return_value=parser):
                        config = bridge.prepare(self.binary, self.root / "runs",
                                                self.root / "conf/tpch-sf10.json", ["tpch", *options])
                    benchmark = json.loads(config.read_text())["benchmarks"][0]
                    self.assertEqual(benchmark["scale"], scale)
                    self.assertEqual(benchmark["generator_path"], "configured-generator")

        def test_existing_configured_database_is_preserved(self):
            source = self.root / "configured.json"
            source.write_text(json.dumps({"systems": [{"dbms": "brewdb", "parameter": {
                "binary_path": "${BREW_BINARY}", "database_path": "/configured/database.brew"}}]}))
            config = bridge.prepare(self.binary, self.root / "runs", source)
            self.assertEqual(json.loads(config.read_text())["systems"][0]["parameter"]["database_path"],
                             "/configured/database.brew")

        def test_config_without_enabled_current_build_fails(self):
            for systems in [[], [{"dbms": "brewdb", "parameter": {"binary_path": "/old/brew"}}],
                            [{"dbms": "brewdb", "disabled": True,
                              "parameter": {"binary_path": "${BREW_BINARY}"}}]]:
                with self.subTest(systems=systems):
                    source = self.root / "invalid.json"
                    source.write_text(json.dumps({"systems": systems}))
                    with self.assertRaises(ValueError):
                        bridge.prepare(self.binary, self.root / "runs", source)

        @unittest.skipUnless(importlib.util.find_spec("yaml"), "PyYAML is a querybrew dependency")
        def test_yaml_config_uses_the_same_binary_binding(self):
            source = self.root / "comparison.yaml"
            source.write_text('systems:\n  - dbms: brewdb\n    parameter:\n'
                              '      binary_path: "${BREW_BINARY}"\nrepetitions: 9\n')
            config = bridge.prepare(self.binary, self.root / "runs", source)
            data = json.loads(config.read_text())
            self.assertEqual(data["repetitions"], 9)
            self.assertEqual(data["systems"][0]["parameter"]["binary_path"], str(self.binary))

        @unittest.skipIf(os.name == "nt", "the fake uv executable uses a Unix shebang")
        def test_cli_forwards_querybrew_arguments_and_nonzero_exit(self):
            fake_uv = self.root / "uv"
            fake_uv.write_text(f"#!{sys.executable}\nimport json,sys\n"
                               "from pathlib import Path\n"
                               "Path('received.json').write_text(json.dumps(sys.argv[1:]))\n"
                               "sys.exit(7)\n")
            fake_uv.chmod(0o755)
            source = self.root / "custom.json"
            source.write_text(json.dumps({"systems": [{"dbms": "brewdb", "parameter": {
                "binary_path": "${BREW_BINARY}"}}]}))
            forwarded = ["--data", "inputs with spaces", "tpch", "-s", "0.01",
                         "--queries", "1.sql", "6.sql"]
            command = [sys.executable, str(script), str(self.binary), str(self.root / "runs"),
                       str(self.root), "--config", str(source), *forwarded]
            completed = subprocess.run(command, cwd=self.root, capture_output=True, text=True,
                                       env={**os.environ, "PATH": str(self.root) + os.pathsep + os.environ["PATH"]})
            self.assertEqual(completed.returncode, 7, completed.stderr)
            received = json.loads((self.root / "received.json").read_text())
            self.assertEqual(received[:4], ["run", "--python", sys.executable, "benchmark.py"])
            self.assertEqual(received[6:], forwarded)

        @unittest.skipIf(os.name == "nt", "the fake uv executable uses a Unix shebang")
        def test_cli_selects_querybrew_conf_for_each_default_suite(self):
            fake_uv = self.root / "uv"
            fake_uv.write_text(f"#!{sys.executable}\nimport json,sys\nfrom pathlib import Path\n"
                               "Path('received.json').write_text(json.dumps(sys.argv[1:]))\n")
            fake_uv.chmod(0o755)
            for suite, filename in bridge.DEFAULT_CONFIGS.items():
                with self.subTest(suite=suite):
                    completed = subprocess.run(
                        [sys.executable, str(script), str(self.binary), str(self.root / "runs"),
                         str(self.root), "--data", "inputs", suite], cwd=self.root,
                        capture_output=True, text=True,
                        env={**os.environ, "PATH": str(self.root) + os.pathsep + os.environ["PATH"]})
                    self.assertEqual(completed.returncode, 0, completed.stderr)
                    received = json.loads((self.root / "received.json").read_text())
                    self.assertEqual(received[6:], ["--data", "inputs", "default"])
                    config = json.loads(Path(received[5]).read_text())
                    source = json.loads((self.root / "conf" / filename).read_text())
                    self.assertEqual(config["benchmarks"], source["benchmarks"])
                    self.assertEqual(len(config["systems"]), 3)

        @unittest.skipIf(os.name == "nt", "the fake uv executable uses a Unix shebang")
        def test_relative_config_is_resolved_from_the_caller_not_querybrew(self):
            caller = self.root / "caller"
            caller.mkdir()
            source = caller / "comparison.json"
            source.write_text(json.dumps({"systems": [{"dbms": "brewdb", "parameter": {
                "binary_path": "${BREW_BINARY}"}}], "repetitions": 11}))
            fake_uv = self.root / "uv"
            fake_uv.write_text(f"#!{sys.executable}\nimport json,sys\nfrom pathlib import Path\n"
                               "config = json.loads(Path(sys.argv[sys.argv.index('-j')+1]).read_text())\n"
                               "assert config['repetitions'] == 11\n")
            fake_uv.chmod(0o755)
            completed = subprocess.run(
                [sys.executable, str(script), str(self.binary), str(self.root / "runs"),
                 str(caller), "--config", "comparison.json", "default"],
                cwd=self.root, capture_output=True, text=True,
                env={**os.environ, "PATH": str(self.root) + os.pathsep + os.environ["PATH"]})
            self.assertEqual(completed.returncode, 0, completed.stderr)

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(QuerybrewTests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    if sys.argv[1:] == ["--test"]:
        sys.exit(run_tests())
    try:
        sys.exit(main())
    except (OSError, ValueError) as error:
        print(f"querybrew: {error}", file=sys.stderr)
        sys.exit(1)
