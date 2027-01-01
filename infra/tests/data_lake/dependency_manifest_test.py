#!/usr/bin/env python3
"""pyproject.toml (locked by uv.lock, used by CI) must list exactly the runtime requirements file.

Also: the setup command that installs them must not hand the caller's settings on to the tests,
and must not report skipped tests as passed.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]


def _normalise(spec: str) -> str:
    return re.sub(r"\s+", "", spec).replace("'", '"').lower()


class DependencyManifestTests(unittest.TestCase):
    def test_pyproject_matches_requirements_file(self) -> None:
        requirements = [
            _normalise(line)
            for line in (ROOT / "infra" / "requirements-data-lake.txt").read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        ]
        project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
        self.assertEqual([_normalise(dep) for dep in project["dependencies"]], requirements)

    def test_root_requirements_points_at_the_same_file(self) -> None:
        lines = (ROOT / "requirements.txt").read_text(encoding="utf-8").splitlines()
        self.assertIn("-r infra/requirements-data-lake.txt", lines)

class SetupCommandTests(unittest.TestCase):
    def test_tests_do_not_inherit_the_callers_settings(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            seen = Path(tmp) / "seen"
            # Stand-ins for the tools: nothing is installed or started. uv and npm record what each call inherits.
            record = f'echo "$1" $(compgen -e) >>"{seen}"'
            for tool, body in {"uv": record, "npm": record, "jq": "", "docker": ""}.items():
                stub = Path(tmp) / tool
                stub.write_text(f"#!/usr/bin/env bash\n{body}\n", encoding="utf-8")
                stub.chmod(0o755)
            env = dict(os.environ, PATH=f"{tmp}{os.pathsep}{os.environ['PATH']}")
            callers = ("PGHOSTADDR", "DBT_DUCKDB_PATH", "SOLO_EMPIRE_DATA_LAKE_URI", "UV_ENV_FILE",
                       "LAKE_LAB_POSTGRES_DSN", "ANY_OTHER_SETTING")
            kept = ("SOLO_BOOK_DEV_ROOT", "XDG_CACHE_HOME", "LD_LIBRARY_PATH", "COLLATE_PROBE_NETWORK")
            env.update(dict.fromkeys(callers, "elsewhere"), **dict.fromkeys(kept, tmp))
            script = ROOT / "infra" / "scripts" / "setup" / "setup-and-test.sh"
            done = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=120)
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
            # "uv sync" and "npm ci" are the install; every "uv run" and the last two npm calls are tests.
            calls = [line.split() for line in seen.read_text(encoding="utf-8").splitlines()]
            tests = [names for command, *names in calls if command == "run"]
            tests += [names for command, *names in calls if command == "--prefix"][-2:]
            self.assertGreater(len(tests), 2)
            for names in tests:
                self.assertEqual(set(callers) & set(names), set())
                self.assertLessEqual({"PATH", "SOLO_EMPIRE_CI", "X_LAKE_TEST_DB_URL", *kept}, set(names))

    def test_skipped_tests_are_not_reported_as_passed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sample = Path(tmp) / "sample.py"
            fails = Path(tmp) / "fails"
            sample.write_text(
                "import pathlib, unittest\n"
                "class T(unittest.TestCase):\n"
                "    @unittest.skip('product repository not found')\n"
                "    def test_a(self): pass\n"
                "    def test_b(self):\n"
                f"        if pathlib.Path({str(fails)!r}).exists(): self.fail('asked to fail')\n"
                "unittest.main()\n", encoding="utf-8")
            # Stand-ins for the tools. For one test file uv runs the sample, with the flags that follow the file name.
            uv = f'if [[ "$*" == *job_data_e2e_test.py* ]]; then exec "{sys.executable}" "{sample}" "${{@:7}}"; fi'
            for tool, body in {"uv": uv, "npm": "", "jq": "", "docker": ""}.items():
                stub = Path(tmp) / tool
                stub.write_text(f"#!/usr/bin/env bash\n{body}\n", encoding="utf-8")
                stub.chmod(0o755)
            env = dict(os.environ, PATH=f"{tmp}{os.pathsep}{os.environ['PATH']}")
            script = ROOT / "infra" / "scripts" / "setup" / "setup-and-test.sh"
            done = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=120)
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
            self.assertIn("SKIP infra/tests/data_lake/job_data_e2e_test.py (1 skipped)", done.stdout)
            self.assertIn("1 skipped 'product repository not found'", done.stdout)
            self.assertIn("skipped and did not run: 1 ", done.stdout.splitlines()[-1])
            # A suite that fails still has its skips counted.
            fails.touch()
            done = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=120)
            self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
            self.assertIn("FAIL infra/tests/data_lake/job_data_e2e_test.py", done.stdout)
            self.assertIn("skipped and did not run: 1 ", done.stdout.splitlines()[-1])


if __name__ == "__main__":
    unittest.main()
