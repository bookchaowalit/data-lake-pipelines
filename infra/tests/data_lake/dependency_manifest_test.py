#!/usr/bin/env python3
"""pyproject.toml (locked by uv.lock, used by CI) must list exactly the runtime requirements file.

Also: the setup command that installs them must not hand PG* connection settings on to the database tests,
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
    def test_tests_do_not_inherit_postgres_settings(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            seen = Path(tmp) / "seen"
            # Stand-ins for the tools: nothing is installed or started. uv records what each call inherits.
            record = f'echo "$1 ${{PGHOSTADDR-unset}} ${{PGSERVICE-unset}} ${{UV_NO_ENV_FILE-unset}}" >>"{seen}"'
            for tool, body in {"uv": record, "npm": "", "jq": "", "docker": ""}.items():
                stub = Path(tmp) / tool
                stub.write_text(f"#!/usr/bin/env bash\n{body}\n", encoding="utf-8")
                stub.chmod(0o755)
            env = dict(os.environ, PATH=f"{tmp}{os.pathsep}{os.environ['PATH']}")
            env.update(PGHOSTADDR="192.0.2.1", PGSERVICE="elsewhere")
            # The setup command sets this for its own tests, this one included.
            env.pop("UV_NO_ENV_FILE", None)
            script = ROOT / "infra" / "scripts" / "setup" / "setup-and-test.sh"
            done = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=120)
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
            # "sync" is the install; every "run" is a test.
            calls = seen.read_text(encoding="utf-8").splitlines()
            self.assertEqual({line for line in calls if line.startswith("run ")}, {"run unset unset 1"})

    def test_skipped_tests_are_not_reported_as_passed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sample = Path(tmp) / "sample.py"
            sample.write_text(
                "import os, unittest\n"
                "class T(unittest.TestCase):\n"
                "    @unittest.skip('product repository not found')\n"
                "    def test_a(self): pass\n"
                "    def test_b(self):\n"
                "        if 'SAMPLE_FAILS' in os.environ: self.fail('asked to fail')\n"
                "unittest.main()\n", encoding="utf-8")
            # Stand-ins for the tools. For one test file uv runs the sample, with the flags that follow the file name.
            uv = f'if [[ "$*" == *job_data_e2e_test.py* ]]; then exec "{sys.executable}" "{sample}" "${{@:7}}"; fi'
            for tool, body in {"uv": uv, "npm": "", "jq": "", "docker": ""}.items():
                stub = Path(tmp) / tool
                stub.write_text(f"#!/usr/bin/env bash\n{body}\n", encoding="utf-8")
                stub.chmod(0o755)
            env = dict(os.environ, PATH=f"{tmp}{os.pathsep}{os.environ['PATH']}")
            env.pop("SAMPLE_FAILS", None)
            script = ROOT / "infra" / "scripts" / "setup" / "setup-and-test.sh"
            done = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=120)
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
            self.assertIn("SKIP infra/tests/data_lake/job_data_e2e_test.py (1 skipped)", done.stdout)
            self.assertIn("1 skipped 'product repository not found'", done.stdout)
            self.assertIn("skipped and did not run: 1 ", done.stdout.splitlines()[-1])
            # A suite that fails still has its skips counted.
            env["SAMPLE_FAILS"] = "1"
            done = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=120)
            self.assertEqual(done.returncode, 1, done.stdout + done.stderr)
            self.assertIn("FAIL infra/tests/data_lake/job_data_e2e_test.py", done.stdout)
            self.assertIn("skipped and did not run: 1 ", done.stdout.splitlines()[-1])


if __name__ == "__main__":
    unittest.main()
