#!/usr/bin/env python3
"""Checks that the newest test map is found behind several nightly runs that built none. Run: python -I .github/scripts/tests/ci-map-lookback-test.py

A second nightly of a day is dispatched with test_map=false and is green without a map. Six of them in a row hid a usable
map, and every pull request then ran the whole suite. A stand-in `gh` lists 12 runs, newest first, cut at the --limit it
is given, and only the ninth has the artifact."""
import importlib.util
import os
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("cp", os.path.join(here, "..", "ci-plan.py"))
cp = importlib.util.module_from_spec(spec)
sys.modules["cp"] = cp
spec.loader.exec_module(cp)

RUNS = [str(n) for n in range(112, 100, -1)]
WITH_MAP = RUNS[8]
asked = []


def fake_gh(cmd, **_):
    if cmd[1:3] == ["run", "list"]:
        return subprocess.CompletedProcess(cmd, 0, "\n".join(RUNS[:int(cmd[cmd.index("--limit") + 1])]) + "\n", "")
    asked.append(cmd[3])
    if cmd[3] != WITH_MAP:
        return subprocess.CompletedProcess(cmd, 1, "", "no valid artifacts found to download")
    with open(os.path.join(cmd[cmd.index("--dir") + 1], "test-map.json.gz"), "wb") as fh:
        fh.write(b"map")
    return subprocess.CompletedProcess(cmd, 0, "", "")


os.environ["GITHUB_REPOSITORY"], os.environ["GH_TOKEN"] = "owner/repo", "x"
cp.subprocess.run = fake_gh
with tempfile.TemporaryDirectory() as tmp:
    path, error = cp.fetch_nightly_map(tmp)
    found = bool(path) and os.path.isfile(path)

if error or not found or asked != RUNS[:9]:
    print(f"the map of the ninth newest run was not found: path {path!r}, error {error!r}, runs asked {asked}")
    sys.exit(1)
print("ci-map-lookback: all checks passed")
