#!/usr/bin/env bash
set -euo pipefail

python -I - <<'PY' >> "${GITHUB_OUTPUT}"
import importlib.util, os, sys
spec = importlib.util.spec_from_file_location("ci_select", ".github/scripts/ci-select.py")
mod = importlib.util.module_from_spec(spec)
sys.modules["ci_select"] = mod
spec.loader.exec_module(mod)
files = [ln.strip() for ln in open("changed.txt", encoding="utf-8") if ln.strip()]
run = mod.harness_restore(os.environ["EVENT_NAME"], os.environ["BASE_REF"], os.environ["PLAN_AREAS"], files)
print("harness_restore=" + ("true" if run else "false"))
PY
