"""run-ci-leg.ps1's whole-tree guards piece starts the Darling exe as a child with DARLING_TEST_* removed, and a failing child fails the leg (#10889).

CI runs the legs with -NoTreeGuards, so this launch is not exercised there. The `Invoke-Piece 'Whole-tree guards' { ... }` statement
and the `Invoke-Piece` function are lifted out of the script as the PowerShell parser reads them, and run here in a folder of their own with a fake
guard command (a .cmd file) in place of Darling.Tests.exe. No Darling test runs. The fake command prints its arguments and the
DARLING_TEST_* variables and one other variable it can see, then exits with the code the test gives it.

Checked, for a child that exits 0 and for one that exits 7:
  - the child sees no DARLING_TEST_* variable (the Lite test processes read them, so only the child's copy of the environment is stripped);
  - the parent's DARLING_TEST_* variables are intact after the launch, and a variable that is not DARLING_TEST_* reaches the child;
  - the child's output reaches the console and TestResults/darling-runner-treeguards.log;
  - exit 7 puts the piece in the leg's failed list (the leg then ends with exit 1), and exit 0 leaves the list empty.
GUARDS_SCRIPT names another copy of run-ci-leg.ps1 to read (the revert proof deletes the Environment.Remove line from a copy).
"""
import os
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
leg_script = os.environ.get("GUARDS_SCRIPT") or os.path.normpath(os.path.join(here, "..", "run-ci-leg.ps1"))
pwsh = shutil.which("pwsh")
if not pwsh:
    print("run-ci-leg-tree-guards: pwsh is not on PATH, so the launch was not exercised")
    sys.exit(0)
if os.name != "nt":
    print("run-ci-leg-tree-guards: the fake guard command is a .cmd file, so the launch was not exercised off Windows")
    sys.exit(0)

DRIVER = r'''
param([string] $LegScript, [string] $Work, [string] $Fake)
$ErrorActionPreference = 'Stop'
$ast = [System.Management.Automation.Language.Parser]::ParseFile($LegScript, [ref]$null, [ref]$null)
$fn = $ast.Find({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $n.Name -eq 'Invoke-Piece' }, $true)
if (-not $fn) { throw "no Invoke-Piece function in $LegScript" }
$piece = $ast.Find({ param($n) $n -is [System.Management.Automation.Language.CommandAst] -and $n.CommandElements.Count -ge 3 -and
        $n.CommandElements[0].Value -eq 'Invoke-Piece' -and $n.CommandElements[1].Value -eq 'Whole-tree guards' }, $true)
if (-not $piece) { throw "no Invoke-Piece 'Whole-tree guards' statement in $LegScript" }
. ([scriptblock]::Create($fn.Extent.Text))
Set-Location -LiteralPath $Work
New-Item -ItemType Directory -Force -Path TestResults | Out-Null
$failed = [System.Collections.Generic.List[string]]::new()
$darlingExe = $Fake
$ResultPrefix = 'fake'
$RunAttempt = 1
$env:DARLING_TEST_PG = 'Host=parent-store'
$env:DARLING_TEST_PGRUNTIME = 'parent-runtime'
$env:KEEP_FOR_CHILD = 'kept'
. ([scriptblock]::Create($piece.Extent.Text))
Write-Host "PARENT-PG=[$env:DARLING_TEST_PG] PARENT-RUNTIME=[$env:DARLING_TEST_PGRUNTIME]"
Write-Host "FAILED-COUNT=$($failed.Count) FAILED=[$($failed -join '|')]"
'''

FAKE = r'''@echo off
echo FAKE-GUARD-ARGS %*
echo FAKE-GUARD-KEEP=[%KEEP_FOR_CHILD%]
echo FAKE-GUARD-PG=[%DARLING_TEST_PG%]
echo FAKE-GUARD-RUNTIME=[%DARLING_TEST_PGRUNTIME%]
for /f "tokens=1 delims==" %%v in ('set DARLING_TEST_ 2^>nul') do echo FAKE-GUARD-SAW-VARIABLE %%v
exit /b %FAKE_GUARD_EXIT%
'''

failures = []


def attempt(root, code):
    work = os.path.join(root, f"work{code}")
    os.makedirs(work)
    fake = os.path.join(work, "fake-guards.cmd")
    with open(fake, "w", encoding="ascii") as f:
        f.write(FAKE)
    driver = os.path.join(root, "driver.ps1")
    with open(driver, "w", encoding="utf-8") as f:
        f.write(DRIVER)
    env = dict(os.environ, FAKE_GUARD_EXIT=str(code))
    out_file = os.path.join(root, f"out{code}.txt")
    with open(out_file, "w", encoding="utf-8") as sink:
        done = subprocess.run([pwsh, "-NoProfile", "-File", driver, leg_script, work, fake], stdout=sink, stderr=subprocess.STDOUT, timeout=120, env=env)
    with open(out_file, encoding="utf-8", errors="replace") as f:
        text = f.read()
    log = os.path.join(work, "TestResults", "darling-runner-treeguards.log")
    logged = ""
    if os.path.exists(log):
        with open(log, encoding="utf-8", errors="replace") as f:
            logged = f.read()
    return done, text, logged


with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as root:
    for code in (0, 7):
        done, text, logged = attempt(root, code)
        tail = text[-500:]
        if done.returncode != 0:
            failures.append(f"FAIL exit {code}: the driver itself ended with {done.returncode}: {tail}")
            continue
        if "FAKE-GUARD-ARGS" not in text or "-trx" not in text:
            failures.append(f"FAIL exit {code}: the fake guard command did not run with the guards' arguments: {tail}")
        if "FAKE-GUARD-SAW-VARIABLE" in text or "FAKE-GUARD-PG=[Host=parent-store]" in text or "FAKE-GUARD-RUNTIME=[parent-runtime]" in text:
            failures.append(f"FAIL exit {code}: the child saw a DARLING_TEST_* variable of the parent: {tail}")
        if "FAKE-GUARD-KEEP=[kept]" not in text:
            failures.append(f"FAIL exit {code}: a variable that is not DARLING_TEST_* did not reach the child: {tail}")
        if "PARENT-PG=[Host=parent-store] PARENT-RUNTIME=[parent-runtime]" not in text:
            failures.append(f"FAIL exit {code}: the parent's DARLING_TEST_* variables changed: {tail}")
        if "FAKE-GUARD-KEEP=[kept]" not in logged:
            failures.append(f"FAIL exit {code}: the child's output did not reach darling-runner-treeguards.log: {logged[-300:]!r}")
        if code == 0 and "FAILED-COUNT=0 " not in text:
            failures.append(f"FAIL exit 0: the piece was counted as failed: {tail}")
        if code != 0 and not ("FAILED-COUNT=1 " in text and f"Whole-tree guards (exit {code})" in text):
            failures.append(f"FAIL exit {code}: the piece was not counted as failed with its exit code: {tail}")

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("run-ci-leg-tree-guards: all checks passed")
