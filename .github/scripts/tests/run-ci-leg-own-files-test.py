#!/usr/bin/env python3
"""A real leg of run-ci-leg.ps1 reads only its own run's files (#10662). Run: python -I .github/scripts/tests/run-ci-leg-own-files-test.py

  - a rerun in the same checkout keeps the leg's tags and attempt. A timing file an earlier run left (an extra chunk) is not
    counted as the rerun's tests, and its runner log is not appended to: a part that reports no test this time still fails the leg.
    Invoke-Parts and the functions it calls are lifted out of the script as the PowerShell parser reads them, and run a stub part
    that writes one chunk's timing file with no test, as a part whose classes ran nothing does.
  - two legs at once in one checkout, each with its own quarantine decision, each keep their own: the leg saves the decision in
    its run's folder, not in the checkout's TestResults. Both legs start in a checkout with no build, so each saves its decision
    and then stops at the class listing. No test runs and no PostgreSQL starts.
Every run has a bounded wait and a temp root the test owns.
CI's scripts leg runs every .py file of this folder when a change touches only .github/scripts/."""
import glob
import os
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
scripts = os.path.normpath(os.path.join(here, ".."))
leg_script = os.path.join(scripts, "run-ci-leg.ps1")
pwsh = shutil.which("pwsh")
if not pwsh:
    print("FAIL pwsh is not on the PATH: run-ci-leg.ps1 needs PowerShell 7")
    sys.exit(1)
WAIT_SECONDS = 300
failures = []


def check(name, ok, detail=""):
    if not ok:
        failures.append(f"{name}: {detail}")


def finish(p, seconds=WAIT_SECONDS):
    """(exit code, output) of a started run. A run still going after `seconds` is stopped, and its code is 'timeout'."""
    try:
        out, _ = p.communicate(timeout=seconds)
        return p.returncode, out
    except subprocess.TimeoutExpired:
        p.kill()
        out, _ = p.communicate(timeout=60)
        return "timeout", out


DRIVER = r'''
param([string] $LegScript, [string] $Root)
$ErrorActionPreference = 'Stop'
$ast = [System.Management.Automation.Language.Parser]::ParseFile($LegScript, [ref]$null, [ref]$null)
$wanted = @($ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $n.Name -in 'Invoke-Parts', 'Get-ReportedTestCount', 'Receive-PartOutput', 'Test-QuarantineEmptiedPart' }, $true))
if ($wanted.Count -ne 4) { throw "expected the four part functions in $LegScript, found $($wanted.Count)" }
foreach ($f in $wanted) { . ([scriptblock]::Create($f.Extent.Text)) }
. (Join-Path (Split-Path -Parent $LegScript) 'quarantine-leg.ps1')
Set-Location -LiteralPath $Root
$failed = [System.Collections.Generic.List[string]]::new()
# The part writes chunk 1 with no test, as a part whose classes ran nothing does, and appends one line to its runner log.
$partBody = {
    param($spec)
    Set-Location -LiteralPath $spec.Root
    Set-Content -LiteralPath "TestResults/darling-timing-$($spec.Tag)-1-a$($spec.RunAttempt).xml" -Value '<assemblies><assembly total="0" /></assemblies>'
    Add-Content -LiteralPath "TestResults/darling-runner-$($spec.Tag).log" -Value 'this run'
    '##part-exit 0'
}
$spec = @{ Suite = 'darling'; Tag = '0-main'; Classes = @('Darling.Tests.SomeTests'); Title = 'the rerun part'; Root = $Root; Scripts = ''; Exe = ''
    ResultPrefix = 'darling-ci'; RunAttempt = '1'; QuarantineFile = '' }
Invoke-Parts 'rerun' @($spec)
"FAILED: $($failed -join '; ')"
'''


def rerun_check(root):
    results = os.path.join(root, "TestResults")
    os.makedirs(results)
    # The first run's files: an extra chunk with 5 tests and its runner log, then files of another attempt and another part, which stay.
    first = {"darling-timing-0-main-2-a1.xml": '<assemblies><assembly total="5" /></assemblies>',
             "darling-runner-0-main.log": "the first run",
             "darling-timing-0-main-2-a2.xml": '<assemblies><assembly total="7" /></assemblies>',
             "darling-timing-0-p-1-a1.xml": '<assemblies><assembly total="3" /></assemblies>'}
    for name, text in first.items():
        with open(os.path.join(results, name), "w", encoding="utf-8") as f:
            f.write(text + "\n")
    driver = os.path.join(root, "driver.ps1")
    with open(driver, "w", encoding="utf-8") as f:
        f.write(DRIVER)
    p = subprocess.Popen([pwsh, "-NoProfile", "-File", driver, leg_script, root], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    code, out = finish(p)
    check("the rerun driver ran", code == 0 and "FAILED:" in out, f"exit {code}: {out[-400:]}")
    check("a rerun does not count an earlier run's extra chunk", "the rerun part (1 classes) (was given classes and reported no test)" in out,
          f"output tail: {out[-400:]}")
    check("a rerun removes the earlier run's extra chunk", not os.path.exists(os.path.join(results, "darling-timing-0-main-2-a1.xml")), "")
    log = os.path.join(results, "darling-runner-0-main.log")
    with open(log, encoding="utf-8") as f:
        log_text = f.read()
    check("a rerun's runner log holds only the rerun", "the first run" not in log_text and "this run" in log_text, repr(log_text[:200]))
    check("a rerun keeps another attempt's and another part's files",
          all(os.path.exists(os.path.join(results, n)) for n in ("darling-timing-0-main-2-a2.xml", "darling-timing-0-p-1-a1.xml")),
          str(sorted(os.listdir(results))))


def quarantine_check(root):
    # One checkout with no build, one temp root for both legs (as two legs on one machine share one), and two decisions.
    checkout = os.path.join(root, "checkout")
    temp = os.path.join(root, "temp")
    os.makedirs(checkout)
    os.makedirs(temp)
    decisions = ['{"leg":"one","honored":["Lite.Tests.FirstQuarantinedTests.A"]}', '{"leg":"two","honored":["Lite.Tests.SecondQuarantinedTests.B"]}']
    runs = []
    for decision in decisions:
        # The decision goes in by an environment variable, as the workflow passes it.
        env = dict(os.environ, TMP=temp, TEMP=temp, TMPDIR=temp, LEG_SCRIPT=leg_script, QUARANTINE=decision)
        command = "& $env:LEG_SCRIPT -Leg 1 -LegCount 1 -Areas classes -OnlyLiteClasses NoSuchLiteTests -QuarantineJson $env:QUARANTINE"
        runs.append(subprocess.Popen([pwsh, "-NoProfile", "-Command", command], cwd=checkout, env=env,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True))
    outs = [finish(p) for p in runs]
    for (code, out) in outs:
        check("a leg in a checkout with no build stops at the class listing", code not in (0, "timeout") and "no built Lite.Tests" in out,
              f"exit {code}: {out[-300:]}")
    saved = []
    for path in glob.glob(os.path.join(temp, "ci-leg-*", "quarantine.json")):
        with open(path, encoding="utf-8-sig") as f:
            saved.append(f.read().strip())
    check("two legs at once in one checkout each keep their own quarantine decision", sorted(saved) == sorted(decisions),
          f"decisions in the run folders: {saved}")
    check("no leg writes its decision in the checkout's TestResults", not os.path.exists(os.path.join(checkout, "TestResults", "quarantine.json")), "")


with tempfile.TemporaryDirectory() as a:
    rerun_check(a)
with tempfile.TemporaryDirectory() as b:
    quarantine_check(b)

if failures:
    print("\n".join("FAIL " + f for f in failures))
    sys.exit(1)
print("run-ci-leg-own-files-test passed")
