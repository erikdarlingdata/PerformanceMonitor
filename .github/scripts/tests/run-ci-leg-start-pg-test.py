"""run-ci-leg.ps1's PostgreSQL start runs from a checkout path with a space, and a start that exits non-zero fails the leg (#10650).

Start-PostgresBeside and Wait-PostgresStart are lifted out of the script as the PowerShell parser reads them, and run here
against a stub start-test-pg.ps1 in a folder whose path has a space. No PostgreSQL starts. The stub sleeps a second, then leaves
a marker file and exits with the code the test gives it, so a start that was not waited for leaves no marker, and a path the
spawn split in two never runs the stub at all. The stub records its arguments, and the test checks `-Mode Start` reached it.
A setup step that throws after the start (#10655) runs through the script's own `trap`, the quiet path: the leg fails with the
setup error's text, and the stub has finished by the time the process ends, so the always() Stop step cannot race initdb.
"""
import os
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
leg_script = os.path.normpath(os.path.join(here, "..", "run-ci-leg.ps1"))
pwsh = shutil.which("pwsh")
if not pwsh:
    print("run-ci-leg-start-pg: pwsh is not on PATH, so the start was not exercised")
    sys.exit(0)

DRIVER = r'''
param([string] $LegScript, [string] $scripts, [string] $tmp, [switch] $Throw)
$ErrorActionPreference = 'Stop'
$ast = [System.Management.Automation.Language.Parser]::ParseFile($LegScript, [ref]$null, [ref]$null)
$wanted = $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $n.Name -in 'Start-PostgresBeside', 'Wait-PostgresStart' }, $true)
if (@($wanted).Count -ne 2) { throw "expected the two start functions in $LegScript, found $(@($wanted).Count)" }
foreach ($f in $wanted) { . ([scriptblock]::Create($f.Extent.Text)) }
$script:pgStart = $null
if ($Throw) {
    # The script-level trap as the parser reads it, then a setup step that throws right after the start. Dot-sourced, so the trap
    # covers this scope the way it covers the leg script's.
    $trapAst = $ast.Find({ param($n) $n -is [System.Management.Automation.Language.TrapStatementAst] }, $false)
    if (-not $trapAst) { throw "no script-level trap in $LegScript" }
    . ([scriptblock]::Create($trapAst.Extent.Text + "`nStart-PostgresBeside`nthrow 'SETUP-STEP-BOOM'`nWrite-Host 'PAST-THE-THROW'"))
    Write-Host 'PAST-THE-TRAP'
}
Start-PostgresBeside
Wait-PostgresStart
Write-Host 'WAITED-OK'
'''
STUB = r'''
Start-Sleep -Seconds 1
Set-Content -LiteralPath (Join-Path $PSScriptRoot 'ran.txt') -Value ($args -join ' ')
exit ([int](Get-Content -LiteralPath (Join-Path $PSScriptRoot 'code.txt')))
'''

failures = []


def attempt(root, code, throw=False):
    label = f"{code}{'t' if throw else ''}"
    scripts = os.path.join(root, f"a folder with spaces {label}", "scripts")
    os.makedirs(scripts)
    tmp = os.path.join(root, f"tmp{label}")
    os.makedirs(tmp)
    with open(os.path.join(scripts, "start-test-pg.ps1"), "w", encoding="utf-8") as f:
        f.write(STUB)
    with open(os.path.join(scripts, "code.txt"), "w", encoding="ascii") as f:
        f.write(f"{code}\n")
    driver = os.path.join(root, "driver.ps1")
    with open(driver, "w", encoding="utf-8") as f:
        f.write(DRIVER)
    argv = [pwsh, "-NoProfile", "-File", driver, leg_script, scripts, tmp] + (["-Throw"] if throw else [])
    # Output goes to files, not pipes: the stub inherits the driver's pipe handles on Windows, so reading a pipe to its end would
    # wait for the stub and hide a trap that did not.
    out_file = os.path.join(root, f"out{label}.txt")
    with open(out_file, "w", encoding="utf-8") as sink:
        done = subprocess.run(argv, stdout=sink, stderr=subprocess.STDOUT, timeout=120)
    with open(out_file, encoding="utf-8", errors="replace") as f:
        done.stdout, done.stderr = f.read(), ""
    ran_file = os.path.join(scripts, "ran.txt")
    recorded = ""
    if os.path.exists(ran_file):
        with open(ran_file, encoding="utf-8") as f:
            recorded = f.read()
    return done, os.path.exists(ran_file), (done.stdout + done.stderr), recorded


with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as root:  # a stub still running holds its folder
    ok, ran, text, recorded = attempt(root, 0)
    if not (ok.returncode == 0 and ran and "WAITED-OK" in text):
        failures.append(f"FAIL a start that exits 0 from a path with a space: exit {ok.returncode}, stub ran {ran}: {text[-400:]}")
    if "-Mode Start" not in recorded:
        failures.append(f"FAIL the stub did not receive -Mode Start: it recorded {recorded!r}")
    bad, ran, text, _ = attempt(root, 7)
    if not (bad.returncode != 0 and ran and "start-test-pg.ps1 -Mode Start failed with exit code 7" in text and "WAITED-OK" not in text):
        failures.append(f"FAIL a start that exits 7 did not fail the leg: exit {bad.returncode}, stub ran {ran}: {text[-400:]}")
    # A setup step that throws right after the start: the trap waits for the stub, so ran.txt exists when the process ends, and the
    # leg reports the setup error, not the stub's exit 7.
    thrown, ran, text, _ = attempt(root, 7, throw=True)
    if not (thrown.returncode != 0 and ran and "SETUP-STEP-BOOM" in text and "failed with exit code 7" not in text
            and "PAST-THE-THROW" not in text and "PAST-THE-TRAP" not in text):
        failures.append(f"FAIL a setup step that throws after the start: exit {thrown.returncode}, stub ran {ran}: {text[-400:]}")

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("run-ci-leg-start-pg: all checks passed")
