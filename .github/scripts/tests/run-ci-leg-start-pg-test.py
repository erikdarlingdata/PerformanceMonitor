"""run-ci-leg.ps1's PostgreSQL start runs from a checkout path with a space, and a start that exits non-zero fails the leg (#10650).

Start-PostgresBeside and Wait-PostgresStart are lifted out of the script as the PowerShell parser reads them, and run here
against a stub start-test-pg.ps1 in a folder whose path has a space. No PostgreSQL starts. The stub sleeps a second, then leaves
a marker file and exits with the code the test gives it, so a start that was not waited for leaves no marker, and a path the
spawn split in two never runs the stub at all.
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
param([string] $LegScript, [string] $scripts, [string] $tmp)
$ErrorActionPreference = 'Stop'
$ast = [System.Management.Automation.Language.Parser]::ParseFile($LegScript, [ref]$null, [ref]$null)
$wanted = $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $n.Name -in 'Start-PostgresBeside', 'Wait-PostgresStart' }, $true)
if (@($wanted).Count -ne 2) { throw "expected the two start functions in $LegScript, found $(@($wanted).Count)" }
foreach ($f in $wanted) { . ([scriptblock]::Create($f.Extent.Text)) }
$script:pgStart = $null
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


def attempt(root, code):
    scripts = os.path.join(root, f"a folder with spaces {code}", "scripts")
    os.makedirs(scripts)
    tmp = os.path.join(root, f"tmp{code}")
    os.makedirs(tmp)
    with open(os.path.join(scripts, "start-test-pg.ps1"), "w", encoding="utf-8") as f:
        f.write(STUB)
    with open(os.path.join(scripts, "code.txt"), "w", encoding="ascii") as f:
        f.write(f"{code}\n")
    driver = os.path.join(root, "driver.ps1")
    with open(driver, "w", encoding="utf-8") as f:
        f.write(DRIVER)
    done = subprocess.run([pwsh, "-NoProfile", "-File", driver, leg_script, scripts, tmp], capture_output=True, text=True, timeout=120)
    return done, os.path.exists(os.path.join(scripts, "ran.txt")), (done.stdout + done.stderr)


with tempfile.TemporaryDirectory() as root:
    ok, ran, text = attempt(root, 0)
    if not (ok.returncode == 0 and ran and "WAITED-OK" in text):
        failures.append(f"FAIL a start that exits 0 from a path with a space: exit {ok.returncode}, stub ran {ran}: {text[-400:]}")
    bad, ran, text = attempt(root, 7)
    if not (bad.returncode != 0 and ran and "start-test-pg.ps1 -Mode Start failed with exit code 7" in text and "WAITED-OK" not in text):
        failures.append(f"FAIL a start that exits 7 did not fail the leg: exit {bad.returncode}, stub ran {ran}: {text[-400:]}")

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("run-ci-leg-start-pg: all checks passed")
