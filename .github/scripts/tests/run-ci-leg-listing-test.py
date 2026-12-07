"""run-ci-leg.ps1 reads the class listing the build job made and starts no test host for it, and lists live when it cannot (#10719).

Each test leg used to start the test host for `-list classes/json` itself (about three starts a leg, the setup before the first test).
ci-list-classes.ps1 now lists once in the build job (ci-classes-<suite>.txt in the artifact) and Get-SuiteClasses reads that file. The
two functions are lifted out of the script as the PowerShell parser reads them and run against a stub test executable that leaves a
marker file when it is started. A matching file must return its classes with no marker. A missing file, a file from another commit, a
damaged or empty one, a file with no line for the listing asked, a run without -CollectionScanDir and a listing with other arguments
must all start the stub, so a stale or absent listing never drops a class.
"""
import json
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
    print("run-ci-leg-listing: pwsh is not on PATH, so the leg was not exercised")
    sys.exit(0)

head = subprocess.run(["git", "-C", scripts, "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
BUILT = ["Built.One", "Built.Two"]
LIVE = ["Live.Only"]

DRIVER = r'''
param([string] $LegScript, [string] $scripts, [string] $Cases)
$ErrorActionPreference = 'Stop'
$ast = [System.Management.Automation.Language.Parser]::ParseFile($LegScript, [ref]$null, [ref]$null)
$wanted = $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $n.Name -in 'Get-ListedClasses', 'Get-SuiteClasses' }, $true)
if (@($wanted).Count -ne 2) { throw "expected Get-ListedClasses and Get-SuiteClasses in $LegScript, found $(@($wanted).Count)" }
foreach ($f in $wanted) { . ([scriptblock]::Create($f.Extent.Text)) }
foreach ($case in (Get-Content -Raw -LiteralPath $Cases | ConvertFrom-Json)) {
    $CollectionScanDir = $case.scanDir
    $marker = Join-Path $case.work 'ran.txt'
    if (Test-Path -LiteralPath $marker) { Remove-Item -LiteralPath $marker }
    $extra = @($case.extra)
    $got = @(Get-SuiteClasses $case.suite $case.exe $extra)
    "CASE $($case.name) | $($got -join ',') | ran=$(Test-Path -LiteralPath $marker)"
}
'''

failures = []
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as root:
    work = os.path.join(root, "work")
    os.makedirs(work)
    exe = os.path.join(work, "stub.cmd")
    with open(exe, "w", encoding="ascii") as f:
        f.write("@echo off\r\necho ran>>\"%~dp0ran.txt\"\r\necho " + json.dumps(LIVE) + "\r\n")

    def listing(name, lines):
        folder = os.path.join(root, name)
        os.makedirs(folder)
        with open(os.path.join(folder, "ci-classes-darling.txt"), "w", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
        return folder

    good = [f"rev\t{head}", f"all\t{json.dumps(BUILT)}", f"guard\t{json.dumps(BUILT[:1])}"]
    cases = [
        # name, scan dir, extra args, expected classes, whether the stub must have been started
        ("matching file, every class", listing("good", good), [], BUILT, False),
        ("matching file, Stage=Guard", os.path.join(root, "good"), ["-trait", "Stage=Guard"], BUILT[:1], False),
        ("no file", os.path.join(root, "nowhere"), [], LIVE, True),
        ("file from another commit", listing("stale", ["rev\t" + "0" * 40] + good[1:]), [], LIVE, True),
        ("file with no rev line", listing("norev", good[1:]), [], LIVE, True),
        ("damaged json", listing("damaged", [good[0], "all\t[\"Built.One\""]), [], LIVE, True),
        ("empty listing", listing("empty", [good[0], "all\t[]"]), [], LIVE, True),
        ("no guard line", listing("noguard", good[:2]), ["-trait", "Stage=Guard"], LIVE, True),
        ("no -CollectionScanDir", "", [], LIVE, True),
        ("other arguments", os.path.join(root, "good"), ["-trait", "Stage=Other"], LIVE, True),
    ]
    spec = [{"name": n, "scanDir": d, "extra": a, "suite": "darling", "exe": exe, "work": work} for n, d, a, _, _ in cases]
    cases_file = os.path.join(root, "cases.json")
    with open(cases_file, "w", encoding="utf-8") as f:
        json.dump(spec, f)
    driver = os.path.join(root, "driver.ps1")
    with open(driver, "w", encoding="utf-8") as f:
        f.write(DRIVER)
    done = subprocess.run([pwsh, "-NoProfile", "-File", driver, leg_script, scripts, cases_file], capture_output=True, text=True, timeout=300)
    seen = {}
    for line in done.stdout.splitlines():
        if line.startswith("CASE "):
            name, got, ran = [p.strip() for p in line[5:].split("|")]
            seen[name] = (got, ran)
    if done.returncode != 0:
        failures.append(f"FAIL the driver exited {done.returncode}: {(done.stdout + done.stderr)[-600:]}")
    for name, _, _, want, must_run in cases:
        got, ran = seen.get(name, ("(no result)", "(no result)"))
        if got != ",".join(want) or ran != f"ran={must_run}":
            failures.append(f"FAIL {name}: got '{got}' {ran}, wanted '{','.join(want)}' ran={must_run}")

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("run-ci-leg-listing: all checks passed")
