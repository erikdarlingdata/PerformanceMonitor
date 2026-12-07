# The Python script tests of a CI scripts change (#7743, #10424), run by pr.yml's script-tests job (#10698). They were leg 1's
# first piece and set its wall time by their own length (197 s on one run). A job of its own, which needs only the plan, runs
# them beside the build and the legs.
#
# -ScriptTestsFile is the plan's script-tests.txt (one Python test path a line, relative to the checkout root). Every test runs
# in its own log group, a failing test does not stop the rest, and the exit code is 1 when any failed or the list is missing or
# empty. The workflow names the file only when the plan says the tests run, so a missing or empty list is broken plumbing: a
# quiet pass would run no script test on a change that needs them.
param(
    [Parameter(Mandatory)] [string] $ScriptTestsFile
)
$ErrorActionPreference = 'Stop'

if (-not (Test-Path -LiteralPath $ScriptTestsFile)) {
    Write-Host "::error title=Script tests::the script tests file $ScriptTestsFile is missing"
    exit 1
}
$tests = @(Get-Content -LiteralPath $ScriptTestsFile | ForEach-Object { $_.Trim() } | Where-Object { $_ })
if ($tests.Count -eq 0) {
    Write-Host "::error title=Script tests::the script tests file $ScriptTestsFile lists no test"
    exit 1
}

$failed = [System.Collections.Generic.List[string]]::new()
foreach ($test in $tests) {
    Write-Host "::group::Script test $test"
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    try {
        $global:LASTEXITCODE = 0
        python -I $test
        if ($LASTEXITCODE -ne 0) { $failed.Add("$test (exit $LASTEXITCODE)") }
    }
    catch {
        $failed.Add("$test ($($_.Exception.Message))")
    }
    Write-Host "$test took $([int]$watch.Elapsed.TotalSeconds) s"
    Write-Host '::endgroup::'
}

Write-Host "script tests: $($tests.Count - $failed.Count) of $($tests.Count) passed"
if ($failed.Count -gt 0) {
    Write-Host "::error title=Script tests failed::$($failed -join ', ')"
    exit 1
}
