# The Python script tests of a CI scripts change (#7743, #10424), run by pr.yml's script-tests job (#10698). They were leg 1's
# first piece and set its wall time by their own length (197 s on one run). A job of its own, which needs only the plan, runs
# them beside the build and the legs.
#
# -ScriptTestsFile is the plan's script-tests.txt (one Python test path a line, relative to the checkout root). Every test runs
# in its own log group, a failing test does not stop the rest, and the exit code is 1 when any failed or the list is missing or
# empty. The workflow names the file only when the plan says the tests run, so a missing or empty list is broken plumbing: a
# quiet pass would run no script test on a change that needs them.
#
# -Shard K -ShardCount N (default 1 of 1, every test) runs one share of the list (#10908): the job took 588 s with the tests one
# after the other, and pr.yml runs it as 3 shards. The cut is deterministic, so every shard derives the same one from the same
# list: the tests sort by weight (descending, then by name) and each goes to the shard with the least planned seconds so far, ties
# to the lowest shard number. The weights are script-test-weights.json (-WeightsFile), seconds per test from one CI run, and a
# test the table does not know weighs 10 s. Every shard prints its tests and the planned seconds of every shard, so a shard whose
# time is far from its plan shows which test differs. A shard given no test prints one line and exits 0.
param(
    [Parameter(Mandatory)] [string] $ScriptTestsFile,
    [int] $Shard = 1,
    [int] $ShardCount = 1,
    [string] $WeightsFile = (Join-Path $PSScriptRoot 'script-test-weights.json')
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
if ($ShardCount -lt 1 -or $Shard -lt 1 -or $Shard -gt $ShardCount) {
    Write-Host "::error title=Script tests::shard $Shard of $ShardCount is not a shard"
    exit 1
}

$unknownWeight = 10
$weights = @{}
if (Test-Path -LiteralPath $WeightsFile) {
    $table = Get-Content -LiteralPath $WeightsFile -Raw | ConvertFrom-Json
    if ($null -ne $table.tests) {
        foreach ($entry in $table.tests.PSObject.Properties) { $weights[$entry.Name] = [double] $entry.Value }
    }
}
# A missing file, or one with no tests key or an empty one, weighs every test the same, so the cut is still a cut but no longer balanced (#10908).
if ($weights.Count -eq 0) {
    Write-Host "::warning title=Script tests::the weights file $WeightsFile is missing or lists no test weights: every test weighs $unknownWeight s, so the shards are cut by count"
}

# Place the heaviest first on the shard with the least total so far. Name, then list position, break weight ties, so the cut
# does not depend on the sort's stability or the culture.
$items = [System.Collections.Generic.List[object]]::new()
for ($i = 0; $i -lt $tests.Count; $i++) {
    $weight = $unknownWeight
    if ($weights.ContainsKey($tests[$i])) { $weight = $weights[$tests[$i]] }
    $items.Add([pscustomobject]@{ Test = $tests[$i]; Weight = [double] $weight; Index = $i })
}
$items.Sort([System.Comparison[object]] {
    param($a, $b)
    if ($a.Weight -ne $b.Weight) { return $b.Weight.CompareTo($a.Weight) }
    $byName = [string]::CompareOrdinal($a.Test, $b.Test)
    if ($byName -ne 0) { return $byName }
    return $a.Index.CompareTo($b.Index)
})
$planned = [double[]]::new($ShardCount)
$mine = [System.Collections.Generic.List[object]]::new()
foreach ($item in $items) {
    $target = 0
    for ($k = 1; $k -lt $ShardCount; $k++) { if ($planned[$k] -lt $planned[$target]) { $target = $k } }
    $planned[$target] += $item.Weight
    if ($target -eq $Shard - 1) { $mine.Add($item) }
}
$mine = @($mine | Sort-Object Index)
$plan = (1..$ShardCount | ForEach-Object { "shard $_ $($planned[$_ - 1]) s" }) -join ', '
if ($mine.Count -eq 0) {
    Write-Host "script test shard $Shard of $ShardCount has no test to run (planned seconds of every shard: $plan)"
    exit 0
}
Write-Host "script test shard $Shard of ${ShardCount}: planned seconds of every shard: $plan"
foreach ($item in $mine) { Write-Host "  shard $Shard runs $($item.Test) (planned $($item.Weight) s)" }
$tests = @($mine | ForEach-Object { $_.Test })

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
