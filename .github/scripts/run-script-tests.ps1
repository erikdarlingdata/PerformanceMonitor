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
#
# -TestTimeoutSeconds (default 900, under the job's 20 minutes and far over the heaviest test in the weights table) is the
# time one test file may take (#12290). Each test runs as a child process whose output streams into its log group. A test still
# running at the limit has its process tree ended (Process.Kill with the tree flag, on Windows and on Linux alike), is recorded
# as failed with the limit in the reason, and the next test runs, so a hung test is named instead of the job ending at its own
# timeout with no test named. The script runs under pwsh on Windows and on Linux.
param(
    [Parameter(Mandatory)] [string] $ScriptTestsFile,
    [int] $Shard = 1,
    [int] $ShardCount = 1,
    [string] $WeightsFile = (Join-Path $PSScriptRoot 'script-test-weights.json'),
    [int] $TestTimeoutSeconds = 900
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
if ($TestTimeoutSeconds -lt 1) {
    Write-Host "::error title=Script tests::the time limit of $TestTimeoutSeconds s per test is not a limit"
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

# python on Windows, python3 where the image has no python command. Each test starts the interpreter by the full path the command
# resolves to, never by a bare name (#12290).
$resolved = Get-Command python -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
if (-not $resolved) { $resolved = Get-Command python3 -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1 }
if (-not $resolved) {
    Write-Host '::error title=Script tests::neither python nor python3 is on the PATH'
    exit 1
}
$python = $resolved.Source

# Ends a process and everything it started, then waits a few seconds for it to go.
function Stop-ProcessTree($process) {
    try { $process.Kill($true) } catch { try { $process.Kill() } catch { } }
    $null = $process.WaitForExit(5000)
}

# Runs one test (python -I -u keeps its output flowing line by line) as a child process and copies its output into the log as it
# arrives, standard output and standard error each in order. Returns TimedOut, or the ExitCode when the test ended within the limit.
# The limit covers the process and the pipes it holds: a test whose helper keeps the pipes open after it ends is a test that did
# not end. After the process tree is stopped, the pipes get 5 seconds to run dry.
function Invoke-ScriptTest([string] $Test, [int] $LimitSeconds) {
    $info = [System.Diagnostics.ProcessStartInfo]::new($python)
    foreach ($argument in @('-I', '-u', $Test)) { $info.ArgumentList.Add($argument) }
    $info.UseShellExecute = $false
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    $clock = [System.Diagnostics.Stopwatch]::StartNew()
    $process = [System.Diagnostics.Process]::Start($info)
    try {
        $readers = @($process.StandardOutput, $process.StandardError)
        $reads = @($readers[0].ReadLineAsync(), $readers[1].ReadLineAsync())
        $limitMs = [long] $LimitSeconds * 1000
        $timedOut = $false
        while ($null -ne $reads[0] -or $null -ne $reads[1]) {
            $left = $limitMs - $clock.ElapsedMilliseconds
            if ($left -le 0) {
                if ($timedOut) { break }
                $timedOut = $true
                Stop-ProcessTree $process
                $limitMs = $clock.ElapsedMilliseconds + 5000
                continue
            }
            $open = [System.Collections.Generic.List[System.Threading.Tasks.Task]]::new()
            $slots = [System.Collections.Generic.List[int]]::new()
            for ($k = 0; $k -lt 2; $k++) { if ($null -ne $reads[$k]) { $open.Add($reads[$k]); $slots.Add($k) } }
            $ready = [System.Threading.Tasks.Task]::WaitAny($open.ToArray(), [int][Math]::Min($left, 1000))
            if ($ready -lt 0) { continue }
            $k = $slots[$ready]
            $line = $reads[$k].Result
            if ($null -eq $line) { $reads[$k] = $null }
            else {
                Write-Host $line
                $reads[$k] = $readers[$k].ReadLineAsync()
            }
        }
        if (-not $timedOut -and -not $process.WaitForExit([int][Math]::Max($limitMs - $clock.ElapsedMilliseconds, 1))) {
            $timedOut = $true
            Stop-ProcessTree $process
        }
        if ($timedOut) { return [pscustomobject]@{ TimedOut = $true; ExitCode = $null } }
        return [pscustomobject]@{ TimedOut = $false; ExitCode = $process.ExitCode }
    }
    finally {
        if (-not $process.HasExited) { Stop-ProcessTree $process }
        $process.Dispose()
    }
}

$failed = [System.Collections.Generic.List[string]]::new()
foreach ($test in $tests) {
    Write-Host "::group::Script test $test"
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    try {
        $result = Invoke-ScriptTest $test $TestTimeoutSeconds
        if ($result.TimedOut) {
            Write-Host "$test did not end within $TestTimeoutSeconds s: its process tree was ended"
            $failed.Add("$test (timed out after the limit of $TestTimeoutSeconds s)")
        }
        elseif ($result.ExitCode -ne 0) { $failed.Add("$test (exit $($result.ExitCode))") }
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
