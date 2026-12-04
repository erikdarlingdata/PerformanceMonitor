<#
.SYNOPSIS
  Runs one test chunk and, when the test host died at start with a Windows runner fault and no test failed, runs that chunk
  once more (#10399). Dot-source this file, then call Invoke-TestChunk in place of the bare runner call.

.DESCRIPTION
  A runner fault is not a test result: a host that exits with 0xC0000142 (STATUS_DLL_INIT_FAILED) before it runs a test turned
  the whole run red, and someone re-ran it by hand (runs 47211334069 and 46923247353). The rules, each one a way a retry could
  hide a real failure if it were looser:

  - Only the exit code -1073741502 (0xC0000142) is a runner fault. Any other non-zero exit, a test failure's included, fails
    the chunk on its first run, as before.
  - A chunk whose first attempt left a result file holding a failed test is never retried, whatever the exit code was. An
    unreadable result file counts as a failure.
  - One retry per chunk (the retry is not retried), and at most $script:ChunkRetryCap retries per leg, counted in the
    CI_CHUNK_RETRIES_USED environment variable so run-ci-leg.ps1 and the shard script it starts share one count. A runner
    that keeps faulting fails fast.
  - The retry writes its own result and timing files (the caller's attempt suffix, '-r1'), so the first attempt's files stay as
    evidence. The leg's verdict is the chunk's final exit code, which this function leaves in $LASTEXITCODE: a retry that
    passes clears the chunk, a retry that fails fails it.
  - Every retry is printed in the leg log, as a warning annotation and as a line in the job summary, so a pass after a
    retry stays visible.

  Not covered, on purpose: PostgreSQL XX000 "could not create file ... Invalid argument" (nightly run 47234508032). The runner's
  D: drive went away mid-leg, and 684 of that job's 725 failed tests carried other errors (fixture initialization, connection
  refused, "A device which does not exist was specified"), so no signature on the failed tests is both safe and true, and a
  retry would run on the same dead disk. A step timeout (#9933) is also not a chunk retry's to handle.

  $Run         scriptblock taking the attempt suffix ('' first, '-r1' retry). It starts the host once, with result and timing
               file names that carry the suffix, and leaves the host's exit code in $LASTEXITCODE. Its output may flow to the
               pipeline as before.
  $ResultFiles scriptblock taking the same suffix, returning the paths of the result files that attempt writes (.trx, .xml).
#>
$script:ChunkRetryCap = 2

function Get-RunnerFaultReason([int] $ExitCode) {
    if ($ExitCode -eq -1073741502) { return '0xC0000142 (STATUS_DLL_INIT_FAILED), the test host failed to start' }
    return ''
}

function Test-ResultFilesHoldFailure([string[]] $Files) {
    # Matches xUnit v2-format -xml (<test result="Fail">, assembly failed= and errors= counts) and TRX (outcome=, Counters
    # failed= and error=). A pattern that matches too much only means no retry.
    $pattern = 'result="Fail"|outcome="(Failed|Error|Timeout|Aborted)"|\b(failed|errors?)="[1-9]'
    foreach ($file in $Files) {
        if (-not (Test-Path -LiteralPath $file)) { continue }
        try { if (Select-String -LiteralPath $file -Pattern $pattern -Quiet) { return $true } }
        catch { return $true }
    }
    return $false
}

function Invoke-TestChunk([string] $Piece, [scriptblock] $Run, [scriptblock] $ResultFiles) {
    & $Run ''
    $code = $LASTEXITCODE
    if ($code -ne 0) {
        $reason = Get-RunnerFaultReason $code
        $used = [int]$env:CI_CHUNK_RETRIES_USED
        if ($reason -and (Test-ResultFilesHoldFailure @(& $ResultFiles ''))) {
            Write-Host "${Piece}: exit code $code is a runner fault ($reason), but its results hold a failed test, so it is not retried"
        }
        elseif ($reason -and $used -ge $script:ChunkRetryCap) {
            Write-Host "${Piece}: exit code $code is a runner fault ($reason), but this leg already retried $used chunks, so it is not retried"
        }
        elseif ($reason) {
            $used++
            $env:CI_CHUNK_RETRIES_USED = "$used"
            if (Get-Command Write-CrashMarker -ErrorAction SilentlyContinue) { Write-CrashMarker "$Piece (first attempt)" $code }
            $notice = "$Piece exited with $code, a runner fault ($reason), and no test failed. Running it once more (retry $used of $script:ChunkRetryCap for this leg)."
            Write-Host "::warning title=Test chunk retried::$notice"
            if ($env:GITHUB_STEP_SUMMARY) { Add-Content -LiteralPath $env:GITHUB_STEP_SUMMARY -Value "- Retry: $notice" }
            & $Run '-r1'
            $code = $LASTEXITCODE
            $outcome = if ($code -eq 0) { 'passed' } else { "failed with exit code $code" }
            Write-Host "${Piece}: the retry $outcome"
            if ($env:GITHUB_STEP_SUMMARY) { Add-Content -LiteralPath $env:GITHUB_STEP_SUMMARY -Value "- Retry result: $Piece $outcome" }
        }
    }
    $global:LASTEXITCODE = $code
}
