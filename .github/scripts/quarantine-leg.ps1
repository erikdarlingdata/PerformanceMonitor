<#
.SYNOPSIS
  The two things a test leg does with the CI quarantine decision (#10400): the runner arguments that leave honored tests
  out of a pull request's run, and the verdict on a dev run's failing shard.

.DESCRIPTION
  Dot-sourced by run-ci-leg.ps1 and run-darling-pg-shard.ps1, like crash-dumps.ps1. The decision is the JSON the plan job wrote
  (ci-plan.py quarantine_for_run, ci-select.py quarantine_decide), saved by run-ci-leg.ps1 as quarantine.json in the run's own temp
  folder (#10662), so two legs at once in one checkout each keep their own.

  Get-QuarantineArgs      `-method- <test>` pairs for a suite on a pull request run; none on a dev run (a dev run runs the test).
  Resolve-QuarantinedFailure
                          $true when a dev run's shard failed ONLY on honored quarantined tests of its suite (ci-select.py
                          quarantine-verdict: every doubt answers $false). The caller passes `chunk:exit code` pairs for the chunks whose
                          runner exited non-zero. Every chunk is judged by its own host's part of the runner log, and a failed
                          chunk is tolerated only when it exited with the runner's plain test-failure code (1) and its log names
                          honored tests alone, so a chunk that crashed or failed on anything else is never tolerated.
                          It prints each tolerated failure and adds it to the
                          job summary, so a tolerated failure is never silent.
#>

function Get-QuarantineArgs([string] $quarantineFile, [string] $suite) {
    if (-not $quarantineFile -or -not (Test-Path -LiteralPath $quarantineFile)) { return @() }
    $quarantineArgs = @(python -I .github/scripts/ci-select.py quarantine-args --quarantine $quarantineFile --suite $suite | Where-Object { $_ })
    if ($LASTEXITCODE -ne 0) { return @() }
    if ($quarantineArgs.Count -gt 0) {
        $names = ($quarantineArgs | Where-Object { $_ -ne '-method-' }) -join ', '
        Write-Host "the CI quarantine leaves out $($quarantineArgs.Count / 2) $suite test(s): $names"
        if ($env:GITHUB_STEP_SUMMARY) { Add-Content -LiteralPath $env:GITHUB_STEP_SUMMARY -Value "- $suite quarantine left out: $names" }
    }
    return $quarantineArgs
}

function Resolve-QuarantinedFailure([string] $quarantineFile, [string] $suite, [string] $log, [int] $chunks, [string[]] $failedChunks) {
    if (-not $quarantineFile -or -not (Test-Path -LiteralPath $quarantineFile) -or -not (Test-Path -LiteralPath $log) -or $failedChunks.Count -eq 0) { return $false }
    $lines = @(python -I .github/scripts/ci-select.py quarantine-verdict --quarantine $quarantineFile --suite $suite --log $log --chunks $chunks --failed-chunks ($failedChunks -join ','))
    if ($LASTEXITCODE -ne 0) { return $false }
    foreach ($line in $lines) {
        Write-Host $line
        if ($env:GITHUB_STEP_SUMMARY) { Add-Content -LiteralPath $env:GITHUB_STEP_SUMMARY -Value "- $suite $line" }
    }
    return $true
}
