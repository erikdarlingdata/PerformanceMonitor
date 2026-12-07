<#
.SYNOPSIS
  Lists the test classes of a built test project once, in the build job, so the test legs do not each start the test host to list them
  (#10719).

.DESCRIPTION
  Run from the repository root after the build. Writes ci-classes-<Suite>.txt in -OutDir, the file run-ci-leg.ps1 reads from its
  -CollectionScanDir when it exists, and rides in the build artifact beside ci-collections-<Suite>.txt. Its lines:
    rev<TAB><commit>      git rev-parse HEAD of the checkout the build was made from
    all<TAB><json>        the one JSON array line of `<exe> -list classes/json`
    guard<TAB><json>      darling only: the same listing with `-trait Stage=Guard` (the -Areas lite scope reads it)
  A leg that finds no file, a file from another commit or one it cannot read lists live, as it always did, so a listing that is
  missing or stale never drops a class. This script fails (and so does the build job) when a listing fails or is empty.
#>
param(
    [Parameter(Mandatory)][ValidateSet('darling', 'lite')][string] $Suite,
    [string] $OutDir = '.'
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false

$exe = if ($Suite -eq 'darling') { 'Darling/Darling.Tests/bin/Release/net10.0-windows/Darling.Tests.exe' } else { 'Lite.Tests/bin/Release/net10.0-windows/Lite.Tests.exe' }
if (-not (Test-Path -LiteralPath $exe)) { throw "no built test executable at $exe" }
$exe = (Resolve-Path -LiteralPath $exe).Path

$rev = (git rev-parse HEAD 2>&1 | Out-String).Trim()
if ($LASTEXITCODE -ne 0) { throw "git rev-parse HEAD failed: $rev" }

# The listings run side by side: each is one test host start.
$kinds = [ordered]@{ all = @('-list', 'classes/json') }
if ($Suite -eq 'darling') { $kinds['guard'] = @('-list', 'classes/json', '-trait', 'Stage=Guard') }
$work = Join-Path ([System.IO.Path]::GetTempPath()) "ci-list-classes-$([guid]::NewGuid().ToString('N'))"
New-Item -ItemType Directory -Force -Path $work | Out-Null
$runs = @{}
$watch = [System.Diagnostics.Stopwatch]::StartNew()
foreach ($kind in $kinds.Keys) {
    $out = Join-Path $work "$kind.out"
    $err = Join-Path $work "$kind.err"
    $process = Start-Process -FilePath $exe -ArgumentList $kinds[$kind] -RedirectStandardOutput $out -RedirectStandardError $err -PassThru -NoNewWindow
    $null = $process.Handle
    $runs[$kind] = @{ Process = $process; Out = $out; Err = $err }
}
$lines = @("rev`t$rev")
foreach ($kind in $kinds.Keys) {
    $run = $runs[$kind]
    $run.Process.WaitForExit()
    if ($run.Process.ExitCode -ne 0) {
        if (Test-Path -LiteralPath $run.Err) { Get-Content -LiteralPath $run.Err -Tail 20 }
        throw "the $kind class listing of $exe failed with exit code $($run.Process.ExitCode)"
    }
    $json = @(Get-Content -LiteralPath $run.Out | Where-Object { $_ -match '^\s*\[' })
    if ($json.Count -ne 1) { throw "expected one JSON array line from the $kind class listing of $exe, got $($json.Count)" }
    $classes = @($json[0] | ConvertFrom-Json)
    if ($classes.Count -eq 0) { throw "the $kind class listing of $exe is empty" }
    Write-Host "$Suite ${kind}: $($classes.Count) classes"
    $lines += "$kind`t$($json[0].Trim())"
}
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$file = Join-Path $OutDir "ci-classes-$Suite.txt"
Set-Content -LiteralPath $file -Value $lines -Encoding utf8NoBOM
Write-Host "wrote $file in $([int]$watch.Elapsed.TotalSeconds) s"
