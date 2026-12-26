<#
.SYNOPSIS
  Runs leg <Leg> of <LegCount> of the pull request test matrix: a weighted slice of the Darling.Tests classes and of the
  Lite.Tests classes, from test assemblies the build job already built (#6656).

.DESCRIPTION
  Run from the repository root, after the build artifact was unpacked (Darling/Darling.Tests and Lite.Tests bin/Release and
  obj/project.assets.json in place; nothing is restored or built here) and, for the Darling live classes, after
  start-test-pg.ps1 started the clusters. The workflow decides N from the test-minutes and passes the same
  -LegCount and -Areas to every leg, so the N slices partition the classes.

  Every class runs, Stage=Guard ones included: nothing is left out for a Guard job, a test map or a Cost=Slow skip,
  because none of them exist on this path. The CI quarantine (#10400) is the one exception, and it comes from the plan, not
  from this script: with -QuarantineJson, a pull request run leaves each honored test out of its runner calls (`-method-`
  arguments, quarantine-leg.ps1), and a dev run runs the test and tolerates a failed chunk only when its own result names
  honored quarantined tests and nothing else, printing each such failure to the job summary. Without -QuarantineJson nothing
  is left out and nothing is tolerated. Weights are the committed tables (darling-shard-weights.json and
  lite-shard-weights.json), packed by darling-shard-pack.py, which proves every class lands in exactly one slice. The
  assignment is deterministic, and this script prints the slice before running it.

  -Areas  all     the whole Darling suite and the whole Lite suite.
          darling the whole Darling suite, and of Lite.Tests the classes that read a Darling path (ci-select.py reads-classes
                  --suite lite), which is the scope build.yml gives a Darling-only change.
          classes only the test classes the pull request changed (#6734): -OnlyDarlingClasses and -OnlyLiteClasses, comma lists of
                  simple names. A side with no name runs nothing. A leg the cut gave none of the named classes runs no test and
                  passes, because the other legs run them (the hash cut can leave a leg empty). Every named class must still be
                  in the test host's listing, or the leg fails.
          lite    the whole Lite suite, and of Darling.Tests the Stage=Guard classes plus the classes that read a Lite
                  path (ci-select.py reads-classes), which is the scope build.yml gives a Lite-only change.
  Each suite is cut here on its own (shard Leg-1 of LegCount, by darling-shard-pack.py pack-legs given one suite and the weights tables,
  #10889: the Lite partition does not depend on the Darling class list, because a leg starts its Lite processes before it has the Darling
  build), and each Darling part
  runs through run-darling-pg-shard.ps1 with -ShardCount 1, which cuts nothing (run-lite-shard.ps1 cuts by a pinned timing
  run or a hash and has no weights-file path, so the Lite chunk loop is here). Both write the per-test timing
  xml and the runner log under TestResults/, named by the 0-based shard (Leg-1) and the part (below).

  #10889: a leg has two stages. It starts when the plan and the Lite build are done, so it has the Lite build and not the Darling one.
  Stage L lists Lite, takes the leg's Lite slice and starts the Lite process. Wait-DarlingBuild is next: with no Darling build output in
  place it runs wait-darling-build.ps1, which waits for the run's Darling build job and its artifact, downloads it, checks its SHA-256 and
  origin and unpacks it (the Lite processes run meanwhile, and their output is printed while it waits). Stage D then lists Darling, takes
  its slice and starts the Darling processes. A Darling build that failed, or any throw in stage D, fails the leg after its Lite
  processes ended and the Lite M phase ran. The stage gap line says how long after stage L started stage D started.

  #10541: a leg runs its slices as several test processes, in two phases. A collection declared DisableParallelization runs
  alone inside its process, so in one process it left the other three collection threads idle, and the Lite slice waited for
  the whole Darling slice. Each serial collection is sorted in $serialSort below, from what its definition says it guards:
    concurrent phase  these processes run at once:
                        <shard>-main  the Darling classes that are in no sorted collection (live-postgres included);
                        <shard>-p     the Darling classes of the P collections, which guard only process-wide state (a
                                      second process has its own);
                        <shard>-main  the Lite slice, its P collections included (they still run alone inside it). It starts in
                                      stage L, the Darling ones in stage D.
    final phase       after every process above has ended, the M classes, which guard state outside the process or time
                      their own work: the Darling ones (<shard>-m), then the Lite ones (<shard>-m), each alone.
  Each process keeps the 32,767-character chunking, and its files carry its part: TestResults/<prefix>-<shard>-<part>-<chunk>.trx,
  darling-timing-<shard>-<part>-<chunk>-a<attempt>.xml, lite-timing-<shard>-<part>-<chunk>-a<attempt>.xml and
  <suite>-runner-<shard>-<part>.log. The leg fails when any process fails, or when a process given classes reports no test.

  Leg 1 also runs the whole-tree guards (areas all and darling), after Wait-DarlingBuild: the whole Darling suite once more with no
  DARLING_TEST_PG* set (stripped from that process's own environment only, the Lite processes already run with them),
  the run build.yml's darling-tree-guards job made, about half a minute. Under -Areas lite the legs
  already run the Guard and Lite-reads classes it would have run, so the step is skipped.

  -DryRun       print the slice and what would run, run no test and start no PostgreSQL. With no built assembly the
                class list comes from the weights file instead (a class the sources no longer declare is dropped by the
                packer; the Stage=Guard part of the lite scope needs the built assembly and is left out of that listing).
  -AllLegs      with -DryRun: print every leg 1..LegCount, for checking the partition.
  -NoTreeGuards leave out the whole-tree guards step on leg 1.
  -CollectionScanDir  (#10625) read ci-collections-darling.txt and ci-collections-lite.txt from this folder instead of scanning the
                test sources: each build job runs `darling-shard-pack.py collections` once beside its compile and puts the output in
                its artifact. A missing file, a file with no `use` or `serial` line, or a file whose first `rev` line is not this checkout's
                commit (#10650) fails the leg: drop -CollectionScanDir for a local run.
  -StartPostgres  (#10625) start the PostgreSQL clusters in a process beside the class listing and packing, and wait for it before
                the first test process. A start that fails, or any setup step that fails, fails the leg.

  -WriteLegPlan FILE  (#10859) with -DryRun -AllLegs: write the cut of every leg as JSON. The plan job runs this once beside the build,
                from the class lists and the weights tables, with no built assembly. Every class the tables know goes to the leg the
                packer gives it.
  -LegPlanFile FILE  (#10859) read this leg's slices and parts from that file. The leg still lists the built test assemblies. A class the
                plan does not know (new since the weights tables were made) goes to the leg its name hashes to, as the packer's own hash
                cut does, and its part comes from the plan's collection table, so every class still runs exactly once. A missing file
                cuts here as before. A file for another commit, area, leg count or class list fails the leg.

  Exit code: 0 when every piece passed, 1 when any piece failed or could not run. All pieces run even after one fails.
#>
param(
    [int] $Leg = 1,
    [Parameter(Mandatory)][int] $LegCount,
    [ValidateSet('all', 'darling', 'lite', 'classes')][string] $Areas = 'all',
    # Not -DarlingClasses / -LiteClasses: PowerShell variable names ignore case, so those would be the [string] typed
    # $darlingClasses and $liteClasses lists below, and every list assigned to them would collapse into one string (#6734).
    [string] $OnlyDarlingClasses = '',
    [string] $OnlyLiteClasses = '',
    # #7734: the same two lists as files of one class name a line (the plan writes them, the leg downloads them). A list longer
    # than about 980 Darling classes does not fit the 32,767 characters of a Windows environment variable; a file has no limit.
    [string] $OnlyDarlingClassesFile = '',
    [string] $OnlyLiteClassesFile = '',
    # #10400: the plan's CI quarantine decision (JSON). Empty: nothing is quarantined.
    [string] $QuarantineJson = '',
    [string] $RunAttempt = '1',
    [string] $ResultPrefix = 'darling-ci',
    # #10625: the folder holding ci-collections-darling.txt and ci-collections-lite.txt, the output of `darling-shard-pack.py collections`
    # that each build job made once beside its compile. Every leg reads them instead of scanning the test sources itself (about 9 s a
    # suite). Given, a missing file fails the leg. Empty (a local run, a dry run): the leg scans the sources.
    [string] $CollectionScanDir = '',
    # #10625: start the leg's PostgreSQL clusters (start-test-pg.ps1 -Mode Start) in a process of their own while this script lists
    # and cuts the classes, and wait for it before the first test process. The workflow no longer starts them in a step before this one.
    [switch] $StartPostgres,
    # #10859: the plan job cuts every leg's slices and parts once (-DryRun -AllLegs -WriteLegPlan FILE writes the cut) and each leg
    # reads its own part of it (-LegPlanFile FILE) instead of scanning the test sources, packing and splitting again. A missing file
    # is the old cut. A file that is not for this run fails the leg.
    [string] $LegPlanFile = '',
    [string] $WriteLegPlan = '',
    # #10859: test only, see Get-ReadsClasses. A dry run's reads-classes answers from files instead of reading the test sources again.
    [string] $ReadsClassesDir = '',
    [switch] $DryRun,
    [switch] $AllLegs,
    [switch] $NoTreeGuards
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
# #10625: PostgreSQL starts in its own process now and is waited for before the first test process, so the 20 s the clusters take
# overlap the class listings and the packing below. Every failure still fails the leg: a start that exits non-zero throws in
# Wait-PostgresStart, and a throw in the setup below waits for the start first, so the always() Stop step does not race initdb.
$script:pgStart = $null
function Start-PostgresBeside {
    $outFile = Join-Path $tmp 'start-pg.out'
    $errFile = Join-Path $tmp 'start-pg.err'
    $pwshPath = (Get-Process -Id $PID).Path
    # #10650: Start-Process joins -ArgumentList on spaces without quoting, so a checkout path with a space reached `pwsh -File` as two arguments.
    $startScript = '"' + (Join-Path $scripts 'start-test-pg.ps1') + '"'
    $process = Start-Process -FilePath $pwshPath -ArgumentList @('-NoProfile', '-File', $startScript, '-Mode', 'Start') `
        -RedirectStandardOutput $outFile -RedirectStandardError $errFile -PassThru -NoNewWindow
    $null = $process.Handle   # keeps the exit code readable after the process ends
    $script:pgStart = @{ Process = $process; Out = $outFile; Err = $errFile; Watch = [System.Diagnostics.Stopwatch]::StartNew() }
}
function Wait-PostgresStart([bool] $quiet = $false) {
    if (-not $script:pgStart) { return }
    $start = $script:pgStart
    $script:pgStart = $null
    $waited = [System.Diagnostics.Stopwatch]::StartNew()
    $start.Process.WaitForExit()
    if ($quiet) { return }
    Write-Host "::group::Start PostgreSQL (beside the class listing and packing, #10625)"
    foreach ($f in @($start.Out, $start.Err)) { if (Test-Path -LiteralPath $f) { Get-Content -LiteralPath $f } }
    Write-Host '::endgroup::'
    Write-Host "PostgreSQL start: took $([int]$start.Watch.Elapsed.TotalSeconds) s in all, the leg waited $([int]$waited.Elapsed.TotalSeconds) s for it"
    if ($start.Process.ExitCode -ne 0) { throw "start-test-pg.ps1 -Mode Start failed with exit code $($start.Process.ExitCode)" }
}
# A trap covers its whole scope, the parameter checks and the dry run included, so the functions it calls come first in the script.
trap { Wait-PostgresStart $true; break }

# #10662: the attempt is part of the timing file names, and Invoke-Parts removes a part's earlier files by a filter built from it, so
# a wildcard in it would match other attempts' files. A number (the workflow's run attempt) or a pinned-hour pass name
# (run-pinned-hour.ps1 -Label late or early) is taken, anything else fails the leg before a file is removed.
function Assert-RunAttempt([string] $value) {
    if ($value -cnotmatch '\A(?:[0-9]+|late|early)\z') { throw "-RunAttempt must be a number or late or early, got '$value'" }
}
Assert-RunAttempt $RunAttempt
if ($LegCount -lt 1) { throw "-LegCount must be at least 1, got $LegCount" }
if ($AllLegs -and -not $DryRun) { throw '-AllLegs is only for -DryRun' }
if ($WriteLegPlan -and -not ($DryRun -and $AllLegs)) { throw '-WriteLegPlan is only for -DryRun -AllLegs' }
if (-not $AllLegs -and ($Leg -lt 1 -or $Leg -gt $LegCount)) { throw "-Leg must be 1..$LegCount, got $Leg" }

$scripts = $PSScriptRoot
# #10859: one line a setup phase, so the leg's setup time can be read phase by phase in its log.
function Write-SetupPhase([string] $name, [System.Diagnostics.Stopwatch] $watch) {
    Write-Host "  setup phase (#10859): $name took $([int]$watch.Elapsed.TotalMilliseconds) ms"
}
# The built test executables (#7098): they run on the runner image's .NET with no SDK, so a leg does not install the one
# global.json pins. `dotnet run --no-build` needed that SDK although it compiled nothing.
$darlingExe = 'Darling/Darling.Tests/bin/Release/net10.0-windows/Darling.Tests.exe'
$liteExe = 'Lite.Tests/bin/Release/net10.0-windows/Lite.Tests.exe'
$darlingDll = 'Darling/Darling.Tests/bin/Release/net10.0-windows/Darling.Tests.dll'
$liteWeights = Join-Path $scripts 'lite-shard-weights.json'
$darlingWeights = Join-Path $scripts 'darling-shard-weights.json'
# Every area runs some Darling.Tests classes: all of them, or under 'lite' the Guard and Lite-reads scope.
function Read-ClassListFile([string] $path, [string] $csv, [string] $what) {
    if (-not $path) { return $csv }
    if ($csv) { throw "-Only${what}Classes and -Only${what}ClassesFile both give the $what class list; give one" }
    if (-not (Test-Path -LiteralPath $path)) { throw "the $what class list file $path does not exist" }
    return (@(Get-Content -LiteralPath $path | ForEach-Object { $_.Trim() } | Where-Object { $_ }) -join ',')
}
# #7743: a CI scripts change. The plan writes these files beside the class lists: self-test.txt (the note) with
# self-test-darling-classes.txt and self-test-lite-classes.txt, when it added a self-test leg. The Python script tests (script-tests.txt, #10424) are not a leg's work:
# the script-tests job of pr.yml runs them (#10698). With self-test.txt the LAST leg runs the
# self-test lists as a leg of its own (one leg, the lists read from files and checked against the listing as any plan's are, #6734), and the other legs cut the class lists over one leg fewer.
$listDir = ''
foreach ($f in @($OnlyDarlingClassesFile, $OnlyLiteClassesFile)) { if ($f -and -not $listDir) { $listDir = Split-Path -Parent $f } }
$selfTestNote = if ($listDir -and (-not $AllLegs -or $WriteLegPlan)) { Join-Path $listDir 'self-test.txt' } else { '' }
$isSelfTestLeg = $false
if ($selfTestNote -and (Test-Path -LiteralPath $selfTestNote)) {
    if ($LegCount -lt 2) { throw "$selfTestNote names a self-test leg, so the plan needs at least 2 legs, got $LegCount" }
    if ($Leg -eq $LegCount -and -not $WriteLegPlan) {
        $isSelfTestLeg = $true
        $selfDarling = Join-Path $listDir 'self-test-darling-classes.txt'
        $selfLite = Join-Path $listDir 'self-test-lite-classes.txt'
        $OnlyDarlingClassesFile = if (Test-Path -LiteralPath $selfDarling) { $selfDarling } else { '' }
        $OnlyLiteClassesFile = if (Test-Path -LiteralPath $selfLite) { $selfLite } else { '' }
        $Leg = 1
        $LegCount = 1
        Write-Host "self-test leg: $((Get-Content -LiteralPath $selfTestNote) -join ' ')"
    }
    else { $LegCount = $LegCount - 1 }
}
$OnlyDarlingClasses = Read-ClassListFile $OnlyDarlingClassesFile $OnlyDarlingClasses 'Darling'
$OnlyLiteClasses = Read-ClassListFile $OnlyLiteClassesFile $OnlyLiteClasses 'Lite'
if ($OnlyDarlingClassesFile -or $OnlyLiteClassesFile) { Write-Host "class lists read from files: Darling $(@($OnlyDarlingClasses -split ',' | Where-Object { $_ }).Count) classes ($OnlyDarlingClassesFile), Lite $(@($OnlyLiteClasses -split ',' | Where-Object { $_ }).Count) classes ($OnlyLiteClassesFile)" }
$runDarling = $Areas -ne 'classes' -or [bool]$OnlyDarlingClasses
$runLite = $Areas -ne 'classes' -or [bool]$OnlyLiteClasses
if ($Areas -eq 'classes' -and -not $OnlyDarlingClasses -and -not $OnlyLiteClasses) { throw '-Areas classes needs -OnlyDarlingClasses or -OnlyLiteClasses' }
function Select-ByKey([string[]] $names, [string] $csv, [bool] $fromWeights = $false) {
    $only = @($csv -split ',' | Where-Object { $_ })
    $picked = @($names | Where-Object { $only -contains ($_ -split '[.+/]')[-1] })
    # #6734: every class the plan named must be in the listing. A name that matches nothing would otherwise run no test
    # and pass the leg green.
    $found = @($picked | ForEach-Object { ($_ -split '[.+/]')[-1] })
    $missing = @($only | Where-Object { $found -notcontains $_ })
    if ($missing.Count -gt 0) {
        $message = "#6734: the plan named test classes the listing does not have: $($missing -join ', ')"
        # #10889: a dry run with no built assembly lists from the weights table, which does not have a class added since its last refresh.
        # That is not a missing class: the real legs list the built assembly and place such a class by name hash. A plain line says so.
        if ($DryRun -and $fromWeights) { Write-Host "#10889: $($missing.Count) picked classes are not in the weights table yet (new since its last refresh), each leg places them by name hash: $($missing -join ', ')" }
        elseif ($DryRun) { Write-Warning $message }
        else { throw $message }
    }
    return $picked
}

# #10636: a folder of its own for each run, so two runs on one machine at once (two dry runs from different worktrees) do not
# overwrite each other's class, parts and quarantine files. Nothing removes it: the files stay for reading after the run.
$tmp = Join-Path ([System.IO.Path]::GetTempPath()) "ci-leg-$([guid]::NewGuid().ToString('N'))"
New-Item -ItemType Directory -Force -Path $tmp | Out-Null

# #10400 the CI quarantine decision, saved once for the run. #10662: in the run's own folder, so two legs at once in one checkout
# each keep their own decision (TestResults/ is the checkout's). The dry run's verdicts and the real leg's test processes read it.
$quarantineFile = ''
if ($QuarantineJson) {
    $quarantineFile = Join-Path $tmp 'quarantine.json'
    Set-Content -LiteralPath $quarantineFile -Value $QuarantineJson -Encoding utf8
}

# The classes of one suite that read the other product's files (ci-select.py reads-classes reads every test source, about 10 s on
# the Darling side). #10859: -ReadsClassesDir is for the leg plan's own test, which runs this script about thirty times on one tree:
# it holds that command's output as reads-<suite>.txt. Empty, the script asks ci-select.py, as a leg does.
function Get-ReadsClasses([string] $suite) {
    if ($ReadsClassesDir) {
        $file = Join-Path $ReadsClassesDir "reads-$suite.txt"
        if (-not (Test-Path -LiteralPath $file)) { throw "-ReadsClassesDir $ReadsClassesDir holds no reads-$suite.txt" }
        return @(Get-Content -LiteralPath $file | Where-Object { $_ })
    }
    $reads = @(python -I (Join-Path $scripts 'ci-select.py') reads-classes --suite $suite | Where-Object { $_ })
    if ($LASTEXITCODE -ne 0) { throw 'ci-select.py reads-classes failed' }
    return $reads
}

function Get-WeightedNames([string] $weightsFile, [string] $prefix) {
    # #10859: the keys of `classes` in file order, read with System.Text.Json. ConvertFrom-Json builds an object with one property per
    # class (about 4,400 for Darling), which took 2 s of every dry run that has no built assembly. Same names, same order.
    $doc = [System.Text.Json.JsonDocument]::Parse([System.IO.File]::ReadAllText((Resolve-Path -LiteralPath $weightsFile).ProviderPath))
    try {
        return @($doc.RootElement.GetProperty('classes').EnumerateObject() | ForEach-Object { $_.Name } | Where-Object { $_.StartsWith($prefix, [System.StringComparison]::Ordinal) })
    }
    finally { $doc.Dispose() }
}

# One test host listing: the same `-list classes/json` call the shard scripts make (see run-darling-pg-shard.ps1).
# #10859: a leg that lists two things of one suite starts the listings at once (Start-ClassListings) and leaves each result here by exe and
# arguments. A listing nobody started (the quarantine's -method- listings) runs here, one at a time as before.
$script:listedRaw = @{}
$script:listingReport = ''
function Get-ListingKey([string] $exe, [string[]] $extra) { return "$exe|$($extra -join ' ')" }
function Get-ListedClasses([string] $exe, [string[]] $extra) {
    if (-not (Test-Path -LiteralPath $exe)) { throw "no built test executable at $exe - the build artifact was not unpacked" }
    $key = Get-ListingKey $exe $extra
    if ($script:listedRaw.ContainsKey($key)) { $raw = $script:listedRaw[$key] }
    else {
        $lines = @(& $exe -list classes/json @extra)
        $raw = [pscustomobject]@{ Exit = $LASTEXITCODE; Lines = $lines }
    }
    if ($raw.Exit -ne 0) { throw "class listing of $exe failed with exit code $($raw.Exit)" }
    $json = @($raw.Lines | Where-Object { $_ -match '^\s*\[' })
    if ($json.Count -ne 1) { throw "expected one JSON array line from the class listing of $exe, got $($json.Count)" }
    return @($json[0] | ConvertFrom-Json)
}

# #10859: the listings a suite's class list starts from, run at the same time. Each test host listing costs about 9 s on its own
# (it loads the assembly and reads every test class), so a leg that listed the Darling classes and the Darling Stage=Guard classes one
# after the other paid the sum. #10889: a leg lists one suite at a time (Lite in stage L, Darling in stage D), so only the Darling
# scope under -Areas lite has two listings to run together. A listing whose executable is missing is left out, and Get-ListedClasses then throws its usual message. The results are
# the raw exit code and lines: Get-ListedClasses checks both exactly as it does for a listing it runs itself.
function Start-ClassListings([string] $suite) {
    $wanted = @()
    if ($suite -eq 'darling' -and $runDarling -and (Test-Path -LiteralPath $darlingDll)) {
        $wanted += , @($darlingExe, @())
        if ($Areas -eq 'lite') { $wanted += , @($darlingExe, @('-trait', 'Stage=Guard')) }
    }
    if ($suite -eq 'lite' -and $runLite -and (Test-Path -LiteralPath 'Lite.Tests/bin/Release') -and (Test-Path -LiteralPath $liteExe)) { $wanted += , @($liteExe, @()) }
    if ($wanted.Count -lt 2) { return }
    $groupWatch = [System.Diagnostics.Stopwatch]::StartNew()
    $done = @($wanted | ForEach-Object -ThrottleLimit $wanted.Count -Parallel {
        $exe = $_[0]
        $extra = [string[]]$_[1]
        $one = [System.Diagnostics.Stopwatch]::StartNew()
        $lines = @(& $exe -list classes/json @extra)
        [pscustomobject]@{ Exe = $exe; Extra = $extra; Exit = $LASTEXITCODE; Lines = $lines; Ms = [int]$one.Elapsed.TotalMilliseconds }
    })
    $wallMs = [int]$groupWatch.Elapsed.TotalMilliseconds
    foreach ($one in $done) { $script:listedRaw[(Get-ListingKey $one.Exe $one.Extra)] = [pscustomobject]@{ Exit = $one.Exit; Lines = $one.Lines } }
    # What decides whether starting the listings together is worth keeping: each listing's own time, the wall time of the group and
    # the sum. A group that takes about the longest listing gains, one that takes about the sum gains nothing.
    $parts = @($done | ForEach-Object { "$([System.IO.Path]::GetFileNameWithoutExtension($_.Exe))$(if ($_.Extra.Count) { ' ' + ($_.Extra -join ' ') }) $($_.Ms) ms" })
    $sumMs = [int](($done | Measure-Object -Property Ms -Sum).Sum)
    $script:listingReport = "class listings started together: $($parts -join ', '), wall $wallMs ms, sum $sumMs ms"
}

# #10400 the CI quarantine's helpers (Get-QuarantineArgs), here so the dry run below can use them too.
. (Join-Path $scripts 'quarantine-leg.ps1')

# #10541: $true when the CI quarantine leaves every test of a part's classes out (a pull request's -method- arguments), so the
# part is right to report none. The runner's class listing under the same -method- arguments names each class that still has a
# test. With no quarantine argument, a listing that fails, or one class of the part still named, it is $false and the zero-test
# check stands.
function Test-QuarantineEmptiedPart($spec) {
    try {
        $quarantineArgs = @(Get-QuarantineArgs $spec.QuarantineFile $spec.Suite)
        if ($quarantineArgs.Count -eq 0) { return $false }
        $left = @(Get-ListedClasses $spec.Exe $quarantineArgs)
        return @($spec.Classes | Where-Object { $left -contains $_ }).Count -eq 0
    }
    catch {
        Write-Host "the quarantine listing for $($spec.Suite) $($spec.Tag) failed: $($_.Exception.Message)"
        return $false
    }
}

# With -DryRun and -QuarantineJson: what the zero-test check would say of each part (#10541), from the same listing.
function Write-QuarantineVerdicts([string] $suite, $split) {
    if (-not $quarantineFile) { return }
    $exe = if ($suite -eq 'darling') { $darlingExe } else { $liteExe }
    # The Lite main and P classes run in one process, so they are one part, as in the real leg.
    $parts = if ($suite -eq 'darling') { [ordered]@{ main = $split.Main; P = $split.P; M = $split.M } } else { [ordered]@{ main = @($split.Main) + @($split.P); M = $split.M } }
    foreach ($part in $parts.Keys) {
        $classes = @($parts[$part])
        if ($classes.Count -eq 0) { continue }
        $spec = @{ Suite = $suite; Tag = $part; Classes = $classes; Exe = $exe; QuarantineFile = $quarantineFile }
        $verdict = if (Test-QuarantineEmptiedPart $spec) { 'the quarantine leaves its classes no test, so a zero-test report passes' } else { 'a zero-test report fails the leg' }
        Write-Host "  $suite $part part ($($classes.Count) classes): $verdict"
    }
}

function Get-DarlingClasses {
    if ($Areas -eq 'classes') {
        if (Test-Path -LiteralPath $darlingDll) { return @(Select-ByKey @(Get-ListedClasses $darlingExe @()) $OnlyDarlingClasses) }
        if (-not $DryRun) { throw "no built Darling.Tests at $darlingDll - the build artifact was not unpacked" }
        return @(Select-ByKey @(Get-WeightedNames $darlingWeights '') $OnlyDarlingClasses $true)
    }
    if (-not (Test-Path -LiteralPath $darlingDll)) {
        if (-not $DryRun) { throw "no built Darling.Tests at $darlingDll - the build artifact was not unpacked" }
        Write-Host "(dry run, no built Darling.Tests: Darling classes read from darling-shard-weights.json)"
        # #10625: every key of the table, as the Lite table is read. The Darling table has classes in the PerformanceMonitor.Darling.Tests
        # namespace too, and a 'Darling.Tests.' prefix left them out of a dry run's partition.
        $names = Get-WeightedNames $darlingWeights ''
        if ($Areas -eq 'lite') {
            $reads = Get-ReadsClasses 'darling'
            Write-Host "(dry run, lite scope: only the $($reads.Count) Lite-reads names; the Stage=Guard part needs the built assembly)"
            return @($names | Where-Object { $reads -contains $_ })
        }
        return $names
    }
    if ($Areas -ne 'lite') { return @(Get-ListedClasses $darlingExe @()) }
    $every = @(Get-ListedClasses $darlingExe @())
    $guard = @(Get-ListedClasses $darlingExe @('-trait', 'Stage=Guard'))
    $reads = Get-ReadsClasses 'darling'
    return @($every | Where-Object { $reads -contains $_ -or $guard -contains $_ })
}

function Get-LiteClasses {
    # Under -Areas darling only the Lite classes that read a Darling file run (ci-plan.py counts them as lite_scope reads).
    $reads = @()
    $listedFromWeights = $false
    if ($Areas -eq 'darling') {
        $reads = Get-ReadsClasses 'lite'
    }
    if (-not (Test-Path -LiteralPath 'Lite.Tests/bin/Release')) {
        if (-not $DryRun) { throw 'no built Lite.Tests under Lite.Tests/bin/Release - the build artifact was not unpacked' }
        Write-Host '(dry run, no built Lite.Tests: Lite classes read from lite-shard-weights.json)'
        $names = @(Get-WeightedNames $liteWeights '')
        $listedFromWeights = $true
    }
    else { $names = @(Get-ListedClasses $liteExe @()) }
    if ($Areas -eq 'classes') { return @(Select-ByKey $names $OnlyLiteClasses $listedFromWeights) }
    if ($Areas -ne 'darling') { return $names }
    Write-Host "(darling scope: only the Lite classes that read a Darling file, $($reads.Count) named by the source scan)"
    return @($names | Where-Object { $reads -contains $_ })
}

# darling-shard-pack.py pack-legs: one suite's slice of one shard. #10889: each suite is cut on its own (pack-legs takes one suite alone,
# `--lite-classes` or `--darling-classes`), so the Lite partition does not depend on the Darling class list: a leg cuts and starts its
# Lite processes before it has the Darling build. Before that (#10623) both suites were cut together by the time a leg takes,
# max(Darling main, Darling P, Lite) + M, with Lite modelled beside Darling main. The suite's classes are sent with the part (P or M)
# Split-Slice gives them, so every leg derives the same partition from the same list. Returns the header line and this shard's classes
# ($null for a suite the leg does not run). A packer failure stops the leg: guessing a cut here could run a class twice or never.
#
# #10636: with -DryRun -AllLegs the cut is made once for every leg (pack-legs --all-shards) and not once a leg. A cut reads the test
# tree and packs every class, and it is the same on every leg, so a dry run of 62 legs took minutes. The first call of a suite cuts,
# and each later call hands its leg that shard of the one cut.
$script:allShardSlices = @{}
function Get-SuiteSlice([string] $suite, [string[]] $classes, [int] $shard, [string] $label) {
    $runs = if ($suite -eq 'darling') { $runDarling } else { $runLite }
    if (-not $runs) { return $null }
    if ($script:allShardSlices.ContainsKey($suite)) { return $script:allShardSlices[$suite][$shard] }
    $weightsFile = if ($suite -eq 'darling') { $darlingWeights } else { $liteWeights }
    $shardCount = if ($AllLegs) { $LegCount } else { 1 }
    $packed = @()
    # #10859: the plan job cuts from the weights table, which does not know a class a pull request adds. A suite whose picked classes
    # are all new has none to cut there, and its legs place every class by name hash (an empty slice below). pack-legs refuses a call
    # with no class list, so it is not called.
    if ($classes.Count -eq 0) { if (-not $WriteLegPlan) { throw "$suite $label has no classes to cut" } }
    else {
        $packArgs = @('pack-legs', '--shards', $LegCount)
        $packArgs += if ($AllLegs) { @('--all-shards') } else { @('--shard', $shard) }
        $file = Join-Path $tmp "$label-$suite-classes.txt"
        [System.IO.File]::WriteAllLines($file, [string[]]$classes)
        $split = Split-Slice $classes $suite
        $partsFile = Join-Path $tmp "$label-$suite-parts.txt"
        [System.IO.File]::WriteAllLines($partsFile, [string[]]@(@($split.P | ForEach-Object { "$_`tP" }) + @($split.M | ForEach-Object { "$_`tM" })))
        $packArgs += @("--$suite-classes", $file, "--$suite-weights", $weightsFile, "--$suite-parts", $partsFile)
        $packWatch = [System.Diagnostics.Stopwatch]::StartNew()
        $packed = @(python -I (Join-Path $scripts 'darling-shard-pack.py') @packArgs)
        if ($LASTEXITCODE -ne 0) { throw "darling-shard-pack.py pack-legs failed for $suite $label with exit code $LASTEXITCODE" }
        Write-SetupPhase "darling-shard-pack.py pack-legs ($suite alone)" $packWatch
    }
    # `<suite><TAB><class>` for the one shard, `<suite><TAB><shard><TAB><class>` for every shard.
    $header = (@($packed | Where-Object { $_ -like "# $suite *" }) -join ' ')
    $lists = @(foreach ($k in 1..$shardCount) { , [System.Collections.Generic.List[string]]::new() })
    foreach ($line in $packed) {
        if ($line.StartsWith('#')) { continue }
        $f = $line.Split("`t")
        if ($AllLegs) { $lists[[int]$f[1]].Add($f[2]) } else { $lists[0].Add($f[1]) }
    }
    $perShard = @(foreach ($k in 0..($shardCount - 1)) {
        $slice = $null
        if ($header) { $slice = [pscustomobject]@{ Header = $header.Substring(2); Classes = @($lists[$k]) } }
        elseif ($WriteLegPlan) { $slice = [pscustomobject]@{ Header = "$suite no class of this list is in the weights table"; Classes = @() } }
        , $slice
    })
    if ($AllLegs) { $script:allShardSlices[$suite] = $perShard; return $perShard[$shard] }
    return $perShard[0]
}

# #10636: a suite's slice that is empty on one leg runs nothing and does not fail the leg, in every plan. The packer places a class
# where the leg's modelled time grows least and proves every class is in exactly one leg, and Lite runs beside Darling main, so
# while the Lite load stays under a leg's Darling main time every Lite class goes to the same light leg. Forcing a class onto
# each leg would undo that placement. A suite with no class at all still throws in Get-SuiteSlice.
function Write-EmptySlice([string] $suite, [int] $shard) {
    Write-Host "$suite shard ${shard}: no class in this slice, so it runs no test. The other legs run them."
}

function Write-Slice([string] $title, $slice, [int] $total) {
    Write-Host "::group::$title - $($slice.Classes.Count) of $total classes ($($slice.Header))"
    foreach ($c in $slice.Classes) { Write-Host "  $c" }
    # #10662: an empty slice's note is Write-EmptySlice's alone, in every plan, so it is printed once.
    Write-Host '::endgroup::'
}

# #10541: every collection declared DisableParallelization = true, sorted by what the comment on its definition says it guards.
#   P  only process-wide state: an environment variable, a static (logger, clock, cache, seam, lock), the working folder, WPF
#      application or theme state. A second process has its own, so the Darling P classes run in a process of their own beside
#      the main one, and the Lite P classes stay in the Lite process, which runs beside both.
#   M  state outside the process (the PostgreSQL cluster's roles, settings or counters, the server log, the Windows Credential
#      Manager) or timing (`timing`, and a class whose bound depends on a quiet machine). It runs alone, in the final phase.
# A class in a serial collection that is not listed here runs as M, with a warning, so a new serial collection is placed on purpose.
# A test that fails only beside another process says its collection is not truly P: move it to M.
$serialSort = @{
    darling = @{
        'application-theme'                         = 'P'  # WPF application resources and the theme every brush binds from
        'clipboard-text-seams'                      = 'P'  # the static ClipboardText.WriteOnce seam and its backoff seams (fakes, no real clipboard)
        'process-working-folder'                    = 'P'  # the process's working folder
        'DarlingOutputFormatEnv'                    = 'P'  # the DARLING_OUTPUT_FORMAT environment variable
        'darling-owned-secrets'                     = 'P'  # the static DarlingOwnedSecrets set
        'launch-guard-real-collection'              = 'P'  # the process's own private bytes
        'managed-conf-crash-hook'                   = 'P'  # the static ManagedConfMigrationSteps.FailBetweenSteps hook
        'pg-file-settings-statics'                  = 'P'  # PgFileSettingsCapability's static cache
        'pg-log-format-capability-statics'          = 'P'  # PgLogFormatCapability's static cache
        'pg-read-binary-file-statics'               = 'P'  # PgReadBinaryFileCapability's and PgReadBinaryFileAdvisory's static caches
        'plan-content-lifecycle-readings'           = 'P'  # the static PlanContentLifecycleReadings counts, which every retention pass writes
        'procedure plan locator seams'              = 'P'  # the static ProcedurePlanLocator.UpsertSqlOverride and LostWrites
        'darling-config-env'                        = 'P'  # the DARLING_CONFIG environment variable
        'viewer-logger-statics'                     = 'P'  # the static ViewerLogger singleton
        'viewer-time-statics'                       = 'P'  # ViewerTimeHelper's static display mode and offset
        'pg-cluster-roles'                          = 'M'  # cluster-wide roles, grants and ALTER SYSTEM settings
        'pg-log-rotation'                           = 'M'  # pg_rotate_logfile() on a shared server log
        'query-store-interval-floor-warm-up'        = 'M'  # the cluster's transaction id counter
        'query-store-interval-wide-fault-injection' = 'M'  # a 5 s lock_timeout that cluster load can trip
        'timing'                                    = 'M'  # timing
        'tls-chain-lab'                             = 'M'  # a handshake that can wait out the chain URL retrieval timeout
    }
    lite    = @{
        'lite-analyze-server-overlap'               = 'P'  # the process-wide database write lock
        'lite-313-upgrade-housekeeping'             = 'P'  # the process-wide database write lock (#10606)
        'app-alert-statics'                         = 'P'  # the alert settings statics on App
        'app-logger-statics'                        = 'P'  # AppLogger's static queue
        'application-theme'                         = 'P'  # WPF application resources and the theme every brush binds from
        'CollectorFrequencyDefault'                 = 'P'  # the static LocalDataService.DefaultCollectorFrequencyMinutes
        'CollectionResetGate'                       = 'P'  # the static collection reset gate
        'SeparatelyMonitoredProvider'               = 'P'  # the static separately-monitored provider
        'server-time-helper'                        = 'P'  # ServerTimeHelper's static display mode, clock and offset
        'lite-baseline-shared-tier'                 = 'P'  # the static BaselineProvider.CacheTtl
        'speed-budget-seed'                         = 'P'  # ArchiveService's one process-wide lock
        'store-lock-rendezvous'                     = 'P'  # the store's static ReaderWriterLockSlim
        'credential-manager'                        = 'M'  # the Windows Credential Manager, shared by every process
        'QueryStoreMemoryPins'                      = 'M'  # DuckDB reads under a fixed memory_limit, unsure, so M
        'timing'                                    = 'M'  # timing, and CollectorPassTimerTests, whose delay order a busy runner swapped
    }
}

# #10541: classes placed by name, above what their collection gives, for a class whose own tests need the quiet final phase.
$classSort = @{
    darling = @{
        'HypotheticalIndexLoginLiveTests' = 'M'  # a wrong password over TLS: a busy client reads the FATAL reply after the Windows backend exited and reset it
    }
    lite    = @{}
}

$collectionScan = @{}
# #10541: splits a slice by the collection each class sits in (darling-shard-pack.py collections reads the test sources).
# Returns Main (no sorted collection), P and M. A class whose collection could not be resolved runs as M.
function Split-Slice([string[]] $classes, [string] $suite) {
    $dir = if ($suite -eq 'darling') { 'Darling/Darling.Tests' } else { 'Lite.Tests' }
    # One scan a suite (a -DryRun -AllLegs splits every leg). #10625: with -CollectionScanDir it is the build job's scan, made once
    # per run beside the compile, so a leg does not read the test sources again.
    if (-not $script:collectionScan.ContainsKey($suite)) {
        $scanWatch = [System.Diagnostics.Stopwatch]::StartNew()
        if ($CollectionScanDir) {
            $scanFile = Join-Path $CollectionScanDir "ci-collections-$suite.txt"
            if (-not (Test-Path -LiteralPath $scanFile)) { throw "the collection scan $scanFile does not exist - the build artifact does not carry it" }
            $scanLines = @(Get-Content -LiteralPath $scanFile -Encoding UTF8)
            # #10655: only the line shapes ci-collections-scan.py writes, with every field filled in (a `use<TAB>Class` line would lose that
            # class's collection without a word). rev, dir and tree have 2 fields, body and use 3 and serial 2.
            $lineNo = 0
            foreach ($scanLine in $scanLines) {
                $lineNo++
                $fields = @($scanLine -split "`t")
                $want = switch -CaseSensitive ($fields[0]) { { $_ -cin 'body', 'use' } { 3 } { $_ -cin 'rev', 'dir', 'tree', 'serial' } { 2 } default { -1 } }
                if ($fields.Count -ne $want -or @($fields | Where-Object { $_ -eq '' }).Count -gt 0) { throw "the collection scan $scanFile line $lineNo is not a rev, dir, tree, body, use or serial line with its fields filled in: '$scanLine' - make it again with ci-collections-scan.py, or drop -CollectionScanDir for a local run" }
            }
            # #10667: ci-collections-scan.py writes rev, dir, tree and body once each, in that order, then only use and serial lines. A missing
            # or repeated header line, a body that does not match its `body` line's count or digest (a scan cut at a row boundary, or a row
            # edited), is refused the way `ci-collections-scan.py wait` refuses it. The digest is the sha256 of the body lines joined with newlines.
            $headerKinds = @('rev', 'dir', 'tree', 'body')
            $kinds = @($scanLines | ForEach-Object { ($_ -split "`t")[0] })
            $absent = @($headerKinds | Where-Object { $kinds -cnotcontains $_ })
            if ($absent.Count -gt 0) { throw "the collection scan $scanFile has no $($absent -join ', ') line, so it was not made by ci-collections-scan.py - make it again with ci-collections-scan.py, or drop -CollectionScanDir for a local run" }
            if ((@($kinds | Select-Object -First 4) -join ',') -cne ($headerKinds -join ',')) { throw "the collection scan $scanFile does not start with the rev, dir, tree and body lines in that order, so it was not made by ci-collections-scan.py - make it again with ci-collections-scan.py, or drop -CollectionScanDir for a local run" }
            for ($i = 4; $i -lt $kinds.Count; $i++) {
                if ($headerKinds -ccontains $kinds[$i]) { throw "the collection scan $scanFile line $($i + 1) is a second $($kinds[$i]) line, so it was not made by ci-collections-scan.py - make it again with ci-collections-scan.py, or drop -CollectionScanDir for a local run" }
            }
            $bodyRows = @($scanLines | Select-Object -Skip 4)
            $bodyFields = @($scanLines[3] -split "`t")
            if ($bodyFields[1] -cne "$($bodyRows.Count)") { throw "the collection scan $scanFile is truncated: its body line counts $($bodyFields[1]) rows but $($bodyRows.Count) follow, so it was cut or edited - make it again with ci-collections-scan.py, or drop -CollectionScanDir for a local run" }
            $sha = [System.Security.Cryptography.SHA256]::Create()
            $bodyDigest = -join ($sha.ComputeHash([System.Text.Encoding]::UTF8.GetBytes(($bodyRows -join "`n"))) | ForEach-Object { $_.ToString('x2') })
            if ($bodyFields[2] -cne $bodyDigest) { throw "the collection scan $scanFile does not match its digest: its rows hash to $bodyDigest but its body line says $($bodyFields[2]), so it was edited - make it again with ci-collections-scan.py, or drop -CollectionScanDir for a local run" }
            # #10650: a scan with no `use` or `serial` line, or one made from another commit, would put classes in the main process
            # beside classes they must not run beside. A hosted leg checks out the build job's sha, so only a local run can differ.
            if (-not @($scanLines | Where-Object { $_ -like "use`t*" -or $_ -like "serial`t*" })) { throw "the collection scan $scanFile has no use or serial line, so it is empty or damaged - make it again with ci-collections-scan.py, or drop -CollectionScanDir for a local run" }
            $scanRev = @($scanLines | Where-Object { $_ -like "rev`t*" } | Select-Object -First 1)
            $scanSha = if ($scanRev) { ($scanRev[0] -split "`t")[1] } else { '(no rev line)' }
            $legSha = (git -C $scripts rev-parse HEAD 2>&1 | Out-String).Trim()
            if ($LASTEXITCODE -ne 0) { throw "git rev-parse HEAD failed in $scripts, so the leg cannot check the collection scan's commit: $legSha" }
            if ($scanSha -ne $legSha) { throw "the collection scan $scanFile was made from commit $scanSha but this leg is at commit $legSha - drop -CollectionScanDir for a local run" }
            # #10655: the commit does not see an uncommitted edit to a [Collection] attribute, or a scan of the other suite's folder.
            # The scan's own helper computes this folder's two lines, so both sides hash the same git output.
            $scanDirLine = @($scanLines | Where-Object { $_ -like "dir`t*" } | Select-Object -First 1)
            $scanDir = if ($scanDirLine) { ($scanDirLine[0] -split "`t")[1] } else { '(no dir line)' }
            if ($scanDir -cne $dir) { throw "the collection scan $scanFile read the tests folder '$scanDir' but this leg's $suite suite is '$dir' - make it again with ci-collections-scan.py start $suite $dir, or drop -CollectionScanDir for a local run" }
            $repoRoot = (git -C $scripts rev-parse --show-toplevel 2>&1 | Out-String).Trim()
            if ($LASTEXITCODE -ne 0) { throw "git rev-parse --show-toplevel failed in $scripts, so the leg cannot find $dir to check the collection scan's uncommitted state: $repoRoot" }
            $ownLines = @(python -I (Join-Path $scripts 'ci-collections-scan.py') fingerprint (Join-Path $repoRoot $dir) 2>&1 | ForEach-Object { "$_" })
            if ($LASTEXITCODE -ne 0) { throw "ci-collections-scan.py fingerprint failed for $dir, so the leg cannot check the collection scan's uncommitted state: $($ownLines -join ' ')" }
            $ownTree = @($ownLines | Where-Object { $_ -like "tree`t*" } | Select-Object -First 1)
            $scanTreeLine = @($scanLines | Where-Object { $_ -like "tree`t*" } | Select-Object -First 1)
            $scanTree = if ($scanTreeLine) { ($scanTreeLine[0] -split "`t")[1] } else { '(no tree line)' }
            if (-not $ownTree -or $scanTree -cne ($ownTree[0] -split "`t")[1]) { throw "the collection scan $scanFile was made with other uncommitted changes to $dir than this leg has (its tree is $scanTree, this leg's is $(if ($ownTree) { ($ownTree[0] -split "`t")[1] } else { 'missing' })) - drop -CollectionScanDir for a local run" }
            $script:collectionScan[$suite] = $scanLines
        }
        else {
            # #10667: a folder with no test sources (a reused build with the checkout's .cs files gone) scans to zero rows, the same as a
            # tree whose classes sit in no collection, and every class would run in Main beside classes it must not. The two are told apart
            # here: a folder with sources and no rows is a real answer, a folder with no sources is not.
            $sourceCount = @(python -I (Join-Path $scripts 'ci-collections-scan.py') sources $dir 2>&1 | ForEach-Object { "$_" })
            if ($LASTEXITCODE -ne 0) { throw "ci-collections-scan.py sources failed for $dir : $($sourceCount -join ' ')" }
            if ("$($sourceCount[-1])" -notmatch '^\d+$') { throw "ci-collections-scan.py sources printed no count for $dir : $($sourceCount -join ' ')" }
            if ([int]"$($sourceCount[-1])" -eq 0) { throw "the $suite tests folder '$dir' holds no test sources (no .cs file outside bin and obj under $((Get-Location).Path)), so a collection scan of it would be empty and put every collection-only class in Main - run from the repository root, or pass -CollectionScanDir" }
            $script:collectionScan[$suite] = @(python -I (Join-Path $scripts 'darling-shard-pack.py') collections --tests-dir $dir)
            if ($LASTEXITCODE -ne 0) { throw "darling-shard-pack.py collections failed for $dir with exit code $LASTEXITCODE" }
        }
        Write-SetupPhase "$suite collection scan read and check" $scanWatch
    }
    $lines = $script:collectionScan[$suite]
    $uses = @{}
    $serial = [System.Collections.Generic.HashSet[string]]::new([System.StringComparer]::Ordinal)
    foreach ($line in $lines) {
        $f = @($line -split "`t")
        if ($f.Count -eq 3 -and $f[0] -eq 'use') {
            if (-not $uses.ContainsKey($f[1])) { $uses[$f[1]] = [System.Collections.Generic.List[string]]::new() }
            $uses[$f[1]].Add($f[2])
        }
        elseif ($f.Count -eq 2 -and $f[0] -eq 'serial') { [void]$serial.Add($f[1]) }
    }
    $sort = $serialSort[$suite]
    foreach ($name in $serial) {
        if (-not $sort.ContainsKey($name)) { Write-Host "::warning title=Serial collection not sorted (#10541)::$suite collection '$name' is declared DisableParallelization but is not in run-ci-leg.ps1's `$serialSort, so its classes run as M (alone, at the end of the leg)" }
    }
    $rank = @{ main = 0; P = 1; M = 2 }
    $parts = @{ main = [System.Collections.Generic.List[string]]::new(); P = [System.Collections.Generic.List[string]]::new(); M = [System.Collections.Generic.List[string]]::new() }
    foreach ($c in $classes) {
        $kind = 'main'
        $key = ($c -split '[.+/]')[-1]
        if ($uses.ContainsKey($key)) {
            foreach ($col in $uses[$key]) {
                $k = if ($col.StartsWith('?')) { 'M' } elseif ($sort.ContainsKey($col)) { $sort[$col] } elseif ($serial.Contains($col)) { 'M' } else { 'main' }
                if ($rank[$k] -gt $rank[$kind]) { $kind = $k }
            }
        }
        $byName = $classSort[$suite][$key]
        if ($byName -and $rank[$byName] -gt $rank[$kind]) { $kind = $byName }
        $parts[$kind].Add($c)
    }
    return [pscustomobject]@{ Main = $parts.main.ToArray(); P = $parts.P.ToArray(); M = $parts.M.ToArray() }
}

function Write-Parts([string] $title, $split) {
    Write-Host "::group::$title - main $($split.Main.Count), P $($split.P.Count), M $($split.M.Count) classes"
    foreach ($c in $split.P) { Write-Host "  P  $c" }
    foreach ($c in $split.M) { Write-Host "  M  $c" }
    Write-Host '::endgroup::'
}

# ---- #10859: the plan job's cut of every leg --------------------------------------------------------------------------
# Every leg used to read the test sources, pack and split the same classes again (about 20 s of a leg's setup, the same answer on
# every leg). The plan job runs this script once as `-DryRun -AllLegs -WriteLegPlan FILE`, from the weights tables and the class
# lists, beside the build, and each leg reads its own part with -LegPlanFile. The file names, for each suite, the classes every leg
# runs (the packer's cut) and the simple names of the classes that run in the P and M processes (Split-Slice's answer for every
# class a collection scan or $classSort names). A leg still lists the built assemblies, so a class the file does not know
# (new since the tables were made, or a Stage=Guard class a dry run cannot list) is placed by the packer's own hash cut
# (the first four SHA-256 bytes read as a little-endian uint32, modulo the leg count, hash_shard in darling-shard-pack.py) and
# takes its part from the same two key sets. Every leg derives the same owner for every class from the same file, so each class
# runs on exactly one leg.
function Get-TextDigest([string] $text) {
    return -join ([System.Security.Cryptography.SHA256]::HashData([System.Text.Encoding]::UTF8.GetBytes($text)) | ForEach-Object { $_.ToString('x2') })
}
function Get-NameHashShard([string] $name, [int] $shards) {
    $head = [System.Security.Cryptography.SHA256]::HashData([System.Text.Encoding]::UTF8.GetBytes($name))[0..3] -as [byte[]]
    return [int]([System.Buffers.Binary.BinaryPrimitives]::ReadUInt32LittleEndian($head) % [uint32]$shards)
}
function Get-HeadSha {
    $sha = (git -C $scripts rev-parse HEAD 2>&1 | Out-String).Trim()
    if ($LASTEXITCODE -ne 0) { throw "git rev-parse HEAD failed in $scripts, so the leg plan's commit cannot be checked: $sha" }
    return $sha
}
function Get-LegPlanListDigest([string] $suite) {
    return Get-TextDigest $(if ($suite -eq 'darling') { $OnlyDarlingClasses } else { $OnlyLiteClasses })
}

# The plan job's side: the collected per-leg slices of a dry run of every leg, written once at the end.
function Write-LegPlanFile([string] $path, $planLegs, $planHeaders) {
    $doc = [ordered]@{ format = 1; sha = (Get-HeadSha); areas = $Areas; legCount = $LegCount }
    foreach ($suite in 'darling', 'lite') {
        if (-not $planLegs.ContainsKey($suite)) { continue }
        # Loading the scan first: a suite whose slices were all empty has not read it yet.
        $null = Split-Slice @() $suite
        $keys = @(@($script:collectionScan[$suite] | ForEach-Object { $f = @($_ -split "`t"); if ($f.Count -eq 3 -and $f[0] -eq 'use') { $f[1] } }) + @($classSort[$suite].Keys) | Select-Object -Unique)
        $split = Split-Slice ([string[]]$keys) $suite
        $doc[$suite] = [ordered]@{ header = $planHeaders[$suite]; listDigest = (Get-LegPlanListDigest $suite); legs = $planLegs[$suite]; p = [string[]]$split.P; m = [string[]]$split.M }
    }
    $dir = Split-Path -Parent $path
    if ($dir) { New-Item -ItemType Directory -Force -Path $dir | Out-Null }
    $partial = "$path.partial"
    [System.IO.File]::WriteAllText($partial, ($doc | ConvertTo-Json -Depth 6 -Compress), [System.Text.UTF8Encoding]::new($false))
    Move-Item -LiteralPath $partial -Destination $path -Force
    Write-Host "leg plan (#10859): wrote $path for $LegCount legs, areas $Areas"
}

# The leg's side. $null for a file that is not there (the leg cuts here, as before). A file for another commit, area, leg count or
# class list throws: it would hand this leg a cut made from other inputs than the other legs'.
function Read-LegPlan([string] $path) {
    if (-not (Test-Path -LiteralPath $path)) {
        Write-Host "leg plan (#10859): $path does not exist, so this leg cuts its own slices"
        return $null
    }
    $plan = Get-Content -Raw -LiteralPath $path -Encoding UTF8 | ConvertFrom-Json
    if ($plan.format -ne 1) { throw "the leg plan $path has format $($plan.format), this script reads format 1" }
    $legSha = Get-HeadSha
    if ($plan.sha -cne $legSha) { throw "the leg plan $path was made at commit $($plan.sha) but this leg is at commit $legSha" }
    if ($plan.areas -cne $Areas) { throw "the leg plan $path was made for areas '$($plan.areas)' but this leg runs areas '$Areas'" }
    if ([int]$plan.legCount -ne $LegCount) { throw "the leg plan $path cuts $($plan.legCount) legs but this leg is one of $LegCount" }
    foreach ($suite in 'darling', 'lite') {
        $runs = if ($suite -eq 'darling') { $runDarling } else { $runLite }
        if (-not $runs) { continue }
        $entry = $plan.$suite
        if (-not $entry) { throw "the leg plan $path has no $suite cut but this leg runs $suite classes" }
        if ($entry.listDigest -cne (Get-LegPlanListDigest $suite)) { throw "the leg plan $path was made from another $suite class list than this leg's" }
    }
    return $plan
}

# This leg's slice and parts of the plan, over the classes the built assemblies list. #10889: $suites says which suite's part is read, a
# leg reads Lite in stage L and Darling in stage D.
function Use-LegPlan($plan, [string[]] $darling, [string[]] $lite, [int] $shard, [string[]] $suites = @('darling', 'lite')) {
    $result = @{ darling = $null; lite = $null }
    foreach ($suite in $suites) {
        $runs = if ($suite -eq 'darling') { $runDarling } else { $runLite }
        if (-not $runs) { continue }
        $classes = if ($suite -eq 'darling') { $darling } else { $lite }
        if ($classes.Count -eq 0) { throw "$suite leg-$Leg has no classes to cut" }
        $entry = $plan.$suite
        $owner = [System.Collections.Generic.Dictionary[string, int]]::new([System.StringComparer]::Ordinal)
        for ($k = 0; $k -lt $LegCount; $k++) { foreach ($c in $entry.legs[$k]) { $owner[$c] = $k } }
        $pKeys = [System.Collections.Generic.HashSet[string]]::new([System.StringComparer]::Ordinal)
        $mKeys = [System.Collections.Generic.HashSet[string]]::new([System.StringComparer]::Ordinal)
        foreach ($key in $entry.p) { [void]$pKeys.Add($key) }
        foreach ($key in $entry.m) { [void]$mKeys.Add($key) }
        $mine = [System.Collections.Generic.List[string]]::new()
        $unknown = 0
        foreach ($c in $classes) {
            $k = 0
            if (-not $owner.TryGetValue($c, [ref]$k)) { $k = Get-NameHashShard $c $LegCount; $unknown++ }
            if ($k -eq $shard) { $mine.Add($c) }
        }
        $mine.Sort([System.StringComparer]::Ordinal)
        $main = [System.Collections.Generic.List[string]]::new()
        $pList = [System.Collections.Generic.List[string]]::new()
        $mList = [System.Collections.Generic.List[string]]::new()
        foreach ($c in $mine) {
            $key = ($c -split '[.+/]')[-1]
            if ($mKeys.Contains($key)) { $mList.Add($c) } elseif ($pKeys.Contains($key)) { $pList.Add($c) } else { $main.Add($c) }
        }
        Write-Host "leg plan (#10859): $suite $($mine.Count) of $($classes.Count) classes are this leg's, $unknown of the $($classes.Count) are not in the plan and went by name hash"
        $result[$suite] = [pscustomobject]@{
            Slice = [pscustomobject]@{ Header = "$($entry.header) (cut once by the plan job, #10859)"; Classes = $mine.ToArray() }
            Split = [pscustomobject]@{ Main = $main.ToArray(); P = $pList.ToArray(); M = $mList.ToArray() }
        }
    }
    return $result
}

# ---- dry run: show the slices, run nothing --------------------------------------------------------------------------
if ($DryRun) {
    $darlingClasses = if ($runDarling) { Get-DarlingClasses } else { @() }
    $liteClasses = if ($runLite) { Get-LiteClasses } else { @() }
    $legs = if ($AllLegs) { 1..$LegCount } else { @($Leg) }
    $seen = @{}
    $planLegs = @{}
    $planHeaders = @{}
    $dryPlan = if ($LegPlanFile -and -not $AllLegs -and -not $isSelfTestLeg) { Read-LegPlan $LegPlanFile } else { $null }
    $planned = if ($dryPlan) { Use-LegPlan $dryPlan $darlingClasses $liteClasses ($Leg - 1) } else { $null }
    if ($WriteLegPlan) {
        foreach ($suite in 'darling', 'lite') { if ($(if ($suite -eq 'darling') { $runDarling } else { $runLite })) { $planLegs[$suite] = [System.Collections.Generic.List[object]]::new() } }
    }
    foreach ($i in $legs) {
        Write-Host "=== leg $i of $LegCount (areas $Areas) ==="
        $legSlices = if ($planned) { [pscustomobject]@{ Darling = $planned.darling.Slice; Lite = $planned.lite.Slice } } else { [pscustomobject]@{ Darling = (Get-SuiteSlice 'darling' $darlingClasses ($i - 1) "leg-$i"); Lite = (Get-SuiteSlice 'lite' $liteClasses ($i - 1) "leg-$i") } }
        if ($runDarling) {
            $s = $legSlices.Darling
            if ($WriteLegPlan) { $planLegs['darling'].Add([string[]]@($s.Classes)); $planHeaders['darling'] = $s.Header }
            Write-Slice "Darling.Tests slice, leg $i" $s $darlingClasses.Count
            if ($s.Classes.Count -eq 0) { Write-EmptySlice 'darling' ($i - 1) }
            foreach ($c in $s.Classes) { $seen["D:$c"] = 1 + [int]$seen["D:$c"] }
            if ($s.Classes.Count -gt 0) {
                $split = if ($planned) { $planned.darling.Split } else { Split-Slice $s.Classes 'darling' }
                Write-Parts "Darling.Tests parts, leg $i" $split
                Write-QuarantineVerdicts 'darling' $split
            }
        }
        if ($runLite) {
            $s = $legSlices.Lite
            if ($WriteLegPlan) { $planLegs['lite'].Add([string[]]@($s.Classes)); $planHeaders['lite'] = $s.Header }
            Write-Slice "Lite.Tests slice, leg $i" $s $liteClasses.Count
            if ($s.Classes.Count -eq 0) { Write-EmptySlice 'lite' ($i - 1) }
            foreach ($c in $s.Classes) { $seen["L:$c"] = 1 + [int]$seen["L:$c"] }
            if ($s.Classes.Count -gt 0) {
                $split = if ($planned) { $planned.lite.Split } else { Split-Slice $s.Classes 'lite' }
                Write-Parts "Lite.Tests parts, leg $i (main and P share one process)" $split
                Write-QuarantineVerdicts 'lite' $split
            }
        }
        if ($i -eq 1 -and $runDarling -and $Areas -notin 'lite', 'classes' -and -not $NoTreeGuards) { Write-Host 'leg 1 would also run the whole-tree guards (no DARLING_TEST_PG*)' }
    }
    if ($AllLegs) {
        $expected = $darlingClasses.Count * [int]$runDarling + $liteClasses.Count * [int]$runLite
        $dupes = @($seen.GetEnumerator() | Where-Object { $_.Value -ne 1 })
        Write-Host "partition check: $($seen.Count) distinct classes in the slices, $expected expected, $($dupes.Count) in more than one slice"
        if ($dupes.Count -gt 0 -or $seen.Count -ne $expected) { exit 1 }
    }
    if ($WriteLegPlan) { Write-LegPlanFile $WriteLegPlan $planLegs $planHeaders }
    Write-Host 'dry run: no test ran'
    exit 0
}

# ---- a real leg -----------------------------------------------------------------------------------------------------
$failed = [System.Collections.Generic.List[string]]::new()
$shard = $Leg - 1
New-Item -ItemType Directory -Force -Path TestResults | Out-Null
Write-Host "leg $Leg of ${LegCount}: areas $Areas, shard $shard"

# #8190: every test host this leg starts inherits the crash-dump variables, so one that dies with a native fault leaves a
# minidump under TestResults/crash-dumps for the workflow to upload. The shard script marks its own chunks; the Lite loop below marks its.
. (Join-Path $scripts 'crash-dumps.ps1')
Enable-CrashDumps

# The slices and their parts come first in each stage, so a log that dies early still names what the leg was to run. Each part's class
# list is handed to its process as it is (the shard script lists nothing and cuts nothing with -ShardCount 1, #7098).
$setupWatch = [System.Diagnostics.Stopwatch]::StartNew()
if ($StartPostgres) { Start-PostgresBeside }
$darlingClasses = @()
$liteClasses = @()
$darlingSlice = $null
$darlingSplit = $null
$liteSlice = $null
$liteSplit = $null

# #10400 the CI quarantine: the plan decided once which live entries of .github/ci-quarantine.txt this run honors. A pull request
# leaves them out (-method- arguments below). A dev run runs them, and a shard that failed only on them does not fail the leg
# (quarantine-leg.ps1). Without a decision nothing is left out and nothing is tolerated. The decision is $quarantineFile, saved in
# the run's folder above.
. (Join-Path $scripts 'quarantine-leg.ps1')

# Runs one piece without letting its failure (a throw or a non-zero exit) skip the pieces after it.
function Invoke-Piece([string] $name, [scriptblock] $body) {
    Write-Host "::group::$name"
    try {
        $global:LASTEXITCODE = 0
        & $body
        if ($LASTEXITCODE -ne 0) { $failed.Add("$name (exit $LASTEXITCODE)"); Write-Host "$name failed with exit code $LASTEXITCODE" }
    }
    catch {
        $failed.Add("$name ($($_.Exception.Message))")
        Write-Host "::error title=$name::$($_.Exception.Message)"
    }
    Write-Host '::endgroup::'
}

# ---- the leg's test processes (#10541) ------------------------------------------------------------------------------
# Each part is one test process (one per chunk), started from a thread job of this script, so its output streams back here
# with the part as a prefix. A Darling part runs the shard script with -ShardCount 1 (no listing, no cut, files named by the
# part), a Lite part runs the chunk loop below. The job prints its exit status as its last line.
$partBody = {
    param($spec)
    $ErrorActionPreference = 'Stop'
    $PSNativeCommandUseErrorActionPreference = $false
    try {
        Set-Location -LiteralPath $spec.Root
        & {
            $global:LASTEXITCODE = 0
            if ($spec.Suite -eq 'darling') {
                $shardParams = @{ Shard = $spec.Tag; ShardCount = 1; ClassList = $spec.Classes; ResultPrefix = $spec.ResultPrefix; RunAttempt = $spec.RunAttempt }
                if ($spec.QuarantineFile) { $shardParams.QuarantineFile = $spec.QuarantineFile }
                & (Join-Path $spec.Scripts 'run-darling-pg-shard.ps1') @shardParams
                "##part-exit $LASTEXITCODE"
                return
            }
            . (Join-Path $spec.Scripts 'crash-dumps.ps1')
            . (Join-Path $spec.Scripts 'quarantine-leg.ps1')
            $tag = $spec.Tag
            # One runner invocation per chunk, under the 32,767-character command-line cap (#5100): see run-lite-shard.ps1.
            $argBudget = 30000
            $chunks = [System.Collections.Generic.List[string[]]]::new()
            $current = [System.Collections.Generic.List[string]]::new()
            $length = 0
            foreach ($class in $spec.Classes) {
                $cost = '-class'.Length + 1 + $class.Length + 1
                if ($current.Count -gt 0 -and ($length + $cost) -gt $argBudget) { $chunks.Add($current.ToArray()); $current = [System.Collections.Generic.List[string]]::new(); $length = 0 }
                $current.Add($class)
                $length += $cost
            }
            if ($current.Count -gt 0) { $chunks.Add($current.ToArray()) }
            $quarantineArgs = @(Get-QuarantineArgs $spec.QuarantineFile 'lite')
            $failedChunks = 0
            $failedNumbers = [System.Collections.Generic.List[string]]::new()
            $n = 0
            foreach ($chunk in $chunks) {
                $n++
                $chunkArgs = foreach ($class in $chunk) { '-class'; $class }
                Write-Host "lite shard $tag chunk $n of $($chunks.Count): $($chunk.Count) classes"
                & $spec.Exe @chunkArgs @quarantineArgs -xml "TestResults/lite-timing-$tag-$n-a$($spec.RunAttempt).xml" -longRunning 300 | Tee-Object -FilePath "TestResults/lite-runner-$tag.log" -Append
                if ($LASTEXITCODE -ne 0) { $failedChunks++; $failedNumbers.Add("${n}:$LASTEXITCODE"); Write-Host "lite shard $tag chunk $n failed with exit code $LASTEXITCODE" }
                Write-CrashMarker "lite shard $tag chunk $n" $LASTEXITCODE
            }
            if ($failedChunks -gt 0 -and (Resolve-QuarantinedFailure $spec.QuarantineFile 'lite' "TestResults/lite-runner-$tag.log" $chunks.Count $failedNumbers.ToArray())) { $failedChunks = 0 }
            "##part-exit $(if ($failedChunks -gt 0) { 1 } else { 0 })"
        } *>&1 | ForEach-Object { "$_" }
    }
    catch {
        "##part-error $($_.Exception.Message)"
        '##part-exit 1'
    }
}

function New-PartSpec([string] $suite, [string] $part, [string[]] $classes, [string] $title) {
    return @{
        Suite = $suite; Tag = "$shard-$part"; Classes = @($classes); Title = $title
        Root = (Get-Location).Path; Scripts = $scripts; Exe = $(if ($suite -eq 'darling') { $darlingExe } else { $liteExe })
        ResultPrefix = $ResultPrefix; RunAttempt = $RunAttempt; QuarantineFile = $quarantineFile
    }
}

function Receive-PartOutput($run) {
    $partErrors = $null
    $lines = @(Receive-Job -Job $run.Job -ErrorAction SilentlyContinue -ErrorVariable partErrors)
    $prefix = "[$($run.Spec.Suite) $($run.Spec.Tag)]"
    foreach ($line in $lines) {
        $text = "$line"
        if ($text -match '^##part-exit (-?\d+)\s*$') { $run.Exit = [int]$Matches[1]; continue }
        # A workflow command (::error, ::group) only works at the start of a line.
        if ($text.StartsWith('::')) { Write-Host $text } else { Write-Host "$prefix $text" }
    }
    foreach ($e in @($partErrors)) { if ($e) { Write-Host "$prefix error: $e" } }
}

# The tests a part's own xml reports counted: a process that was given classes and ran none fails the leg.
function Get-ReportedTestCount($spec) {
    $total = 0
    foreach ($file in @(Get-ChildItem -LiteralPath TestResults -File -Filter "$($spec.Suite)-timing-$($spec.Tag)-*-a$($spec.RunAttempt).xml")) {
        try {
            $xml = [xml](Get-Content -Raw -LiteralPath $file.FullName)
            foreach ($assembly in $xml.SelectNodes('//assembly')) { $total += [int]$assembly.GetAttribute('total') }
        }
        catch { Write-Host "$($file.Name) could not be read: $($_.Exception.Message)" }
    }
    return $total
}

# Starts the given parts at once. A part given no class starts no process. Returns the started group for Wait-Parts, $null when no part
# had a class. #10889: starting and waiting are two calls because a leg starts its Lite processes (stage L) before the Darling ones
# (stage D) and waits for all of them together.
function Start-Parts([string] $phase, [object[]] $specs) {
    $specs = @($specs | Where-Object { $_ -and $_.Classes.Count -gt 0 })
    if ($specs.Count -eq 0) { return $null }
    # #10662: a rerun in the same checkout keeps the leg's tags and attempt, so a part's files from an earlier run would be read as
    # this run's: an extra chunk's timing xml counted as its tests (a run with more chunks, or a chunk that writes no file this time),
    # and the appended runner log judged by the quarantine verdict. They go before the part starts.
    foreach ($spec in $specs) {
        Assert-RunAttempt $spec.RunAttempt
        $old = @(Get-ChildItem -LiteralPath TestResults -File -Filter "$($spec.Suite)-timing-$($spec.Tag)-*-a$($spec.RunAttempt).xml" -ErrorAction SilentlyContinue)
        $old += @(Get-ChildItem -LiteralPath TestResults -File -Filter "$($spec.Suite)-runner-$($spec.Tag).log" -ErrorAction SilentlyContinue)
        foreach ($file in $old) { Remove-Item -LiteralPath $file.FullName -Force }
    }
    Write-Host "== $phase, $($specs.Count) test process(es) at once: $(($specs | ForEach-Object { "$($_.Suite) $($_.Tag) ($($_.Classes.Count) classes)" }) -join ', ')"
    $phaseStart = Get-Date
    $runs = @(foreach ($spec in $specs) {
            [pscustomobject]@{ Spec = $spec; Job = (Start-ThreadJob -ScriptBlock $partBody -ArgumentList $spec -Name "$($spec.Suite)-$($spec.Tag)"); Exit = $null; Started = Get-Date; Seconds = $null }
        })
    return [pscustomobject]@{ Phase = $phase; Runs = $runs; Start = $phaseStart }
}

# Waits for every process of the started groups and judges each one.
function Wait-Parts([object[]] $groups) {
    $groups = @($groups | Where-Object { $_ })
    if ($groups.Count -eq 0) { return }
    $runs = @($groups | ForEach-Object { $_.Runs })
    while ($true) {
        foreach ($run in $runs) {
            Receive-PartOutput $run
            if ($null -eq $run.Seconds -and $run.Job.State -notin 'NotStarted', 'Running') {
                $run.Seconds = ((Get-Date) - $run.Started).TotalSeconds
                Write-Host "== $($run.Spec.Suite) $($run.Spec.Tag) ended after $([math]::Round($run.Seconds)) s"
            }
        }
        $open = @($runs | Where-Object { $null -eq $_.Seconds })
        if ($open.Count -eq 0) { break }
        Wait-Job -Job @($open.Job) -Any -Timeout 10 | Out-Null
    }
    foreach ($run in $runs) {
        Receive-PartOutput $run
        Remove-Job -Job $run.Job -Force
        $name = "$($run.Spec.Title) ($($run.Spec.Classes.Count) classes)"
        $tests = Get-ReportedTestCount $run.Spec
        if ($null -eq $run.Exit) { $failed.Add("$name (ended with no exit status, job $($run.Job.State))") }
        elseif ($run.Exit -ne 0) { $failed.Add("$name (exit $($run.Exit))") }
        elseif ($tests -eq 0 -and (Test-QuarantineEmptiedPart $run.Spec)) { Write-Host "== $($run.Spec.Suite) $($run.Spec.Tag): no test, because the CI quarantine leaves out every test of its classes" }
        elseif ($tests -eq 0) { $failed.Add("$name (was given classes and reported no test)") }
        Write-Host "== $($run.Spec.Suite) $($run.Spec.Tag): $tests tests, $([math]::Round($run.Seconds)) s, exit $($run.Exit)"
    }
    foreach ($group in $groups) { Write-Host "== $($group.Phase) took $([math]::Round(((Get-Date) - $group.Start).TotalSeconds)) s" }
}

# Runs the given parts at once and waits for every one of them.
function Invoke-Parts([string] $phase, [object[]] $specs) { Wait-Parts @(Start-Parts $phase $specs) }

# #10889: the leg gets the Darling build here. A leg starts after the plan and the Lite build, and the Darling build is the run's
# artifact: wait-darling-build.ps1 waits for the Darling build job and its artifact (ci-test-build-darling), downloads it, checks its
# SHA-256 against the artifact's digest, unpacks it and checks the origin file and the required files. It prints the Lite processes'
# output while it waits (-OnPoll). With the build output already in place (a local run, a re-run in the same checkout) nothing is
# fetched. With no output and no run to fetch it from, Get-DarlingClasses fails the leg with its usual message. A failed wait throws: the
# stage D handler below fails the leg after the Lite processes ended and their M phase ran.
function Wait-DarlingBuild {
    if (-not $runDarling) { return }
    if (Test-Path -LiteralPath $darlingDll) { Write-Host 'Darling build (#10889): the build output is in place, nothing to fetch'; return }
    if (-not $env:GH_TOKEN -or -not $env:RUN_ID) { Write-Host 'Darling build (#10889): no build output, and GH_TOKEN and RUN_ID are not both set, so there is nothing to fetch it from'; return }
    $global:LASTEXITCODE = 0
    & (Join-Path $scripts 'wait-darling-build.ps1') -Root (Get-Location).Path -OnPoll { if ($liteStarted) { foreach ($run in $liteStarted.Runs) { Receive-PartOutput $run } } }
    if ($LASTEXITCODE -ne 0) { throw "the Darling build was not fetched (wait-darling-build.ps1 exit $LASTEXITCODE)" }
}

# ---- the leg's two stages (#10889) ----------------------------------------------------------------------------------------
# Stage L lists Lite, takes this leg's Lite slice (the plan job's, or its own cut) and starts the Lite main and P process. Wait-DarlingBuild
# is next. Stage D lists Darling, takes its slice and starts the Darling main and P processes. Then every process is waited for and the M phases run: Darling M, then Lite M. Each suite is cut on its own
# (Get-SuiteSlice), so the Lite partition does not depend on the Darling class list.
$legPlan = $null
$stageLStart = Get-Date
$phaseWatch = [System.Diagnostics.Stopwatch]::StartNew()

# Stage L.
if ($runLite) {
    $liteClasses = @(Get-LiteClasses)
    Write-SetupPhase 'stage L: listing the Lite classes' $phaseWatch
}
# #10859: the plan job's cut, when it made one for this run. The self-test leg runs its own small lists and cuts them here.
$phaseWatch.Restart()
$legPlan = if ($LegPlanFile -and -not $isSelfTestLeg) { Read-LegPlan $LegPlanFile } else { $null }
if ($legPlan) { Write-SetupPhase 'reading the plan job''s cut' $phaseWatch }
if ($runLite) {
    $plannedLite = if ($legPlan) { Use-LegPlan $legPlan @() $liteClasses $shard @('lite') } else { $null }
    $liteSlice = if ($plannedLite) { $plannedLite.lite.Slice } else { Get-SuiteSlice 'lite' $liteClasses $shard "leg-$Leg" }
    Write-Slice "Lite.Tests slice, leg $Leg" $liteSlice $liteClasses.Count
    if ($liteSlice.Classes.Count -gt 0) {
        $phaseWatch.Restart()
        $liteSplit = if ($plannedLite) { $plannedLite.lite.Split } else { Split-Slice $liteSlice.Classes 'lite' }
        Write-SetupPhase 'splitting the Lite slice into its processes' $phaseWatch
        Write-Parts "Lite.Tests parts, leg $Leg (main and P share one process)" $liteSplit
    }
}
Write-Host "leg setup (#10625): stage L, listing, cutting and splitting the Lite classes took $([int]((Get-Date) - $stageLStart).TotalSeconds) s"

# #10625: the first test process is next, so the clusters must be up. A failed start fails the leg here.
Wait-PostgresStart

# The environment the Darling live classes read, from start-test-pg.ps1 (one place for the ports).
$testEnv = @(& (Join-Path $scripts 'start-test-pg.ps1') -Mode Env -Root (Get-Location).Path)
if ($testEnv.Count -eq 0) { throw 'start-test-pg.ps1 -Mode Env printed nothing' }

if ($runDarling) { foreach ($line in $testEnv) { $kv = $line -split '=', 2; [Environment]::SetEnvironmentVariable($kv[0], $kv[1]) } }
$litePartLabel = "Lite.Tests slice $Leg of $LegCount"
$liteStarted = $null
$liteFinal = $null
if ($null -ne $liteSlice) {
    if ($liteSlice.Classes.Count -eq 0) {
        # Any plan may hand a leg none of a suite's classes: the other legs run them all (the packer proves it, #10636).
        Write-EmptySlice 'lite' $shard
    }
    else {
        $liteStarted = Start-Parts 'concurrent phase (Lite, stage L)' @(New-PartSpec 'lite' 'main' (@($liteSplit.Main) + @($liteSplit.P)) "$litePartLabel, main and P part")
        $liteFinal = New-PartSpec 'lite' 'm' $liteSplit.M "$litePartLabel, M part"
    }
}

$darlingFinal = $null
$darlingStarted = $null
try {
    Wait-DarlingBuild

    # Whole-tree guards (leg 1): the whole Darling suite, no store, as build.yml's darling-tree-guards job ran it. They need the Darling
    # exe, so they come after Wait-DarlingBuild, with the Lite processes already running. DARLING_TEST_* is stripped from the guards'
    # own process environment only: the Lite processes read it, and a process-wide strip would take it from them.
    if ($Leg -eq 1 -and $runDarling -and $Areas -notin 'lite', 'classes' -and -not $NoTreeGuards) {
        Invoke-Piece 'Whole-tree guards' {
            $guardLog = 'TestResults/darling-runner-treeguards.log'
            $start = [System.Diagnostics.ProcessStartInfo]::new((Resolve-Path -LiteralPath $darlingExe).Path)
            foreach ($a in @('-trx', "TestResults/$ResultPrefix-treeguards.trx", '-xml', "TestResults/darling-timing-treeguards-a$RunAttempt.xml", '-longRunning', '300')) { $start.ArgumentList.Add($a) }
            $start.UseShellExecute = $false
            $start.RedirectStandardOutput = $true
            $start.WorkingDirectory = (Get-Location).Path
            foreach ($n in @($start.Environment.Keys | Where-Object { $_ -like 'DARLING_TEST_*' })) { [void]$start.Environment.Remove($n) }
            $guards = [System.Diagnostics.Process]::Start($start)
            while ($null -ne ($line = $guards.StandardOutput.ReadLine())) { Write-Host $line; Add-Content -LiteralPath $guardLog -Value $line }
            $guards.WaitForExit()
            $global:LASTEXITCODE = $guards.ExitCode
        }
    }

    # Stage D.
    $stageDStart = Get-Date
    Write-Host "stage gap (#10889): stage D started $([math]::Round(($stageDStart - $stageLStart).TotalSeconds, 1)) s after stage L started"
    $phaseWatch.Restart()
    Start-ClassListings 'darling'
    if ($runDarling) {
        $darlingClasses = @(Get-DarlingClasses)
        Write-SetupPhase 'stage D: listing the Darling classes' $phaseWatch
        if ($script:listingReport) { Write-Host "  setup phase (#10859): $($script:listingReport)" }
    }
    if ($runDarling) {
        $plannedDarling = if ($legPlan) { Use-LegPlan $legPlan $darlingClasses @() $shard @('darling') } else { $null }
        $darlingSlice = if ($plannedDarling) { $plannedDarling.darling.Slice } else { Get-SuiteSlice 'darling' $darlingClasses $shard "leg-$Leg" }
        Write-Slice "Darling.Tests slice, leg $Leg" $darlingSlice $darlingClasses.Count
        if ($darlingSlice.Classes.Count -gt 0) {
            $phaseWatch.Restart()
            $darlingSplit = if ($plannedDarling) { $plannedDarling.darling.Split } else { Split-Slice $darlingSlice.Classes 'darling' }
            Write-SetupPhase 'splitting the Darling slice into its processes' $phaseWatch
            Write-Parts "Darling.Tests parts, leg $Leg" $darlingSplit
            $darlingLabel = "Darling.Tests slice $Leg of $LegCount"
            $darlingStarted = Start-Parts 'concurrent phase (Darling, stage D)' @((New-PartSpec 'darling' 'main' $darlingSplit.Main "$darlingLabel, main part"), (New-PartSpec 'darling' 'p' $darlingSplit.P "$darlingLabel, P part"))
            $darlingFinal = New-PartSpec 'darling' 'm' $darlingSplit.M "$darlingLabel, M part"
        }
        else { Write-EmptySlice 'darling' $shard }
    }
    Write-Host "leg setup (#10625): stage D, listing, cutting and splitting the Darling classes took $([int]((Get-Date) - $stageDStart).TotalSeconds) s, setup in all $([int]$setupWatch.Elapsed.TotalSeconds) s"
}
catch {
    # #10889: a failed Darling build, a digest or origin mismatch, a failed listing: the Lite processes started above are still waited
    # for below, and the Lite M phase runs, so their results are saved. Darling's M part is dropped with the rest of Darling.
    $darlingFinal = $null
    $failed.Add("Darling.Tests not run ($($_.Exception.Message))")
    Write-Host "::error title=Darling.Tests not run::$($_.Exception.Message)"
}

Wait-Parts @($liteStarted, $darlingStarted)
# The M classes after every process above has ended, one process at a time, so each runs with nothing else on the runner: Darling M, then Lite M.
foreach ($spec in @($darlingFinal, $liteFinal)) { if ($spec) { Invoke-Parts "final phase ($($spec.Suite) M classes)" @($spec) } }

# #10970: a cleanup step after this leg failed to start pwsh (0xC0000142, often desktop heap exhausted by live processes). Say what is still
# alive while this pwsh still runs, so the next such fault shows what the leg left behind. Never changes the exit code below.
try {
    $alive = @(Get-Process)
    Write-Host "processes still alive at the end of leg $Leg of ${LegCount} (#10970): $($alive.Count) in all, top 10 names by count"
    $alive | Group-Object Name | Sort-Object Count -Descending | Select-Object -First 10 | ForEach-Object { Write-Host ("  {0,4}  {1}" -f $_.Count, $_.Name) }
}
catch { Write-Host "process listing (#10970) failed: $($_.Exception.Message)" }

if ($failed.Count -gt 0) {
    Write-Host "leg $Leg of ${LegCount} FAILED: $($failed -join '; ')"
    exit 1
}
Write-Host "leg $Leg of ${LegCount} passed"
exit 0
