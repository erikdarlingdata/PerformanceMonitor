<#
.SYNOPSIS
  Tests how the rig registry helpers treat a line they cannot parse (#10388). Exits non-zero on any failure.
.DESCRIPTION
  A machine stop during a registry rewrite left a line of NUL characters, and every read threw on it. These tests
  build a scratch registry (RIG_REGISTRY_PATH, never the real one) holding bad lines beside valid ones and check
  that the readers, rig-stop.ps1 and rig-sweep.ps1 keep working on the valid ones, report the bad ones, and leave
  no temp file behind. The end-to-end cases build a fake rig folder under an allowed root and delete it afterwards.
  Run: pwsh -NoProfile -File .claude\skills\lane-orders\tests\rig-registry-test.ps1
  -ScriptsDir points at another copy of the scripts (used to run the test against an older revision).
#>
param([string]$ScriptsDir = (Join-Path $PSScriptRoot '..'))

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$script:failures = 0
function Assert-That {
    param([bool]$Condition, [string]$What)
    if ($Condition) { Write-Host "  ok    $What" }
    else { Write-Host "  FAIL  $What"; $script:failures++ }
}

$scratch = Join-Path ([System.IO.Path]::GetTempPath()) ('rig-registry-test-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $scratch | Out-Null
$registry = Join-Path $scratch 'registry.tsv'
$env:RIG_REGISTRY_PATH = $registry
$rigFolders = @()

try {
    . (Join-Path $ScriptsDir 'rig-common.ps1')

    # Every later step writes the registry: stop before anything runs if the override did not take.
    if ($script:RigRegistryPath -ne $registry) {
        Write-Host "FAIL  RIG_REGISTRY_PATH is not honoured (registry is '$script:RigRegistryPath'). Nothing else ran."
        exit 1
    }

    $nul = [string][char]0
    $nulLine = $nul * 373
    $goodDir = 'C:\GitHub\worktrees\rig-registry-test-good\data'
    $good = ($goodDir, '4242', '55432', '2026-12-03T19:00:00Z', 'C:\GitHub\worktrees\owner') -join "`t"
    $fewFields = ('C:\GitHub\worktrees\rig-registry-test-few\data', '4242') -join "`t"
    $emptyDir = ('', '4242', '55432', '2026-12-03T19:00:00Z', 'owner') -join "`t"
    $nulDir = (('C:\GitHub\worktrees\x' + $nul + '\data'), '4242', '55432', '2026-12-03T19:00:00Z', 'owner') -join "`t"

    function Set-TestRegistry { param([string[]]$Lines) [System.IO.File]::WriteAllText($registry, (($Lines -join "`n") + "`n"), [System.Text.UTF8Encoding]::new($false)) }
    function Get-StrayFiles { @(Get-ChildItem -LiteralPath $scratch -Force | Where-Object { $_.Name -ne 'registry.tsv' }) }

    # Read-RigRegistry with its warnings captured in $w (stream 3) instead of printed.
    $w = @()
    function Read-Captured {
        $all = @(Read-RigRegistry 3>&1)
        $script:w = @($all | Where-Object { $_ -is [System.Management.Automation.WarningRecord] })
        return @($all | Where-Object { $_ -isnot [System.Management.Automation.WarningRecord] })
    }

    Write-Host 'Read-RigRegistry skips a NUL line and warns'
    Set-TestRegistry @($nulLine, $good)
    $rows = @(Read-Captured)
    Assert-That ($rows.Count -eq 1) 'one entry returned'
    Assert-That ($rows.Count -eq 1 -and $rows[0].DataDir -eq $goodDir) 'it is the valid entry'
    $warn = ($w | ForEach-Object { [string]$_ }) -join "`n"
    Assert-That ($warn -match 'line 1\b') 'the warning names line 1'
    Assert-That ($warn.Contains('\0') -and -not $warn.Contains($nul)) 'the warning shows NULs as \0 and holds no NUL'

    Write-Host 'Read-RigRegistry skips a line with too few fields'
    Set-TestRegistry @($good, $fewFields)
    $rows = @(Read-Captured)
    Assert-That ($rows.Count -eq 1 -and $rows[0].DataDir -eq $goodDir) 'only the valid entry returned'
    Assert-That ((($w | ForEach-Object { [string]$_ }) -join "`n") -match 'line 2\b') 'the warning names line 2'

    Write-Host 'Read-RigRegistry skips an empty data directory and a NUL in one'
    Set-TestRegistry @($emptyDir, $good, $nulDir)
    $rows = @(Read-Captured)
    Assert-That ($rows.Count -eq 1 -and $rows[0].DataDir -eq $goodDir) 'only the valid entry returned'
    Assert-That (@($w).Count -eq 2) 'two warnings'

    Write-Host 'A clean registry reads without a warning'
    Set-TestRegistry @($good)
    $rows = @(Read-Captured)
    Assert-That ($rows.Count -eq 1 -and @($w).Count -eq 0) 'one entry, no warning'

    Write-Host 'A registry of NULs only reads as empty and warns'
    Set-TestRegistry @($nulLine)
    $rows = @(Read-Captured)
    Assert-That ($rows.Count -eq 0 -and @($w).Count -eq 1) 'no entries, one warning'

    Write-Host 'A stale temp file is deleted by the next write'
    Set-TestRegistry @($good)
    $stale = $registry + '.1234.tmp'
    [System.IO.File]::WriteAllText($stale, 'half written')
    Update-RigRegistryPid -DataDir $goodDir -ProcessId 778
    Assert-That (-not (Test-Path -LiteralPath $stale)) 'the stale temp file is gone'
    Assert-That ([System.IO.File]::ReadAllText($registry).Contains("`t778`t")) 'the write itself happened'
    Assert-That (@(Get-StrayFiles).Count -eq 0) 'no temp file left'

    Write-Host 'Remove-RigRegistryLine and Update-RigRegistryPid work beside a NUL line, with no temp file left'
    Set-TestRegistry @($nulLine, $good, $fewFields)
    Update-RigRegistryPid -DataDir $goodDir -ProcessId 777
    $text = [System.IO.File]::ReadAllText($registry)
    Assert-That ($text.Contains("`t777`t")) 'the PID was rewritten'
    Assert-That ($text.Contains($nulLine) -and $text.Contains($fewFields)) 'both bad lines are kept as they were'
    Remove-RigRegistryLine $goodDir
    $text = [System.IO.File]::ReadAllText($registry)
    Assert-That (-not $text.Contains($goodDir)) 'the valid line was removed'
    Assert-That ($text.Contains($nulLine) -and $text.Contains($fewFields)) 'both bad lines are still there'
    Assert-That (@(Get-StrayFiles).Count -eq 0) 'no temp file left beside the registry'
    $first = [System.IO.File]::ReadAllBytes($registry)[0]
    Assert-That ($first -ne 0xEF) 'the file is utf8 without a byte order mark'

    Write-Host 'Remove-RigRegistryLine on the last line leaves an empty registry, not a missing one'
    Set-TestRegistry @($good)
    Remove-RigRegistryLine $goodDir
    Assert-That ((Test-Path -LiteralPath $registry) -and ([System.IO.File]::ReadAllText($registry).Trim().Length -eq 0)) 'the registry exists and is empty'
    Assert-That (@(Get-StrayFiles).Count -eq 0) 'no temp file left'

    # End to end: a fake rig folder under an allowed root. No postmaster runs for it, so a stop only deletes the folder
    # and drops the line.
    $allowedRoot = $script:RigAllowedRoots | Where-Object { Test-Path -LiteralPath $_ } | Select-Object -First 1
    function New-FakeRig {
        $folder = Join-Path $allowedRoot ('rig-registry-test-' + [guid]::NewGuid().ToString('N'))
        New-Item -ItemType Directory -Path (Join-Path $folder 'data') | Out-Null
        Set-Content -LiteralPath (Join-Path $folder 'data\PG_VERSION') -Value '16'
        $script:rigFolders += $folder
        return (Join-Path $folder 'data')
    }
    $pwshPath = (Get-Process -Id $PID).Path

    if (-not $allowedRoot) {
        Write-Host 'SKIP  rig-stop and rig-sweep end to end: no allowed rig root exists on this machine'
    }
    else {
        # The sweep also looks for orphan rig folders. Narrow its search to a folder of this test, so no sweep below
        # walks (or deletes) a real rig folder.
        $scanRoot = Join-Path $allowedRoot ('rig-registry-test-scan-' + [guid]::NewGuid().ToString('N'))
        New-Item -ItemType Directory -Path $scanRoot | Out-Null
        $rigFolders += $scanRoot
        $env:RIG_ORPHAN_SCAN_ROOTS = $scanRoot

        Write-Host 'rig-stop.ps1 stops the valid entry beside a NUL line'
        $dataDir = New-FakeRig
        $line = ($dataDir, '999999', '55433', '2026-12-03T19:00:00Z', 'agent') -join "`t"
        Set-TestRegistry @($nulLine, $line, $fewFields)
        $out = & $pwshPath -NoProfile -File (Join-Path $ScriptsDir 'rig-stop.ps1') -DataDir $dataDir 2>&1 | Out-String
        $code = $LASTEXITCODE
        Assert-That ($code -eq 0) "rig-stop exits 0 (got $code)"
        Assert-That ($out -match 'registry line dropped') 'it reports the registry line dropped'
        Assert-That ($out -match 'line 1\b') 'it warns about the NUL line'
        Assert-That (-not (Test-Path -LiteralPath $dataDir)) 'the fake rig data directory is gone'
        $text = [System.IO.File]::ReadAllText($registry)
        Assert-That (-not $text.Contains($dataDir) -and $text.Contains($nulLine) -and $text.Contains($fewFields)) 'the valid line is gone, the bad lines are untouched'
        Assert-That (@(Get-StrayFiles).Count -eq 0) 'no temp file left'

        Write-Host 'rig-sweep.ps1 sweeps the valid entry, drops the bad lines and counts them'
        $dataDir = New-FakeRig
        $swept = ($dataDir, '999999', '55434', '2026-12-03T19:00:00Z', 'C:\GitHub\worktrees\rig-registry-test-no-such-owner') -join "`t"
        # Outside every allowed root, so the sweep refuses it and keeps the line.
        $refusedLine = ('C:\Windows\Temp\rig-registry-test\data', '999999', '55435', '2026-12-03T19:00:00Z', 'C:\GitHub\worktrees\rig-registry-test-no-such-owner') -join "`t"
        Set-TestRegistry @($nulLine, $swept, $fewFields, $refusedLine)
        $out = & $pwshPath -NoProfile -File (Join-Path $ScriptsDir 'rig-sweep.ps1') 2>&1 | Out-String
        $code = $LASTEXITCODE
        Assert-That ($code -eq 0) "rig-sweep exits 0 (got $code)"
        Assert-That ($out -match 'malformed 2\.') 'the summary says malformed 2'
        Assert-That ($out -match 'sweep\s+.*rig-registry-test') 'the valid entry was swept'
        Assert-That (-not (Test-Path -LiteralPath $dataDir)) 'the fake rig data directory is gone'
        $lines = @([System.IO.File]::ReadAllLines($registry) | Where-Object { $_.Trim().Length -gt 0 })
        Assert-That ($lines.Count -eq 1 -and $lines[0] -eq $refusedLine) 'only the refused line is left in the registry'
        Assert-That (@(Get-StrayFiles).Count -eq 0) 'no temp file left'

        Write-Host 'A registry of NULs only: rig-stop and rig-sweep report it and finish'
        Set-TestRegistry @($nulLine)
        $dataDir = New-FakeRig
        $out = & $pwshPath -NoProfile -File (Join-Path $ScriptsDir 'rig-stop.ps1') -DataDir $dataDir 2>&1 | Out-String
        $code = $LASTEXITCODE
        Assert-That ($code -eq 0 -and $out -match 'unregistered') "rig-stop exits 0 and says the rig was unregistered (got $code)"
        Assert-That ($out -match 'line 1\b') 'rig-stop warns about the NUL line'
        Assert-That (-not (Test-Path -LiteralPath $dataDir)) 'the fake rig data directory is gone'
        Set-TestRegistry @($nulLine)
        $out = & $pwshPath -NoProfile -File (Join-Path $ScriptsDir 'rig-sweep.ps1') 2>&1 | Out-String
        $code = $LASTEXITCODE
        Assert-That ($code -eq 0) "rig-sweep exits 0 (got $code)"
        # The unregistered-postmaster check runs after every registry step, and its count is in the summary.
        Assert-That ($out -match 'Summary: .*unregistered \d+, .*malformed 1\.') 'the summary, written after the unregistered postgres.exe check, says malformed 1'
        $lines = @([System.IO.File]::ReadAllLines($registry) | Where-Object { $_.Trim().Length -gt 0 })
        Assert-That ($lines.Count -eq 0) 'the sweep dropped the NUL line'

        # Orphan rig folders (#10388): a folder whose registry line was lost. Fake folders only, all inside the scan root
        # of this test (or, for the outside case, a scratch folder that is under no allowed root).
        function New-FakeOrphan {
            param([string]$Parent, [switch]$Old)
            $folder = Join-Path $Parent ('orphan-' + [guid]::NewGuid().ToString('N'))
            New-Item -ItemType Directory -Path (Join-Path $folder 'data\base') | Out-Null
            Set-Content -LiteralPath (Join-Path $folder 'data\PG_VERSION') -Value '16'
            Set-Content -LiteralPath (Join-Path $folder 'data\base\1') -Value 'x'
            Set-Content -LiteralPath (Join-Path $folder 'pg.log') -Value 'log'
            if ($Old) {
                $when = [DateTime]::UtcNow.AddHours(-3)
                foreach ($i in @(Get-ChildItem -LiteralPath $folder -Recurse -Force)) { $i.LastWriteTimeUtc = $when }
                (Get-Item -LiteralPath $folder).LastWriteTimeUtc = $when
            }
            return $folder
        }
        $outsideRoot = Join-Path $scratch 'outside'
        New-Item -ItemType Directory -Path $outsideRoot | Out-Null
        $outsideCheck = Get-RigPathRefusal (Join-Path $outsideRoot 'x\data')

        Write-Host 'Find-RigOrphanFolders keeps a folder a registry line names and a folder with a running postmaster'
        $script:RigOrphanScanRoots = @($scanRoot + '\')
        $registeredFolder = New-FakeOrphan -Parent $scanRoot -Old
        $runningFolder = New-FakeOrphan -Parent $scanRoot -Old
        $orphanFolder = New-FakeOrphan -Parent $scanRoot -Old
        $deepFolder = New-FakeOrphan -Parent (New-Item -ItemType Directory -Path (Join-Path $scanRoot 'level1')).FullName -Old
        $regLine = ((Join-Path $registeredFolder 'data'), '999999', '55436', '2026-12-03T19:00:00Z', 'agent') -join "`t"
        Set-TestRegistry @($nulLine, $regLine)
        $fakePostmaster = [pscustomobject]@{ ProcessId = 1; DataDir = ConvertTo-RigPath (Join-Path $runningFolder 'data'); CommandLine = ''; Children = 0 }
        $found = @()
        if (Get-Command Find-RigOrphanFolders -ErrorAction SilentlyContinue) {
            $found = @(Find-RigOrphanFolders -Postmasters @($fakePostmaster) 3>$null | ForEach-Object { $_.Folder })
        }
        else { Assert-That $false 'Find-RigOrphanFolders exists in these scripts' }
        Assert-That ($found -contains $orphanFolder) 'the folder with no line and no postmaster is an orphan'
        Assert-That ($found -contains $deepFolder) 'an orphan two levels under the scan root is found'
        Assert-That ($found -notcontains $registeredFolder) 'the folder a registry line names is not an orphan'
        Assert-That ($found -notcontains $runningFolder) 'the folder a postmaster runs on is not an orphan'
        Remove-Item -LiteralPath $deepFolder -Recurse -Force
        Remove-Item -LiteralPath (Split-Path -Parent $deepFolder) -Force
        Remove-Item -LiteralPath $registeredFolder, $runningFolder -Recurse -Force

        if ($outsideCheck) {
            Write-Host 'rig-sweep.ps1 deletes an old orphan folder and keeps a fresh one and one outside the allowed roots'
            $oldOrphan = $orphanFolder
            $freshOrphan = New-FakeOrphan -Parent $scanRoot
            $outsideOrphan = New-FakeOrphan -Parent $outsideRoot -Old
            $env:RIG_ORPHAN_SCAN_ROOTS = "$scanRoot;$outsideRoot"
            Set-TestRegistry @($nulLine)
            $out = & $pwshPath -NoProfile -File (Join-Path $ScriptsDir 'rig-sweep.ps1') 2>&1 | Out-String
            $code = $LASTEXITCODE
            Assert-That ($code -eq 0) "rig-sweep exits 0 (got $code)"
            Assert-That (-not (Test-Path -LiteralPath $oldOrphan)) 'the old orphan folder is deleted'
            Assert-That ($out -match 'orphan\s+.*orphan-') 'the sweep reports the orphan it deleted'
            Assert-That (Test-Path -LiteralPath (Join-Path $freshOrphan 'data\PG_VERSION')) 'the fresh folder (files under 2 hours old) is kept'
            Assert-That (Test-Path -LiteralPath (Join-Path $outsideOrphan 'data\PG_VERSION')) 'the folder outside the allowed roots is not touched'
            Assert-That ($out -match 'REFUSED\s+.*outside') 'the sweep reports the outside folder as refused'
            Assert-That ($out -match 'Summary: .*refused 1, .*orphaned 1, shells 0, shells kept 0, malformed 1\.') 'the summary says orphaned 1, shells 0, shells kept 0, refused 1, malformed 1'
            Assert-That (@(Get-StrayFiles | Where-Object { $_.Name -ne 'outside' }).Count -eq 0) 'no temp file left'
            $env:RIG_ORPHAN_SCAN_ROOTS = $scanRoot
        }
        else {
            Write-Host "SKIP  the outside-the-allowed-roots case: the scratch folder '$outsideRoot' is under an allowed root"
        }

        # The locked re-check also reads data\postmaster.pid (a cluster started with a relative -D passes the command line
        # check) and keeps the folder only when that PID is a live postgres. This process is pwsh, so the folder goes.
        Write-Host 'rig-sweep.ps1 still deletes an old orphan whose postmaster.pid names a live process that is not postgres'
        $pidOrphan = New-FakeOrphan -Parent $scanRoot -Old
        $pidFile = Join-Path $pidOrphan 'data\postmaster.pid'
        Set-Content -LiteralPath $pidFile -Value @("$PID", (Join-Path $pidOrphan 'data'))
        $when = [DateTime]::UtcNow.AddHours(-3)
        (Get-Item -LiteralPath $pidFile).LastWriteTimeUtc = $when
        (Get-Item -LiteralPath (Join-Path $pidOrphan 'data')).LastWriteTimeUtc = $when
        (Get-Item -LiteralPath $pidOrphan).LastWriteTimeUtc = $when
        Assert-That ((Get-RigPidFilePid (Join-Path $pidOrphan 'data')) -eq $PID) 'the fake postmaster.pid names this process'
        Set-TestRegistry @($nulLine)
        $out = & $pwshPath -NoProfile -File (Join-Path $ScriptsDir 'rig-sweep.ps1') 2>&1 | Out-String
        $code = $LASTEXITCODE
        Assert-That ($code -eq 0) "rig-sweep exits 0 (got $code)"
        Assert-That (-not (Test-Path -LiteralPath $pidOrphan)) 'the orphan whose postmaster.pid names a non-postgres process is deleted'
        Assert-That ($out -notmatch 'postmaster\.pid names live postgres') 'the sweep does not report a pid-file keep for it'

        # Remove-RigFolder (#10395): data and pgsql go, and the folder goes too when only log, output and stamp files
        # are left. Any other file keeps the folder with that file.
        Write-Host 'Remove-RigFolder deletes the whole folder when only log and output files are left beside data and pgsql'
        function New-FakeShell {
            param([string]$Parent, [string[]]$Files = @(), [switch]$Pgsql, [switch]$Data, [switch]$Young)
            $folder = Join-Path $Parent ('shell-' + [guid]::NewGuid().ToString('N'))
            New-Item -ItemType Directory -Path $folder | Out-Null
            if ($Pgsql) {
                New-Item -ItemType Directory -Path (Join-Path $folder 'pgsql\bin') | Out-Null
                Set-Content -LiteralPath (Join-Path $folder 'pgsql\bin\postgres.exe') -Value 'x'
            }
            if ($Data) {
                New-Item -ItemType Directory -Path (Join-Path $folder 'data\base') | Out-Null
                Set-Content -LiteralPath (Join-Path $folder 'data\PG_VERSION') -Value '16'
            }
            foreach ($f in $Files) { Set-Content -LiteralPath (Join-Path $folder $f) -Value 'x' }
            if (-not $Young) {
                $when = [DateTime]::UtcNow.AddHours(-3)
                foreach ($i in @(Get-ChildItem -LiteralPath $folder -Recurse -Force)) { $i.LastWriteTimeUtc = $when }
                (Get-Item -LiteralPath $folder).LastWriteTimeUtc = $when
            }
            return $folder
        }
        $logsFolder = New-FakeShell -Parent $scanRoot -Pgsql -Data -Files 'pg.log', 'restart.log'
        $del = Remove-RigFolder -DataDir (Join-Path $logsFolder 'data')
        Assert-That ($del.Deleted -and -not $del.Failed -and -not (Test-Path -LiteralPath $logsFolder)) 'data, pgsql, pg.log and restart.log: the whole folder is deleted'
        Assert-That ($del.Note -notmatch 'holds other files') 'it is reported as a whole-folder delete'
        Assert-That ($del.Note -match 'restart\.log') 'the whole-folder delete names the log file it removed'
        $manyFolder = New-FakeShell -Parent $scanRoot -Pgsql -Data -Files 'pg.log', 'a.log', 'b.log', 'c.log', 'd.out', 'e.stamp'
        $del = Remove-RigFolder -DataDir (Join-Path $manyFolder 'data')
        Assert-That ($del.Deleted -and $del.Note -match '\(a\.log, b\.log, c\.log and 2 more\)') 'a whole-folder delete names 3 files, then "and N more"'
        $notesFolder = New-FakeShell -Parent $scanRoot -Pgsql -Data -Files 'pg.log', 'notes.txt'
        $del = Remove-RigFolder -DataDir (Join-Path $notesFolder 'data')
        Assert-That ($del.Deleted -and -not $del.Failed) 'with notes.txt beside them, data and pgsql are deleted'
        Assert-That ((Test-Path -LiteralPath (Join-Path $notesFolder 'notes.txt')) -and -not (Test-Path -LiteralPath (Join-Path $notesFolder 'data')) -and -not (Test-Path -LiteralPath (Join-Path $notesFolder 'pgsql'))) 'the folder is kept with notes.txt, data and pgsql gone'
        Remove-Item -LiteralPath $notesFolder -Recurse -Force

        # Shells (#10395): Find-RigShellFolders and the sweep's shell pass. Fake folders only, inside this test's scan root.
        Write-Host 'Find-RigShellFolders finds shells and keeps every folder that holds anything else'
        $shellRoot = (New-Item -ItemType Directory -Path (Join-Path $scanRoot 'shells')).FullName
        $script:RigOrphanScanRoots = @($shellRoot + '\')
        $env:RIG_ORPHAN_SCAN_ROOTS = $shellRoot
        $shellPgsql = New-FakeShell -Parent $shellRoot -Pgsql -Files 'pg.log'
        $shellStamp = New-FakeShell -Parent $shellRoot -Files 'pg-runtime.stamp', 'pg.log'
        $shellDeep = New-FakeShell -Parent (New-Item -ItemType Directory -Path (Join-Path $shellRoot 'level1')).FullName -Pgsql -Files 'pg.log', 'pgctl.out'
        $keepNotes = New-FakeShell -Parent $shellRoot -Files 'pg.log', 'notes.txt'
        $keepNoAnchor = New-FakeShell -Parent $shellRoot -Files 'a.log', 'b.out', 'c.stamp'
        $keepYoung = New-FakeShell -Parent $shellRoot -Pgsql -Files 'pg.log' -Young
        $keepPgsqlNotes = New-FakeShell -Parent $shellRoot -Pgsql -Files 'pg.log', 'notes.txt'
        $keepSubfolder = New-FakeShell -Parent $shellRoot -Pgsql -Files 'pg.log'
        New-Item -ItemType Directory -Path (Join-Path $keepSubfolder 'extra') | Out-Null
        $keepData = New-FakeShell -Parent $shellRoot -Pgsql -Data -Files 'pg.log'
        $keepRegistered = New-FakeShell -Parent $shellRoot -Pgsql -Files 'pg.log'
        $keepRunning = New-FakeShell -Parent $shellRoot -Pgsql -Files 'pg.log'
        $junctionTarget = New-Item -ItemType Directory -Path (Join-Path $scratch 'junction-target')
        Set-Content -LiteralPath (Join-Path $junctionTarget 'precious.txt') -Value 'x'
        $keepJunction = New-FakeShell -Parent $shellRoot -Files 'pg.log'
        New-Item -ItemType Junction -Path (Join-Path $keepJunction 'pgsql') -Target $junctionTarget.FullName | Out-Null
        $regLine = ((Join-Path $keepRegistered 'data'), '999999', '55437', '2026-12-03T19:00:00Z', 'agent') -join "`t"
        Set-TestRegistry @($regLine)
        $fakePostmaster = [pscustomobject]@{ ProcessId = 1; DataDir = ConvertTo-RigPath (Join-Path $keepRunning 'data'); CommandLine = ''; Children = 0 }
        $found = @()
        $nearFound = @()
        if (Get-Command Find-RigShellFolders -ErrorAction SilentlyContinue) {
            $allFound = @(Find-RigShellFolders -Postmasters @($fakePostmaster) 3>$null)
            # An old finder returns no Kind: every result there is a shell.
            $found = @($allFound | Where-Object { -not $_.PSObject.Properties['Kind'] -or $_.Kind -ne 'near' } | ForEach-Object { $_.Folder })
            $nearFound = @($allFound | Where-Object { $_.PSObject.Properties['Kind'] -and $_.Kind -eq 'near' })
        }
        else { Assert-That $false 'Find-RigShellFolders exists in these scripts' }
        $nearByFolder = @{}
        foreach ($n in $nearFound) { $nearByFolder[$n.Folder] = @($n.Extras) -join ',' }
        Assert-That ($found -contains $shellPgsql) 'pgsql plus pg.log, old: a shell'
        Assert-That ($found -contains $shellStamp) 'pg-runtime.stamp plus pg.log, old: a shell'
        Assert-That ($found -contains $shellDeep) 'a shell two levels under the scan root is found'
        Assert-That ($found -notcontains $keepNotes) 'pg.log plus notes.txt is not a shell'
        Assert-That ($found -notcontains $keepNoAnchor) 'only log files with no pg.log and no pgsql is not a shell'
        Assert-That ($found -notcontains $keepYoung) 'a shell with a file newer than 2 hours is not taken'
        Assert-That ($found -notcontains $keepPgsqlNotes) 'a shell plus one other file is not taken'
        Assert-That ($found -notcontains $keepSubfolder) 'a shell plus another subfolder is not taken'
        Assert-That ($found -notcontains $keepData) 'a folder with a data subfolder is not a shell'
        Assert-That ($found -notcontains $keepRegistered) 'a shell a registry line names is not taken'
        Assert-That ($found -notcontains $keepRunning) 'a shell a running postmaster uses is not taken'
        Assert-That ($found -notcontains $keepJunction) 'a shell whose pgsql is a junction is not taken'

        # A folder that looks like a shell but holds something else is named as a near-shell, never taken (#10395).
        Assert-That ($nearByFolder[$keepPgsqlNotes] -eq 'notes.txt') 'a shell plus one other file is returned as near, naming notes.txt'
        Assert-That ($nearByFolder[$keepNotes] -eq 'notes.txt') 'pg.log plus notes.txt is returned as near'
        Assert-That ($nearByFolder[$keepSubfolder] -eq 'extra') 'a shell plus another subfolder is returned as near, naming it'
        Assert-That ($nearByFolder[$keepJunction] -eq 'pgsql') 'a pg.log folder whose pgsql is a junction is returned as near, naming pgsql'
        Assert-That ($nearFound.Count -eq 4) "exactly the four folders holding something else are near (got $($nearFound.Count))"
        foreach ($k in @($keepNoAnchor, $keepYoung, $keepData, $keepRegistered, $keepRunning, $shellPgsql, $shellStamp, $shellDeep)) {
            Assert-That (-not $nearByFolder.ContainsKey($k)) "the folder $(Split-Path -Leaf $k) is not near"
        }

        # The fail-safe in Test-RigPgsqlInUse: a postgres-named process with a Path that cannot be read keeps a shell
        # with pgsql. A function shadows the Get-Process cmdlet in this scope, so no real process is needed.
        Write-Host 'Test-RigPgsqlInUse fails safe for a process whose Path cannot be read'
        $isReady = New-Item -ItemType File -Path (Join-Path $shellPgsql 'pgsql\bin\pg_isready.exe')
        $isReady.LastWriteTimeUtc = [DateTime]::UtcNow.AddHours(-3)   # old, so the sweep below still takes this shell
        try {
            function Get-Process { [pscustomobject]@{ ProcessName = 'postgres'; Path = $null } }
            Assert-That (Test-RigPgsqlInUse -Folder $shellPgsql) 'a postgres process with an unreadable Path keeps the shell'
            Remove-Item function:Get-Process
            function Get-Process { [pscustomobject]@{ ProcessName = 'pg_isready'; Path = $null } }
            Assert-That (Test-RigPgsqlInUse -Folder $shellPgsql) 'a process named after an exe in pgsql\bin, with an unreadable Path, keeps the shell'
            Remove-Item function:Get-Process
            function Get-Process { [pscustomobject]@{ ProcessName = 'notepad'; Path = 'C:\Windows\notepad.exe' } }
            Assert-That (-not (Test-RigPgsqlInUse -Folder $shellPgsql)) 'a notepad process with a readable Path outside the folder does not keep it'
            Remove-Item function:Get-Process
            function Get-Process { [pscustomobject]@{ ProcessName = 'notepad'; Path = $null } }
            Assert-That (-not (Test-RigPgsqlInUse -Folder $shellPgsql)) 'a notepad process with an unreadable Path does not keep it'
        }
        finally {
            if (Test-Path function:Get-Process) { Remove-Item function:Get-Process }
        }

        # A process running from a copy of an executable under pgsql keeps the shell (a locked binary is what a failed
        # earlier delete of pgsql leaves behind). ping.exe copies run standalone, unlike a copied pwsh.exe.
        Write-Host 'rig-sweep.ps1 deletes the shells, keeps the rest, and keeps a shell with a process running from its pgsql'
        $pingSource = Join-Path ([Environment]::SystemDirectory) 'ping.exe'
        $pingCopy = Join-Path $keepRunning 'pgsql\bin\ping.exe'
        $pingProc = $null
        try {
            Copy-Item -LiteralPath $pingSource -Destination $pingCopy
            $pingProc = Start-Process -FilePath $pingCopy -ArgumentList '-n', '60', '127.0.0.1' -PassThru -WindowStyle Hidden
        }
        catch { Write-Host "SKIP  the running-process case: the copy would not start ($($_.Exception.Message))" }
        try {
            if ($pingProc) { Assert-That (Test-RigPgsqlInUse -Folder $keepRunning) 'Test-RigPgsqlInUse sees the process running from the copy' }
            else { Remove-Item -LiteralPath $keepRunning -Recurse -Force }
            # The sweep below has no registry line for the registered shell (a line would sweep the folder through the
            # registry path), and the folder with a data subfolder is an orphan cluster there, not a shell.
            Remove-Item -LiteralPath $keepRegistered, $keepData -Recurse -Force
            Set-TestRegistry @($nulLine)
            $out = & $pwshPath -NoProfile -File (Join-Path $ScriptsDir 'rig-sweep.ps1') 2>&1 | Out-String
            $code = $LASTEXITCODE
            Assert-That ($code -eq 0) "rig-sweep exits 0 (got $code)"
            Assert-That (-not (Test-Path -LiteralPath $shellPgsql)) 'the pgsql plus pg.log shell is deleted'
            Assert-That (-not (Test-Path -LiteralPath $shellStamp)) 'the stamp plus pg.log shell is deleted'
            Assert-That (-not (Test-Path -LiteralPath $shellDeep)) 'the shell two levels down is deleted'
            foreach ($k in @($keepNotes, $keepNoAnchor, $keepYoung, $keepPgsqlNotes, $keepSubfolder, $keepJunction)) {
                Assert-That (Test-Path -LiteralPath $k) "the folder $(Split-Path -Leaf $k) is kept"
            }
            Assert-That (Test-Path -LiteralPath (Join-Path $junctionTarget 'precious.txt')) 'the junction target is untouched'
            if ($pingProc) {
                Assert-That (Test-Path -LiteralPath $pingCopy) 'the shell with a process running from its pgsql is kept'
                Assert-That ($out -match 'keep\s+.*executable under pgsql') 'the sweep says why it kept it'
            }
            Assert-That ($out -match ('keep\s+' + [regex]::Escape($keepPgsqlNotes) + ' \(looks like a rig folder shell but also holds notes\.txt\): not touched\.')) 'the sweep names the shell plus one other file and says it is not touched'
            Assert-That ($out -match ('keep\s+' + [regex]::Escape($keepSubfolder) + ' \(looks like a rig folder shell but also holds extra\)')) 'the sweep names the shell plus a subfolder'
            Assert-That ($out -notmatch [regex]::Escape($keepNoAnchor)) 'the sweep does not list a folder with no pgsql and no pg.log'
            Assert-That ($out -match 'shell\s+.*pg-runtime\.stamp') 'the sweep names the stamp file it deleted with the shell'
            # Near-shells: keepNotes, keepPgsqlNotes, keepSubfolder, keepJunction. With the process running from pgsql, that
            # shell is kept at the in-lock re-check as well.
            $expectedKept = if ($pingProc) { 5 } else { 4 }
            Assert-That ($out -match "Summary: .*orphaned 0, shells 3, shells kept $expectedKept, malformed 1\.") "the summary says shells 3, shells kept $expectedKept"
        }
        finally {
            if ($pingProc) { Stop-Process -Id $pingProc.Id -Force -ErrorAction SilentlyContinue }
        }
        $script:RigOrphanScanRoots = @($scanRoot + '\')
        $env:RIG_ORPHAN_SCAN_ROOTS = $scanRoot

        # The sweep counts a folder that vanished between the scan and the lock as already gone, and relies on
        # Remove-RigFolder reporting neither Deleted nor Failed for it.
        Write-Host 'Remove-RigFolder reports neither Deleted nor Failed for a folder that is already gone'
        $vanished = Remove-RigFolder -DataDir (Join-Path $scanRoot 'vanished-folder\data')
        Assert-That (-not $vanished.Deleted -and -not $vanished.Failed) 'a folder that is already gone is neither deleted nor failed'
    }
}
finally {
    foreach ($f in $rigFolders) {
        if (Test-Path -LiteralPath $f) { Remove-Item -LiteralPath $f -Recurse -Force -ErrorAction SilentlyContinue }
    }
    Remove-Item -LiteralPath $scratch -Recurse -Force -ErrorAction SilentlyContinue
    Remove-Item Env:\RIG_REGISTRY_PATH -ErrorAction SilentlyContinue
    Remove-Item Env:\RIG_ORPHAN_SCAN_ROOTS -ErrorAction SilentlyContinue
}

if ($script:failures -gt 0) { Write-Host "$script:failures check(s) FAILED."; exit 1 }
Write-Host 'All checks passed.'
exit 0
