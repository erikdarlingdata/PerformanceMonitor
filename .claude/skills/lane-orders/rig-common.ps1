# Shared by rig-start.ps1, rig-stop.ps1 and rig-sweep.ps1 (#5787). Dot-source only.
#
# A rig is one throwaway PostgreSQL cluster an agent starts for live test classes:
#   <RigDir>\pgsql\   the runtime zip, extracted
#   <RigDir>\data\    the cluster (initdb)
#   <RigDir>\pg.log   the server log
# Every rig is registered in one file outside every repo, so a sweep can find the ones whose agent is gone.

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

# One documented location, outside every repo and never committed. Tab-separated, no header, one line per cluster:
#   data_dir <TAB> pid <TAB> port <TAB> started_utc <TAB> owner
# RIG_REGISTRY_PATH overrides it, for tests only (#10388): a test must never touch the real registry.
$script:RigRegistryPath = if ($env:RIG_REGISTRY_PATH) { $env:RIG_REGISTRY_PATH } else { 'C:\GitHub\worktrees\.rig-registry.tsv' }

# The only places a rig data directory may live. Everything else is refused, including a registry line that points
# elsewhere: the main checkout, Program Files, ProgramData (the Darling service's own managed cluster) and the rest.
$script:RigAllowedRoots = @(
    'C:\GitHub\worktrees\',
    'C:\GitHub\PerformanceMonitor\.claude\worktrees\',
    'C:\Users\edarl\AppData\Local\Temp\claude\'
)

# Top-level entries a rig folder holds. A folder with anything else in it keeps those files: only data and pgsql go.
$script:RigFolderEntries = @('pgsql', 'data', 'pg.log')

# File kinds a rig folder collects beside pgsql and data (server log, restart log, hand-run output, runtime stamp). A
# folder whose only other entries are files of these kinds goes whole once data and pgsql go (#10395).
$script:RigShellFilePatterns = @('*.log', '*.out', '*.stamp')

function Test-RigShellFileName {
    param([Parameter(Mandatory)][string]$Name)
    foreach ($pattern in $script:RigShellFilePatterns) { if ($Name -like $pattern) { return $true } }
    return $false
}

function ConvertTo-RigPath {
    param([Parameter(Mandatory)][string]$Path)
    $full = [System.IO.Path]::GetFullPath($Path.Replace('/', '\'))
    return $full.TrimEnd('\')
}

# Returns $null when the path is an acceptable rig data directory, or the reason it is refused.
function Get-RigPathRefusal {
    param([Parameter(Mandatory)][string]$DataDir)
    $full = ConvertTo-RigPath $DataDir
    $rigFolder = Split-Path -Parent $full
    $root = $script:RigAllowedRoots | Where-Object { ($rigFolder + '\').StartsWith($_, [System.StringComparison]::OrdinalIgnoreCase) -and ($rigFolder + '\').Length -gt $_.Length } | Select-Object -First 1
    if (-not $root) {
        return "'$full' is not inside a rig folder under an allowed root ($($script:RigAllowedRoots -join ', '))."
    }
    if (Test-Path -LiteralPath (Join-Path $rigFolder '.git')) {
        return "'$rigFolder' holds a .git entry: it is a repo or worktree root, not a rig folder."
    }
    foreach ($p in @($rigFolder, $full)) {
        $item = Get-Item -LiteralPath $p -Force -ErrorAction SilentlyContinue
        if ($item -and ($item.Attributes -band [System.IO.FileAttributes]::ReparsePoint)) {
            return "'$p' is a junction or symbolic link."
        }
    }
    return $null
}

# One registry line as a short printable excerpt for a warning: NUL shown as \0, other control characters as ?.
function Format-RigLineExcerpt {
    param([string]$Line)
    $head = if ($Line.Length -gt 40) { $Line.Substring(0, 40) } else { $Line }
    $text = ($head.ToCharArray() | ForEach-Object {
        if ([int]$_ -eq 0) { '\0' } elseif ([char]::IsControl($_) -and $_ -ne "`t") { '?' } else { [string]$_ }
    }) -join ''
    $text = $text.Replace("`t", '<TAB>')
    if ($Line.Length -gt 40) { $text += "... ($($Line.Length) characters)" }
    return $text
}

# Parses one registry line. Returns the entry, or $null with the reason in $Reason: a NUL character anywhere, a field
# count other than the five Add-RigRegistryLine writes, or a data directory ConvertTo-RigPath throws on (#10388).
function ConvertFrom-RigRegistryLine {
    param([string]$Line, [ref]$Reason)
    if ($Line.IndexOf([char]0) -ge 0) { $Reason.Value = 'it holds a NUL character'; return $null }
    $f = $Line.Split("`t")
    if ($f.Count -ne 5) { $Reason.Value = "it has $($f.Count) fields, not 5"; return $null }
    try { [void](ConvertTo-RigPath $f[0]) }
    catch { $Reason.Value = "its data directory is not a usable path ($($_.Exception.Message))"; return $null }
    return [pscustomobject]@{
        DataDir    = $f[0]
        Pid        = $f[1]
        Port       = $f[2]
        StartedUtc = $f[3]
        Owner      = $f[4]
        Line       = $Line
    }
}

# Every non-blank line of the registry file, parsed. Entry is $null for a line that does not parse, with the reason.
# Call it inside Invoke-RigRegistryLocked: the writers read, change and replace the file in one hold.
function Read-RigRegistryEntries {
    if (-not (Test-Path -LiteralPath $script:RigRegistryPath)) { return @() }
    $lines = @(Get-Content -LiteralPath $script:RigRegistryPath)
    $out = for ($i = 0; $i -lt $lines.Count; $i++) {
        $line = [string]$lines[$i]
        if ([string]::IsNullOrWhiteSpace($line)) { continue }
        $reason = ''
        $entry = ConvertFrom-RigRegistryLine -Line $line -Reason ([ref]$reason)
        [pscustomobject]@{ LineNumber = $i + 1; Text = $line; Entry = $entry; Reason = $reason }
    }
    return @($out)
}

# Replaces the whole registry with Lines, so a machine stop during a rewrite leaves the old file or the new one and
# never a NUL-filled one (#10388). A temp file beside the registry is written through to disk (Flush($true) asks the
# OS to commit its data, not just the file size) and then moved over the registry in one overwriting call: never
# delete then move, which leaves a moment with no registry. File.Move with an overwrite flag needs pwsh 7 (.NET Core 3+),
# which every script here already runs under. Call under the lock: every write holds it, so any
# <registry>.*.tmp found before the write is a leftover of a stopped writer, and is deleted first.
function Write-RigRegistryFile {
    param([string[]]$Lines)
    $dir = Split-Path -Parent $script:RigRegistryPath
    $leaf = Split-Path -Leaf $script:RigRegistryPath
    Get-ChildItem -LiteralPath $dir -Filter "$leaf.*.tmp" -Force -ErrorAction SilentlyContinue |
        ForEach-Object { Remove-Item -LiteralPath $_.FullName -Force -ErrorAction SilentlyContinue }
    $temp = Join-Path $dir "$leaf.$PID.tmp"
    try {
        $text = if ($Lines.Count -gt 0) { ($Lines -join [Environment]::NewLine) + [Environment]::NewLine } else { '' }
        $bytes = [System.Text.UTF8Encoding]::new($false).GetBytes($text)
        $fs = [System.IO.FileStream]::new($temp, [System.IO.FileMode]::Create, [System.IO.FileAccess]::Write, [System.IO.FileShare]::None)
        try {
            $fs.Write($bytes, 0, $bytes.Length)
            $fs.Flush($true)
        }
        finally { $fs.Dispose() }
        [System.IO.File]::Move($temp, $script:RigRegistryPath, $true)
    }
    finally {
        if (Test-Path -LiteralPath $temp) { Remove-Item -LiteralPath $temp -Force -ErrorAction SilentlyContinue }
    }
}

# Reads under the registry lock too: Remove-RigRegistryLine rewrites the whole file, and a reader outside the lock
# can meet a sharing violation or a half-written file (#5787 review).
# A line that does not parse is skipped with a warning naming its line number: one bad line (a machine stop leaves
# NUL characters) must not stop every caller (#10388). Returns only parsed entries.
function Read-RigRegistry {
    $entries = @(Invoke-RigRegistryLocked { Read-RigRegistryEntries })
    foreach ($e in $entries) {
        if (-not $e.Entry) {
            Write-Warning "Rig registry line $($e.LineNumber) skipped, $($e.Reason): $(Format-RigLineExcerpt $e.Text)"
        }
    }
    return @($entries | Where-Object { $_.Entry } | ForEach-Object { $_.Entry })
}

# Drops every line that does not parse, under the lock. Returns what it dropped (rig-sweep.ps1 reports them).
function Remove-RigMalformedLines {
    Invoke-RigRegistryLocked {
        $entries = @(Read-RigRegistryEntries)
        $bad = @($entries | Where-Object { -not $_.Entry })
        if ($bad.Count -gt 0) {
            Write-RigRegistryFile -Lines @($entries | Where-Object { $_.Entry } | ForEach-Object { $_.Text })
        }
        $bad
    }
}

# Every registry read and change runs under one machine-wide mutex: lanes start and stop rigs at the same time.
# A named mutex is owned by its thread, so a holder may nest calls (rig-sweep.ps1 holds it across one rig's
# decide-and-stop, and Stop-RigCluster takes it again to drop the line). The wait covers one rig's stop (up to
# about 90 seconds) by another caller.
function Invoke-RigRegistryLocked {
    param([Parameter(Mandatory)][scriptblock]$Body)
    $mutex = [System.Threading.Mutex]::new($false, 'Global\PerformanceMonitorRigRegistry')
    $held = $false
    try {
        try { $held = $mutex.WaitOne([TimeSpan]::FromSeconds(180)) } catch [System.Threading.AbandonedMutexException] { $held = $true }
        if (-not $held) { throw "Timed out waiting for the rig registry lock." }
        & $Body
    }
    finally {
        if ($held) { $mutex.ReleaseMutex() }
        $mutex.Dispose()
    }
}

function Add-RigRegistryLine {
    param([string]$DataDir, [int]$ProcessId, [int]$Port, [string]$Owner)
    $started = [DateTime]::UtcNow.ToString('yyyy-MM-ddTHH:mm:ssZ')
    $line = ($DataDir, $ProcessId, $Port, $started, ($Owner -replace "[`t`r`n]", ' ')) -join "`t"
    Invoke-RigRegistryLocked {
        $dir = Split-Path -Parent $script:RigRegistryPath
        if (-not (Test-Path -LiteralPath $dir)) { New-Item -ItemType Directory -Path $dir | Out-Null }
        Add-Content -LiteralPath $script:RigRegistryPath -Value $line -Encoding utf8NoBOM
    }
}

# Drops the line for DataDir. A line that does not parse is kept as it is: only rig-sweep.ps1 drops those.
function Remove-RigRegistryLine {
    param([Parameter(Mandatory)][string]$DataDir)
    $target = ConvertTo-RigPath $DataDir
    Invoke-RigRegistryLocked {
        $entries = @(Read-RigRegistryEntries)
        if ($entries.Count -eq 0 -and -not (Test-Path -LiteralPath $script:RigRegistryPath)) { return }
        $keep = @($entries | Where-Object {
            -not $_.Entry -or -not [string]::Equals((ConvertTo-RigPath $_.Entry.DataDir), $target, [System.StringComparison]::OrdinalIgnoreCase)
        } | ForEach-Object { $_.Text })
        Write-RigRegistryFile -Lines $keep
    }
}

# Every running postgres.exe postmaster (no --forkchild), with the data directory its command line names.
function Get-PostmasterProcesses {
    $all = @(Get-CimInstance Win32_Process -Filter "Name = 'postgres.exe'")
    foreach ($p in $all) {
        $cmd = [string]$p.CommandLine
        if ($cmd -match '--forkchild') { continue }
        $data = $null
        if ($cmd -match '(?:^|\s)-D\s*"([^"]+)"') { $data = $Matches[1] }
        elseif ($cmd -match '(?:^|\s)-D\s*(\S+)') { $data = $Matches[1] }
        [pscustomobject]@{
            ProcessId   = [int]$p.ProcessId
            DataDir     = if ($data) { ConvertTo-RigPath $data } else { '' }
            CommandLine = $cmd
            Children    = @($all | Where-Object { $_.ParentProcessId -eq $p.ProcessId }).Count
        }
    }
}

# True only when the PID is a live postgres.exe postmaster whose command line names this data directory.
function Test-RigPostmaster {
    param([int]$ProcessId, [string]$DataDir)
    $target = ConvertTo-RigPath $DataDir
    $proc = Get-Process -Id $ProcessId -ErrorAction SilentlyContinue
    if (-not $proc -or $proc.ProcessName -ne 'postgres') { return $false }
    $cim = Get-CimInstance Win32_Process -Filter "ProcessId = $ProcessId"
    if (-not $cim) { return $false }
    $cmd = ([string]$cim.CommandLine).Replace('/', '\')
    return $cmd.IndexOf($target, [System.StringComparison]::OrdinalIgnoreCase) -ge 0
}

# The postmaster PID from <data>\postmaster.pid, or 0.
function Get-RigPidFilePid {
    param([string]$DataDir)
    $pidFile = Join-Path $DataDir 'postmaster.pid'
    if (-not (Test-Path -LiteralPath $pidFile)) { return 0 }
    $first = Get-Content -LiteralPath $pidFile -TotalCount 1
    $n = 0
    if ([int]::TryParse(([string]$first).Trim(), [ref]$n)) { return $n }
    return 0
}

# The postmaster of the cluster in DataDir: the PID in postmaster.pid first, RegisteredPid second, either only when
# it proves to be a live postgres.exe started on this data directory. Returns 0 when neither does.
function Find-RigPostmaster {
    param([Parameter(Mandatory)][string]$DataDir, [int]$RegisteredPid = 0)
    foreach ($candidate in @((Get-RigPidFilePid $DataDir), $RegisteredPid)) {
        if ($candidate -gt 0 -and (Test-RigPostmaster -ProcessId $candidate -DataDir $DataDir)) { return $candidate }
    }
    return 0
}

# Rewrites the PID field of the registry line for DataDir and keeps every other field, so the line format is unchanged.
# A rig restarted with pg_ctl has a new postmaster PID the line does not know (the sweep must not call it stale).
function Update-RigRegistryPid {
    param([Parameter(Mandatory)][string]$DataDir, [Parameter(Mandatory)][int]$ProcessId)
    $target = ConvertTo-RigPath $DataDir
    Invoke-RigRegistryLocked {
        if (-not (Test-Path -LiteralPath $script:RigRegistryPath)) { return }
        $out = @(Read-RigRegistryEntries | ForEach-Object {
            if ($_.Entry -and [string]::Equals((ConvertTo-RigPath $_.Entry.DataDir), $target, [System.StringComparison]::OrdinalIgnoreCase)) {
                $f = $_.Text.Split("`t")
                $f[1] = [string]$ProcessId
                $f -join "`t"
            }
            else { $_.Text }
        })
        Write-RigRegistryFile -Lines $out
    }
}

# Stops the cluster in DataDir (pg_ctl first, then the verified postmaster PID), deletes the rig, drops its
# registry line. Returns an object saying what it did. Refuses any path Get-RigPathRefusal rejects, touching nothing.
function Stop-RigCluster {
    param([Parameter(Mandatory)][string]$DataDir, [int]$RegisteredPid = 0)
    $data = ConvertTo-RigPath $DataDir
    $refusal = Get-RigPathRefusal $data
    if ($refusal) {
        return [pscustomobject]@{ DataDir = $data; Refused = $refusal; Stopped = $false; Deleted = $false; Note = '' }
    }
    $rigFolder = Split-Path -Parent $data
    $result = [pscustomobject]@{ DataDir = $data; Refused = $null; Stopped = $false; Deleted = $false; Note = '' }

    if ((Test-Path -LiteralPath $data) -and -not (Test-Path -LiteralPath (Join-Path $data 'PG_VERSION'))) {
        $result.Refused = "'$data' exists but holds no PG_VERSION: it is not a PostgreSQL data directory."
        return $result
    }

    # The postmaster to stop: postmaster.pid first, the registered PID second; either must prove itself.
    $postmaster = Find-RigPostmaster -DataDir $data -RegisteredPid $RegisteredPid

    if ($postmaster -eq 0) {
        # A live postgres at the postmaster.pid PID that does not name this data directory: deleting under a running
        # server would tear files out from under it, so keep everything and say so.
        $filePid = Get-RigPidFilePid $data
        $proc = if ($filePid -gt 0) { Get-Process -Id $filePid -ErrorAction SilentlyContinue } else { $null }
        if ($proc -and $proc.ProcessName -eq 'postgres') {
            $result.Refused = "postmaster.pid names live postgres PID $filePid, whose command line does not name '$data'; nothing touched."
            return $result
        }
    }

    if ($postmaster -gt 0) {
        $children = @(Get-CimInstance Win32_Process -Filter "ParentProcessId = $postmaster AND Name = 'postgres.exe'" | ForEach-Object { [int]$_.ProcessId })
        $pgCtl = Join-Path $rigFolder 'pgsql\bin\pg_ctl.exe'
        if (Test-Path -LiteralPath $pgCtl) {
            $out = & $pgCtl stop -D $data -m fast -w -t 60 2>&1
            if ($LASTEXITCODE -ne 0) { $result.Note += "pg_ctl stop exited $LASTEXITCODE ($(($out | Out-String).Trim())); "  }
        }
        else {
            $result.Note += 'pg_ctl.exe missing; stopped the verified postmaster PID; '
        }
        if (Get-Process -Id $postmaster -ErrorAction SilentlyContinue) {
            # Re-verify right before the kill: never stop a PID that is not this cluster's postmaster.
            if (Test-RigPostmaster -ProcessId $postmaster -DataDir $data) {
                Stop-Process -Id $postmaster -Force
            }
        }
        # Backends exit on their own once the postmaster is gone; give them time, then stop the stragglers by PID.
        $deadline = [DateTime]::UtcNow.AddSeconds(20)
        while ([DateTime]::UtcNow -lt $deadline) {
            $alive = @($children | Where-Object { Get-Process -Id $_ -ErrorAction SilentlyContinue })
            if ($alive.Count -eq 0 -and -not (Get-Process -Id $postmaster -ErrorAction SilentlyContinue)) { break }
            Start-Sleep -Milliseconds 500
        }
        foreach ($c in $children) {
            $proc = Get-Process -Id $c -ErrorAction SilentlyContinue
            $cim = Get-CimInstance Win32_Process -Filter "ProcessId = $c"
            if ($proc -and $proc.ProcessName -eq 'postgres' -and $cim -and $cim.ParentProcessId -eq $postmaster) {
                Stop-Process -Id $c -Force
            }
        }
        if (Get-Process -Id $postmaster -ErrorAction SilentlyContinue) {
            $result.Note += "postmaster $postmaster still running; folder kept; "
            return $result
        }
        $result.Stopped = $true
    }

    $del = Remove-RigFolder -DataDir $data
    $result.Note += $del.Note
    if ($del.Failed) { return $result }
    $result.Deleted = $del.Deleted

    Remove-RigRegistryLine $data
    return $result
}

# Deletes the rig folder of DataDir: the whole folder when it holds only rig entries and log, output or stamp files,
# otherwise data and pgsql only.
# The caller has checked Get-RigPathRefusal and that no postmaster runs. Never throws: a failed delete comes back
# with Failed set and the reason in Note (#10388).
function Remove-RigFolder {
    param([Parameter(Mandatory)][string]$DataDir)
    $data = ConvertTo-RigPath $DataDir
    $rigFolder = Split-Path -Parent $data
    $r = [pscustomobject]@{ Deleted = $false; Failed = $false; Note = '' }
    if (Test-Path -LiteralPath $rigFolder) {
        $extra = @(Get-ChildItem -LiteralPath $rigFolder -Force | Where-Object { $script:RigFolderEntries -notcontains $_.Name })
        # Everything beside data and pgsql is a log, output or stamp file: nothing else would be lost, so the folder goes
        # whole instead of staying as a shell of log files (#10395).
        $onlyShellFiles = $extra.Count -gt 0 -and @($extra | Where-Object { $_.PSIsContainer -or -not (Test-RigShellFileName $_.Name) }).Count -eq 0
        if ($onlyShellFiles) {
            $names = @($extra.Name | Sort-Object)
            $shown = ($names | Select-Object -First 3) -join ', '
            if ($names.Count -gt 3) { $shown += " and $($names.Count - 3) more" }
            $r.Note += "deleted the whole folder with its log, output or stamp files ($shown); "
            $extra = @()
        }
        $targets = if ($extra.Count -eq 0) { @($rigFolder) } else { @($data, (Join-Path $rigFolder 'pgsql')) | Where-Object { Test-Path -LiteralPath $_ } }
        if ($extra.Count -gt 0) { $r.Note += "rig folder holds other files ($(($extra.Name | Select-Object -First 3) -join ', ')); removed data and pgsql only; " }
        foreach ($t in $targets) {
            for ($attempt = 1; $attempt -le 5; $attempt++) {
                try { Remove-Item -LiteralPath $t -Recurse -Force; break }
                catch { if ($attempt -eq 5) { $r.Note += "delete of '$t' failed: $($_.Exception.Message); "; $r.Failed = $true; return $r } Start-Sleep -Seconds 2 }
            }
        }
        $r.Deleted = $true
    }
    return $r
}

# Where the sweep looks for orphan rig folders: the allowed roots. RIG_ORPHAN_SCAN_ROOTS (semicolon separated) narrows
# the search for a test, so it never walks the real folders. A root outside the allowed roots finds folders that the
# delete then refuses, so the variable cannot widen what is deleted.
$script:RigOrphanScanRoots = if ($env:RIG_ORPHAN_SCAN_ROOTS) {
    @($env:RIG_ORPHAN_SCAN_ROOTS -split ';' | Where-Object { $_.Trim() } | ForEach-Object { (ConvertTo-RigPath $_) + '\' })
} else { $script:RigAllowedRoots }

# Rig folders nothing points at (#10388): a registry line lost to the NUL corruption or an earlier crash leaves its
# folder on disk with no line for the sweep to act on. A folder is a candidate when <folder>\data\PG_VERSION exists, it
# is one or two levels under a scan root, no readable registry line names its data directory and no postmaster in
# $Postmasters (Get-PostmasterProcesses) runs on it. A candidate with a path refusal comes back with Refusal set. The
# rest must have no file newer than MinAgeHours, so a rig whose initdb is running and not yet registered is left alone.
function Find-RigOrphanFolders {
    param([object[]]$Postmasters = @(), [int]$MinAgeHours = 2)
    $registered = @(Read-RigRegistry 3>$null | ForEach-Object { ConvertTo-RigPath $_.DataDir })
    $running = @($Postmasters | Where-Object { $_.DataDir } | ForEach-Object { $_.DataDir })
    $cutoff = [DateTime]::UtcNow.AddHours(-$MinAgeHours)
    $candidates = foreach ($root in $script:RigOrphanScanRoots) {
        if (-not (Test-Path -LiteralPath $root)) { continue }
        foreach ($d1 in @(Get-ChildItem -LiteralPath $root -Directory -Force -ErrorAction SilentlyContinue)) {
            if (Test-Path -LiteralPath (Join-Path $d1.FullName 'data\PG_VERSION')) { $d1.FullName; continue }
            if ($d1.Attributes -band [System.IO.FileAttributes]::ReparsePoint) { continue }
            foreach ($d2 in @(Get-ChildItem -LiteralPath $d1.FullName -Directory -Force -ErrorAction SilentlyContinue)) {
                if (Test-Path -LiteralPath (Join-Path $d2.FullName 'data\PG_VERSION')) { $d2.FullName }
            }
        }
    }
    foreach ($folder in @($candidates)) {
        $data = ConvertTo-RigPath (Join-Path $folder 'data')
        if ($registered -contains $data -or $running -contains $data) { continue }
        $refusal = Get-RigPathRefusal $data
        if (-not $refusal) {
            $young = Get-ChildItem -LiteralPath $folder -Recurse -File -Force -ErrorAction SilentlyContinue |
                Where-Object { $_.LastWriteTimeUtc -gt $cutoff } | Select-Object -First 1
            if ($young) { continue }
        }
        [pscustomobject]@{ DataDir = $data; Folder = $folder; Refusal = $refusal }
    }
}

# What Folder holds, for the shell checks (#10395): HasData when any entry is named data, Anchor when it has a pgsql
# folder or a pg.log file, and Extras, the names of the entries that stop it being a shell (a file not matching
# RigShellFilePatterns, a folder other than pgsql, any reparse point).
function Get-RigShellFolderState {
    param([Parameter(Mandatory)][string]$Folder)
    $anchor = $false
    $hasData = $false
    $extras = @()
    foreach ($e in @(Get-ChildItem -LiteralPath $Folder -Force -ErrorAction SilentlyContinue)) {
        if ($e.Name -eq 'data') { $hasData = $true }
        if ($e.Attributes -band [System.IO.FileAttributes]::ReparsePoint) { $extras += $e.Name; continue }
        if ($e.PSIsContainer) {
            if ($e.Name -ne 'pgsql') { $extras += $e.Name; continue }
            $anchor = $true
        }
        elseif (-not (Test-RigShellFileName $e.Name)) { $extras += $e.Name }
        elseif ($e.Name -eq 'pg.log') { $anchor = $true }
    }
    return [pscustomobject]@{ HasData = $hasData; Anchor = $anchor; Extras = @($extras | Sort-Object) }
}

# True when Folder is a shell of a rig folder (#10395): no data entry, only a pgsql subfolder and files matching
# RigShellFilePatterns, and at least one pg.log or a pgsql folder, so an unrelated folder of log files is never one.
# With Cutoff, also false when any file under it (pgsql included) is newer than that time.
function Test-RigShellFolder {
    param([Parameter(Mandatory)][string]$Folder, [Nullable[DateTime]]$Cutoff = $null)
    $state = Get-RigShellFolderState -Folder $Folder
    if ($state.HasData -or -not $state.Anchor -or $state.Extras.Count -gt 0) { return $false }
    if ($null -ne $Cutoff) {
        $young = Get-ChildItem -LiteralPath $Folder -Recurse -File -Force -ErrorAction SilentlyContinue |
            Where-Object { $_.LastWriteTimeUtc -gt $Cutoff } | Select-Object -First 1
        if ($young) { return $false }
    }
    return $true
}

# True when a running process has its executable under <Folder>\pgsql (postgres, pg_ctl, psql, initdb or any other),
# or when a process has a Path that cannot be read and is named like postgres, pg_ctl, psql or initdb or like any
# *.exe in <Folder>\pgsql\bin: it might be this folder's, so the answer fails safe. A locked binary is what a failed earlier delete of pgsql leaves behind (#10395).
function Test-RigPgsqlInUse {
    param([Parameter(Mandatory)][string]$Folder)
    $pgsql = Join-Path (ConvertTo-RigPath $Folder) 'pgsql'
    if (-not (Test-Path -LiteralPath $pgsql)) { return $false }
    $prefix = $pgsql + '\'
    $binNames = @(Get-ChildItem -LiteralPath (Join-Path $pgsql 'bin') -Filter *.exe -File -ErrorAction SilentlyContinue | ForEach-Object { $_.BaseName })
    $failSafeNames = @('postgres', 'pg_ctl', 'psql', 'initdb') + $binNames
    foreach ($p in @(Get-Process -ErrorAction SilentlyContinue)) {
        $path = $null
        try { $path = $p.Path } catch { $path = $null }
        if ($path) {
            if ($path.StartsWith($prefix, [System.StringComparison]::OrdinalIgnoreCase)) { return $true }
        }
        elseif ($failSafeNames -contains $p.ProcessName) { return $true }
    }
    return $false
}

# Shells of rig folders that cleanup left behind (#10395): a folder one or two levels under a scan root that
# Test-RigShellFolder accepts, that no readable registry line names and that no running postmaster in $Postmasters uses
# (a data directory at or under it). A shell with a path refusal comes back with Refusal set. The rest must have no file
# newer than MinAgeHours. DataDir is the folder's data path, for Get-RigPathRefusal and Remove-RigFolder. Each result has
# a Kind: 'shell' (a candidate for deletion, Extras empty) or 'near' (no data entry and a pgsql folder or pg.log, but
# also other entries, named in Extras: the sweep reports it and never touches it, so it has no age or refusal check). A
# folder that a registry line or a running postmaster names is neither. A folder with no anchor is not listed.
function Find-RigShellFolders {
    param([object[]]$Postmasters = @(), [int]$MinAgeHours = 2)
    $registered = @(Read-RigRegistry 3>$null | ForEach-Object { ConvertTo-RigPath $_.DataDir })
    $running = @($Postmasters | Where-Object { $_.DataDir } | ForEach-Object { $_.DataDir })
    $cutoff = [DateTime]::UtcNow.AddHours(-$MinAgeHours)
    $candidates = foreach ($root in $script:RigOrphanScanRoots) {
        if (-not (Test-Path -LiteralPath $root)) { continue }
        foreach ($d1 in @(Get-ChildItem -LiteralPath $root -Directory -Force -ErrorAction SilentlyContinue)) {
            $state1 = Get-RigShellFolderState -Folder $d1.FullName
            if ($state1.Anchor -and -not $state1.HasData) { $d1.FullName; if ($state1.Extras.Count -eq 0) { continue } }
            if ($d1.Attributes -band [System.IO.FileAttributes]::ReparsePoint) { continue }
            foreach ($d2 in @(Get-ChildItem -LiteralPath $d1.FullName -Directory -Force -ErrorAction SilentlyContinue)) {
                $state2 = Get-RigShellFolderState -Folder $d2.FullName
                if ($state2.Anchor -and -not $state2.HasData) { $d2.FullName }
            }
        }
    }
    foreach ($folder in @($candidates)) {
        $data = ConvertTo-RigPath (Join-Path $folder 'data')
        $prefix = (ConvertTo-RigPath $folder) + '\'
        if (@(($registered + $running) | Where-Object { $_.StartsWith($prefix, [System.StringComparison]::OrdinalIgnoreCase) }).Count -gt 0) { continue }
        $state = Get-RigShellFolderState -Folder $folder
        if ($state.Extras.Count -gt 0) {
            [pscustomobject]@{ DataDir = $data; Folder = $folder; Refusal = $null; Kind = 'near'; Extras = $state.Extras }
            continue
        }
        $refusal = Get-RigPathRefusal $data
        if (-not $refusal -and -not (Test-RigShellFolder -Folder $folder -Cutoff $cutoff)) { continue }
        [pscustomobject]@{ DataDir = $data; Folder = $folder; Refusal = $refusal; Kind = 'shell'; Extras = @() }
    }
}
