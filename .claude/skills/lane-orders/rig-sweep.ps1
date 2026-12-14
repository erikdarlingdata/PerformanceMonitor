<#
.SYNOPSIS
  Stops and deletes every registered rig whose owner is gone or whose postmaster is gone, and lists running
  postgres.exe postmasters nobody registered (#5787).
.DESCRIPTION
  For each line of C:\GitHub\worktrees\.rig-registry.tsv:
    - owner is a path that no longer exists      -> stop, delete the rig, drop the line;
    - the registered PID is gone, the owner still exists, and <data>\postmaster.pid names a live postgres.exe
      started on this data directory (the owner restarted the cluster with pg_ctl, so it runs under a new PID)
                                                 -> keep, and rewrite the line's PID;
    - the registered postmaster PID is gone      -> stale: stop whatever is left, delete the rig, drop the line;
    - otherwise                                  -> keep.
  A line whose data directory is outside the allowed roots is refused and kept. A line that does not parse (NUL
  characters, the wrong field count, an unusable data directory) is dropped first and counted as malformed. Then every running postgres.exe
  postmaster whose data directory is not registered is listed with its PID and data directory, and left running.
  A rig folder under an allowed root (one or two levels down) whose data subfolder holds PG_VERSION, that no readable
  registry line names, that no running postmaster uses and whose newest file is over 2 hours old is an orphan (its line
  was lost): the sweep deletes it the same way, counts it as "orphaned", and counts a failed delete as refused. It keeps
  the folder when its postmaster.pid names a live postgres process, and counts a folder gone before the delete as "already gone".
  A folder at that depth with no data subfolder, holding only a pgsql subfolder and *.log, *.out and *.stamp files (at least
  a pg.log or a pgsql folder), that no registry line names, that no running postmaster uses and whose newest file is over
  2 hours old is a shell of a deleted rig: the sweep deletes it, counts it as "shells", and counts a failed delete as refused.
  A folder at that depth with no data subfolder and a pgsql folder or pg.log, that also holds any other entry (a file that
  is not *.log, *.out or *.stamp, another folder, a reparse point), is named with up to 3 of those entries and left alone.
  It and every shell the sweep keeps at its in-lock re-check count as "shells kept".
  Run it at every wave boundary.
.EXAMPLE
  pwsh -NoProfile -File C:\GitHub\PerformanceMonitor\.claude\skills\lane-orders\rig-sweep.ps1
#>
param(
    # The registry file. Defaults to the one every lane shares; a test passes a scratch file so it never touches it.
    [string]$RegistryPath = ''
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'rig-common.ps1')
if ($RegistryPath) { $script:RigRegistryPath = $RegistryPath }

$stopped = 0; $deleted = 0; $kept = 0; $repinned = 0; $refused = 0; $gone = 0

# A line that does not parse (a machine stop leaves NUL characters) is dropped under the lock before anything else, so
# the sweep acts on every other line (#10388).
$malformed = @(Remove-RigMalformedLines)
foreach ($m in $malformed) {
    Write-Host "dropped  registry line $($m.LineNumber), $($m.Reason): $(Format-RigLineExcerpt $m.Text)"
}

foreach ($snapshot in Read-RigRegistry) {
    $data = ConvertTo-RigPath $snapshot.DataDir

    # Read, decide and act for one rig under the registry lock, so a rig another lane stopped and unregistered
    # after the snapshot is not stopped twice (#5787 review). The block returns one outcome word.
    $outcome = Invoke-RigRegistryLocked {
        $row = @(Read-RigRegistry | Where-Object { [string]::Equals((ConvertTo-RigPath $_.DataDir), $data, [System.StringComparison]::OrdinalIgnoreCase) }) | Select-Object -First 1
        if (-not $row) {
            Write-Host "gone     $data (unregistered by someone else since the sweep began)"
            return 'gone'
        }
        $pmPid = 0
        [void][int]::TryParse($row.Pid, [ref]$pmPid)

        # An owner is a worktree path or an agent id; only a path can be checked for existence.
        $ownerIsPath = [System.IO.Path]::IsPathRooted($row.Owner)
        $ownerGone = $ownerIsPath -and -not (Test-Path -LiteralPath $row.Owner)
        $pidGone = -not ($pmPid -gt 0 -and (Test-RigPostmaster -ProcessId $pmPid -DataDir $data))

        # The owner restarted the cluster (pg_ctl restart, to empty the buffers for a cold probe): a live postmaster under
        # a new PID, which the line does not know. The owner still exists, so keep the rig and fix the line.
        if ($pidGone -and -not $ownerGone) {
            $livePid = Find-RigPostmaster -DataDir $data
            if ($livePid -gt 0) {
                Update-RigRegistryPid -DataDir $data -ProcessId $livePid
                Write-Host "keep     $data (PID $livePid, rewritten from $pmPid after a restart, port $($row.Port), owner $($row.Owner), started $($row.StartedUtc))"
                return 'repinned'
            }
        }

        if (-not $ownerGone -and -not $pidGone) {
            Write-Host "keep     $data (PID $pmPid, port $($row.Port), owner $($row.Owner), started $($row.StartedUtc))"
            return 'kept'
        }

        $why = if ($ownerGone) { "owner '$($row.Owner)' no longer exists" } else { "postmaster PID $pmPid is gone" }
        $r = Stop-RigCluster -DataDir $data -RegisteredPid $pmPid
        if ($r.Refused) {
            Write-Host "REFUSED  $data ($why): $($r.Refused) Line kept."
            return 'refused'
        }
        Write-Host ("sweep    {0} ({1}): stopped {2}, deleted {3}. {4}" -f $data, $why, $r.Stopped, $r.Deleted, $r.Note).Trim()
        return ('swept', $(if ($r.Stopped) { 'stopped' }), $(if ($r.Deleted) { 'deleted' })) -join ' '
    }
    switch -Wildcard ($outcome) {
        'gone'     { $gone++ }
        'kept'     { $kept++ }
        'repinned' { $kept++; $repinned++ }
        'refused'  { $refused++ }
        'swept*'   { if ($outcome -match 'stopped') { $stopped++ }; if ($outcome -match 'deleted') { $deleted++ } }
    }
}

# Rig folders nothing points at: no readable registry line, no running postmaster, no file newer than 2 hours (#10388).
# Each is re-checked and deleted under the registry lock, the same way a swept rig's folder is. A failed delete is
# reported and counted as refused.
$orphaned = 0
foreach ($o in @(Find-RigOrphanFolders -Postmasters @(Get-PostmasterProcesses))) {
    if ($o.Refusal) {
        Write-Host "REFUSED  $($o.DataDir) (orphan rig folder): $($o.Refusal) Not touched."
        $refused++
        continue
    }
    try {
        $outcome = Invoke-RigRegistryLocked {
            if (@(Read-RigRegistry 3>$null | Where-Object { [string]::Equals((ConvertTo-RigPath $_.DataDir), $o.DataDir, [System.StringComparison]::OrdinalIgnoreCase) })) {
                Write-Host "keep     $($o.Folder) (a registry line names it since the sweep began)"
                return 'kept'
            }
            $livePid = Find-RigPostmaster -DataDir $o.DataDir
            if ($livePid -gt 0) {
                Write-Host "keep     $($o.Folder) (postmaster PID $livePid runs on it)"
                return 'kept'
            }
            # A cluster started with a relative -D (not by rig-start) passes Find-RigPostmaster, because its command line
            # does not hold the absolute path, and an idle cluster can go 2 hours with no file write. Its postmaster.pid
            # names a live postgres, so keep the folder. A reused PID that is another postgres keeps it too: fails safe.
            $pidFilePid = Get-RigPidFilePid $o.DataDir
            if ($pidFilePid -gt 0 -and (Get-Process -Id $pidFilePid -ErrorAction SilentlyContinue | Where-Object ProcessName -eq 'postgres')) {
                Write-Host "keep     $($o.Folder) (postmaster.pid names live postgres PID $pidFilePid)"
                return 'kept'
            }
            $del = Remove-RigFolder -DataDir $o.DataDir
            if ($del.Failed) {
                Write-Host "REFUSED  $($o.Folder) (orphan rig folder): $($del.Note.Trim())"
                return 'refused'
            }
            if (-not $del.Deleted) {
                Write-Host "gone     $($o.Folder) (orphan rig folder removed by someone else since the scan)"
                return 'gone'
            }
            Write-Host ("orphan   {0} (no registry line, no postmaster, no file newer than 2 hours): deleted. {1}" -f $o.Folder, $del.Note).Trim()
            return 'orphaned'
        }
    }
    catch {
        Write-Host "REFUSED  $($o.Folder) (orphan rig folder): $($_.Exception.Message)"
        $outcome = 'refused'
    }
    switch ($outcome) {
        'orphaned' { $orphaned++ }
        'refused'  { $refused++ }
        'gone'     { $gone++ }
    }
}

# Shells of rig folders (#10395): no data folder, only pgsql and log, output or stamp files, no readable registry line,
# no running postmaster, no file newer than 2 hours. Re-checked and deleted under the registry lock like an orphan. A
# failed delete is reported and counted as refused, a folder gone by the lock as already gone.
$shells = 0
$shellsKept = 0
foreach ($s in @(Find-RigShellFolders -Postmasters @(Get-PostmasterProcesses))) {
    if ($s.Kind -eq 'near') {
        $shown = @($s.Extras | Select-Object -First 3) -join ', '
        if ($s.Extras.Count -gt 3) { $shown += " and $($s.Extras.Count - 3) more" }
        Write-Host "keep     $($s.Folder) (looks like a rig folder shell but also holds $shown): not touched."
        $shellsKept++
        continue
    }
    if ($s.Refusal) {
        Write-Host "REFUSED  $($s.Folder) (rig folder shell): $($s.Refusal) Not touched."
        $refused++
        continue
    }
    try {
        $outcome = Invoke-RigRegistryLocked {
            if (-not (Test-Path -LiteralPath $s.Folder)) {
                Write-Host "gone     $($s.Folder) (rig folder shell removed by someone else since the scan)"
                return 'gone'
            }
            $prefix = (ConvertTo-RigPath $s.Folder) + '\'
            $named = @(Read-RigRegistry 3>$null | Where-Object { (ConvertTo-RigPath $_.DataDir).StartsWith($prefix, [System.StringComparison]::OrdinalIgnoreCase) })
            $used = @(Get-PostmasterProcesses | Where-Object { $_.DataDir -and $_.DataDir.StartsWith($prefix, [System.StringComparison]::OrdinalIgnoreCase) })
            if ($named.Count -gt 0 -or $used.Count -gt 0) {
                Write-Host "keep     $($s.Folder) (a registry line or a running postmaster names it since the sweep began)"
                return 'kept'
            }
            if (Test-RigPgsqlInUse -Folder $s.Folder) {
                Write-Host "keep     $($s.Folder) (a running process has its executable under pgsql, or a postgres process's path cannot be read)"
                return 'kept'
            }
            if (-not (Test-RigShellFolder -Folder $s.Folder -Cutoff ([DateTime]::UtcNow.AddHours(-2)))) {
                Write-Host "keep     $($s.Folder) (it holds something else, or a file newer than 2 hours, since the scan)"
                return 'kept'
            }
            $del = Remove-RigFolder -DataDir $s.DataDir
            if ($del.Failed) {
                Write-Host "REFUSED  $($s.Folder) (rig folder shell): $($del.Note.Trim())"
                return 'refused'
            }
            if (-not $del.Deleted) {
                Write-Host "gone     $($s.Folder) (rig folder shell removed by someone else since the scan)"
                return 'gone'
            }
            Write-Host ("shell    {0} (only pgsql and log files left, no registry line, no postmaster, no file newer than 2 hours): deleted. {1}" -f $s.Folder, $del.Note).Trim()
            return 'shells'
        }
    }
    catch {
        Write-Host "REFUSED  $($s.Folder) (rig folder shell): $($_.Exception.Message)"
        $outcome = 'refused'
    }
    switch ($outcome) {
        'shells'  { $shells++ }
        'kept'    { $shellsKept++ }
        'refused' { $refused++ }
        'gone'    { $gone++ }
    }
}

# Registered data directories after the sweep, to tell which running postmasters nobody registered.
$registered = @(Read-RigRegistry | ForEach-Object { ConvertTo-RigPath $_.DataDir })
$unregistered = @(Get-PostmasterProcesses | Where-Object { -not $_.DataDir -or $registered -notcontains $_.DataDir })
foreach ($u in $unregistered) {
    $dataText = if ($u.DataDir) { $u.DataDir } else { "(no -D on the command line: $($u.CommandLine))" }
    Write-Host "UNREGISTERED  PID $($u.ProcessId)  data $dataText  ($($u.Children) child processes). Not stopped."
}

Write-Host "Summary: stopped $stopped, deleted $deleted, kept $kept (PID rewritten after a restart: $repinned), unregistered $($unregistered.Count), refused $refused, already gone $gone, orphaned $orphaned, shells $shells, shells kept $shellsKept, malformed $($malformed.Count)."
