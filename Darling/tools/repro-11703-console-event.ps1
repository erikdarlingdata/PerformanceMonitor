# #11703 repro: start a store the way the service does (pg_ctl start, CreateNoWindow, so every store process shares one
# hidden console), keep writers running, deliver a console control event to that console, then read what the store logged.
# CTRL_BREAK_EVENT stands in for CTRL_SHUTDOWN_EVENT: PostgreSQL's console handler (signal.c pg_console_handler) maps both,
# and CTRL_C and CTRL_CLOSE, to the same SIGINT in every process attached to the console.
param(
    [string]$Runtime = $env:DARLING_TEST_PGRUNTIME,
    [int]$Writers = 4,
    [int]$Event = 1,
    [switch]$DeliverEvent
)

$ErrorActionPreference = 'Stop'
function Say([string]$text) { Write-Output ("KEEP: " + $text) }

$bin = Join-Path $Runtime 'pgsql\bin'
$root = Join-Path ([IO.Path]::GetTempPath()) ('repro11703-' + [guid]::NewGuid().ToString('N').Substring(0, 8))
$data = Join-Path $root 'data'
$log = Join-Path $root 'server.log'
New-Item -ItemType Directory -Path $root | Out-Null

$listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
$listener.Start()
$port = $listener.LocalEndpoint.Port
$listener.Stop()

& (Join-Path $bin 'initdb.exe') -D $data -U darling -A trust --encoding=UTF8 --no-instructions | Out-Null
Add-Content -Path (Join-Path $data 'postgresql.conf') -Value @"
port = $port
listen_addresses = '127.0.0.1'
max_connections = 60
shared_buffers = 256MB
checkpoint_timeout = 30min
max_wal_size = 8GB
log_line_prefix = '%m [%p] '
log_min_messages = log
"@

$writerProcs = @()
$startInfo = [Diagnostics.ProcessStartInfo]::new((Join-Path $bin 'pg_ctl.exe'), "start -D `"$data`" -l `"$log`" -w -t 90")
$startInfo.UseShellExecute = $false
$startInfo.CreateNoWindow = $true
$start = [Diagnostics.Process]::Start($startInfo)
$start.WaitForExit()
Say "pg_ctl start exit $($start.ExitCode), port $port"
try {
    $pidLine = (Get-Content (Join-Path $data 'postmaster.pid') -TotalCount 1)
    $postmaster = [int]$pidLine
    Say "postmaster pid $postmaster"

    $psql = Join-Path $bin 'psql.exe'
    & $psql -h 127.0.0.1 -p $port -U darling -d postgres -q -c "create table t(a int, b text)" | Out-Null
    for ($i = 0; $i -lt $Writers; $i++) {
        $psi = [Diagnostics.ProcessStartInfo]::new($psql, "-h 127.0.0.1 -p $port -U darling -d postgres -q -c `"insert into t select g, repeat('x', 400) from generate_series(1, 200000000) g`"")
        $psi.UseShellExecute = $false
        $psi.CreateNoWindow = $true
        $writerProcs += [Diagnostics.Process]::Start($psi)
    }
    Start-Sleep -Seconds 8
    Say "writers running: $(@($writerProcs | Where-Object { -not $_.HasExited }).Count)"

    if ($DeliverEvent) {
        $helper = @"
Add-Type -Namespace W -Name K -MemberDefinition '
[System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError=true)] public static extern bool FreeConsole();
[System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError=true)] public static extern bool AttachConsole(uint pid);
[System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError=true)] public static extern bool SetConsoleCtrlHandler(System.IntPtr h, bool add);
[System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError=true)] public static extern bool GenerateConsoleCtrlEvent(uint ev, uint group);'
[W.K]::FreeConsole() | Out-Null
`$ok = [W.K]::AttachConsole($postmaster)
`$e1 = [System.Runtime.InteropServices.Marshal]::GetLastWin32Error()
[W.K]::SetConsoleCtrlHandler([System.IntPtr]::Zero, `$true) | Out-Null
[System.IO.File]::WriteAllText('$root\helper.txt', "attach=`$ok err=`$e1 before-generate")
`$gen = [W.K]::GenerateConsoleCtrlEvent($Event, 0)
`$e2 = [System.Runtime.InteropServices.Marshal]::GetLastWin32Error()
Start-Sleep -Milliseconds 500
[System.IO.File]::WriteAllText('$root\helper.txt', "attach=`$ok err=`$e1 generate=`$gen err=`$e2")
"@
        $encoded = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($helper))
        $hp = [Diagnostics.ProcessStartInfo]::new((Get-Process -Id $PID).Path, "-NoProfile -NonInteractive -EncodedCommand $encoded")
        $hp.UseShellExecute = $false
        $hp.CreateNoWindow = $true
        $h = [Diagnostics.Process]::Start($hp)
        $h.WaitForExit(30000) | Out-Null
        Say ("helper: " + (Get-Content (Join-Path $root 'helper.txt') -ErrorAction SilentlyContinue))
        Start-Sleep -Seconds 1
        $deadline = (Get-Date).AddSeconds(60)
        while ((Test-Path (Join-Path $data 'postmaster.pid')) -and (Get-Date) -lt $deadline) { Start-Sleep -Milliseconds 500 }
        Say "postmaster.pid gone: $(-not (Test-Path (Join-Path $data 'postmaster.pid')))"
    }
}
finally {
    foreach ($p in $writerProcs) { if (-not $p.HasExited) { try { $p.Kill() } catch { } } }
    if (Test-Path (Join-Path $data 'postmaster.pid')) {
        & (Join-Path $bin 'pg_ctl.exe') stop -D $data -m immediate -w -t 60 | Out-Null
    }
    $all = @(Get-Content $log)
    $ready = ($all | Select-String -Pattern 'ready to accept connections' | Select-Object -First 1).LineNumber
    $lines = $all | Select-Object -Skip $ready | Where-Object { $_ -notmatch '^\s' -and $_ -notmatch 'STATEMENT' }
    foreach ($l in ($lines | Select-Object -First 50)) { $t = ($l -replace '\s+', ' '); Say $t.Substring(0, [Math]::Min(175, $t.Length)) }
    Remove-Item -LiteralPath $root -Recurse -Force -ErrorAction SilentlyContinue
}
