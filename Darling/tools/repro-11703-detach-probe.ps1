# #11703 probe: which creation flags for "pg_ctl start" leave the postmaster with no console to receive a control event on?
# For each flag set: start a store with CreateProcess, then ask a helper whether AttachConsole(postmaster) works. A postmaster
# that has a console can be attached to (and gets console control events, including CTRL_SHUTDOWN_EVENT); one with none cannot.
param([string]$Runtime = 'C:/runner/pgrt')

$ErrorActionPreference = 'Stop'
function Say([string]$text) { Write-Output ("KEEP: " + $text) }

Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class Cp {
    [StructLayout(LayoutKind.Sequential, CharSet = CharSet.Unicode)]
    public struct STARTUPINFO { public int cb; public string r1, desktop, title; public int x, y, xs, ys, xc, yc, fill, flags; public short show, r2; public IntPtr r3, hin, hout, herr; }
    [StructLayout(LayoutKind.Sequential)]
    public struct PROCESS_INFORMATION { public IntPtr hProcess, hThread; public int pid, tid; }
    [DllImport("kernel32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
    public static extern bool CreateProcessW(string app, string cmd, IntPtr pa, IntPtr ta, bool inherit, uint flags, IntPtr env, string dir, ref STARTUPINFO si, out PROCESS_INFORMATION pi);
    [DllImport("kernel32.dll")] public static extern uint WaitForSingleObject(IntPtr h, uint ms);
    [DllImport("kernel32.dll")] public static extern bool GetExitCodeProcess(IntPtr h, out uint code);
    public static int Run(string exe, string args, uint flags) {
        var si = new STARTUPINFO(); si.cb = Marshal.SizeOf(typeof(STARTUPINFO));
        PROCESS_INFORMATION pi;
        if (!CreateProcessW(exe, "\"" + exe + "\" " + args, IntPtr.Zero, IntPtr.Zero, false, flags, IntPtr.Zero, null, ref si, out pi)) return -1000 - Marshal.GetLastWin32Error();
        WaitForSingleObject(pi.hProcess, 120000);
        uint code; GetExitCodeProcess(pi.hProcess, out code); return (int)code;
    }
}
'@

$bin = Join-Path $Runtime 'pgsql\bin'
$variants = [ordered]@{ 'CREATE_NO_WINDOW (the service today)' = 0x08000000; 'DETACHED_PROCESS' = 0x00000008; 'DETACHED_PROCESS|CREATE_NEW_PROCESS_GROUP' = 0x00000208 }
foreach ($name in $variants.Keys) {
    $root = Join-Path ([IO.Path]::GetTempPath()) ('probe11703-' + [guid]::NewGuid().ToString('N').Substring(0, 8))
    $data = Join-Path $root 'data'
    New-Item -ItemType Directory -Path $root | Out-Null
    $l = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0); $l.Start(); $port = $l.LocalEndpoint.Port; $l.Stop()
    & (Join-Path $bin 'initdb.exe') -D $data -U darling -A trust --encoding=UTF8 --no-instructions | Out-Null
    Add-Content -Path (Join-Path $data 'postgresql.conf') -Value "port = $port`nlisten_addresses = '127.0.0.1'`nfsync = off"
    try {
        $exit = [Cp]::Run((Join-Path $bin 'pg_ctl.exe'), "start -D `"$data`" -l `"$root\server.log`" -w -t 90", [uint32]$variants[$name])
        $postmaster = [int](Get-Content (Join-Path $data 'postmaster.pid') -TotalCount 1)
        $helper = @"
Add-Type -Namespace W -Name K -MemberDefinition '
[System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError=true)] public static extern bool FreeConsole();
[System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError=true)] public static extern bool AttachConsole(uint pid);'
[W.K]::FreeConsole() | Out-Null
`$ok = [W.K]::AttachConsole($postmaster)
`$err = [System.Runtime.InteropServices.Marshal]::GetLastWin32Error()
[System.IO.File]::WriteAllText('$root\helper.txt', "attach=`$ok err=`$err")
"@
        $encoded = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($helper))
        $hp = [Diagnostics.ProcessStartInfo]::new((Get-Process -Id $PID).Path, "-NoProfile -NonInteractive -EncodedCommand $encoded")
        $hp.UseShellExecute = $false; $hp.CreateNoWindow = $true
        [Diagnostics.Process]::Start($hp).WaitForExit(30000) | Out-Null
        Say "$name : pg_ctl exit $exit, postmaster $postmaster, helper $(Get-Content (Join-Path $root 'helper.txt'))"
    }
    finally {
        if (Test-Path (Join-Path $data 'postmaster.pid')) { & (Join-Path $bin 'pg_ctl.exe') stop -D $data -m immediate -w -t 60 | Out-Null }
        Remove-Item -LiteralPath $root -Recurse -Force -ErrorAction SilentlyContinue
    }
}
