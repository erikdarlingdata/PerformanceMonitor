# LAB ONLY (#11061), never merged. Empties the Windows file cache the way RAMMap does: empty working sets (command 2), flush the modified
# list (3), purge the standby list (4), through NtSetSystemInformation class 80 (SystemMemoryListInformation) with
# SeProfileSingleProcessPrivilege enabled. Prints one line: the standby list's size before and after, and each call's status.
# -Probe <dir>: also reads up to 256 MB of WAL files from <dir> twice before the purge and once after, and prints the MB/s of each pass.
param([string]$Probe = '')
$ErrorActionPreference = 'Stop'
Add-Type -TypeDefinition @"
using System;
using System.Runtime.InteropServices;
public static class LabMemPurge
{
    [DllImport("ntdll.dll")] static extern int NtSetSystemInformation(int cls, IntPtr info, int len);
    [DllImport("advapi32.dll", SetLastError = true)] static extern bool OpenProcessToken(IntPtr h, uint access, out IntPtr token);
    [DllImport("advapi32.dll", SetLastError = true, CharSet = CharSet.Unicode)] static extern bool LookupPrivilegeValue(string sys, string name, out long luid);
    [DllImport("advapi32.dll", SetLastError = true)] static extern bool AdjustTokenPrivileges(IntPtr token, bool disableAll, ref TokenPrivileges state, int len, IntPtr prev, IntPtr ret);
    [DllImport("kernel32.dll")] static extern IntPtr GetCurrentProcess();
    [StructLayout(LayoutKind.Sequential, Pack = 1)] struct TokenPrivileges { public int Count; public long Luid; public int Attr; }

    public static int Enable()
    {
        IntPtr token;
        if (!OpenProcessToken(GetCurrentProcess(), 0x28, out token)) return -1001;
        long luid;
        if (!LookupPrivilegeValue(null, "SeProfileSingleProcessPrivilege", out luid)) return -1002;
        var tp = new TokenPrivileges { Count = 1, Luid = luid, Attr = 2 };
        AdjustTokenPrivileges(token, false, ref tp, 0, IntPtr.Zero, IntPtr.Zero);
        var err = Marshal.GetLastWin32Error();
        return err == 0 ? 0 : -1000 - err;
    }

    public static int Command(int command)
    {
        var p = Marshal.AllocHGlobal(4);
        try { Marshal.WriteInt32(p, command); return NtSetSystemInformation(80, p, 4); }
        finally { Marshal.FreeHGlobal(p); }
    }
}
"@

function Get-StandbyMb {
    $names = '\Memory\Standby Cache Normal Priority Bytes', '\Memory\Standby Cache Reserve Bytes', '\Memory\Standby Cache Core Bytes'
    [math]::Round(((Get-Counter -Counter $names).CounterSamples | Measure-Object -Property CookedValue -Sum).Sum / 1MB)
}

function Read-WalMbPerSecond([string]$dir) {
    $files = Get-ChildItem -LiteralPath $dir -File | Where-Object { $_.Name -match '^[0-9A-F]{24}$' } | Select-Object -First 16
    $buf = New-Object byte[] (1MB)
    $bytes = 0
    $sw = [Diagnostics.Stopwatch]::StartNew()
    foreach ($f in $files) {
        $fs = [IO.File]::Open($f.FullName, 'Open', 'Read', 'ReadWrite')
        try { while (($n = $fs.Read($buf, 0, $buf.Length)) -gt 0) { $bytes += $n } } finally { $fs.Dispose() }
    }
    $sw.Stop()
    if ($sw.Elapsed.TotalSeconds -le 0) { return 0 }
    [math]::Round(($bytes / 1MB) / $sw.Elapsed.TotalSeconds)
}

$probeWarm = ''
if ($Probe) { $null = Read-WalMbPerSecond $Probe; $probeWarm = Read-WalMbPerSecond $Probe }
$before = Get-StandbyMb
$enable = [LabMemPurge]::Enable()
$s2 = [LabMemPurge]::Command(2)
$s3 = [LabMemPurge]::Command(3)
$s4 = [LabMemPurge]::Command(4)
Start-Sleep -Milliseconds 500
$after = Get-StandbyMb
$line = "P standby MB before $before after $after | privilege $enable, empty-ws 0x$('{0:X}' -f $s2), flush 0x$('{0:X}' -f $s3), purge 0x$('{0:X}' -f $s4)"
if ($Probe) { $line += " | wal read MB/s warm $probeWarm cold $(Read-WalMbPerSecond $Probe)" }
Write-Output $line
