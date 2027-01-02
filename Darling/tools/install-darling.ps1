<#
.SYNOPSIS
Installs (or upgrades) the PerformanceMonitor Darling service from the folder this script sits in,
and creates Desktop + Start Menu shortcuts for the bundled viewer.

.DESCRIPTION
Run from an ELEVATED PowerShell, from the folder you extracted the Darling zip into (the script
installs the service pointing at THAT folder - extract to the final location first, e.g.
C:\Program Files\PerformanceMonitorDarling). What it does, in order:

  1. Verifies elevation, the service exe, and darling.json. When darling.json does not exist it writes a
     minimal one (the bundled PostgreSQL store, no servers) and carries on: the service starts with no
     monitored servers and you add the first one afterwards in the Viewer (#6468). darling.sample.json stays
     beside it as the full reference.
  1a. REFUSES an install tree an ordinary local user can ALREADY write to, before anything - including
     the lock at 1b2 - has run (#4043): the usual case is Authenticated Users: Modify, inherited from
     C:\. A lock closes FURTHER writes; it cannot undo one made before it existed, so this recursively
     checks every file and directory's owner and explicit ACEs and refuses outright, naming the
     principals, unless -AcceptWritableExtraction is passed (a dev loop that extracts somewhere
     deliberately writable).
  1b. REFUSES an install directory the service account can never read: anywhere under a user profile
     (C:\Users\...), or a UNC / mapped-drive path. The service runs as an unprivileged virtual account
     that is neither you nor an administrator, and a profile folder grants nothing to it, so the
     service installs cleanly and then dies at the bundled PostgreSQL's first step (#2185, #2187).
     Extract to a machine-scoped local path such as C:\Program Files\PerformanceMonitorDarling instead.
  1b2. Locks the install folder against ordinary users before anything runs from it (#4034): a folder made
     directly under C:\ otherwise lets any local user replace the service's binaries. Extract into a fresh
     folder and run this straight away; no lock can undo a file swapped before it.
  1c2. REFUSES a first install whose darling.json is an unedited copy of darling.sample.json, because the
     copy still names the sample's example servers (#6475). Runs before the lock at 1b2, so a refusal leaves
     the folder's permissions as they were.
  2. Optional pre-flight: runs `--test-connection` and shows the per-server PASS/FAIL lines
     (continue-or-abort prompt on failure; -SkipPreflight to skip). STOPS (exit 5) instead of prompting when
     the exe prints "doesn't fully support CET": Windows needs its updates (#5651).
  3. Registers the Windows Event Log source 'PerformanceMonitor Darling' (requires elevation -
     the service's own virtual account cannot; without it Event Log diagnostics are silently
     dropped. The file log under %ProgramData%\PerformanceMonitorDarling\logs works regardless).
  4. Creates the service under the NT SERVICE virtual account (NEVER LocalSystem - the bundled
     PostgreSQL refuses to run with administrative privileges), start=auto. If the service
     already exists this is an UPGRADE: it is stopped and its binPath updated in place; your
     darling.json, store data, and credentials are untouched.
  4b. Restricts darling.json to SYSTEM / Administrators / the service account, plus read for the
     local group 'PerformanceMonitor Darling Operators' (the Viewer and the CLI, run without
     elevation). The group is created here, empty: you add each person who should have that access.
     Step 7 offers to add the account signed in to this session (default No), or -AddOperator names one.
     darling.json holds encrypted SQL passwords and the MCP/web access tokens, and an install
     folder under C:\ otherwise inherits read access for BUILTIN\Users.
  4b2. Grants the service account read and execute on the locked install folder, and Modify only on the
     runtime folders it writes (pg-runtime and pg-runtime-prev, plus darling-keys with your own PostgreSQL),
     where it extracts its bundled PostgreSQL and keeps its keys, and re-verifies the lock.
  4b3. Creates the store folder (the parent of postgres.dataDirectory, by default
     %ProgramData%\PerformanceMonitorDarling) with Administrators as owner and a locked ACL before
     the service first runs. An ordinary user can otherwise create and own that folder first.
  4c. Creates (or removes) the scoped Windows Firewall rules to match darling.json, via the exe's
     --configure-firewall verb. This requires elevation, which is why it lives here: the service's
     own unprivileged account cannot create them, and only verifies them at runtime.
  5. Starts the service and confirms it reaches Running.
  6. Creates 'Darling Viewer' shortcuts on the public Desktop and in the all-users Start Menu (not the
     Desktop of whichever account elevated, #6475) pointing at
     viewer\PerformanceMonitor.Darling.Viewer.exe. (Taskbar pinning is deliberately not
     attempted - Windows blocks programmatic pinning by design; pin from the Start Menu entry.)
  7. Asks once whether to add the account signed in to this session to the operator group (default
     No; -AddOperator <account> adds one without asking, -NoOperatorPrompt never asks, and a host that
     cannot take an answer counts as No). A Yes also gives that account a direct grant of the group's
     access (read on darling.json and the store's admin and viewer credential files, traverse on the
     store folder) so the Viewer and the CLI work without a sign-out; the service drops that grant when
     it rewrites those permissions at a start, and uninstall-darling.ps1 removes it.

Uninstall with uninstall-darling.ps1 (same folder).

The MSI package (#6480) runs this same script in two phases through -MsiPhase, around the service the package creates and
starts itself: PreStart does steps 1-3 and 4b-4c, PostStart does 5a (an upgrade only) and step 7. The package owns steps 4, 5
and 6, so neither phase runs them, and neither phase asks a question. A machine the MSI installed is refused here without
-MsiPhase: update it with a newer MSI.

.PARAMETER SkipPreflight
Skip the --test-connection probe (2). The service and the viewer\ folder are self-contained, so there is no
.NET runtime check to skip (#6471).

.PARAMETER NoShortcuts
Do not create the viewer shortcuts.

.PARAMETER Network
After the service reaches Running, launch the interactive --configure-network wizard to opt into the
store / MCP / web-dashboard LAN endpoints (guided, delegated validation, comment-preserving darling.json
edit + backup). Off by default; the endpoints stay loopback-only unless you pass this or edit darling.json
by hand.

.PARAMETER AcceptWritableExtraction
Skip the 1a check that refuses an install tree ordinary local users can already write to. That check exists
because a lock (1b2) only stops writes from here on - it cannot undo one made before it ran, so a tree that
was EVER writable by someone besides SYSTEM, Administrators, TrustedInstaller and you may already hold a
swapped binary. Passing this accepts that risk. It exists for a dev loop that extracts into a folder you
know is writable on purpose (a repo working copy, a shared build share) - not for a real install. Extract
under C:\Program Files\<something>, or another folder only an administrator can write to, instead.

.PARAMETER AddOperator
Add this account (DOMAIN\user, or a local user's name) to the local group 'PerformanceMonitor Darling Operators' at the end of
the install without asking (#6478), and give it a direct grant of the same access so the Viewer and the CLI work in the
session that is already open. For a scripted install. Without this parameter and without -NoOperatorPrompt, an interactive
install asks "Add <the signed-in account> to the group? [y/N]" and the answer defaults to No. Ignored on a domain controller,
which has no local groups. Cannot be combined with -NoOperatorPrompt.

.PARAMETER NoOperatorPrompt
Never ask whether to add the signed-in account to the operator group (#6478). The install prints who to add, and that the
person signs out and back in, as it did before the question existed. A host that cannot take an answer (input redirected, or
started with -NonInteractive) is treated the same way without this switch.

.PARAMETER MsiPhase
PreStart or PostStart. For the MSI package's custom actions only (#6480); a person running this by hand does not pass it.
PreStart runs after the package has installed the files and created the service, before it starts it: steps 1 to 3 and 4b to 4c
(locks and permissions, the operator group, the store folder, the firewall rules). PostStart runs after the package has started
the service: 5a (the firewall re-reconcile) on an upgrade only, then step 7. Neither phase creates, stops or starts the service,
creates shortcuts, or asks a question: a question becomes "continue" (the CET refusal at step 2 still stops the install, exit 5).
Under -MsiPhase the script does not treat an existing service as an upgrade, because the package creates the service first;
-MsiUpgrade says which it is. Cannot be combined with -Network.

.PARAMETER MsiUpgrade
With -MsiPhase: the package is replacing an installed Darling (a major upgrade), so the store already exists. PostStart then
re-applies the firewall rules at 5a. Without it a -MsiPhase run is a fresh install, even though the service record exists by then.

.PARAMETER WebDashboard
When this script writes the minimal darling.json (none existed), set web.enabled to true in it, so the web dashboard starts on its
loopback address. Does nothing when darling.json already exists: that file is the operator's.
#>
[CmdletBinding()]
param(
    [switch]$SkipPreflight,
    [switch]$NoShortcuts,
    [switch]$Network,
    [switch]$AcceptWritableExtraction,
    [string]$AddOperator,
    [switch]$NoOperatorPrompt,
    [ValidateSet('PreStart', 'PostStart')]
    [string]$MsiPhase,
    [switch]$MsiUpgrade,
    [switch]$WebDashboard
)

$ErrorActionPreference = 'Stop'
# A caller's strict mode reaches into this script, which reads properties that can be missing.
Set-StrictMode -Off
$serviceName = 'PerformanceMonitor Darling'
$root = $PSScriptRoot
$serviceExe = Join-Path $root 'PerformanceMonitor.Darling.Service.exe'
$viewerExe = Join-Path $root 'viewer\PerformanceMonitor.Darling.Viewer.exe'
$configPath = Join-Path $root 'darling.json'
$samplePath = Join-Path $root 'darling.sample.json'

# The local group whose members read darling.json and the store's role credentials without elevation (the
# Viewer and the CLI verbs). It replaces NT AUTHORITY\INTERACTIVE, which put every logged-on user of a shared
# host inside the boundary of a secret that anyone who can read the file can decrypt. The name is the service
# account's name plus a role suffix, like Windows' own "Performance Log Users". It must match
# DarlingFileSecurity.OperatorGroupName in the service project.
$operatorGroupName = 'PerformanceMonitor Darling Operators'

function Fail([string]$message) { Write-Host "ERROR: $message" -ForegroundColor Red; exit 1 }

# Why the function library beside this script must not be loaded, or $null when it can be. It has to be a plain file whose signature
# state and signer match this script's own: a signed script loads only a validly signed library from the same signer, and an unsigned
# one (a nightly build, a source checkout) only an unsigned library. This check is in each script, because it runs before the library.
function Get-DarlingScriptLibraryProblem([string]$ScriptPath, [string]$LibraryPath, [scriptblock]$ReadSignature = { param($path) Get-AuthenticodeSignature -LiteralPath $path }) {
    $advice = 'Nothing was changed. Extract the whole Darling zip again into a fresh folder, so both files come from the same release.'
    $item = Get-Item -LiteralPath $LibraryPath -Force -ErrorAction SilentlyContinue
    if (-not $item) { return "$LibraryPath is missing, and this script needs it beside it. $advice" }
    if ($item.PSIsContainer -or ($item.Attributes -band [System.IO.FileAttributes]::ReparsePoint)) { return "$LibraryPath is a folder or a link, not a plain file, so it was not loaded. $advice" }
    $own = & $ReadSignature $ScriptPath
    $library = & $ReadSignature $LibraryPath
    if ("$($library.Status)" -eq 'HashMismatch') { return "$LibraryPath was changed after it was signed, so it was not loaded. $advice" }
    if ("$($library.Status)" -ne "$($own.Status)") { return "The signature of $LibraryPath ($($library.Status)) does not match the signature of $ScriptPath ($($own.Status)), so it was not loaded. $advice" }
    if ("$($library.SignerCertificate.Subject)" -cne "$($own.SignerCertificate.Subject)") { return "$LibraryPath is not signed by the signer of $ScriptPath, so it was not loaded. $advice" }
    return $null
}

$libraryPath = Join-Path $PSScriptRoot 'darling-install-common.ps1'
$libraryProblem = Get-DarlingScriptLibraryProblem $PSCommandPath $libraryPath
if ($libraryProblem) { Fail $libraryProblem }
# Read by its exact name: Windows PowerShell 5.1 takes [ ] in a dot-sourced path as a wildcard, so in a folder named a[1] it would load
# the file of the folder a1, which was not checked.
. ([scriptblock]::Create([System.IO.File]::ReadAllText($libraryPath)))

if ($AddOperator -and $NoOperatorPrompt) { Fail '-AddOperator and -NoOperatorPrompt cannot be used together: one adds the account without asking, the other never asks.' }

# The one-line PowerShell command that extracts the zip this folder came from straight into Program Files (#6469), for the
# refusal of a folder the service cannot use. The zip is the one beside the extract folder with the folder's name, which is
# how Explorer's "Extract All" names its folder; with none there, a placeholder says what to put.
function Get-DarlingExtractCommand([string]$extractedFolder) {
    $destination = Join-Path $env:ProgramFiles 'PerformanceMonitorDarling'
    $zipPath = '<path to the Darling zip you downloaded>'
    try {
        $trimmed = $extractedFolder.TrimEnd('\')
        $parent = Split-Path -Parent $trimmed
        $leaf = Split-Path -Leaf $trimmed
        if ($parent -and $leaf) {
            $candidate = Join-Path $parent ($leaf + '.zip')
            if (Test-Path -LiteralPath $candidate -PathType Leaf) { $zipPath = $candidate }
        }
    }
    catch { $null = $_ }
    return "Expand-Archive -LiteralPath '" + $zipPath.Replace("'", "''") + "' -DestinationPath '" + $destination.Replace("'", "''") + "'"
}

# The folder with every junction and link on the way to it followed (#5673): the final path of the deepest part of $path
# that exists, with the names below it that do not exist yet put back after it. A junction or link that leads into a
# profile folder is under that profile whatever it is called, so the profile test is run on this spelling as well as the
# typed one. Returns $null when no part of the path can be opened. Only in install-darling.ps1.
function Get-DarlingResolvedFolder([string]$path) {
    if ([string]::IsNullOrWhiteSpace($path)) { return $null }
    try {
        if (-not ('DarlingFinalPath' -as [type])) {
            Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
using System.Text;

public static class DarlingFinalPath
{
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern IntPtr CreateFileW(string name, uint access, uint share, IntPtr security, uint disposition, uint flags, IntPtr template);

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern uint GetFinalPathNameByHandleW(IntPtr handle, StringBuilder path, uint length, uint flags);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool CloseHandle(IntPtr handle);

    // The final path (drive-letter form, links followed) of an existing folder, or null.
    public static string Of(string folder)
    {
        IntPtr handle = CreateFileW(folder, 0x80, 7, IntPtr.Zero, 3, 0x02000000, IntPtr.Zero);
        if (handle == new IntPtr(-1)) { return null; }
        try
        {
            StringBuilder buffer = new StringBuilder(1024);
            uint length = GetFinalPathNameByHandleW(handle, buffer, (uint)buffer.Capacity, 0);
            if (length >= buffer.Capacity)
            {
                buffer = new StringBuilder((int)length + 1);
                length = GetFinalPathNameByHandleW(handle, buffer, (uint)buffer.Capacity, 0);
            }
            if (length == 0 || length >= buffer.Capacity) { return null; }
            return buffer.ToString();
        }
        finally { CloseHandle(handle); }
    }
}
'@
        }
        $existing = [IO.Path]::GetFullPath($path)
        if ($existing.Length -gt 3) { $existing = $existing.TrimEnd('\') }
        $below = @()
        while ($true) {
            $real = [DarlingFinalPath]::Of($existing)
            if ($null -ne $real) { break }
            $parent = [IO.Path]::GetDirectoryName($existing)
            if ([string]::IsNullOrEmpty($parent)) { return $null }
            $below = @([IO.Path]::GetFileName($existing)) + $below
            $existing = $parent
        }
        return (@((Convert-ExtendedLengthPath $real).TrimEnd('\')) + $below) -join '\'
    }
    catch { return $null }
}

# The machine's profile root, read from where Windows actually keeps it rather than assumed to be
# C:\Users. ProfilesDirectory is relocatable, and a hardcoded literal would quietly stop matching on
# precisely the box that moved it - the one box where a missed check costs the most.
function Get-ProfilesDirectory {
    try {
        $configured = (Get-ItemProperty -Path 'HKLM:\SOFTWARE\Microsoft\Windows NT\CurrentVersion\ProfileList' -Name 'ProfilesDirectory' -ErrorAction Stop).ProfilesDirectory
        $expanded = [Environment]::ExpandEnvironmentVariables($configured)
        if (-not [string]::IsNullOrWhiteSpace($expanded)) { return $expanded }
    }
    catch {
        # An unreadable ProfileList is not a reason to skip the check - fall back to the default location.
    }

    return (Join-Path $env:SystemDrive 'Users')
}

# 'UNC', 'mapped drive', or $null. Named separately from the profile case because the reason differs:
# a virtual service account reaches the network as the COMPUTER account rather than as the operator who
# typed the path, and a mapped drive letter belongs to one logon session, which a service never shares.
#
# Callers pass a path that Convert-ExtendedLengthPath has already normalized, so there is no \\?\ carve-out
# here any more: an extended-length LOCAL root has become C:\... and cannot reach the UNC test, while an
# extended-length SHARE has become \\server\share and correctly does (#2348 - the old wholesale exclusion
# waved real shares through, because skipping the check is not the same as passing it).
function Get-NetworkPathKind([string]$path) {
    if ([string]::IsNullOrWhiteSpace($path)) { return $null }

    if ($path.StartsWith('\\', [StringComparison]::Ordinal)) {
        return 'UNC'
    }

    $qualifier = $null
    try { $qualifier = Split-Path -Qualifier $path -ErrorAction Stop } catch { }
    if (-not $qualifier) { return $null }

    try {
        $drive = Get-CimInstance -ClassName Win32_LogicalDisk -Filter "DeviceID='$qualifier'" -ErrorAction Stop
        # DriveType 4 = network drive.
        if ($drive -and $drive.DriveType -eq 4) { return 'mapped drive' }
        # A DEFINITE answer is trusted, including "local" - so the fallback below is not consulted and
        # cannot second-guess WMI on a box where WMI works. DriveType 0 is "unknown", which is NOT an
        # answer: 0 is falsy here, so an unknown row falls through to the probe below instead of being
        # read as "local". That matters because a partial WMI response is likeliest on exactly the
        # restricted images this fallback exists for (review catch on #2248).
        if ($drive -and $drive.DriveType) { return $null }
    }
    catch {
        # WMI unavailable (locked-down or Server Core images). Fall through to the probe below rather
        # than answering "not network", which is the fail-open in #2201.
    }

    # No answer from WMI. DisplayRoot is populated ONLY for a drive letter mapped to a share, and comes
    # from .NET rather than WMI, so it survives a restricted image. That keeps the rule this function has
    # always followed - unknown is not network, and a refusal needs evidence - while no longer MISSING the
    # one case the guard exists to catch. Unknown still returns $null two lines down.
    $psDrive = Get-PSDrive -Name $qualifier.TrimEnd(':') -ErrorAction SilentlyContinue
    if ($psDrive -and -not [string]::IsNullOrWhiteSpace($psDrive.DisplayRoot)) { return 'mapped drive' }

    return $null
}

# Who owns what this install makes (#10562). A folder or file a process makes is owned by its token's default owner, and one made
# under a parent that carries CREATOR OWNER (a drive root, C:\Program Files, and the install folder once the lock has made that
# entry its own) also gets a Full Control grant to that owner. An elevated PowerShell console's default owner is Administrators. An
# SSH logon's or Git Bash's is the user, elevated or not, and Lock-DarlingInstallTree trusts no user: a folder that account owns or
# was granted is reset or reported open, and 1b2 stops. So before this script makes anything under the install folder, this makes
# Administrators the default owner of this process's own token (SetTokenInformation, TokenOwner). Nothing outside this process
# changes, and the programs this script starts inherit it. The lock is unchanged and trusts no new account: what this process makes
# is owned by Administrators, whom the lock already trusts. A token whose default owner is already SYSTEM or Administrators is left
# as it is. Windows takes the change only for a SID the token may assign as an owner, which for Administrators means an elevated
# token. Returns Problem, $null when what this process makes from here on is owned by SYSTEM or Administrators, otherwise the
# sentence 1b2's stop adds (the default owner found, why it was not changed, and what to do), and Previous, the owner it replaced
# ($null when it replaced none), which Restore-DarlingInstallDefaultOwner puts back when the script ends. $owner is the SID to set.
# The install never passes it.
function Set-DarlingInstallDefaultOwner([System.Security.Principal.SecurityIdentifier]$owner = (New-Object System.Security.Principal.SecurityIdentifier([System.Security.Principal.WellKnownSidType]::BuiltinAdministratorsSid, $null))) {
    $wk = [System.Security.Principal.WellKnownSidType]
    $kept = @(
        (New-Object System.Security.Principal.SecurityIdentifier($wk::LocalSystemSid, $null)),
        (New-Object System.Security.Principal.SecurityIdentifier($wk::BuiltinAdministratorsSid, $null)))
    $found = [System.Security.Principal.WindowsIdentity]::GetCurrent().Owner
    if ($kept -contains $found) { return [pscustomobject]@{ Problem = $null; Previous = $null } }
    $why = $null
    $previous = $null
    try {
        if (-not ('DarlingNativeDefaultOwner' -as [type])) {
            Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class DarlingNativeDefaultOwner {
    [DllImport("advapi32.dll", SetLastError = true)] static extern bool OpenProcessToken(IntPtr process, uint access, out IntPtr token);
    [DllImport("advapi32.dll", SetLastError = true)] static extern bool SetTokenInformation(IntPtr token, int infoClass, IntPtr info, int length);
    [DllImport("kernel32.dll")] static extern IntPtr GetCurrentProcess();
    [DllImport("kernel32.dll")] static extern bool CloseHandle(IntPtr handle);
    // TOKEN_QUERY | TOKEN_ADJUST_DEFAULT on this process's own token. TokenOwner (4) takes a TOKEN_OWNER, one pointer to the SID,
    // here placed right after it in the same block. Returns 0, or the Win32 error.
    public static int SetOwner(byte[] sid) {
        IntPtr token;
        if (!OpenProcessToken(GetCurrentProcess(), 0x88, out token)) { return Marshal.GetLastWin32Error(); }
        IntPtr block = Marshal.AllocHGlobal(IntPtr.Size + sid.Length);
        try {
            Marshal.Copy(sid, 0, block + IntPtr.Size, sid.Length);
            Marshal.WriteIntPtr(block, block + IntPtr.Size);
            return SetTokenInformation(token, 4, block, IntPtr.Size) ? 0 : Marshal.GetLastWin32Error();
        }
        finally { Marshal.FreeHGlobal(block); CloseHandle(token); }
    }
}
'@
        }
        $bytes = New-Object byte[] $owner.BinaryLength
        $owner.GetBinaryForm($bytes, 0)
        $result = [DarlingNativeDefaultOwner]::SetOwner($bytes)
        if ($result -ne 0) { $why = "Windows refused the change, error $result" }
        else { $previous = $found }
    }
    catch { $why = $_.Exception.Message }
    $now = [System.Security.Principal.WindowsIdentity]::GetCurrent().Owner
    if ($null -eq $why -and $kept -contains $now) { return [pscustomobject]@{ Problem = $null; Previous = $previous } }
    if ($null -eq $why) { $why = "the default owner is $($now.Value) after the change" }
    $name = try { $found.Translate([System.Security.Principal.NTAccount]).Value } catch { $found.Value }
    $ownerName = try { $owner.Translate([System.Security.Principal.NTAccount]).Value } catch { $owner.Value }
    return [pscustomobject]@{ Previous = $previous; Problem = "This session's default owner is $name ($($found.Value)), so every folder and file this install makes is owned by that account, and the install could not make $ownerName the default owner instead ($why). The lock trusts no user account, so what that account owns or was granted reads as open. Run this script from an elevated PowerShell console (Run as administrator), whose default owner is Administrators. A folder this session extracted already carries its owner's grant, so extract the zip again from an elevated PowerShell console, then run this script there." }
}

# Runs Lock-DarlingInstallTree for this script (steps 1b2 and 4b2) and says what it found, with the by-hand fix.
# -StopOnOpen (1b2) then stops the install: everything after it runs the service exe, elevated, from this
# folder, and stopping costs nothing yet, the same argument 1b makes. At 4b2 the service already exists, so a
# failure warns loudly instead of leaving a half-made install. With no account yet the grant line names the
# virtual account the service is about to get. $ownerProblem is what Set-DarlingInstallDefaultOwner returned at 1b2, and the stop
# carries it.
function Invoke-InstallTreeLock([string]$account, [switch]$StopOnOpen, [string]$ownerProblem = '') {
    $open = @()
    try {
        $open = @(Lock-DarlingInstallTree $root $account (Get-DarlingExtraServiceWriteDirectories $root $configPath))
    }
    catch {
        $open = @("$root ($($_.Exception.Message))")
    }
    if ($open.Count -eq 0) {
        if ($account) {
            Write-Host "Locked the install folder: only SYSTEM and Administrators can change what runs from $root; $account can write only its runtime folders." -ForegroundColor Green
        }
        else {
            Write-Host "Locked the install folder against ordinary users before running anything from it: $root" -ForegroundColor Green
        }
        return
    }
    $grantTo = if ($account) { $account } else { "NT SERVICE\$serviceName" }
    Write-Host ''
    Write-Host 'SECURITY WARNING: ordinary users can still write to these paths in the install folder:' -ForegroundColor Red
    foreach ($p in ($open | Select-Object -First 20)) { Write-Host "  $p" -ForegroundColor Red }
    if ($open.Count -gt 20) { Write-Host "  ...and $($open.Count - 20) more." -ForegroundColor Red }
    Write-Host '  The service and its PostgreSQL run from here as the service account, so anyone who can replace a' -ForegroundColor Red
    Write-Host '  binary can run code as that account. Fix it from an elevated prompt, then re-run this script:' -ForegroundColor Red
    Write-Host "    icacls `"$root`" /inheritance:d" -ForegroundColor Yellow
    Write-Host "    icacls `"$root`" /remove:g *S-1-5-11 *S-1-5-32-545 *S-1-1-0 *S-1-5-4" -ForegroundColor Yellow
    Write-Host "    icacls `"$root`" /grant `"*S-1-5-32-545:(OI)(CI)RX`" /grant:r `"$grantTo`:(OI)(CI)RX`"" -ForegroundColor Yellow
    Write-Host '    (then run this script again: it makes Administrators the owner of each path itself, and lists a file with more than one name)' -ForegroundColor Yellow
    Write-Host '  A path marked as a hard link (a file with more than one name): delete this name if it is not part of the install, or extract the file again if it is. Do not run icacls on it.' -ForegroundColor Red
    Write-Host '  Any other path listed as owned by an account, or BELOW the folder, needs its own fix; these two commands are only for paths not marked as a hard link: icacls "<path>" /setowner' -ForegroundColor Red
    Write-Host '  *S-1-5-32-544 /L, then icacls "<path>" /reset /C. Remove any junction or link it names.' -ForegroundColor Red
    Write-Host ''
    if ($StopOnOpen) {
        $stop = 'Stopped before running anything from a folder ordinary users can still change. Fix the paths above, or extract the zip into a fresh folder, then re-run this script.'
        if ($ownerProblem) { $stop += " $ownerProblem" }
        Fail $stop
    }
}

# -- 1. Environment checks ------------------------------------------------------------------------
# Can this session answer a question? Not when PowerShell was started -NonInteractive (any abbreviation of it),
# when its input is redirected, or when the process is not interactive: a Read-Host there throws or hangs, so
# those runs keep the plain stop below (#6469). The three facts are parameters so a test can stand in for them.
function Test-DarlingInteractiveSession(
    [string[]]$commandLine = [Environment]::GetCommandLineArgs(),
    [bool]$userInteractive = [Environment]::UserInteractive,
    [bool]$inputRedirected = [Console]::IsInputRedirected) {
    if (-not $userInteractive -or $inputRedirected) { return $false }
    foreach ($argument in $commandLine) {
        if ($argument -match '^[-/]non') { return $false }
    }
    return $true
}

# What to do about elevation: carry on, offer to restart elevated, or stop with the message (#6469).
function Get-DarlingElevationAction([bool]$isAdministrator, [bool]$interactive) {
    if ($isAdministrator) { return 'Continue' }
    if ($interactive) { return 'Offer' }
    return 'Stop'
}

# The arguments for the elevated restart: this script, with the execution policy bypassed for that one process
# (never Set-ExecutionPolicy), and every switch and valued parameter the person passed. -NoExit keeps the new window open so its output
# can be read once the script ends.
function Get-DarlingElevatedArguments([string]$scriptPath, [hashtable]$boundParameters) {
    $list = @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-NoExit', '-File', ('"' + $scriptPath + '"'))
    foreach ($name in @($boundParameters.Keys | Sort-Object)) {
        $value = $boundParameters[$name]
        if ($value -is [System.Management.Automation.SwitchParameter]) {
            if ($value.IsPresent) { $list += "-$name" }
        }
        elseif ($null -ne $value) {
            # A valued parameter (-AddOperator, #6478): without it the elevated run would never add that account.
            $list += "-$name"
            $list += ('"' + [string]$value + '"')
        }
    }
    return $list
}

$identity = [Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
$elevationAction = Get-DarlingElevationAction ($identity.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) (Test-DarlingInteractiveSession)
if ($elevationAction -eq 'Stop') {
    Fail 'Run this script from an ELEVATED PowerShell (service creation and Event Log registration require it). To skip that step, double-click Install-Darling.cmd beside this script instead: it asks Windows for administrator rights and runs this script for you.'
}
if ($elevationAction -eq 'Offer') {
    Write-Host 'This installer needs administrator rights (service creation and Event Log registration), and this PowerShell is not elevated.' -ForegroundColor Yellow
    $answer = Read-Host 'Restart it elevated now? Windows will ask you to approve. [Y/n]'
    if ($answer -match '^[Nn]') {
        Fail 'Not restarted. Run this script from an ELEVATED PowerShell, or double-click Install-Darling.cmd beside it.'
    }
    try {
        $powerShellExe = [Diagnostics.Process]::GetCurrentProcess().MainModule.FileName
        Start-Process -FilePath $powerShellExe -Verb RunAs -ArgumentList (Get-DarlingElevatedArguments $PSCommandPath $PSBoundParameters)
    }
    catch {
        Fail "Could not restart elevated: $($_.Exception.Message) Run this script from an ELEVATED PowerShell, or double-click Install-Darling.cmd beside it."
    }
    Write-Host 'The installer is running in the elevated window that just opened. Carry on there; this window has nothing more to do.' -ForegroundColor Green
    exit 0
}

# Fresh install or upgrade. By hand it is whether the service exists. Under -MsiPhase the package created the service before this
# script ran, so $Existing is set on a fresh MSI install too and would read as an upgrade: the package says which it is with
# -MsiUpgrade (#6480). Takes the facts as arguments so a test can stand in for the machine.
function Test-DarlingIsUpgrade([string]$MsiPhase, [bool]$MsiUpgrade, $Existing) {
    if ($MsiPhase) { return $MsiUpgrade }
    return ($null -ne $Existing)
}

# The one place a question is asked of a person at steps 1b and 2. Under -MsiPhase nobody can answer (a custom action has no console), so
# the answer is "continue" and nothing is read (#6480). On a host nobody can answer on, the answer is No (#9342).
# The reader is a parameter so a test can see that it is not called.
function Read-DarlingAnswer([string]$MsiPhase, [string]$Prompt, [scriptblock]$Ask = $null) {
    if ($MsiPhase) {
        Write-Host "Continuing: a -MsiPhase run asks no questions ($Prompt)" -ForegroundColor Yellow
        return 'y'
    }
    if (-not $Ask) {
        # No person can answer under remoting, redirected input or -NonInteractive: a Read-Host there throws or hangs and hides the
        # pre-flight lines and the exit code. The default answer is No, so the caller exits with its own code (#9342).
        if (-not (Test-DarlingInteractiveHost)) {
            Write-Host "Not asking: this session cannot be answered, so the default (No) is taken ($Prompt)" -ForegroundColor Yellow
            return 'n'
        }
        $Ask = { param($text) Read-Host $text }
    }
    return (& $Ask $Prompt)
}

if ($MsiUpgrade -and -not $MsiPhase) { Fail '-MsiUpgrade is only for the MSI package: it goes with -MsiPhase.' }
if ($MsiPhase -and $Network) { Fail '-Network opens an interactive wizard, which -MsiPhase never does. Run install-darling.ps1 -Network by hand afterwards, or edit darling.json.' }
if (-not $MsiPhase) {
    $msiRefusal = Get-DarlingMsiInstallRefusal 'install-darling.ps1'
    if ($msiRefusal) { Fail $msiRefusal }
}

if (-not (Test-Path -LiteralPath $serviceExe)) {
    Fail "PerformanceMonitor.Darling.Service.exe not found beside this script. Extract the full Darling zip and run install-darling.ps1 from the extracted folder."
}

# Resolved here, ahead of both 1a and 1b, rather than only down at 1b where the fresh/upgrade split first
# needed it: 1a's pre-lock check (below) must also know fresh-versus-upgrade, so a re-run over a tree #4038
# already locked does not read that lock's own grant back as a stranger's (round-1 review, #4043).
$existing = Get-Service -Name $serviceName -ErrorAction SilentlyContinue

# Fresh install or upgrade, for 1b, 1c2 and 5a (see Test-DarlingIsUpgrade for why $existing alone is not enough under -MsiPhase).
$isUpgrade = Test-DarlingIsUpgrade $MsiPhase ([bool]$MsiUpgrade) $existing

# Nothing above makes anything under the install folder, and the first thing below that does is the lock at 1b2 (it makes the
# runtime folders the service writes), so the default owner is set here, ahead of it (#10562). The rest of the script runs inside
# the try, not re-indented, and the finally puts the session's own owner back however the script ends, Fail's exit included.
$defaultOwnerChange = Set-DarlingInstallDefaultOwner
try {

# PostStart has nothing to check or lock: PreStart did all of it before the service started. The body below is not re-indented,
# to keep the diff of this long block readable.
if ($MsiPhase -ne 'PostStart') {

# -- 1a. Refuse an install tree an ordinary user can ALREADY write to (#4043) -----------------------
# #4038's lock at 1b2 closes the tree against writes from here on. It cannot undo one made before it ran:
# a folder created directly under C:\ - the documented location - inherits "Authenticated Users: Modify"
# from the volume root the instant it is extracted, and anything from then until this script reaches 1b2
# is a window a local user could use to replace the service exe, a DLL, or a pg-runtime binary. A planted
# binary loads as the service account on first start, and the lock never checks CONTENTS, only future
# writes, so it would not catch this.
#
# A signature or hash check run BY this script, AFTER the lock, was considered and withdrawn (#4043 review):
# it only catches an attacker who leaves install-darling.ps1 itself alone, and someone who can replace the
# service exe can just as easily replace this script, which the admin then runs elevated. The trust root is
# where the admin extracted the zip, not anything a script reads back from inside that tree.
#
# So this checks the one thing that actually predicts the risk: is the tree ALREADY writable by someone
# outside SYSTEM, Administrators, TrustedInstaller and the admin running this script, right now, before
# anything has run. That fires on every risky extraction, attack or not, and does not depend on an attacker
# having left anything else untouched. The walk is RECURSIVE (round-1 review, #4043, M2): the root alone
# stops showing anything once it has been re-permissioned by hand or re-inherited after a move, while a file
# under it keeps whatever owner or explicit grant it already had - see Get-UntrustedWriteGrantees for why
# checking every file, not just the root and the exe, is not the redundant work it looks like.
if (-not $AcceptWritableExtraction) {
    # $existing (resolved above, before this step) makes a re-run over an already-locked tree trust exactly
    # what that lock granted, rather than refusing the service account's own Modify grant as a stranger's -
    # and refuses outright, with 1b2's own message, when that account cannot be read or resolved at all
    # (round-1 review, L3/L4), rather than silently mis-judging the walk below.
    $preLockTrusted = Get-DarlingPreLockTrustedSidsForRerun $serviceName $existing
    $writableRecords = @(Get-UntrustedWriteGrantees $root $preLockTrusted.Trusted -AsRecords -Recurse -ServiceSids $preLockTrusted.ServiceSids -ServiceDirectories @(Get-DarlingExtraServiceWriteDirectories $root $configPath))
    $writable = @($writableRecords | ForEach-Object { $_.Text })
    if ($writable.Count -gt 0) {
        $lines = ($writable | Select-Object -First 20 | ForEach-Object { "  $_" }) -join "`n"
        $more = if ($writable.Count -gt 20) { "`n  ...and $($writable.Count - 20) more." } else { '' }
        # The service running from THIS folder means it is an existing install (#5627): its folder is what needs
        # replacing, so the refusal spells out how. A service registered elsewhere, or none, leaves nothing here to
        # keep, and the advice is a fresh folder.
        $advice = Get-DarlingRefusalAdvice $root $serviceName (Get-DarlingInstallRootFromService $serviceName) $writableRecords
        Fail @"
Ordinary users can already write to this install folder, before this script locks anything down:

$lines$more

Files here can differ from what the zip shipped. The lock this script applies next (1b2) only stops further
writes. It does not check what is already on disk. A folder made directly under C:\ gets this access from
the volume root, which gives Authenticated Users Modify.

$advice

If this folder is deliberately writable (a dev loop) and you accept the risk, re-run with
-AcceptWritableExtraction.

Nothing was installed or changed.
"@
    }
}
else {
    Write-Host 'WARNING: -AcceptWritableExtraction - not checking whether this folder was already writable by other local users. Files here may already differ from what the zip shipped.' -ForegroundColor Yellow
}

# -- 1b. Refuse an install root the service account can never read (#2187) -------------------------
# Reported as #2185: a zip extracted to C:\Users\<someone>\Desktop\PerformanceMonitorDarling-3.2.0\ -
# a completely reasonable thing to do with a download - installed without a complaint and then failed,
# and nothing in the product said why.
#
# The mechanism is the deliberate account choice made at step 4. The service runs as the virtual account
# 'NT SERVICE\<serviceName>' and NEVER as LocalSystem, because the bundled PostgreSQL refuses to run with
# administrative privileges. That account is therefore not the installing user, not SYSTEM, and not
# Administrators - and a user profile grants access to approximately those three and nobody else. Measured
# on a clean Windows 11 box, a directory created under a profile inherits exactly:
#     NT AUTHORITY\SYSTEM:(I)(OI)(CI)(F)   BUILTIN\Administrators:(I)(OI)(CI)(F)   <user>:(I)(OI)(CI)(F)
# with no BUILTIN\Users, no Authenticated Users, and no CREATOR OWNER - so the account cannot read the
# program files it was pointed at, and cannot even read back what it writes there itself. The documented
# location inherits BUILTIN\Users:(I)(OI)(CI)(RX) from the volume root instead, which every service
# account is a member of, which is why C:\Program Files\PerformanceMonitorDarling works and this does not.
#
# Step 4b is not a substitute: its ACL work is scoped to darling.json and its .bak-* copies, so pg-runtime
# keeps whatever the profile gave it. Fixing the tree's ACLs instead of refusing was considered and
# rejected in #2187 - it means the product starts silently ACLing directories inside somebody's profile.
#
# The residual, seen and accepted rather than discovered later: C:\Users\Public sits under the profile root
# and is refused, but an install there would actually WORK - it grants NT AUTHORITY\SERVICE:(OI)(CI)(IO)(M,DC),
# which every service account holds. It is deliberately not carved out. Nobody installs a Windows service
# into the shared documents profile, a carve-out would amount to documenting it as a reasonable place to
# install, and the refusal is not a dead end - it names C:\Program Files\PerformanceMonitorDarling. One rule, no
# exceptions, and the one location it costs is one nobody wants.
#
# This runs BEFORE the pre-flight, the Event Log source, and service creation, so a doomed location costs
# nothing and leaves nothing behind.

# $isUpgrade (set right after $existing, above) is the same fact as a boolean, for the post-start firewall reconcile at 5a
# (#2436). Named rather than reusing $existing at the far end of the script because what 5a actually depends on is not "a
# service object was found" but "a STORE already exists to be asked" - which is what an existing service implies by hand, and
# what -MsiUpgrade says under -MsiPhase.
# Classify the NORMALIZED spelling, but keep installing to $root exactly as given (#2348). The \\?\ prefix
# instructs the path parser and is not part of where the install lives, so stripping it for the decision
# changes which rules see the path and nothing about where files land.
$classifyRoot = Convert-ExtendedLengthPath $root

$networkKind = Get-NetworkPathKind $classifyRoot
# $env:USERPROFILE as well as the machine's profile root: a profile redirected outside ProfilesDirectory
# is still a profile, and it is the profile whose owner is most likely to be running this script.
$underProfile = (Test-PathIsAtOrUnder $classifyRoot (Get-ProfilesDirectory)) -or (Test-PathIsAtOrUnder $classifyRoot $env:USERPROFILE)

# A junction or link into a profile folder is under that profile whatever it is called (#5673): the same test, on the
# folder's final path.
$resolvedRoot = Get-DarlingResolvedFolder $classifyRoot
if (-not $underProfile -and $resolvedRoot) {
    $underProfile = (Test-PathIsAtOrUnder $resolvedRoot (Get-ProfilesDirectory)) -or (Test-PathIsAtOrUnder $resolvedRoot $env:USERPROFILE)
}

if ($underProfile -or $networkKind) {
    if ($underProfile) {
        $why = @"
This folder is under a user profile:

  $root

The service runs as the unprivileged virtual account 'NT SERVICE\$serviceName' - never LocalSystem,
because the bundled PostgreSQL refuses to run with administrative privileges. That account is not you,
not SYSTEM, and not Administrators, and a user profile grants access to about those three and nobody
else. So the service installs cleanly and then cannot read its own program files: the bundled
PostgreSQL's initdb.exe dies at exit code -1073741515 (0xC0000135, STATUS_DLL_NOT_FOUND) before it can
write a word of output, because the DLLs sitting beside it are unreadable (#2185).
"@
    }
    else {
        $why = @"
This folder is on a network location ($networkKind):

  $root

The service runs as the unprivileged virtual account 'NT SERVICE\$serviceName' - never LocalSystem,
because the bundled PostgreSQL refuses to run with administrative privileges. That account reaches the
network as the COMPUTER account rather than as you, so a share that opens for you is not open for it;
and a mapped drive letter belongs to YOUR logon session, which a service does not share and cannot see
at all. Either way the service installs cleanly and then cannot read its own program files.
"@
    }

    $extractCommand = Get-DarlingExtractCommand $root
    $fix = @"
Extract the zip again, from an elevated session, into a machine-scoped local folder that only
administrators can write, and run this script from there:

  C:\Program Files\PerformanceMonitorDarling

That is the documented location. A folder created there inherits read + execute for BUILTIN\Users,
which the service's virtual account is a member of, and ordinary users can't write to it (#4043).
Copy your darling.json across if you have one.

To extract the zip straight into place, paste this into an ELEVATED PowerShell:

  $extractCommand

Then run install-darling.ps1 (or double-click Install-Darling.cmd) from that folder.
"@

    if (-not $isUpgrade) {
        Fail @"
$why

$fix

Nothing was installed or changed.
"@
    }

    # An UPGRADE is a question rather than a refusal, and only here. This script's upgrade path exists to
    # preserve installs operators have customized - it deliberately touches only binPath so a re-homed
    # logon account survives (#1802, #1823) - and #2187's rejected option 2 (grant the service account
    # read + execute on the tree) is exactly the thing an operator may already have done by hand here.
    # Refusing outright would strand a deployment that works. The diagnosis is identical and unmissable;
    # only the verdict is theirs. A fresh install in the same folder is still refused outright above.
    Write-Host ''
    Write-Host 'WARNING: a FRESH install would be refused in this location.' -ForegroundColor Red
    Write-Host $why -ForegroundColor Red
    Write-Host ''
    Write-Host $fix -ForegroundColor Yellow
    Write-Host ''
    Write-Host "Service '$serviceName' already exists, so this is an upgrade, and this folder may have been made" -ForegroundColor Yellow
    Write-Host 'to work by hand (granting the service account read + execute on the tree). That is the only reason' -ForegroundColor Yellow
    Write-Host 'this is a question. If it has NOT been, the service will stop working the moment it restarts.' -ForegroundColor Yellow
    $answer = Read-DarlingAnswer $MsiPhase 'Point the service at this folder anyway? [y/N]'
    if ($answer -notmatch '^[Yy]') { exit 4 }
}

# -- 1c2. Refuse a first install on an unedited sample (#6475) ----------------------------------------
# darling.sample.json is a reference, and its two example servers would be registered on the first start if the
# file were copied over unchanged (the sample's own first line tells a person to copy it). Since #6468 a missing
# darling.json is not a problem, because the installer writes a minimal one with no servers; an UNEDITED COPY of
# the sample is, because it still names servers that do not exist. Compared as text, ignoring line endings and
# trailing blanks, so a copy saved by an editor that changed them is still caught. Only a first install is held:
# an existing service has a store that is authoritative for its servers, and the file only matters to it as a
# fallback, so an upgrade through this script is never blocked by it. Before the lock, so a refusal leaves the folder's permissions as they were.
function Test-DarlingConfigIsUnchangedSample([string]$configPath, [string]$samplePath) {
    if (-not (Test-Path -LiteralPath $configPath)) { return $false }
    if (-not (Test-Path -LiteralPath $samplePath)) { return $false }
    $normalize = { param([string]$text) ((($text -replace "`r`n", "`n") -split "`n" | ForEach-Object { $_.TrimEnd() }) -join "`n").Trim() }
    $config = & $normalize ([System.IO.File]::ReadAllText($configPath))
    $sample = & $normalize ([System.IO.File]::ReadAllText($samplePath))
    return ($config -ceq $sample)
}

if (-not $isUpgrade -and (Test-DarlingConfigIsUnchangedSample $configPath $samplePath)) {
    Fail @"
darling.json is an unedited copy of darling.sample.json, so it still names the sample's example servers, which do not exist.
The service would register them on its first start.

  Either delete darling.json and run this script again (it writes a minimal darling.json with no servers, and you
  add your first server in the Viewer afterwards), or edit darling.json so it names your own servers.

Nothing was installed or changed.
"@
}

# -- 1b2. Lock the install tree before anything runs from it (#4034) ---------------------------------------
# The rest of this script runs the service exe (the pre-flight, --configure-firewall) and registers it to run
# as the service account, so the tree is closed to ordinary users first: see Lock-DarlingInstallTree. On a
# fresh install there is no service account to grant yet; 4b2 adds it once sc.exe create has made one. What no
# lock can undo is a file swapped between extracting the zip and running this script, which is why the README
# says to extract into a fresh folder and run this straight away.
# An upgrade through this script already has a service, and the lock removes any write grant outside the
# trusted set, so the service's own account goes in now or its access would be stripped until 4b2 (and for
# good if the script stopped before it). Unreadable, it stops here, as step 4 does, rather than guess.
$lockAccount = ''
if (Get-Service -Name $serviceName -ErrorAction SilentlyContinue) {
    $lockAccount = Get-DarlingServiceLogonName $serviceName
    if (-not $lockAccount) {
        Fail "Could not read which account the existing '$serviceName' service logs on as, so the install folder cannot be locked without taking that account's access away. Nothing was changed. Check it with: sc.exe qc `"$serviceName`", then re-run this script."
    }
    if ($lockAccount -eq 'LocalSystem') { $lockAccount = 'NT AUTHORITY\SYSTEM' }
    else { $lockAccount = $lockAccount -replace '^\.\\', "$env:COMPUTERNAME\" }
}
Invoke-InstallTreeLock $lockAccount -StopOnOpen -ownerProblem $defaultOwnerChange.Problem

# A first install needs no hand-edited darling.json (#6468). The service starts with no monitored servers, so a
# missing darling.json is answered with a minimal one (the bundled store only) and the install carries on. The
# first server is added afterwards in the Viewer. The full sample is left beside it as the reference.

# The web dashboard's access token for a new darling.json (#6480). The web host refuses to start without a token, so turning the
# dashboard on with no token gives a dashboard that never starts. This makes 32 random letters and digits and returns them
# DPAPI-protected at LocalMachine scope with the service's own entropy string, base64: the same blob DarlingSecrets.Protect makes
# for --encrypt-password, so web.network.encryptedToken reads it back on this machine. The plain token is never written or shown
# here: --print-web-token reprints it.
function New-DarlingWebEncryptedToken {
    Add-Type -AssemblyName System.Security
    $alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789'
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try {
        $chars = New-Object System.Text.StringBuilder
        $buffer = New-Object byte[] 1
        while ($chars.Length -lt 32) {
            $rng.GetBytes($buffer)
            # 248 = 4 * 62: a byte at or above it is skipped so every letter and digit is equally likely.
            if ($buffer[0] -lt 248) { [void]$chars.Append($alphabet[$buffer[0] % 62]) }
        }
        $entropy = [System.Text.Encoding]::UTF8.GetBytes('PerformanceMonitor.Darling.v1')
        $blob = [System.Security.Cryptography.ProtectedData]::Protect(
            [System.Text.Encoding]::UTF8.GetBytes($chars.ToString()), $entropy, [System.Security.Cryptography.DataProtectionScope]::LocalMachine)
        return [Convert]::ToBase64String($blob)
    }
    finally {
        $rng.Dispose()
    }
}

function New-DarlingMinimalConfigText([bool]$EnableWebDashboard = $false, [string]$WebEncryptedToken = '') {
    $text = @'
{
  // Written by install-darling.ps1. The service keeps everything else in its own PostgreSQL store.
  // darling.sample.json beside this file is the full, commented reference for every setting.
  //
  // No server is named here on purpose: the service starts with none. Add the first one in the Viewer
  // (Add Server). Once the service has started, the store is authoritative for the server list, so adding
  // servers to this file later changes nothing.
  "postgres": {
    "managed": true,
    "port": 5641
  },
  "servers": []
}
'@
    # The "web" block goes ahead of "servers". allowAdminWrites is written true in every NEW file: a darling.json without the key keeps the
    # web admin writes off (so an upgrade from 3.11 changes nothing), and a new install keeps them on, as before.
    # -WebDashboard (the MSI's WEBDASHBOARD=1, #6480): the dashboard also starts on its loopback address and asks for the token below.
    # Tokenless loopback stays off: it would let every local user read the collected data.
    $webBlock = '  "web": {' + "`r`n"
    if ($EnableWebDashboard) { $webBlock += '    "enabled": true,' + "`r`n" }
    $webBlock += '    "allowAdminWrites": true'
    if ($EnableWebDashboard -and $WebEncryptedToken) {
        $webBlock += ',' + "`r`n" + '    "network": {' + "`r`n" + '      "encryptedToken": "' + $WebEncryptedToken + '"' + "`r`n" + '    }'
    }
    $webBlock += "`r`n" + '  },' + "`r`n"
    $text = $text -replace '(?m)^  "servers": \[\]', ($webBlock.Replace('$', '$$') + '  "servers": []')
    return $text
}

# Writes the minimal file as UTF-8 without a byte-order mark, so every reader (the service's, this script's
# regexes, Windows PowerShell 5.1) sees the same bytes. The file is created with a protected DACL (SYSTEM and Administrators
# only) instead of inheriting the install tree's, because the -WebDashboard file holds the encrypted web token and step 4b only
# restricts it much later: a run that stopped before then would leave a file the Users group can read, and the next run reuses it.
# Step 4b rebuilds the DACL to add the service account and the operator group.
function Write-DarlingMinimalConfig([string]$path, [bool]$EnableWebDashboard = $false) {
    $token = ''
    if ($EnableWebDashboard) { $token = New-DarlingWebEncryptedToken }
    $bytes = (New-Object System.Text.UTF8Encoding($false)).GetBytes((New-DarlingMinimalConfigText $EnableWebDashboard $token))
    $wk = [System.Security.Principal.WellKnownSidType]
    $acl = New-Object System.Security.AccessControl.FileSecurity
    $acl.SetAccessRuleProtection($true, $false)
    foreach ($kind in @($wk::LocalSystemSid, $wk::BuiltinAdministratorsSid)) {
        $sid = New-Object System.Security.Principal.SecurityIdentifier($kind, $null)
        $acl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($sid, [System.Security.AccessControl.FileSystemRights]::FullControl, [System.Security.AccessControl.AccessControlType]::Allow)))
    }
    if ($PSVersionTable.PSEdition -eq 'Core') {
        $stream = [System.IO.FileSystemAclExtensions]::Create((New-Object System.IO.FileInfo($path)), [System.IO.FileMode]::CreateNew, [System.Security.AccessControl.FileSystemRights]::Write, [System.IO.FileShare]::None, 4096, [System.IO.FileOptions]::None, $acl)
    }
    else {
        $stream = [System.IO.File]::Create($path, 4096, [System.IO.FileOptions]::None, $acl)
    }
    try { $stream.Write($bytes, 0, $bytes.Length) } finally { $stream.Dispose() }
}

# Only a missing darling.json is written. An existing one (an upgrade or a re-run) is left exactly as it is, web token included.
# Returns $true when it wrote the file.
function Initialize-DarlingMinimalConfig([string]$path, [bool]$EnableWebDashboard = $false) {
    if (Test-Path -LiteralPath $path) { return $false }
    Write-DarlingMinimalConfig $path $EnableWebDashboard
    return $true
}

if (Initialize-DarlingMinimalConfig $configPath ([bool]$WebDashboard)) {
    Write-Host ''
    Write-Host 'darling.json did not exist, so a minimal one was written: the bundled PostgreSQL store and no servers.' -ForegroundColor Yellow
    Write-Host 'Nothing needs editing before the install. Add your first server afterwards, in the Viewer (Add Server).' -ForegroundColor Yellow
    Write-Host 'darling.sample.json beside it is the full reference for every other setting.' -ForegroundColor Yellow
}

# -- 2. Pre-flight --------------------------------------------------------------------------------
# A Windows that has not had its updates cannot start a .NET 10 app on a CPU with CET (#5651). The runtime
# dies before any of our code runs, with exit code 0x80131506 and this text on stderr:
#   Fatal error. Your Windows doesn't fully support CET. Please install all available Windows updates.
# Without this check the failure below reads "the config is invalid or a server is unreachable", which points
# at the wrong file. Only the message counts: 0x80131506 is .NET's general fatal-error code
# (COR_E_EXECUTIONENGINE), not a CET-only code, so an exit code of 0x80131506 with no such text keeps the
# ordinary failure path below.
function Test-CetStartFailure([string[]]$Output) {
    foreach ($line in @($Output)) {
        if ("$line" -match "doesn't fully support CET") { return $true }
    }
    return $false
}

if (-not $SkipPreflight) {
    Write-Host 'Pre-flight: validating darling.json and probing every configured server (--test-connection)...'
    # Show each line as it arrives AND keep it, so the CET check can read what the exe said. 2>&1 on a native
    # exe turns each stderr line into an error record, which -ErrorAction Stop would throw on; the exit code
    # below is what decides, so the preference is relaxed for this one call only.
    $savedErrorAction = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    $preflightOutput = @(& $serviceExe --test-connection 2>&1 | ForEach-Object { Write-Host "$_"; "$_" })
    $preflightExit = $LASTEXITCODE
    $ErrorActionPreference = $savedErrorAction
    if (Test-CetStartFailure $preflightOutput) {
        Write-Host ''
        Write-Host 'ERROR: Windows on this machine is missing updates that .NET 10 needs, so the service cannot start.' -ForegroundColor Red
        Write-Host 'The service exe printed the CET start error (Your Windows doesn''t fully support CET).' -ForegroundColor Red
        Write-Host 'Install all available Windows updates, restart, and run this script again. The service was not installed. The install folder''s permissions were already locked, and stay that way.' -ForegroundColor Yellow
        Write-Host 'If the updates cannot go on yet, the README (Prerequisites) has a workaround. It turns off one' -ForegroundColor Yellow
        Write-Host 'protection (UserShadowStack) for the Darling exes, and shows the command that undoes it.' -ForegroundColor Yellow
        exit 5
    }
    if ($preflightExit -ne 0) {
        Write-Host ''
        Write-Host "Pre-flight FAILED (exit $preflightExit) - the config is invalid or a server is unreachable." -ForegroundColor Yellow
        $answer = Read-DarlingAnswer $MsiPhase 'Install anyway? A monitoring service may legitimately be installed while a target is down. [y/N]'
        if ($answer -notmatch '^[Yy]') { exit 3 }
    }
    else {
        Write-Host 'Pre-flight passed.' -ForegroundColor Green
    }
}

# -- 3. Event Log source --------------------------------------------------------------------------
# The .NET calls, not New-EventLog: PowerShell 7 runs New-EventLog through the Windows PowerShell compatibility
# session, where an already-registered source fails with a type the catch below never matched (#6982).
if ([System.Diagnostics.EventLog]::SourceExists($serviceName)) {
    Write-Host "Event Log source '$serviceName' already registered."
}
else {
    [System.Diagnostics.EventLog]::CreateEventSource($serviceName, 'Application')
    Write-Host "Registered Event Log source '$serviceName'."
}

}  # end of the PreStart-and-by-hand block that starts at 1a

# -- Adding the installing person to the operator group (#6478) ------------------------------------------
# At the end of the install the script offers to add the person who is signed in to the operator group, so the Viewer and the
# CLI work for them without a sign-out. Who gets the group's access is still the administrator's decision: the answer defaults
# to No, -NoOperatorPrompt never asks, and -AddOperator names the account for a scripted install. Each function below is small
# so a test can stand in for the machine.

# DOMAIN\user of the person signed in to THIS session: the owner of the session's explorer.exe. That is not always the
# account the script runs as (a person who elevates with another administrator account is signed in as themselves, and the
# script runs as the administrator). $null when no desktop shell runs in this session (a remote or service session).
function Get-DarlingInteractiveUser {
    try {
        $sessionId = [System.Diagnostics.Process]::GetCurrentProcess().SessionId
        foreach ($shell in @(Get-CimInstance -ClassName Win32_Process -Filter "Name = 'explorer.exe' AND SessionId = $sessionId" -ErrorAction Stop)) {
            $owner = Invoke-CimMethod -InputObject $shell -MethodName GetOwner -ErrorAction Stop
            if ($owner.ReturnValue -eq 0 -and $owner.User) { return "$($owner.Domain)\$($owner.User)" }
        }
    }
    catch { }
    return $null
}

# The SID of an account named by -AddOperator or offered at the prompt. Throws with the reason when the name does not resolve
# or is not a user or group account (Everyone, Authenticated Users and BUILTIN\Users are not: a name like those would put
# every user inside the boundary the group exists to draw).
function Resolve-DarlingOperatorAccount([string]$account) {
    try { $sid = (New-Object System.Security.Principal.NTAccount($account)).Translate([System.Security.Principal.SecurityIdentifier]) }
    catch { throw "'$account' is not an account this machine can resolve." }
    if (-not $sid.IsAccountSid()) { throw "'$account' is a built-in or well-known account, not a user or group account." }
    return $sid
}

# Adds the account to the local operator group with net.exe, for the reason Initialize-DarlingOperatorGroup gives. Error 1378
# (already a member) is success: a re-run leaves the group exactly as it is.
function Add-DarlingOperatorToGroup([string]$groupName, [string]$account) {
    $ErrorActionPreference = 'Continue'
    $output = & net.exe localgroup $groupName $account /add 2>&1
    if ($LASTEXITCODE -ne 0 -and -not ((Get-DarlingNativeText $output) -match '\b1378\b')) {
        throw "net localgroup `"$groupName`" $account /add failed with exit code $LASTEXITCODE`: $(Get-DarlingNativeText $output)"
    }
}

# What the group itself holds, as a path and an icacls rights string: read on darling.json, Traverse on the store folder (this
# folder only), and read on the store's admin and viewer credential files. It mirrors DarlingFileSecurity and the grants made
# at 4b and 4b3 above; a store that is not managed has no store folder and no credential files.
function Get-DarlingOperatorGrantTargets([string]$configPath, [string]$storeFolder) {
    $targets = @([pscustomobject]@{ Path = $configPath; Rights = '(R)'; IsFolder = $false })
    if ($storeFolder) {
        $targets += [pscustomobject]@{ Path = $storeFolder; Rights = '(S,X)'; IsFolder = $true }
        foreach ($name in @('pg-admin-credential.dpapi', 'pg-viewer-credential.dpapi')) {
            $targets += [pscustomobject]@{ Path = (Join-Path $storeFolder $name); Rights = '(R)'; IsFolder = $false }
        }
    }
    return $targets
}

# True when the target exists and is what it should be: a plain file with one name, or a plain folder, not a link. icacls follows
# a link, so a target that is one is never granted through.
function Test-DarlingGrantTargetPlain($target) {
    $item = Get-Item -LiteralPath $target.Path -Force -ErrorAction SilentlyContinue
    if ($null -eq $item) { return $false }
    if ($item.Attributes -band [System.IO.FileAttributes]::ReparsePoint) { return $false }
    if (-not $target.IsFolder -and (Get-DarlingFileNameCount $target.Path) -ne 1) { return $false }
    return $true
}

# True when the target carries a direct (not inherited) Allow entry for the account.
function Test-DarlingDirectGrant([string]$path, $sid) {
    try {
        foreach ($rule in (Get-Acl -LiteralPath $path).Access) {
            if ($rule.IsInherited -or $rule.AccessControlType -ne 'Allow') { continue }
            try { $ruleSid = $rule.IdentityReference.Translate([System.Security.Principal.SecurityIdentifier]) } catch { continue }
            if ($ruleSid -eq $sid) { return $true }
        }
    }
    catch { }
    return $false
}

# Gives the account directly the access the group has, so the Viewer and the CLI work in the session that is already open: a
# group membership only reaches a person at their next sign-in. icacls /grant ADDS one entry and leaves the rest of the
# protected ACL as it is. The service rewrites these ACLs from scratch at every start, which drops the entry (by then the group
# covers the account); uninstall-darling.ps1 removes it for an install that is taken off. The credential files are written by the
# service's first start, so on a fresh install they are waited for (a bounded wait), and the grant is applied again after a
# settle pause, because the first start can rewrite an ACL after it was granted. Returns the paths that do NOT hold the grant.
function Grant-DarlingOperatorDirect($sid, [string]$configPath, [string]$storeFolder, [int]$waitSeconds = 180) {
    $ErrorActionPreference = 'Continue'
    $targets = @(Get-DarlingOperatorGrantTargets $configPath $storeFolder)
    $deadline = (Get-Date).AddSeconds($waitSeconds)
    $announced = $false
    while ((Get-Date) -lt $deadline -and @($targets | Where-Object { -not (Test-Path -LiteralPath $_.Path) }).Count -gt 0) {
        if (-not $announced) {
            Write-Host 'Waiting for the service to write the store credential files (its first start does this) so the grant can include them...'
            $announced = $true
        }
        Start-Sleep -Seconds 5
    }
    $apply = {
        foreach ($target in $targets) {
            if (-not (Test-DarlingGrantTargetPlain $target)) { continue }
            if (Test-DarlingDirectGrant $target.Path $sid) { continue }
            $null = & icacls.exe $target.Path /grant "*$($sid.Value):$($target.Rights)" 2>&1
        }
    }
    & $apply
    Start-Sleep -Seconds 10
    & $apply
    return @($targets | Where-Object { -not ((Test-DarlingGrantTargetPlain $_) -and (Test-DarlingDirectGrant $_.Path $sid)) } | ForEach-Object { $_.Path })
}

# The closing guidance. For a No it is who to add and that the person has to sign out and back in. After a Yes the person who was
# added does not need the sign-out sentence, so it is left out; the rest is for everyone else who runs the Viewer or the CLI.
function Write-DarlingOperatorGuidance([string]$groupName, [bool]$added) {
    Write-Host ''
    if ($added) {
        Write-Host "Add anyone else who runs the Viewer or the CLI without elevation to the local group '$groupName' (Computer Management > Local Users and Groups, or net localgroup `"$groupName`" DOMAIN\user /add); each has to sign out and back in before the membership takes effect."
    }
    else {
        Write-Host "Local group '$groupName' is in place. No one was added to it."
        Write-Host "Add each person who runs the Viewer or the CLI without elevation to the local group '$groupName' (Computer Management > Local Users and Groups, or net localgroup `"$groupName`" DOMAIN\user /add)."
        Write-Host "Members can read darling.json and the store's admin and viewer credentials, which decrypt every stored password; give it only to people you would give the passwords to."
        Write-Host 'A person added to the group has to sign out and back in before the membership takes effect.'
    }
    Write-Host ''
}

# Step 7. Asks once, at the end of the install, whether to add the signed-in person to the operator group; returns $true when
# the account was added. The answer defaults to No in every case. -AddOperator adds the named account without asking,
# -NoOperatorPrompt never asks, and a host nobody can answer on (redirected input, -NonInteractive) is treated as No.
# Anything that goes wrong is a warning and the closing guidance, never a failed install: the install itself is done.
function Invoke-DarlingOperatorStep([string]$groupName, [string]$addOperator, [bool]$noPrompt, [string]$configPath, [string]$storeFolder) {
    $account = $null
    if ($addOperator) {
        $account = $addOperator
    }
    elseif ($noPrompt) {
        Write-DarlingOperatorGuidance $groupName $false
        return $false
    }
    elseif (-not (Test-DarlingInteractiveHost)) {
        Write-Host ''
        Write-Host "Not asking whether to add anyone to '$groupName': this host cannot take an answer, so the answer is No."
        Write-DarlingOperatorGuidance $groupName $false
        return $false
    }
    else {
        $runAs = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
        $account = Get-DarlingInteractiveUser
        if (-not $account) { $account = $runAs }
        Write-Host ''
        try { $differs = (Resolve-DarlingOperatorAccount $account) -ne (Resolve-DarlingOperatorAccount $runAs) }
        catch { $differs = $false }
        if ($differs) {
            Write-Host "You are signed in as $account, but this script runs as $runAs (you elevated with another account), so adding $account is a separate decision from the one that elevated."
        }
        Write-Host "Members can read darling.json and the store's admin and viewer credentials, which decrypt every stored password, and the Viewer connects with the store's admin role; give it only to people you would give the passwords to."
        try { $answer = Read-Host "Add $account to '$groupName'? [y/N]" }
        catch { $answer = '' }
        if ($answer -notmatch '^[Yy]') {
            Write-DarlingOperatorGuidance $groupName $false
            return $false
        }
    }

    try {
        $sid = Resolve-DarlingOperatorAccount $account
        $name = $sid.Translate([System.Security.Principal.NTAccount]).Value
        Add-DarlingOperatorToGroup $groupName $name
    }
    catch {
        Write-Host "Could not add '$account' to '$groupName': $($_.Exception.Message)" -ForegroundColor Yellow
        Write-DarlingOperatorGuidance $groupName $false
        return $false
    }
    Write-Host "Added $name to the local group '$groupName'."
    try { $missing = @(Grant-DarlingOperatorDirect $sid $configPath $storeFolder) }
    catch { $missing = @($configPath) }
    if ($missing.Count -eq 0) {
        Write-Host "$name also has a direct grant of the same access, so the Viewer and the CLI work in the session that is already open. The service drops it the next time it starts; from then on the group covers $name only after $name signs out and back in (a reboot does that, a service restart or an upgrade does not). uninstall-darling.ps1 removes it; to remove it now run icacls <darling.json, the store folder, each credential file> /remove *$($sid.Value)"
    }
    else {
        Write-Host "$name is in the group, but the direct grant could not be confirmed on: $($missing -join ', '). $name has to sign out and back in before the Viewer and the CLI work without elevation." -ForegroundColor Yellow
    }
    Write-DarlingOperatorGuidance $groupName $true
    return $true
}

# Decided before step 4 stops an existing service, so a refusal here can never leave it stopped. On a domain controller the
# operator group is skipped (step 4b says so) and the install finishes; the Viewer and the CLI then run elevated.
$onDomainController = Test-DarlingDomainController
if ($onDomainController) {
    Write-Host "WARNING: this machine is a domain controller, which has no local groups, so the local group '$operatorGroupName' is NOT created and nothing is granted to it. The install continues. The Viewer and the CLI must be run elevated here: darling.json and the store's credentials are readable by SYSTEM, Administrators and the service account only." -ForegroundColor Yellow
}

# -AddOperator is checked here, before anything is stopped or changed: a name that does not resolve is an install that would
# otherwise run to its last step and only then fail to add anyone.
if ($AddOperator) {
    if ($onDomainController) {
        Write-Host "WARNING: -AddOperator is ignored: this machine is a domain controller, which has no local group to add '$AddOperator' to." -ForegroundColor Yellow
        $AddOperator = ''
    }
    else {
        try { $null = Resolve-DarlingOperatorAccount $AddOperator }
        catch { Fail "-AddOperator: $($_.Exception.Message) Nothing was installed." }
    }
}

# -- 4. Create or upgrade the service -------------------------------------------------------------

# $existing was resolved back at 1b, which needs to know fresh-versus-upgrade before it decides whether a
# bad install location is a refusal or a question. Nothing between there and here creates or removes the
# service, so it is the same answer.
# The registered path carries its quotes, as the MSI registers it (#6597). sc.exe strips a plain pair of quotes as it
# parses its command line, which is why "`"$serviceExe`"" registered the path bare, so the value has to go in as
# "\"path\"" (the outer pair is stripped, the \" pair is kept). How PowerShell turns a quoted native argument into a
# command line differs between Windows PowerShell 5.1 and PowerShell 7.x (and by $PSNativeCommandArgumentPassing), so
# the command line is handed over verbatim as ONE string, which behaves the same in all of them.
function Invoke-ScWithQuotedBinPath([string]$verb, [string]$restOfLine) {
    $argLine = "$verb `"$serviceName`" binPath= `"\`"$serviceExe\`"`" $restOfLine".TrimEnd()
    return Invoke-ScLine $argLine
}

# #11703: the service stops the managed PostgreSQL store when Windows sends it SERVICE_CONTROL_PRESHUTDOWN, which arrives before
# Windows signals the store's hidden console (a PostgreSQL 18 shutdown checkpoint under live writers is the PANIC and the crash
# recovery on the next start). SCM waits at most the service's preshutdown timeout for it to report STOPPED, and the default is
# 10 seconds since Windows 10 1703 (3 minutes before that), which the service's stop (its web, MCP, metrics and Slack hosts, up to
# 40 seconds, the worker's drains and flushes, up to 50, and the store's pg_ctl stop, up to 210) can outlast. 315 seconds is the
# service's host shutdown timeout of 300 seconds
# (DarlingWindowsServiceLifetime.ServiceShutdownTimeout, set only for a service) plus 15 for the process to exit. Keep it equal to
# DarlingWindowsServiceLifetime.PreshutdownTimeout, upgrade-darling.ps1 and docs/darling/install.md. ChangeServiceConfig2 reaches SCM
# at once, where a direct write of the PreshutdownTimeout registry value is read only at the next boot, and sc.exe has no switch for it.
$preshutdownTimeoutMilliseconds = 315000
function Set-DarlingPreshutdownTimeout([string]$name, [int]$milliseconds) {
    if (-not ('DarlingScmPreshutdown' -as [type])) {
        Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class DarlingScmPreshutdown
{
    [DllImport("advapi32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
    private static extern IntPtr OpenSCManagerW(string machine, string database, uint access);
    [DllImport("advapi32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
    private static extern IntPtr OpenServiceW(IntPtr manager, string name, uint access);
    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern bool ChangeServiceConfig2W(IntPtr service, uint level, ref uint info);
    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern bool CloseServiceHandle(IntPtr handle);

    // SERVICE_PRESHUTDOWN_INFO is one DWORD, the time-out in milliseconds. Returns 0, or the Win32 error.
    public static int Set(string name, uint milliseconds)
    {
        IntPtr manager = OpenSCManagerW(null, null, 0x0001); // SC_MANAGER_CONNECT
        if (manager == IntPtr.Zero) { return Marshal.GetLastWin32Error(); }
        try
        {
            IntPtr service = OpenServiceW(manager, name, 0x0002); // SERVICE_CHANGE_CONFIG
            if (service == IntPtr.Zero) { return Marshal.GetLastWin32Error(); }
            try
            {
                return ChangeServiceConfig2W(service, 7, ref milliseconds) ? 0 : Marshal.GetLastWin32Error(); // SERVICE_CONFIG_PRESHUTDOWN_INFO
            }
            finally { CloseServiceHandle(service); }
        }
        finally { CloseServiceHandle(manager); }
    }
}
'@
    }

    $error32 = [DarlingScmPreshutdown]::Set($name, [uint32]$milliseconds)
    if ($error32 -ne 0) {
        # A warning, not a stop: the service runs without it, and Windows then cuts the store's stop at shutdown short (#11703).
        Write-Host "WARNING: could not set the preshutdown time-out of '$name' to $milliseconds ms (Win32 error $error32), so SCM may not wait for the store to stop at a Windows shutdown." -ForegroundColor Yellow
        return $false
    }
    return $true
}

if ($MsiPhase) {
    # The package created the service (its ServiceInstall row) and starts and stops it; this script never touches the service itself (#6480).
    Write-Host "Service '$serviceName' is managed by the MSI package - not created, stopped or started here."
}
elseif ($existing) {
    Write-Host "Service already exists - upgrading its binPath in place (config, store data, and credentials untouched)."
    if ($existing.Status -ne 'Stopped') {
        Stop-Service -Name $serviceName -Force -NoWait
        (Get-Service -Name $serviceName).WaitForStatus('Stopped', [TimeSpan]::FromMinutes(6))
    }

    $scExit = Invoke-ScWithQuotedBinPath 'config' ''
    if ($scExit -ne 0) { Fail "sc.exe could not update the service '$serviceName' (exit $scExit). The service was stopped first and is not started again. Run 'sc.exe qc `"$serviceName`"' to see how it is registered, fix the cause, and re-run this script." }
}
else {
    # The space after binPath=/start=/obj= is sc.exe syntax. The virtual service account is
    # password-less, per-service, unprivileged - and mandatory-in-practice for the bundled
    # PostgreSQL, which refuses to run with administrative privileges (LocalSystem bricks it).
    $scExit = Invoke-ScWithQuotedBinPath 'create' "start= auto obj= `"NT SERVICE\$serviceName`""
    if ($scExit -ne 0) { Fail "sc.exe could not create the service '$serviceName' (exit $scExit). Run 'sc.exe query `"$serviceName`"' to see whether anything was registered, fix the cause, and re-run this script." }
    Write-Host "Created service '$serviceName' (NT SERVICE virtual account, automatic start)."
}

# Every path above leaves the service registered: created here, upgraded in place (sc config leaves the time-out as it was, so a
# service from before #11703 still has the default), or made by the package, which has no way to set it. Once per install: the MSI
# runs this script at PreStart (after InstallServices, before the service starts) and again at PostStart, which skips it.
if ($MsiPhase -ne 'PostStart') {
    if (Set-DarlingPreshutdownTimeout $serviceName $preshutdownTimeoutMilliseconds) {
        Write-Host "Set the preshutdown time-out of '$serviceName' to $preshutdownTimeoutMilliseconds ms (SCM waits that long for the store to stop at a Windows shutdown)."
    }
}

# #12009: the service restarts after its process dies without a stop. Every path above leaves the service registered, and the MSI's
# own recovery settings are in place by the PreStart phase, so the once-per-install rule of the time-out above applies here too. A
# failure is a warning, and a service that already has recovery actions keeps them.
if ($MsiPhase -ne 'PostStart') {
    $null = Set-DarlingServiceRecovery $serviceName
}

# The account the service ACTUALLY logs on as - NOT assumed to be the virtual account. Operators using
# integrated auth to monitored servers re-home the service to a domain account or gMSA (#1802, #1823),
# and the upgrade path above deliberately preserves that (sc config touches binPath only). The 4b
# hardening below must grant the account the service really runs as: rebuilding the DACL around the
# virtual account on a re-homed install would strip the operator's grant and lock the service out of
# its own config on the next start. Fresh installs resolve to the virtual account just created.
#
# Resolution failure is NOT a silent fallback. On the FRESH path the default is provably right - sc create
# above set that very account - so a WMI hiccup there costs nothing and only warns. On the UPGRADE path we
# do not know what the service was re-homed to, and guessing the virtual account is exactly the lockout
# this resolution exists to prevent, so it stops the install instead of quietly ACLing the wrong principal.
# sc.exe qc is tried first as a non-WMI second opinion, so a broken WMI repository alone cannot brick an
# upgrade; its field labels are localized, so a non-match there just falls through to the loud failure.
$serviceAccount = "NT SERVICE\$serviceName"
$startName = Get-DarlingServiceLogonName $serviceName

if ($startName) {
    if ($startName -eq 'LocalSystem') { $serviceAccount = 'NT AUTHORITY\SYSTEM' }
    else { $serviceAccount = $startName -replace '^\.\\', "$env:COMPUTERNAME\" }
}
elseif ($existing) {
    Fail @"
Could not determine which account service '$serviceName' logs on as, and it already existed before this run.
Assuming the default virtual account would re-ACL darling.json around 'NT SERVICE\$serviceName' and strip the
grant of whatever domain account or gMSA the service was re-homed to (#1802, #1823), locking it out of its own
config on the next start - so this install stops here instead. darling.json was not re-ACLed (step 1b2 locked the
install folder around the account the service already had); the service is stopped with its binPath already
updated.

Check the account, then re-run this script:
  sc.exe qc $serviceName
"@
}
else {
    Write-Host "Could not determine the service's logon account; using the virtual account 'NT SERVICE\$serviceName' that sc create just set." -ForegroundColor Yellow
}

# -- 4b. Lock down darling.json (#1647) -----------------------------------------------------------
# The config holds every monitored server's encryptedPassword plus the MCP bearer and web access tokens.
# They are DPAPI LocalMachine scope with an entropy constant that ships in the open-source repo, so READ
# access to this file IS the secret - the ACL is the boundary, the same posture the PG credential files get.
# Extracting the zip to a folder created directly under C:\ (the documented location) inherits
# BUILTIN\Users: Read & Execute from the root DACL, which hands every local user the lot.
#
# Runs AFTER service creation on purpose: the NT SERVICE virtual account has no SID to grant until sc.exe
# create has made it. Mirrors DarlingFileSecurity.HardenFile exactly - SYSTEM / Administrators / the service
# account get full control on both, and the operator group gets read on the LIVE CONFIG ONLY (the Viewer and
# the CLI verbs run as an unelevated operator and must still read darling.json; nothing reads a backup, #1769).
# NT AUTHORITY\INTERACTIVE gets nothing: it covered every logged-on user, not only the people who run the
# Viewer. Best-effort: a failure warns rather than aborting an otherwise good install, and the service
# re-asserts the live config's ACL at every startup. The operator group is the one thing that stops the
# install, once the files are locked and the service can read them: see the end of step 4b2.
#
# Covers darling.json AND its .bak-* siblings (#1721). The CLI's config-editing verbs back the file up
# before rewriting it, and File.Copy does NOT carry the source DACL - a backup takes the DIRECTORY's
# inheritable ACEs instead, so on an install under C:\ every past edit left a world-readable copy of the
# same secrets. The service hardens new backups itself now; these are the ones already on disk.
#
# The service account is also made the OWNER, best-effort and in a try of its own. Ownership carries
# WRITE_DAC implicitly, which is what lets the service re-assert this ACL at every start. Granting it
# FullControl below achieves the same thing today; owning the file means it still holds if someone later
# edits the DACL and drops that grant. Done AFTER the DACL and in its own try, so a SeRestorePrivilege
# failure cannot take the DACL down with it - the failure mode we are fixing came from a permissions call
# that silently did nothing.
#
# The operator group is created first because the grant below needs its SID. A failure to create it does not
# skip the hardening (that would leave darling.json readable by BUILTIN\Users): the files are locked to SYSTEM,
# Administrators and the service account without the group, which fails closed, and the install stops at the
# end of step 4b2 with the reason, not in this step (see there).
$operatorSid = $null
$operatorGroupProblem = $null
if (-not $onDomainController) {
    try { $operatorSid = Initialize-DarlingOperatorGroup $operatorGroupName }
    catch { $operatorGroupProblem = $_.Exception.Message }
}

# 4b to 4b2 and the TLS key verb ran in PreStart. The body is not re-indented, for the reason given at the start of the block at 1a.
if ($MsiPhase -ne 'PostStart') {

# Every path here is named with -LiteralPath (#4745). PowerShell reads [ and ] in a -Path value as wildcard
# characters, so under an install folder named with either, -Path finds no .bak files at all, and Get-Acl or
# Set-Acl -Path can resolve to a same-named file in a sibling folder (a[bc]d to abd) and harden that instead.
# darling.json is hardened by name below, so it is checked here the way the backups are: a darling.json with more
# than one name (a hard link) or one that is a link would take the service as its owner and a FullControl grant on
# the OTHER name or the file it points to as well. Refused, not skipped: the service reads this file, so there is no
# safe way to carry on with it (#5649). The names are counted through Get-DarlingFileNameCount, never from LinkType.
$configItem = Get-Item -LiteralPath $configPath -Force -ErrorAction SilentlyContinue
if ($null -ne $configItem -and (($configItem.Attributes -band [System.IO.FileAttributes]::ReparsePoint) -or (Get-DarlingFileNameCount $configPath) -ne 1)) {
    Fail ("$configPath has more than one name (it is a hard link), could not be checked, or is a link to another file, so its permissions cannot be set without also changing the other name or the file it points to. " +
        "The service is installed but has not been started. Replace it with an ordinary copy: copy it to a new file, delete the old darling.json, rename the copy to darling.json, then run this script again.")
}

$hardened = @()
$failed = @()
foreach ($secretFile in @($configPath) + @(Get-DarlingServiceWrittenRootFiles $root -BackupsOnly | ForEach-Object { $_.FullName })) {
    try {
        $wk = [System.Security.Principal.WellKnownSidType]
        $systemSid      = New-Object System.Security.Principal.SecurityIdentifier($wk::LocalSystemSid, $null)
        $adminsSid      = New-Object System.Security.Principal.SecurityIdentifier($wk::BuiltinAdministratorsSid, $null)
        $serviceSid     = (New-Object System.Security.Principal.NTAccount($serviceAccount)).Translate([System.Security.Principal.SecurityIdentifier])

        $acl = New-Object System.Security.AccessControl.FileSecurity
        # Protect the DACL and drop every inherited ACE: access is now EXACTLY the four rules below.
        $acl.SetAccessRuleProtection($true, $false)
        $full = [System.Security.AccessControl.FileSystemRights]::FullControl
        $read = [System.Security.AccessControl.FileSystemRights]::Read -bor [System.Security.AccessControl.FileSystemRights]::Synchronize
        $allow = [System.Security.AccessControl.AccessControlType]::Allow
        foreach ($sid in @($systemSid, $adminsSid, $serviceSid)) {
            $acl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($sid, $full, $allow)))
        }
        # The operator group's read goes to the LIVE config only. darling.json is read by the Viewer and the CLI
        # verbs as an unelevated operator; a .bak-* copy is read by nothing (#1769) - the only code that knows the
        # name is the code that creates it, and restoring one already needs elevation because writing darling.json
        # does. So a backup granting the group was a second copy of every encrypted password and access token,
        # readable by every member, buying nothing. Mirrors DarlingFileSecurity.HardenFile for backups. This DACL
        # is built from scratch, so an INTERACTIVE grant an earlier install left on the file is gone once Set-Acl
        # applies it, and the verification below fails the file if one is somehow still there.
        if ($secretFile -eq $configPath -and $operatorSid) {
            $acl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($operatorSid, $read, $allow)))
        }
        Set-Acl -LiteralPath $secretFile -AclObject $acl

        # The owner goes onto the file's CURRENT descriptor, never a fresh FileSecurity (#1957). Set-Acl applies
        # the whole descriptor it is handed, so a bare object carrying nothing but an owner also wrote an empty,
        # UNPROTECTED DACL - which re-enabled inheritance and handed BUILTIN\Users read straight back on an
        # install under C:\. Measured on a scratch layout under C:\: immediately after this step the file read
        # protected=False with BUILTIN\Users present, all four inherited ACEs back and every hardened ACE gone.
        # So the verification below was failing HONESTLY - the file really was exposed at that instant - and the
        # SECURITY WARNING that fired on three consecutive field installs was right about a hole this script had
        # just opened itself. It stayed invisible because #1818's startup sweep re-hardens the config and its
        # backups seconds later at the first service start, so an operator's before/after ACL captures both
        # looked correct and only the installer disagreed. Re-reading first keeps the DACL written above in the
        # descriptor that gets applied, which is what makes the verified state the FINAL state.
        try {
            $owner = Get-Acl -LiteralPath $secretFile
            $owner.SetOwner($serviceSid)
            Set-Acl -LiteralPath $secretFile -AclObject $owner
        }
        catch {
            # Not fatal: the explicit FullControl grant above already carries WRITE_DAC.
        }

        # VERIFY rather than assume. A permissions call that appears to succeed and leaves the file
        # readable is exactly what went unnoticed for months on a field box.
        $after = Get-Acl -LiteralPath $secretFile
        $exposed = $after.Access | Where-Object {
            $aceSid = $_.IdentityReference.Translate([System.Security.Principal.SecurityIdentifier])
            $_.AccessControlType -eq 'Allow' -and ($aceSid.IsWellKnown($wk::BuiltinUsersSid) -or $aceSid.IsWellKnown($wk::InteractiveSid))
        }
        if ($exposed -or -not $after.AreAccessRulesProtected) {
            $failed += $secretFile
        }
        else {
            $hardened += $secretFile
        }
    }
    catch {
        $failed += "$secretFile ($($_.Exception.Message))"
    }
}

if ($hardened.Count -gt 0) {
    if ($operatorSid) {
        Write-Host "Restricted $($hardened.Count) credential file(s) to SYSTEM, Administrators, and the service account (they hold encrypted passwords and access tokens). darling.json additionally allows read for members of the local group '$operatorGroupName', which the Viewer and the CLI verbs need without elevation; its .bak-* copies do not."
    }
    else {
        Write-Host "Restricted $($hardened.Count) credential file(s) to SYSTEM, Administrators, and the service account (they hold encrypted passwords and access tokens). darling.json has no operator read grant yet, because the local group '$operatorGroupName' could not be created."
    }
    Write-Host 'The service re-verifies and re-applies these ACLs on every start (#1818), so this is a floor rather than a one-time act: a later edit that loosens one is repaired at the next start without re-running the installer.'
}
if ($failed.Count -gt 0) {
    Write-Host ''
    Write-Host 'SECURITY WARNING: these files still are not restricted:' -ForegroundColor Red
    foreach ($f in $failed) { Write-Host "  $f" -ForegroundColor Red }
    Write-Host '  They hold every monitored server''s encrypted SQL password plus the MCP and web access tokens.' -ForegroundColor Red
    Write-Host '  Those are DPAPI LocalMachine blobs, so READ ACCESS IS THE SECRET - any local user who can open' -ForegroundColor Red
    Write-Host '  the file can recover all of it. Fix each one from an elevated prompt:' -ForegroundColor Red
    Write-Host "    icacls `"<file>`" /inheritance:d" -ForegroundColor Yellow
    Write-Host "    icacls `"<file>`" /remove:g `"BUILTIN\Users`" *S-1-5-4" -ForegroundColor Yellow
    Write-Host "    icacls `"<file>`" /grant `"$serviceAccount`:(F)`"" -ForegroundColor Yellow
    Write-Host '  ...or move the install out of a world-readable folder such as one created directly under C:\.' -ForegroundColor Red
    Write-Host ''
}

# Who gets the operator group's access is the administrator's decision: the script adds a member only when the administrator
# says so, at the end of the install (step 7: the answer to the question, or -AddOperator). Who to add, and the sign-out, are
# printed there. A group that could not be created stops the install, but at the end of step 4b2, not here.
if ($onDomainController) {
    Write-Host "Domain controller: the local group '$operatorGroupName' was not created and nothing was granted to it (see the warning above). Run the Viewer and the CLI elevated." -ForegroundColor Yellow
}
elseif (-not $operatorSid) {
    Write-Host "The local group '$operatorGroupName' could not be created: $operatorGroupProblem" -ForegroundColor Yellow
}

# -- 4b2. Grant the service its access to the locked tree (#4034) ----------------------------------------
# 1b2 locked the tree before anything ran from it, with no service to grant yet; sc.exe create has made the
# account now, so this runs the same lock again with it, which adds the service's Modify grant (it extracts
# pg-runtime into the tree) and re-verifies. After 4b on purpose: its files carry their own protected DACLs,
# which the tree's ACEs do not touch. Before the first start on purpose: the extraction needs the grant.
# upgrade-darling.ps1 runs the same function, so an install made before these steps is locked at its next
# upgrade.
Invoke-InstallTreeLock $serviceAccount

# A fresh install that could not make the operator group stops here, not back in step 4b where the failure
# happened. 1b2 locked the tree with no grant for the service, and sc.exe create registered it to start
# automatically, so a stop anywhere between those and the call above would leave a service that cannot read its
# own files. Now the service can, the files are locked closed, and nothing has started, so the refusal costs the
# operator one re-run, before Start-Service. (upgrade-darling.ps1 warns and carries on for the same condition:
# there the service is already installed and its own start tightens the files again.)
if (-not $operatorSid -and -not $onDomainController) {
    Fail @"
Could not create the local group '$operatorGroupName': $operatorGroupProblem
darling.json is restricted to SYSTEM, Administrators and the service account, so nothing is open to other accounts, but the
Viewer and the CLI cannot read it without elevation until the group exists. The install stops here, before
the service starts. Create the group from an elevated prompt, then re-run this script:
  net localgroup "$operatorGroupName" /add
"@
}

# The TLS private-key files darling.json names (#5700): the service exe's own verb sets their permissions, after the last tree lock
# above so the lock cannot undo it and before the service starts. A key file in the install folder is limited to SYSTEM and
# Administrators with Read for the service account; a key file outside the install folder is reported and left as it is. A verb
# that could not run is a warning with the command to run by hand, and the install carries on.
$tlsKeyWarning = Invoke-DarlingTlsKeyFileHardening $serviceExe $configPath
if ($tlsKeyWarning) { Write-Host "WARNING: $tlsKeyWarning" -ForegroundColor Yellow }

}  # end of the PreStart-and-by-hand block that starts at 4b

# -- 4b3. Create the store folder before the service does -------------------------------------------------
# The store folder is the parent of postgres.dataDirectory: %ProgramData%\PerformanceMonitorDarling unless
# darling.json says otherwise. It holds the PostgreSQL data directory, the service log and every role
# credential, and the service runs initdb inside it on first start. An ordinary user can create a folder
# under C:\ProgramData and would then OWN it - owners can rewrite the folder's ACL and read everything the
# service writes there - so the folder has to exist, owned by Administrators and locked, before the service
# has a chance to create it. The folder is made, opened and changed through one handle, never by its name, and
# what is already in it under the names the service writes into is checked before and after the lock (see
# Initialize-DarlingStoreFolder). The ACL below is the one the service applies on every start: SYSTEM,
# Administrators and the service account in full, inherited by everything below, and the operator group
# Traverse on this folder only, so a member can open a credential file by its known path but cannot list the
# folder or reach the data directory. Nothing else is granted, and the DACL does not inherit.

$storeFolder = Get-DarlingStoreFolder $configPath
if ($MsiPhase -eq 'PostStart') {
    # PreStart secured it before the service started; step 7 only needs to know where it is.
}
elseif ($storeFolder) {
    try { Initialize-DarlingStoreFolder $storeFolder $serviceAccount $operatorSid (Get-DarlingDataDirectory $configPath) $serviceName }
    catch {
        Fail @"
The store folder '$storeFolder' could not be secured before the service's first start: $($_.Exception.Message)
The service was not started: it would run initdb inside a folder this script could not lock. Fix the folder, then re-run this script.
"@
    }
    Write-Host "Store folder '$storeFolder' is owned by Administrators and locked to SYSTEM, Administrators and the service account; the operator group can only traverse it."
}
else {
    Write-Host 'No store folder to secure here: postgres.managed is false, or darling.json could not be read or names a data directory this script does not handle. The service creates and locks its own store folder on first start.'
}

# -- 4c. Firewall rules (#1771) --------------------------------------------------------------------
# The service runs as an unprivileged virtual account that CANNOT create firewall rules. It used to try on
# every start and fail "Access is denied" each time - harmless where the rules already existed from a manual
# setup, but on a FRESH networked install nothing ever created them, so remote MCP/web/store clients were
# simply blocked. Networked is the normal deployment mode, so rule management belongs here, in the elevated
# install, and the running service only verifies.
#
# The exe does the work (--configure-firewall) rather than this script building rules itself: the rule names,
# the ports, and above all WHETHER a surface is really exposed come from the same resolvers the service
# fail-closes on, so a config the service degrades to loopback never gets an open port, and the service's own
# start-up check always reaches the same verdict the installer just acted on. Idempotent, so an upgrade
# re-running it is a no-op, and it needs only darling.json - no store, no credentials - so it is safe here,
# BEFORE the first start.
#
# On a FRESH install that is not merely safe, it is the only correct time: config_service does not exist yet
# and is seeded FROM darling.json, so the file is the control plane's future answer and cannot be wrong.
# On an UPGRADE it can be: the store already holds a port that may have been moved in the Viewer, and the
# managed store is a child of the service, so with the service stopped there is nothing here to ask. That is
# what 5a below exists for - see the reasoning there.
#
# Best-effort: a firewall failure warns rather than aborting an otherwise good install. Re-run it by hand.
function Invoke-FirewallReconcile {
    & $serviceExe --configure-firewall
    if ($LASTEXITCODE -ne 0) {
        Write-Host ''
        Write-Host "Firewall rules were not fully configured (exit $LASTEXITCODE). The service will still run, and" -ForegroundColor Yellow
        Write-Host 'will log which rule is missing on each start. Re-run from an elevated prompt:' -ForegroundColor Yellow
        Write-Host "  & `"$serviceExe`" --configure-firewall" -ForegroundColor Yellow
        Write-Host ''
    }
}

if ($MsiPhase -ne 'PostStart') { Invoke-FirewallReconcile }

# PreStart ends here: the package starts the service next, and PostStart is the run after that (#6480).
if ($MsiPhase -eq 'PreStart') {
    Write-Host 'PreStart done: permissions, operator group, store folder and firewall rules are in place. The package starts the service next.' -ForegroundColor Green
    exit 0
}

# -- 5. Start + wait until the service is ready (#6470) -------------------------------------------
# "Running" only means the process is up. The first start still unpacks the bundled Postgres, runs initdb (its own timeout is
# 180 seconds), migrates the store and provisions the roles before the collection loop starts, and a failure in any of those
# leaves the service Running with nothing collected. So the install waits for the service's own words: its log, which is the
# one place every service surface already writes. The service logs "Postgres store ready" when the store is created and
# migrated, and "collection loop started" when collection begins; a startup it cannot get past logs a CRITICAL line instead.
# The collection loop starting is the ready signal, not a row in collection_log: a fresh install may list no servers yet, and
# then no collection would ever be written. The log is read by timestamp, so an upgrade does not mistake the previous run's
# lines for this one's.
$readyTimeoutSeconds = 420
$serviceLogDirectory = Join-Path ([Environment]::GetFolderPath('CommonApplicationData')) 'PerformanceMonitorDarling\logs'

# The service's log entries written at or after $since, oldest first. A line is "yyyy-MM-dd HH:mm:ss.fff [LEVEL] [category]
# message"; a line that does not start that way continues the entry above it. The files are read with sharing, because the
# service has today's open for append. Nothing here throws: a log that cannot be read yet is no entries. Callers wrap the call
# in @() so zero or one entry is still an array.
function Get-DarlingServiceLogEntries([string]$logDirectory, [datetime]$since) {
    $entries = New-Object System.Collections.Generic.List[object]
    if (-not (Test-Path -LiteralPath $logDirectory -PathType Container)) { return @() }
    $files = @(Get-ChildItem -LiteralPath $logDirectory -Filter 'darling-service_*.log' -File -ErrorAction SilentlyContinue |
        Where-Object { $_.LastWriteTime -ge $since } | Sort-Object Name)
    foreach ($file in $files) {
        try {
            $stream = [System.IO.File]::Open($file.FullName, [System.IO.FileMode]::Open, [System.IO.FileAccess]::Read, [System.IO.FileShare]::ReadWrite)
            try { $text = (New-Object System.IO.StreamReader($stream)).ReadToEnd() } finally { $stream.Dispose() }
        }
        catch { continue }
        $current = $null
        foreach ($line in ($text -split "`r?`n")) {
            if ($line -match '^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}) \[([A-Z? ]{5})\] \[[^\]]*\] (.*)$') {
                $time = [datetime]::ParseExact($Matches[1], 'yyyy-MM-dd HH:mm:ss.fff', [System.Globalization.CultureInfo]::InvariantCulture)
                if ($time -ge $since) {
                    $current = [pscustomobject]@{ Time = $time; Level = $Matches[2].Trim(); Text = $Matches[3] }
                    $entries.Add($current)
                }
                else { $current = $null }
            }
            elseif ($current -and $line.Trim()) { $current.Text += "`n" + $line.TrimEnd() }
        }
    }
    return $entries.ToArray()
}

# What the entries say about the start: 'Ready' once the collection loop has started (whatever failed and retried before it),
# 'Failed' when the service logged a startup failure it will not get past without help, otherwise 'Waiting'. The failure lines
# are the service's CRITICAL startup lines only: a CRITICAL line about a file's permissions is a warning to read, not a start
# that failed, so it does not stop the wait. The sustained-retry criticals (#4508: "...within the Ns retry budget ...; this is
# still a recoverable failure, so it keeps retrying") are logged at ~120 seconds while the service keeps trying every minute, so
# they are not terminal either: a store that comes up at 180 seconds still reaches the collection loop inside the wait.
function Get-DarlingStartupVerdict($entries) {
    $failurePattern = '^(Cannot load configuration|Configuration problem|Managed Postgres bootstrap|Cannot reach or migrate the Postgres store|postgres\.managed = true requires)'
    foreach ($entry in $entries) {
        if ($entry.Text -match '^PerformanceMonitor Darling collection loop started') { return [pscustomobject]@{ State = 'Ready'; Lines = @() } }
    }
    $failures = @($entries | Where-Object { $_.Level -eq 'CRIT' -and $_.Text -match $failurePattern -and $_.Text -notmatch 'still a recoverable failure' })
    if ($failures.Count -gt 0) { return [pscustomobject]@{ State = 'Failed'; Lines = $failures } }
    return [pscustomobject]@{ State = 'Waiting'; Lines = @() }
}

# The log lines that explain a start that did not finish: the warnings, errors and critical lines since the start, newest last.
function Get-DarlingStartupProblemLines($entries, [int]$last = 12) {
    $problems = @($entries | Where-Object { $_.Level -in @('WARN', 'ERROR', 'CRIT') })
    if ($problems.Count -gt $last) { $problems = @($problems | Select-Object -Last $last) }
    return @($problems | ForEach-Object {
        $first = ($_.Text -split "`n")[0]
        if ($first.Length -gt 400) { $first = $first.Substring(0, 400) + '...' }
        '{0} [{1}] {2}' -f $_.Time.ToString('HH:mm:ss'), $_.Level, $first
    })
}

# The one sentence that says what to do about a start that did not finish, true for the state it ended in: a logged failure and a
# stopped service are not retrying anything, and a wait that merely ran out of time may be a store that is still being tried.
function Get-DarlingStartupRemedy([string]$state, [int]$problemLineCount, [string]$serviceName) {
    $restart = "'Restart-Service -Name `"$serviceName`"'"
    switch ($state) {
        'Failed' { return "The service logged a startup failure it will not get past without help. Fix what the lines above say, then restart it ($restart), or re-run this script." }
        'Stopped' { return "The service is not running. Read the log lines above if there are any, fix what they say, then start it ('Start-Service -Name `"$serviceName`"'), or re-run this script." }
    }
    if ($problemLineCount -gt 0) { return "The service may still be retrying a store it cannot reach. Fix what the lines above say, then restart it ($restart), or re-run this script." }
    return "The service may only be slow. Check the log again in a minute; if it stays quiet, restart it ($restart) or re-run this script."
}

# What the end of the run says about a start that did not finish, and the exit code it ends with. By hand the install failed, so the
# exit is 1. Under -MsiPhase a nonzero exit rolls the whole package back, and by PostStart the store may already have migrated: the
# old binaries would go back on a newer store. So the package keeps its install, the same problem and remedy are written as a warning
# into the MSI log, and the exit is 0 (#6480).
function Write-DarlingNotReadyVerdict([string]$startupProblem, [string]$startupRemedy, [string]$msiPhase) {
    if ($msiPhase) {
        Write-Host "WARNING: installed, but not ready: $startupProblem" -ForegroundColor Yellow
        Write-Host $startupRemedy -ForegroundColor Yellow
        return 0
    }
    Write-Host "Installed, but not ready: $startupProblem" -ForegroundColor Red
    Write-Host $startupRemedy -ForegroundColor Yellow
    return 1
}

# Waits until the service is ready, has logged a startup failure, has stopped, or $timeoutSeconds have passed, and says which:
# State is Ready, Failed, Stopped or TimedOut, with the entries read last. Progress goes to the console: each step the service
# logs once, and a line every 30 seconds with its latest log line, so a long initdb does not look like a hang. The log, the
# service state and the sleep are parameters so a test can stand in for the machine; the elapsed time is the sum of the sleeps.
function Wait-DarlingServiceReady([string]$serviceName, [string]$logDirectory, [datetime]$since, [int]$timeoutSeconds,
    [int]$pollSeconds = 3, [scriptblock]$getEntries = $null, [scriptblock]$getStatus = $null, [scriptblock]$sleep = $null) {
    if (-not $getEntries) { $getEntries = { param($dir, $from) Get-DarlingServiceLogEntries $dir $from } }
    if (-not $getStatus) { $getStatus = { param($name) (Get-Service -Name $name -ErrorAction SilentlyContinue).Status } }
    if (-not $sleep) { $sleep = { param($seconds) Start-Sleep -Seconds $seconds } }
    $elapsed = 0
    $reported = @{}
    $lastBeat = 0
    while ($true) {
        $entries = @(& $getEntries $logDirectory $since)
        $verdict = Get-DarlingStartupVerdict $entries
        foreach ($step in @(
                @{ Pattern = '^Loaded configuration from'; Text = 'darling.json read' },
                @{ Pattern = '^Postgres store ready'; Text = 'store ready and migrated' })) {
            if (-not $reported.ContainsKey($step.Text) -and @($entries | Where-Object { $_.Text -match $step.Pattern }).Count -gt 0) {
                $reported[$step.Text] = $true
                Write-Host ("  [{0,3}s] {1}" -f $elapsed, $step.Text)
            }
        }
        if ($verdict.State -ne 'Waiting') {
            return [pscustomobject]@{ State = $verdict.State; Seconds = $elapsed; Entries = $entries }
        }
        $status = & $getStatus $serviceName
        if ($status -ne 'Running' -and $status -ne 'StartPending') {
            return [pscustomobject]@{ State = 'Stopped'; Seconds = $elapsed; Entries = $entries }
        }
        if ($elapsed -ge $timeoutSeconds) {
            return [pscustomobject]@{ State = 'TimedOut'; Seconds = $elapsed; Entries = $entries }
        }
        if ($elapsed - $lastBeat -ge 30) {
            $lastBeat = $elapsed
            $latest = if ($entries.Count -gt 0) { (($entries[$entries.Count - 1].Text -split "`n")[0]) } else { 'nothing logged yet' }
            if ($latest.Length -gt 100) { $latest = $latest.Substring(0, 100) + '...' }
            Write-Host ("  [{0,3}s] still starting - latest log line: {1}" -f $elapsed, $latest)
        }
        & $sleep $pollSeconds
        $elapsed += $pollSeconds
    }
}

# The web dashboard address the service logged for this start ("Starting web dashboard on http://localhost:5153 ..."), or $null.
# A LAN-exposed dashboard logs the address it LISTENS on, and a wildcard listen (0.0.0.0 or ::) is not an address a browser can
# open, so the machine's name stands in for it.
function Get-DarlingWebAddress($entries, [string]$machineName = $env:COMPUTERNAME) {
    $address = $null
    foreach ($entry in $entries) {
        if ($entry.Text -match '^Starting web dashboard on (https?://\S+)') { $address = $Matches[1] }
    }
    if ($address -and $machineName) {
        $address = $address -replace '^(https?://)(0\.0\.0\.0|\[::\]|::)(?=:\d+)', ('${1}' + $machineName)
    }
    return $address
}

# How many servers darling.json listed when the service loaded it, or $null when it did not log that yet.
function Get-DarlingConfiguredServerCount($entries) {
    $count = $null
    foreach ($entry in $entries) {
        if ($entry.Text -match '^Loaded configuration from .*: (\d+) server\(s\)') { $count = [int]$Matches[1] }
    }
    return $count
}

# Under -MsiPhase the package has already started the service (StartServices runs before PostStart), so this script does not start
# it, and "now" is not when it started: on a warm upgrade the store can be ready within seconds, before this script got here, and a
# wait that began later would never see the line. The start is the service process's own (#6480). If that cannot be read, two
# minutes back is close enough, and the verdict only reads this start's lines or the ones just before it.
function Get-DarlingServiceStartedAt([string]$serviceName) {
    try {
        $servicePid = [int](Get-CimInstance -ClassName Win32_Service -Filter "Name='$serviceName'" -ErrorAction Stop).ProcessId
        if ($servicePid -gt 0) { return (Get-Process -Id $servicePid -ErrorAction Stop).StartTime }
    }
    catch { $null = $_ }
    return (Get-Date).AddMinutes(-2)
}

if ($MsiPhase) {
    $startedAt = Get-DarlingServiceStartedAt $serviceName
}
else {
    $startedAt = Get-Date
    Start-Service -Name $serviceName
    (Get-Service -Name $serviceName).WaitForStatus('Running', [TimeSpan]::FromSeconds(60))
}
Write-Host "Service is Running. Its first start unpacks the bundled Postgres, creates the store if there is none yet (up to 3 minutes), migrates it and starts collection." -ForegroundColor Green
Write-Host "Waiting for it to be ready (up to $([int]($readyTimeoutSeconds / 60)) minutes). It has not hung; do not stop it..." -ForegroundColor Cyan
$ready = Wait-DarlingServiceReady $serviceName $serviceLogDirectory $startedAt $readyTimeoutSeconds
$startupProblem = $null
if ($ready.State -eq 'Ready') {
    Write-Host "Service is ready: the store is up and collection has started ($($ready.Seconds) seconds)." -ForegroundColor Green
}
else {
    $startupProblem = switch ($ready.State) {
        'Failed' { 'The service logged a startup failure and is not collecting.' }
        'Stopped' { 'The service stopped while starting.' }
        default { "The service was not ready after $($ready.Seconds) seconds." }
    }
    Write-Host ''
    Write-Host "WARNING: $startupProblem" -ForegroundColor Red
    $problemLines = @(Get-DarlingStartupProblemLines $ready.Entries)
    if ($problemLines.Count -gt 0) {
        Write-Host 'The log lines that explain it (newest last):' -ForegroundColor Yellow
        foreach ($problemLine in $problemLines) { Write-Host "  $problemLine" -ForegroundColor Yellow }
    }
    else {
        Write-Host 'The service has logged no warning or error since it started, so it may only be slow. Check again in a minute.' -ForegroundColor Yellow
    }
    $startupRemedy = Get-DarlingStartupRemedy $ready.State $problemLines.Count $serviceName
    Write-Host ''
}
# #12001: the service names its log file with the host's local date, so print today's file name, not the pattern.
Write-Host ("Primary log: $serviceLogDirectory\darling-service_{0}.log" -f (Get-Date).ToString('yyyyMMdd'))

# -- 5a. Re-reconcile the firewall on an UPGRADE (#2436) -------------------------------------------
# The 4c call ran with the service stopped, which on a managed install means the store was down too - it is
# a child of the service. So on an upgrade the verb fell back to darling.json's mcp.port / web.port, and on
# a box whose port was later moved in the Viewer's Settings that is the WRONG port: the rule lands where
# nothing listens while the served port stays shut. The verb says so when it falls back, and the running
# service's own start-up check then WARNs the exact command - so this always did self-heal with one operator
# action. This removes the need for that action in the case where it was never necessary, because the store
# is up now and can simply be asked.
#
# Only on an upgrade, and that is the point rather than an optimisation. On a fresh install the first start
# is doing initdb and the first migration for ~2 minutes, so a second call here could not read the store
# either - it would re-print the same fallback disclosure more loudly about a port that, on a fresh box, is
# by definition correct. Skipping it by construction beats skipping it by hoping the timing works out.
#
# Not a guarantee: the store answers when it answers, and the verb bounds its read to ten seconds. If it
# still cannot, this run says exactly what the 4c run said and the operator has the same remedy they had
# before - so the window narrows rather than closing, which is the honest claim. The verb is idempotent, so
# a redundant run costs nothing but output.
if ($isUpgrade) {
    Write-Host ''
    Write-Host 'Re-applying the firewall rules now that the store can answer (upgrade path)...' -ForegroundColor Cyan
    Invoke-FirewallReconcile
}

# -- 5b. Optional guided network setup ------------------------------------------------------------
# Runs elevated (this whole script is), so the wizard's restart-to-apply works, and its restart is what
# generates the store TLS cert on the first exposed start. Loopback-only stays the default without -Network.
if ($Network) {
    Write-Host ''
    Write-Host 'Launching the guided network-exposure wizard (--configure-network)...' -ForegroundColor Cyan
    & $serviceExe --configure-network

    # The wizard just rewrote the exposure, so the rules created above no longer match darling.json - a newly
    # exposed endpoint has no rule yet, and one turned back off has a stale one. Re-reconcile (idempotent).
    Write-Host ''
    Write-Host 'Re-applying the firewall rules to match the new exposure...' -ForegroundColor Cyan
    Invoke-FirewallReconcile
}

# -- 6. Viewer shortcuts --------------------------------------------------------------------------
if (-not $NoShortcuts -and -not $MsiPhase) {
    if (Test-Path -LiteralPath $viewerExe) {
        # GetFolderPath returns '' for Desktop/StartMenu whenever there is no loaded user profile - a
        # Windows service, a scheduled task, a CI runner, a remote/SSM session - and Join-Path then
        # throws. Guard it: keep only the targets whose folder resolves, and skip cleanly otherwise.
        # The all-users folders, not the running account's: this script runs elevated, often as an administrator
        # account that is not the person who will open the Viewer, and that account's own Desktop is not theirs
        # (#6475). The public Desktop and the all-users Start Menu show the shortcut to everyone on the machine.
        $targets = @(Get-DarlingShortcutPaths @('CommonDesktopDirectory', 'CommonPrograms'))
        if ($targets.Count -gt 0) {
            $shell = New-Object -ComObject WScript.Shell
            foreach ($lnkPath in $targets) {
                $lnk = $shell.CreateShortcut($lnkPath)
                $lnk.TargetPath = $viewerExe
                $lnk.WorkingDirectory = Split-Path $viewerExe
                $lnk.Description = 'PerformanceMonitor Darling Viewer'
                $lnk.Save()
            }
            Write-Host "Created 'Darling Viewer' shortcuts ($($targets.Count)). Pin to taskbar from the Start Menu entry if wanted."
        }
        else {
            Write-Host 'No interactive Desktop/Start Menu (non-interactive or SYSTEM context) - skipping viewer shortcuts.' -ForegroundColor Yellow
        }
    }
    else {
        Write-Host 'viewer\PerformanceMonitor.Darling.Viewer.exe not found - skipping shortcuts.' -ForegroundColor Yellow
    }
}

# -- 7. Offer to add the signed-in person to the operator group (#6478) -----------------------------------
# No group on a domain controller, so no question there. The group exists by now on any other machine: a group that could not
# be made stopped the install at 4b2.
if ($operatorSid) {
    # Under -MsiPhase nobody can answer (a custom action has no console), so the question is never asked: the MSI's OPERATORACCOUNT
    # arrives as -AddOperator, and without it the closing guidance says who to add (#6480).
    $null = Invoke-DarlingOperatorStep $operatorGroupName $AddOperator ([bool]($NoOperatorPrompt -or $MsiPhase)) $configPath $storeFolder
}

# True when darling.json's "web" block turns the dashboard on. The match stays inside that block (nested braces one level deep, such as
# network, are skipped over; the braces are hex escapes so a brace counter reading this function stays balanced), so a later block's "enabled": true (alerts, analysis, mcp) cannot answer for a web block that says false.
function Test-DarlingWebEnabledText([string]$configText) {
    return [bool]($configText -match '(?s)"web"\s*:\s*\x7B(?:[^\x7B\x7D]|\x7B[^\x7B\x7D]*\x7D)*?"enabled"\s*:\s*true')
}

# -- 8. Next steps (#6470) --------------------------------------------------------------------------
# What the web dashboard's address is comes from the service's own log line for this start. The web host starts a few seconds
# after the store is ready, so when darling.json turns the dashboard on, wait for that line briefly.
$entriesNow = @(Get-DarlingServiceLogEntries $serviceLogDirectory $startedAt)
$webAddress = Get-DarlingWebAddress $entriesNow
$webEnabledInConfig = $false
if (-not $startupProblem -and -not $webAddress -and (Test-Path -LiteralPath $configPath -PathType Leaf)) {
    $configText = Get-Content -LiteralPath $configPath -Raw -ErrorAction SilentlyContinue
    if (Test-DarlingWebEnabledText $configText) {
        $webEnabledInConfig = $true
        for ($waited = 0; $waited -lt 15 -and -not $webAddress; $waited += 3) {
            Start-Sleep -Seconds 3
            $webAddress = Get-DarlingWebAddress @(Get-DarlingServiceLogEntries $serviceLogDirectory $startedAt)
        }
    }
}
$serverCount = Get-DarlingConfiguredServerCount $entriesNow

Write-Host ''
if ($startupProblem) {
    exit (Write-DarlingNotReadyVerdict $startupProblem $startupRemedy $MsiPhase)
}
Write-Host 'Done. Next steps:' -ForegroundColor Green
Write-Host "  1. Open the Viewer: the 'Darling Viewer' shortcut on the Desktop or in the Start Menu, or $viewerExe"
if ($serverCount -gt 0) {
    Write-Host "  2. darling.json already lists $serverCount server(s), so collection for them has started and their first data appears within a few minutes. Add more with 'Add Server' in the Viewer."
}
else {
    Write-Host "  2. Add your first SQL Server: click 'Add Server' in the Viewer's sidebar, or run:  & `"$serviceExe`" --add-server --help"
}
if ($webAddress) {
    Write-Host "  3. The web dashboard is on: $webAddress   (sign in with the token from:  & `"$serviceExe`" --print-web-token )"
}
elseif ($webEnabledInConfig) {
    # Turned on in darling.json but no address was logged during the wait above: say so, and where to look, instead of leaving the line out.
    Write-Host "  3. The web dashboard is turned on in darling.json, but the service did not report its address within 15 seconds. It may still be starting, or it did not start: its log is in $serviceLogDirectory (look for 'web dashboard')."
}

}
finally { Restore-DarlingInstallDefaultOwner $defaultOwnerChange.Previous }
