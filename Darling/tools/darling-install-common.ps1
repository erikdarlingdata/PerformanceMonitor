# The functions install-darling.ps1, upgrade-darling.ps1 and uninstall-darling.ps1 share. Each of them checks this file
# (Get-DarlingScriptLibraryProblem) and then loads it from its own folder, never from anywhere else. It holds functions only:
# nothing here runs when it is loaded, and a function that differs between the scripts stays in each of them.

# Read-only counterpart to Lock-DarlingInstallTree, for #4043: is $path ALREADY writable by someone outside
# $trusted, right now, before anything is locked or a service account even exists? #4038's lock only stops
# FURTHER writes - it never inspects what is already on disk, so a binary swapped in the gap between
# extracting the zip and running this script survives the lock untouched. This is the check that catches
# that gap, called at 1a on the install root before the lock ever runs.
#
# -Recurse walks every file and directory below $path too (round-1 review, #4043, M2). Checking only the
# root and the service exe missed the case where the root was RE-PERMISSIONED after extraction and the lock
# then erases the evidence: Lock-DarlingInstallTree's own walk resets every child's owner and explicit write
# grants as it goes, so once a tree has been through it once, a child a stranger created or replaced no
# longer shows anything at the root to catch - re-doing that same post-lock verification here, before the
# lock has run, is not redundant, it is the only time this evidence still exists. A descendant's OWNER is
# always checked (ownership is never inherited, so a re-permissioned root cannot paper over who created a
# child), but only its EXPLICIT (non-inherited) write grants are - an inherited ACE just repeats whatever
# $path's own DACL already says, which this function checks on $path directly; re-checking the same fact on
# every descendant of a tree the size of a shipped pg-runtime would cost real time for nothing new to learn.
# A junction or link below $path is never descended into (same rule Lock-DarlingInstallTree's own walk
# applies) and is reported on sight instead - a real install never holds one.
#
# The write-rights bitmask mirrors Lock-DarlingInstallTree's: the named rights (write, append/create, the
# two attribute bits, delete, change-permissions, take-ownership) plus the two generic bits an inherited ACE
# can carry instead of the specific ones. The return is principal NAMES, not SIDs: this fires as a refusal
# an operator has to act on, and 'S-1-5-11' means nothing to most of them, so each is translated back to an
# account or group name where Windows can, and left as the raw SID only when it can't (an orphaned SID from
# a deleted account).
#
# CREATOR OWNER, CREATOR GROUP and their two SERVER twins (S-1-3-0..3) are excluded by SID, not by leaving
# them out of $trusted: they are inherit-only templates that grant nothing on an object that already
# exists, only rights a CHILD inherits when someone later CREATES one under this path - and creating that
# child needs write/create rights on THIS path, which the rest of this check already tests for every other
# principal. Flagging the template ACE itself refused C:\Program Files and C:\Program Files\dotnet on this
# machine (round-1 review, #4043) - the very fix the refusal below recommends, both carrying CREATOR OWNER
# by default.
#
# OWNER RIGHTS (S-1-3-4) is different and is NOT in that exclusion list: unlike the four above it can
# redefine what the OWNER may do instead of the implicit full control an owner otherwise gets, so the ACE
# itself never names the real risk either way - what matters is WHO the owner is. An owner outside $trusted
# holds WRITE_DAC and WRITE_OWNER implicitly and can grant itself anything regardless of what the DACL
# currently says, the same fact Lock-DarlingInstallTree's own post-lock walk already acts on ("owned by").
# So the owner is checked directly here too, rather than trying to read that ACE.
#
# -ServiceSids (#5627) are the service's own accounts (Get-DarlingServiceSids). They are trusted as owner and as
# a write grantee only in the folders and files the service writes (Test-DarlingServiceWrittenPath, one list
# shared with Lock-DarlingInstallTree; -ServiceDirectories are the extra folders Get-DarlingExtraServiceWriteDirectories
# returns for it). Everywhere else in the tree, $path itself included, they are named like
# any other account: the lock gives the service read and execute on $path, so a write right there is not one
# the lock put there. A caller that passes none (a source build, which the service never writes to) trusts
# them nowhere.
#
# The return is the finding TEXTS, or with -AsRecords one object per finding (Kind: Grant, Owner, Link, HardLink,
# Unreadable or Unlisted; Path; Text, the same line the text form returns; IsFile, from the item the walk itself
# listed) for the callers that decide something from what a finding IS, never from its text (#5649).
function Get-UntrustedWriteGrantees([string]$path, [array]$trusted, [switch]$Recurse, [array]$serviceSids = @(), [array]$serviceDirectories = @(), [switch]$AsRecords) {
    $rights = [System.Security.AccessControl.FileSystemRights]
    $allow = [System.Security.AccessControl.AccessControlType]::Allow
    $sidType = [System.Security.Principal.SecurityIdentifier]
    $wk = [System.Security.Principal.WellKnownSidType]
    $inheritOnlyTemplates = @(
        (New-Object System.Security.Principal.SecurityIdentifier($wk::CreatorOwnerSid, $null)),
        (New-Object System.Security.Principal.SecurityIdentifier($wk::CreatorGroupSid, $null)),
        (New-Object System.Security.Principal.SecurityIdentifier($wk::CreatorOwnerServerSid, $null)),
        (New-Object System.Security.Principal.SecurityIdentifier($wk::CreatorGroupServerSid, $null)))
    $write = [int64]($rights::WriteData -bor $rights::AppendData -bor $rights::WriteAttributes -bor $rights::WriteExtendedAttributes -bor $rights::Delete -bor $rights::DeleteSubdirectoriesAndFiles -bor $rights::ChangePermissions -bor $rights::TakeOwnership) -bor 0x10000000 -bor 0x40000000

    function New-DarlingWriteFinding([string]$kind, [string]$findingPath, [string]$text, [bool]$isFile = $false) {
        return [pscustomobject]@{ Kind = $kind; Path = $findingPath; Text = $text; IsFile = $isFile }
    }
    # $item is what the walk listed for $itemPath ($null for $path itself). The file-or-folder answer comes from it,
    # never from a second look at the disk, so the check and the listing cannot disagree (#5649).
    function Get-DarlingOneObjectWriteFindings([string]$itemPath, [bool]$includeInherited, $item = $null) {
        $isFile = [bool]($null -ne $item -and -not $item.PSIsContainer)
        try { $acl = Get-Acl -LiteralPath $itemPath -ErrorAction Stop }
        catch { return @(New-DarlingWriteFinding 'Unreadable' $itemPath "$itemPath (its permissions could not be read: $($_.Exception.Message))" $isFile) }
        $ownerTrusted = $trusted
        $granteeTrusted = $trusted
        if (@($serviceSids).Count -gt 0) {
            if (Test-DarlingServiceWrittenPath $path $itemPath $serviceDirectories $item) { $ownerTrusted = @($trusted) + @($serviceSids); $granteeTrusted = $ownerTrusted }
        }
        $bad = @($acl.GetAccessRules($true, $includeInherited, $sidType) | Where-Object {
            $_.AccessControlType -eq $allow -and (([int64]$_.FileSystemRights) -band $write) -ne 0 -and $granteeTrusted -notcontains $_.IdentityReference -and $inheritOnlyTemplates -notcontains $_.IdentityReference })
        $result = @($bad | ForEach-Object {
            $grantee = $_.IdentityReference
            $name = try { $grantee.Translate([System.Security.Principal.NTAccount]).Value } catch { $grantee.Value }
            New-DarlingWriteFinding 'Grant' $itemPath "$name on $itemPath" $isFile
        })
        $owner = $acl.GetOwner($sidType)
        if ($ownerTrusted -notcontains $owner) {
            $name = try { $owner.Translate([System.Security.Principal.NTAccount]).Value } catch { $owner.Value }
            $result += New-DarlingWriteFinding 'Owner' $itemPath "$itemPath (owned by $name)" $isFile
        }
        return @($result)
    }

    $result = @(Get-DarlingOneObjectWriteFindings $path $true)
    if ($Recurse) {
        # -ErrorVariable, so a folder the walk cannot list is a finding of its own (#4043 round-2 review).
        # Skipped silently, nothing under it reached the checks above and the tree read as clean.
        # Compared in one canonical long spelling (Get-DarlingCanonicalPath), so an install folder handed in as a short path
        # (C:\PROGRA~1\...), with a trailing backslash or in other case is the same folder as the one the listing returns. A
        # path that cannot be worked out is taken to be in the root, so the file is checked rather than passed over (#5649).
        $rootFull = Get-DarlingCanonicalPath $path
        foreach ($child in @(Get-ChildItem -LiteralPath $path -Recurse -Force -ErrorAction SilentlyContinue -ErrorVariable listFailures)) {
            if ($child.Attributes -band [System.IO.FileAttributes]::ReparsePoint) {
                $result += New-DarlingWriteFinding 'Link' $child.FullName "$($child.FullName) (a junction or link)"
                continue
            }
            # A file with more than one name (a hard link) shares its permissions and its owner under every name, so
            # one of them in the root with a name the service is trusted on would carry the other name's rights into
            # the lock and the install pass (#5649). Reported like a link, for the root files the service writes.
            # The names are counted through Get-DarlingFileNameCount, never from LinkType, and a count that cannot be read is a
            # hard link here too.
            $childFull = if (-not $child.PSIsContainer -and (Test-DarlingServiceWrittenFileName $child.Name)) { Get-DarlingCanonicalPath $child.FullName } else { $null }
            if (-not $child.PSIsContainer -and (Test-DarlingServiceWrittenFileName $child.Name) -and ($null -eq $rootFull -or $null -eq $childFull -or [IO.Path]::GetDirectoryName($childFull).TrimEnd('\') -ieq $rootFull.TrimEnd('\'))) {
                $nameCount = Get-DarlingFileNameCount $child.FullName
                if ($nameCount -gt 1) {
                    $result += New-DarlingWriteFinding 'HardLink' $child.FullName "$($child.FullName) (a hard link: this file has more than one name, and its permissions are the same under every one)" $true
                }
                elseif ($nameCount -lt 1) {
                    $result += New-DarlingWriteFinding 'HardLink' $child.FullName "$($child.FullName) (a hard link, as far as can be told: the number of names this file has could not be read, and a file with more than one name has the same permissions under every one)" $true
                }
            }
            $result += Get-DarlingOneObjectWriteFindings $child.FullName $false $child
        }
        foreach ($failure in @($listFailures)) {
            $unlisted = if ($failure.TargetObject) { "$($failure.TargetObject)" } else { $path }
            $result += New-DarlingWriteFinding 'Unlisted' $unlisted "$unlisted (its contents could not be listed: $($failure.CategoryInfo.Reason))"
        }
    }
    # Each finding once: a folder made under C:\ inherits BUILTIN\Users as two ACEs (one grants append, one
    # grants write), and without this every caller named that principal twice for the same path.
    # Compared without regard to case, the way Windows compares paths: the same path spelled in two cases is one finding.
    $seen = New-Object 'System.Collections.Generic.HashSet[string]' ([StringComparer]::OrdinalIgnoreCase)
    $unique = @(foreach ($found in $result) { if ($seen.Add($found.Text)) { $found } })
    if ($AsRecords) { return @($unique) }
    return @($unique | ForEach-Object { $_.Text })
}

# Every SID that is a DIRECT member of BUILTIN\Administrators right now (round-1 review, #4043, M2): an
# owner or explicit grantee that IS an administrator, just not the one running this script, is not a
# finding - that account could already do anything on this box, including replacing the very thing this
# check exists to protect, so refusing a tree because a DIFFERENT admin extracted it would only teach
# operators to reach for -AcceptWritableExtraction on sight. Nested and domain group membership are not
# resolved - an Administrators member that is itself a group, or a domain group granted membership by GPO,
# is not expanded - the refusal still NAMES the principal in that case, and -AcceptWritableExtraction is the
# accepted way past it.
#
# ADSI, not Get-LocalGroupMember: the latter throws on an orphaned SID (a member whose account was since
# deleted), which would take down this whole check over one stale membership. WinNT://./Administrators asks
# each member for its objectSid directly, with no name lookup, so an orphaned SID cannot throw here; a
# member that still fails to answer is skipped rather than failing the rest.
#
# $null (not an empty array) means the group itself could not be enumerated at all - a different failure
# from "enumerated fine, zero members" - and the caller trusts NOBODY through this path when that happens
# (fail closed): every principal it would have added stays untranslated by this path and is still named as
# usual by Get-UntrustedWriteGrantees, never silently waved through.
function Get-LocalAdministratorsDirectMemberSids {
    try {
        $group = [ADSI]"WinNT://./Administrators,group"
        $sids = New-Object System.Collections.Generic.List[System.Security.Principal.SecurityIdentifier]
        foreach ($member in @($group.Invoke('Members'))) {
            try {
                $bytes = $member.GetType().InvokeMember('objectSid', 'GetProperty', $null, $member, $null)
                $sids.Add((New-Object System.Security.Principal.SecurityIdentifier($bytes, 0)))
            }
            catch { }
        }
        return , @($sids)
    }
    catch { return $null }
}

# Resolves $account (a service logon name, exactly as Windows reports it) to its SID, or $null when it will
# not translate - a stale or unreachable account (a gMSA whose domain controller cannot be reached on this
# re-run, round-1 review, #4043, L4). Normalizes the two spellings that never translate as written:
# LocalSystem, and a leading .\ meaning this computer.
function Resolve-DarlingServiceAccountSid([string]$account) {
    if (-not $account) { return $null }
    if ($account -eq 'LocalSystem') { $account = 'NT AUTHORITY\SYSTEM' }
    $account = $account -replace '^\.\\', "$env:COMPUTERNAME\"
    try { return (New-Object System.Security.Principal.NTAccount($account)).Translate([System.Security.Principal.SecurityIdentifier]) }
    catch { return $null }
}

# The folders and files the service itself writes inside the install root. ONE list, read by Lock-DarlingInstallTree
# (what it creates, grants and keeps the service's ownership of) and by the pre-lock walk (where the service's own
# account is trusted as owner and as a write grantee), so the two cannot drift apart. Directories are always
# created and granted; KeyDirectories only on a bring-your-own PostgreSQL install (Get-DarlingExtraServiceWriteDirectories
# returns them, and only then are they on the list). Files are matched in the install root only, and only files (a folder of the same name is not on the
# list): darling.json, upgrade-run.json (the run record upgrade-darling.ps1 writes and the service removes, #9432), and every file whose
# name starts with darling.json.bak- (BackupPrefix, #5649). That is the prefix the hardening covers: the
# install-time pass in install-darling.ps1, the service's TryHardenConfigBackups and the CLI's backup enumeration all
# take every darling.json.bak-* name, not only the darling.json.bak-yyyyMMdd-HHmmss(-N) names the config-editing verbs
# write, so a backup an operator named by hand (darling.json.bak-before-edit) becomes service-owned at the next start
# and must not read as a stranger's file. A backup is data the service reads and writes, never code that runs. This is
# the ONE spelling of that prefix in these scripts, and every PowerShell site tests it with
# StartsWith(prefix, OrdinalIgnoreCase): -like and -Filter fold case by the current culture (Turkish I) and, in Windows
# PowerShell 5.1, match some look-alike characters, so they can disagree with the service. DarlingConfigBackup.Prefix
# in the service is the one in C#, and a test pins the two to the same text. A file with more than one name (a hard
# link) is never one the service writes: the root files this list covers come from Get-DarlingServiceWrittenRootFiles,
# which leaves those out. Nor is a name ending in a dot or a space, which Windows folds into another name (the path test
# refuses those too, and the service's backup test does the same).
function Get-DarlingServiceWrittenNames {
    return [pscustomobject]@{
        Directories    = @('pg-runtime', 'pg-runtime-prev')
        KeyDirectories = @('darling-keys')
        Files          = @('darling.json', 'upgrade-run.json')
        BackupPrefix   = 'darling.json.bak-'
    }
}

# True when a file NAME is one of the root files on the list above.
function Test-DarlingServiceWrittenFileName([string]$name) {
    $names = Get-DarlingServiceWrittenNames
    # A name Windows folds into another (a trailing dot or space) is not one the service wrote: it resolves to a DIFFERENT
    # file, and Test-DarlingServiceWrittenPath already refuses it, so the two answer the same (#5649).
    if ([string]::IsNullOrEmpty($name) -or $name.EndsWith('.') -or $name.EndsWith(' ')) { return $false }
    foreach ($file in @($names.Files)) {
        if ([string]::Equals($name, $file, [StringComparison]::OrdinalIgnoreCase)) { return $true }
    }
    return [bool]$name.StartsWith($names.BackupPrefix, [StringComparison]::OrdinalIgnoreCase)
}

# The number of names a file has (1 for an ordinary file, more for a hard link), read through a handle opened for
# attributes only, with every sharing mode allowed and the file itself rather than anything it points to (the way
# DarlingFileSecurity.HardenWithoutFollowingLinks reads it in the service). $item.LinkType is no substitute: Windows
# PowerShell 5.1 leaves it empty when the file cannot be opened for read (another process holds it with no read
# sharing, or this account is denied read), so a hard link read as no link at all. Returns -1 when the count cannot be
# read, and every caller treats that as more than one name: a file whose names cannot be counted is never trusted, made
# service-owned, granted anything or reset (#5649). The same class also lists every name a file has (ListNames: FindFirstFileNameW and
# FindNextFileNameW, each name spelled with its volume), which the hard link refusal in upgrade-darling.ps1 reads (#7267).
function Get-DarlingFileNameCount([string]$path) {
    try {
        if (-not ('DarlingNativeFileNames' -as [type])) {
            Add-Type -TypeDefinition @'
using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Text;
using Microsoft.Win32.SafeHandles;

public static class DarlingNativeFileNames
{
    [StructLayout(LayoutKind.Sequential)]
    private struct FileTimeValue { public uint Low; public uint High; }

    [StructLayout(LayoutKind.Sequential)]
    private struct ByHandleFileInformation
    {
        public uint FileAttributes;
        public FileTimeValue CreationTime;
        public FileTimeValue LastAccessTime;
        public FileTimeValue LastWriteTime;
        public uint VolumeSerialNumber;
        public uint FileSizeHigh;
        public uint FileSizeLow;
        public uint NumberOfLinks;
        public uint FileIndexHigh;
        public uint FileIndexLow;
    }

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern SafeFileHandle CreateFileW(string fileName, uint desiredAccess, uint shareMode, IntPtr securityAttributes, uint creationDisposition, uint flagsAndAttributes, IntPtr templateFile);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GetFileInformationByHandle(SafeFileHandle file, out ByHandleFileInformation information);

    // FILE_READ_ATTRIBUTES; share read, write and delete; OPEN_EXISTING; FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS.
    public static int CountNames(string path)
    {
        using (SafeFileHandle handle = CreateFileW(path, 0x80, 7, IntPtr.Zero, 3, 0x00200000 | 0x02000000, IntPtr.Zero))
        {
            ByHandleFileInformation information;
            if (handle.IsInvalid || !GetFileInformationByHandle(handle, out information)) { return -1; }
            return (int)information.NumberOfLinks;
        }
    }

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern IntPtr FindFirstFileNameW(string fileName, uint flags, ref uint length, StringBuilder linkName);

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern bool FindNextFileNameW(IntPtr find, ref uint length, StringBuilder linkName);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool FindClose(IntPtr find);

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern bool GetVolumePathNameW(string fileName, StringBuilder volumePathName, uint length);

    // Every name the file has, each one spelled with its volume (the API returns paths relative to the volume), or null when
    // the names could not be read. The buffer holds the longest path NTFS allows, so ERROR_MORE_DATA does not come up, and the
    // list ends with ERROR_HANDLE_EOF (38).
    public static string[] ListNames(string path)
    {
        StringBuilder volume = new StringBuilder(1024);
        if (!GetVolumePathNameW(path, volume, (uint)volume.Capacity)) { return null; }
        string prefix = volume.ToString().TrimEnd('\\');
        string extended = path;
        if (path.StartsWith(@"\\?\", StringComparison.Ordinal)) { extended = path; }
        else if (path.StartsWith(@"\\", StringComparison.Ordinal)) { extended = @"\\?\UNC\" + path.Substring(2); }
        else { extended = @"\\?\" + path; }
        StringBuilder buffer = new StringBuilder(32768);
        uint length = (uint)buffer.Capacity;
        IntPtr find = FindFirstFileNameW(extended, 0, ref length, buffer);
        if (find == new IntPtr(-1)) { return null; }
        try
        {
            List<string> names = new List<string>();
            while (true)
            {
                names.Add(prefix + buffer.ToString());
                length = (uint)buffer.Capacity;
                if (!FindNextFileNameW(find, ref length, buffer))
                {
                    if (Marshal.GetLastWin32Error() == 38) { break; }
                    return null;
                }
            }
            return names.ToArray();
        }
        finally { FindClose(find); }
    }
}
'@
        }
        return [int][DarlingNativeFileNames]::CountNames($path)
    }
    catch { return -1 }
}

# Sets the owner of one file or folder to the SID given, only when it has exactly one name and is inside the tree being locked
# (#5677). OpenRoot opens the tree's root folder once, without sharing delete or rename, and keeps that handle open until
# CloseRoot, so no folder above the root can be replaced while the walk runs; the root's real path is read from that handle
# (GetFinalPathNameByHandleW, normalized, by volume GUID). SetOwner opens the object itself rather than anything it points to
# (FILE_FLAG_OPEN_REPARSE_POINT, the way Get-DarlingFileNameCount opens) through a \\?\ path, so a name ending in a dot or a space
# is not folded into another, reads the opened handle's real path and sets nothing unless that is the root's path or begins with
# it and a backslash (ordinal, case-sensitive: both come from the file system), reads the link count from the same handle, and
# only a count of exactly 1 is followed by SetSecurityInfo on that handle for the owner alone. A file with more than one name (a
# hard link) shares one owner under every name, so one whose count is not 1 is never touched. SetOwner returns 0 when the owner
# was set; 1 when the count is not 1 (detail is the count); 2 when it could not be opened and 3 when the count could not be read
# (detail is the Win32 error); 4 when the owner could not be set (detail is the error); 5 when the opened object is not inside
# the root, or no root is open, or its real path could not be read (nothing was changed). attributes is the object's attribute
# bits as read from the handle, so a caller can tell a folder from a link without opening it again. ResetDacl (#7267) opens and
# judges an object the same way and, in place of the owner, replaces its access list with what its parent passes down, which is the
# result of icacls /reset. That list is worked out from the parent's own descriptor, read through the parent's own handle
# (CreatePrivateObjectSecurityEx, the parent's inheritable entries flagged as inherited and nothing explicit), and written through the
# object's own handle with SetKernelObjectSecurity, so the owner step and the reset step of the store repair never follow a link or
# touch a file with more than one name. It returns the same results, and 6 when the object is a link (nothing was changed). Reading
# the parent's descriptor needs READ_CONTROL on the PARENT, opened by path: when the parent's list does not name the account that runs
# this (and SeBackupPrivilege is not on, which a backup-semantics open uses to read what a list denies), the first object below it
# answers 4 with error 5. In the four steps the parent is the store folder, whose step 3 list names Administrators. A parent with no
# inheritable entries gives the process token's default list (SYSTEM, Administrators and the account itself, none of it inherited),
# where icacls /reset gives an empty one, and the auto-inherited flag icacls leaves set is not kept. Neither changes who has access
# in the four steps, because step 3's list is inherited by files and folders.
# SetKernelObjectSecurity does not pass anything down, and SetSecurityInfo writes a folder's inheritable entries to
# everything below it, the other name of a hard link included, before a walk could refuse that link (#7267). SetFolderDacl does the same
# for the root folder alone, with the list the caller describes. EnablePrivileges turns on
# SeTakeOwnershipPrivilege and SeBackupPrivilege (backup semantics let an object that denies Administrators read access open)
# for this process's token, keeps what AdjustTokenPrivileges reports as their previous state and returns false if either could
# not be turned on; RestorePrivileges puts back exactly that previous state.
function Initialize-DarlingNativeOwner {
    if ('DarlingNativeOwner' -as [type]) { return }
    Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
using System.Text;
using Microsoft.Win32.SafeHandles;

public static class DarlingNativeOwner
{
    [StructLayout(LayoutKind.Sequential, Pack = 4)]
    private struct TokenPrivilege { public uint Count; public long Luid; public uint Attributes; }

    [StructLayout(LayoutKind.Sequential)]
    private struct FileTimeValue { public uint Low; public uint High; }

    [StructLayout(LayoutKind.Sequential)]
    private struct ByHandleFileInformation
    {
        public uint FileAttributes;
        public FileTimeValue CreationTime;
        public FileTimeValue LastAccessTime;
        public FileTimeValue LastWriteTime;
        public uint VolumeSerialNumber;
        public uint FileSizeHigh;
        public uint FileSizeLow;
        public uint NumberOfLinks;
        public uint FileIndexHigh;
        public uint FileIndexLow;
    }

    private static SafeFileHandle rootHandle;
    private static string rootPath;
    private static TokenPrivilege[] previousStates = new TokenPrivilege[0];

    [StructLayout(LayoutKind.Sequential)]
    private struct GenericMapping { public uint Read; public uint Write; public uint Execute; public uint All; }

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern bool GetKernelObjectSecurity(SafeFileHandle handle, uint requestedInformation, byte[] descriptor, uint length, out uint lengthNeeded);

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern bool SetKernelObjectSecurity(SafeFileHandle handle, uint securityInformation, IntPtr descriptor);

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern bool CreatePrivateObjectSecurityEx(IntPtr parent, IntPtr creator, out IntPtr newDescriptor, IntPtr objectType, bool isContainer, uint autoInheritFlags, IntPtr token, ref GenericMapping mapping);

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern bool DestroyPrivateObjectSecurity(ref IntPtr descriptor);

    [DllImport("advapi32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern bool ConvertStringSecurityDescriptorToSecurityDescriptorW(string sddl, uint revision, out IntPtr descriptor, out uint size);

    [DllImport("kernel32.dll")]
    private static extern IntPtr LocalFree(IntPtr memory);

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern SafeFileHandle CreateFileW(string fileName, uint desiredAccess, uint shareMode, IntPtr securityAttributes, uint creationDisposition, uint flagsAndAttributes, IntPtr templateFile);

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern uint GetFinalPathNameByHandleW(SafeFileHandle file, StringBuilder path, uint length, uint flags);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GetFileInformationByHandle(SafeFileHandle file, out ByHandleFileInformation information);

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern uint SetSecurityInfo(SafeFileHandle handle, int objectType, uint securityInfo, byte[] owner, IntPtr group, IntPtr dacl, IntPtr sacl);

    [DllImport("kernel32.dll")]
    private static extern IntPtr GetCurrentProcess();

    [DllImport("kernel32.dll")]
    private static extern bool CloseHandle(IntPtr handle);

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern bool OpenProcessToken(IntPtr process, uint access, out IntPtr token);

    [DllImport("advapi32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern bool LookupPrivilegeValueW(string systemName, string name, out long luid);

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern bool AdjustTokenPrivileges(IntPtr token, bool disableAll, ref TokenPrivilege state, uint length, out TokenPrivilege previous, out uint returned);

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern bool AdjustTokenPrivileges(IntPtr token, bool disableAll, ref TokenPrivilege state, uint length, IntPtr previous, IntPtr returned);

    // TOKEN_ADJUST_PRIVILEGES | TOKEN_QUERY; SE_PRIVILEGE_ENABLED is 2. A privilege the token does not hold is reported as an
    // error. A privilege that was already on changes nothing, so its previous state comes back empty and is not touched again.
    public static bool EnablePrivileges()
    {
        IntPtr token;
        if (!OpenProcessToken(GetCurrentProcess(), 0x28, out token)) { return false; }
        try
        {
            bool all = true;
            System.Collections.Generic.List<TokenPrivilege> saved = new System.Collections.Generic.List<TokenPrivilege>();
            foreach (string name in new string[] { "SeTakeOwnershipPrivilege", "SeBackupPrivilege" })
            {
                TokenPrivilege state = new TokenPrivilege();
                state.Count = 1;
                state.Attributes = 2u;
                if (!LookupPrivilegeValueW(null, name, out state.Luid)) { all = false; continue; }
                TokenPrivilege previous;
                uint returned;
                if (!AdjustTokenPrivileges(token, false, ref state, (uint)Marshal.SizeOf(typeof(TokenPrivilege)), out previous, out returned) || Marshal.GetLastWin32Error() != 0) { all = false; }
                else if (previous.Count > 0) { saved.Add(previous); }
            }
            previousStates = saved.ToArray();
            return all;
        }
        finally { CloseHandle(token); }
    }

    public static bool RestorePrivileges()
    {
        IntPtr token;
        if (!OpenProcessToken(GetCurrentProcess(), 0x28, out token)) { return false; }
        try
        {
            bool all = true;
            foreach (TokenPrivilege previous in previousStates)
            {
                TokenPrivilege state = previous;
                if (!AdjustTokenPrivileges(token, false, ref state, 0, IntPtr.Zero, IntPtr.Zero) || Marshal.GetLastWin32Error() != 0) { all = false; }
            }
            previousStates = new TokenPrivilege[0];
            return all;
        }
        finally { CloseHandle(token); }
    }

    // The \\?\ spelling of an absolute path (\\?\UNC\ for a UNC path), which Windows does not trim or fold.
    private static string ExtendedPath(string path)
    {
        if (path.StartsWith(@"\\?\", StringComparison.Ordinal)) { return path; }
        if (path.StartsWith(@"\\", StringComparison.Ordinal)) { return @"\\?\UNC\" + path.Substring(2); }
        return @"\\?\" + path;
    }

    // FILE_NAME_NORMALIZED (0) | VOLUME_NAME_GUID (1). Null when the path could not be read.
    private static string RealPath(SafeFileHandle handle, out int error)
    {
        error = 0;
        StringBuilder buffer = new StringBuilder(1024);
        uint length = GetFinalPathNameByHandleW(handle, buffer, (uint)buffer.Capacity, 1);
        if (length >= buffer.Capacity)
        {
            buffer = new StringBuilder((int)length + 1);
            length = GetFinalPathNameByHandleW(handle, buffer, (uint)buffer.Capacity, 1);
        }
        if (length == 0 || length >= buffer.Capacity)
        {
            error = Marshal.GetLastWin32Error();
            if (error == 0) { error = 122; }
            return null;
        }
        return buffer.ToString();
    }

    // FILE_READ_ATTRIBUTES; share read and write but not delete; OPEN_EXISTING; FILE_FLAG_BACKUP_SEMANTICS.
    public static bool OpenRoot(string root, out int detail)
    {
        CloseRoot();
        detail = 0;
        SafeFileHandle handle = CreateFileW(ExtendedPath(root), 0x80, 3, IntPtr.Zero, 3, 0x02000000, IntPtr.Zero);
        if (handle.IsInvalid) { detail = Marshal.GetLastWin32Error(); handle.Dispose(); return false; }
        int error;
        string real = RealPath(handle, out error);
        if (real == null) { detail = error; handle.Dispose(); return false; }
        rootHandle = handle;
        rootPath = real;
        return true;
    }

    public static void CloseRoot()
    {
        if (rootHandle != null) { rootHandle.Dispose(); }
        rootHandle = null;
        rootPath = null;
    }

    // FILE_READ_ATTRIBUTES | WRITE_OWNER; share read, write and delete; OPEN_EXISTING;
    // FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS. SE_FILE_OBJECT is 1, OWNER_SECURITY_INFORMATION is 1.
    public static int SetOwner(string path, byte[] ownerSid, out int detail, out uint attributes)
    {
        detail = 0;
        attributes = 0;
        using (SafeFileHandle handle = CreateFileW(ExtendedPath(path), 0x80 | 0x00080000, 7, IntPtr.Zero, 3, 0x00200000 | 0x02000000, IntPtr.Zero))
        {
            if (handle.IsInvalid) { detail = Marshal.GetLastWin32Error(); return 2; }
            int pathError;
            string real = RealPath(handle, out pathError);
            string root = rootPath;
            if (real == null || root == null) { detail = pathError; return 5; }
            string prefix = root.EndsWith(@"\", StringComparison.Ordinal) ? root : root + @"\";
            if (!string.Equals(real, root, StringComparison.Ordinal) && !real.StartsWith(prefix, StringComparison.Ordinal)) { return 5; }
            ByHandleFileInformation information;
            if (!GetFileInformationByHandle(handle, out information)) { detail = Marshal.GetLastWin32Error(); return 3; }
            attributes = information.FileAttributes;
            detail = (int)information.NumberOfLinks;
            if (information.NumberOfLinks != 1) { return 1; }
            uint error = SetSecurityInfo(handle, 1, 1, ownerSid, IntPtr.Zero, IntPtr.Zero, IntPtr.Zero);
            if (error != 0) { detail = (int)error; return 4; }
            return 0;
        }
    }

    // The access list an object gets from its parent, worked out from the parent's own descriptor read through the parent's own handle
    // (the folder above the object's real path, opened as itself): CreatePrivateObjectSecurityEx with SEF_DACL_AUTO_INHERIT (1) and the
    // file generic mapping and the process token (TOKEN_QUERY: the call fails with ERROR_NO_TOKEN without one), no explicit entries of
    // its own, so what comes back is the parent's inheritable entries flagged as inherited.
    // Returns 0 with the descriptor to free with DestroyPrivateObjectSecurity, or 4 with the Win32 error.
    private static int InheritedDescriptor(string realPath, bool container, out IntPtr inherited, out int error)
    {
        inherited = IntPtr.Zero;
        error = 0;
        int cut = realPath.TrimEnd('\\').LastIndexOf('\\');
        if (cut < 4) { error = 87; return 4; }
        string parent = realPath.Substring(0, cut);
        if (parent.IndexOf('\\', 4) < 0) { parent += @"\"; }
        using (SafeFileHandle handle = CreateFileW(parent, 0x80 | 0x00020000, 7, IntPtr.Zero, 3, 0x00200000 | 0x02000000, IntPtr.Zero))
        {
            if (handle.IsInvalid) { error = Marshal.GetLastWin32Error(); return 4; }
            uint needed;
            byte[] buffer = new byte[2048];
            if (!GetKernelObjectSecurity(handle, 7, buffer, (uint)buffer.Length, out needed))
            {
                error = Marshal.GetLastWin32Error();
                if (error != 122) { return 4; }
                buffer = new byte[needed];
                if (!GetKernelObjectSecurity(handle, 7, buffer, (uint)buffer.Length, out needed)) { error = Marshal.GetLastWin32Error(); return 4; }
                error = 0;
            }
            GCHandle pinned = GCHandle.Alloc(buffer, GCHandleType.Pinned);
            try
            {
                GenericMapping mapping = new GenericMapping();
                mapping.Read = 0x120089u;
                mapping.Write = 0x120116u;
                mapping.Execute = 0x1200A0u;
                mapping.All = 0x1F01FFu;
                IntPtr token;
                if (!OpenProcessToken(GetCurrentProcess(), 0x8, out token)) { error = Marshal.GetLastWin32Error(); return 4; }
                try
                {
                    if (!CreatePrivateObjectSecurityEx(pinned.AddrOfPinnedObject(), IntPtr.Zero, out inherited, IntPtr.Zero, container, 1u, token, ref mapping))
                    {
                        error = Marshal.GetLastWin32Error();
                        return 4;
                    }
                    return 0;
                }
                finally { CloseHandle(token); }
            }
            finally { pinned.Free(); }
        }
    }

    // WRITE_DAC | FILE_READ_ATTRIBUTES; share read, write and delete; OPEN_EXISTING;
    // FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS. The object's access list is replaced with the one its parent passes
    // down (InheritedDescriptor), which is what icacls /reset does, and it is written through this handle with SetKernelObjectSecurity
    // (DACL_SECURITY_INFORMATION). That call changes this object only: SetSecurityInfo propagates a folder's inheritable entries to
    // everything below it, including the other name of a hard link that sits below it, before any walk could refuse that link (#7267).
    // Whatever is below a folder is reset by the walk, one judged object at a time. The object is opened for its attributes and WRITE_DAC
    // only: the parent's descriptor is read through the parent's own handle (InheritedDescriptor, READ_CONTROL on the parent).
    public static int ResetDacl(string path, out int detail, out uint attributes)
    {
        detail = 0;
        attributes = 0;
        using (SafeFileHandle handle = CreateFileW(ExtendedPath(path), 0x80 | 0x00040000, 7, IntPtr.Zero, 3, 0x00200000 | 0x02000000, IntPtr.Zero))
        {
            if (handle.IsInvalid) { detail = Marshal.GetLastWin32Error(); return 2; }
            int pathError;
            string real = RealPath(handle, out pathError);
            string root = rootPath;
            if (real == null || root == null) { detail = pathError; return 5; }
            string prefix = root.EndsWith(@"\", StringComparison.Ordinal) ? root : root + @"\";
            if (!string.Equals(real, root, StringComparison.Ordinal) && !real.StartsWith(prefix, StringComparison.Ordinal)) { return 5; }
            ByHandleFileInformation information;
            if (!GetFileInformationByHandle(handle, out information)) { detail = Marshal.GetLastWin32Error(); return 3; }
            attributes = information.FileAttributes;
            detail = (int)information.NumberOfLinks;
            if ((information.FileAttributes & 0x400) != 0) { return 6; }
            if (information.NumberOfLinks != 1) { return 1; }
            IntPtr inherited;
            int error;
            if (InheritedDescriptor(real, (information.FileAttributes & 0x10) != 0, out inherited, out error) != 0) { detail = error; return 4; }
            try
            {
                if (!SetKernelObjectSecurity(handle, 0x00000004u, inherited)) { detail = Marshal.GetLastWin32Error(); return 4; }
                return 0;
            }
            finally { DestroyPrivateObjectSecurity(ref inherited); }
        }
    }

    // Replaces the access list of the ROOT folder (the path must be the open root's own real path) with the one the SDDL text describes,
    // written through the folder's own handle with SetKernelObjectSecurity, so nothing is passed down to what is below it. The text
    // carries the protected flag (D:P...), which is what keeps the folder from inheriting. It returns the same results as ResetDacl:
    // 0 changed, 2 not opened, 3 count unreadable, 4 not changed (detail is the error), 5 not the root or no root open, 6 a link.
    public static int SetFolderDacl(string path, string sddl, out int detail, out uint attributes)
    {
        detail = 0;
        attributes = 0;
        using (SafeFileHandle handle = CreateFileW(ExtendedPath(path), 0x80 | 0x00040000, 7, IntPtr.Zero, 3, 0x00200000 | 0x02000000, IntPtr.Zero))
        {
            if (handle.IsInvalid) { detail = Marshal.GetLastWin32Error(); return 2; }
            int pathError;
            string real = RealPath(handle, out pathError);
            string root = rootPath;
            if (real == null || root == null) { detail = pathError; return 5; }
            if (!string.Equals(real, root, StringComparison.Ordinal)) { return 5; }
            ByHandleFileInformation information;
            if (!GetFileInformationByHandle(handle, out information)) { detail = Marshal.GetLastWin32Error(); return 3; }
            attributes = information.FileAttributes;
            detail = (int)information.NumberOfLinks;
            if ((information.FileAttributes & 0x400) != 0) { return 6; }
            if ((information.FileAttributes & 0x10) == 0) { return 5; }
            IntPtr descriptor;
            uint size;
            if (!ConvertStringSecurityDescriptorToSecurityDescriptorW(sddl, 1, out descriptor, out size)) { detail = Marshal.GetLastWin32Error(); return 4; }
            try
            {
                if (!SetKernelObjectSecurity(handle, 0x00000004u, descriptor)) { detail = Marshal.GetLastWin32Error(); return 4; }
                return 0;
            }
            finally { LocalFree(descriptor); }
        }
    }
}
'@
}

# One long, absolute spelling of a path, to compare paths by (#5649): GetFullPath's answer (separators, '.' and '..'
# resolved) with every 8.3 short name in it (C:\PROGRA~1, C:\Users\RUNNER~1) spelled out and the trailing backslash dropped
# (a drive root keeps it). GetFullPath alone is not enough: it spells short names out differently from one runtime to the
# next (Windows PowerShell 5.1 leaves them when part of the path is missing or has a '..' step, PowerShell 7 spells out only
# the part that exists), so a root typed one way and a path listed or joined the other compared unequal, which is how a root
# under a GitHub Windows runner's temp folder (C:\Users\RUNNER~1\...) lost its hard links and its trusted folders. The part
# of the path that exists is spelled out by GetLongPathName and a name below it that does not exist stays as typed. Returns
# $null when no part of the path can be worked out, and every caller treats that as not trusted. The separator it trims and
# joins with is the runtime's, so a backslash is only a separator on Windows.
function Get-DarlingCanonicalPath([string]$path) {
    if ([string]::IsNullOrWhiteSpace($path)) { return $null }
    try {
        $full = [IO.Path]::GetFullPath($path)
        $trimmed = $full.TrimEnd([IO.Path]::DirectorySeparatorChar)
        if ($trimmed.Length -le 2) { return $full }
        if ($trimmed.IndexOf('~') -lt 0) { return $trimmed }
        if (-not ('DarlingNativePaths' -as [type])) {
            Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
using System.Text;

public static class DarlingNativePaths
{
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern uint GetLongPathNameW(string shortPath, StringBuilder longPath, uint bufferLength);

    // The long spelling of a path that exists, or null.
    public static string LongName(string path)
    {
        StringBuilder buffer = new StringBuilder(path.Length + 260);
        uint length = GetLongPathNameW(path, buffer, (uint)buffer.Capacity);
        if (length > buffer.Capacity)
        {
            buffer = new StringBuilder((int)length + 1);
            length = GetLongPathNameW(path, buffer, (uint)buffer.Capacity);
        }
        if (length == 0 || length > buffer.Capacity) { return null; }
        return buffer.ToString();
    }
}
'@
        }
        $below = @()
        $existing = $trimmed
        while ($true) {
            $long = [DarlingNativePaths]::LongName($existing)
            if ($null -ne $long) { break }
            $parent = [IO.Path]::GetDirectoryName($existing)
            if ([string]::IsNullOrEmpty($parent)) { return $null }
            $below = @([IO.Path]::GetFileName($existing)) + $below
            $existing = $parent
        }
        return (@($long.TrimEnd([IO.Path]::DirectorySeparatorChar)) + $below) -join [IO.Path]::DirectorySeparatorChar
    }
    catch { return $null }
}

# The names on the way from $root down to $candidate, as an array, or $null when $candidate is not below $root, is not an
# absolute path, has a name on the way that Windows folds into another (a '.' or '..' step, an empty name, a trailing dot or
# space) or either path cannot be worked out. Both paths go through Get-DarlingCanonicalPath, so a root typed as a short path
# (C:\PROGRA~1\x), with a trailing backslash or in another case gives the same answer as its long spelling. The fold check
# runs on the candidate as it was handed in, because that is the spelling Windows would resolve (GetFullPath folds the
# names away).
function Get-DarlingSegmentsBelowRoot([string]$root, [string]$candidate) {
    if ([string]::IsNullOrWhiteSpace($candidate) -or $candidate -notmatch '^([A-Za-z]:[\\/]|\\\\)') { return $null }
    $given = @($candidate.TrimEnd('\', '/') -split '[\\/]')
    $first = if ($candidate.StartsWith('\\')) { 2 } else { 1 }
    for ($i = $first; $i -lt $given.Count; $i++) {
        $name = $given[$i]
        if ($name -eq '' -or $name -eq '.' -or $name -eq '..' -or $name.EndsWith('.') -or $name.EndsWith(' ')) { return $null }
    }
    $rootText = Get-DarlingCanonicalPath $root
    $candidateText = Get-DarlingCanonicalPath $candidate
    if ($null -eq $rootText -or $null -eq $candidateText) { return $null }
    $prefix = $rootText.TrimEnd('\') + '\'
    if (-not $candidateText.StartsWith($prefix, [StringComparison]::OrdinalIgnoreCase) -or $candidateText.Length -eq $prefix.Length) { return $null }
    return , @($candidateText.Substring($prefix.Length) -split '\\')
}

# The files directly in $root that the service writes (the names on the list above): the ones the lock makes the
# service the owner of, and with -BackupsOnly the darling.json.bak-* ones the install pass hardens. A file with more
# than one name (a hard link) and a file that is a link are left out, so neither gets the service as its owner or a
# FullControl grant: those rights would land on the other names too (#5649). Hidden files are included.
function Get-DarlingServiceWrittenRootFiles([string]$root, [switch]$BackupsOnly) {
    $names = Get-DarlingServiceWrittenNames
    return @(Get-ChildItem -LiteralPath $root -Force -File -ErrorAction SilentlyContinue | Where-Object {
        (Test-DarlingServiceWrittenFileName $_.Name) -and
        (-not $BackupsOnly -or $_.Name.StartsWith($names.BackupPrefix, [StringComparison]::OrdinalIgnoreCase)) -and
        -not ($_.Attributes -band [System.IO.FileAttributes]::ReparsePoint) -and
        (Get-DarlingFileNameCount $_.FullName) -eq 1 })
}

# True when $candidate is a folder on the list above inside $root (or anything below it), or one of the listed
# files directly in $root. $extraDirectories are the key folders Get-DarlingExtraServiceWriteDirectories returns
# for this install, the same ones the lock is handed. The FIRST name below $root is compared exactly, and a name
# Windows would fold into another ('pg-runtime.', a '..' step) matches nothing. The install root itself and every
# other file or folder in it are not on the list. $item is what the caller's own walk listed for $candidate: a
# listed file is trusted by name only when it is a plain file (not a folder, a link or a file with more than one
# name), and with no item a root file is not trusted. Whether it is a file or a folder and whether it is a link are read from
# $item, the item the walk listed; the number of names is read live, because Get-DarlingFileNameCount opens the file (for
# attributes only) each time it is called.
function Test-DarlingServiceWrittenPath([string]$root, [string]$candidate, [string[]]$extraDirectories = @(), $item = $null) {
    $segments = Get-DarlingSegmentsBelowRoot $root $candidate
    if ($null -eq $segments) { return $false }
    $names = Get-DarlingServiceWrittenNames
    foreach ($directory in (@($names.Directories) + @($extraDirectories | Where-Object { $_ }))) {
        if ($segments[0] -ieq $directory) { return $true }
    }
    # Files only (#5649): a folder that carries a listed name is not a file the service writes, and neither is a link or
    # a file with more than one name. The answer comes from the item the walk listed.
    return [bool]($segments.Count -eq 1 -and (Test-DarlingServiceWrittenFileName $segments[0]) -and $null -ne $item -and -not $item.PSIsContainer -and -not ($item.Attributes -band [System.IO.FileAttributes]::ReparsePoint) -and (Get-DarlingFileNameCount $candidate) -eq 1)
}

# The trusted set for Get-UntrustedWriteGrantees BEFORE a service account exists to add to it (#4043):
# SYSTEM, Administrators, TrustedInstaller, whoever is running this script elevated right now, and every
# direct member of BUILTIN\Administrators (round-1 review, M2) - a folder the installing admin's own account
# owns and can write to, or one a DIFFERENT administrator's account owns, is exactly what a normal
# extraction looks like, not a finding. Kept as its own function because install-darling.ps1 and
# upgrade-darling.ps1 both need it and must agree on it. This is the whole set for a folder the service never
# writes to (a source build), and the base set for the install folder, where Get-DarlingServiceSids adds the
# service's own account for the folders on the Get-DarlingServiceWrittenNames list.
function Get-DarlingPreLockTrustedSids {
    $wk = [System.Security.Principal.WellKnownSidType]
    $sidType = [System.Security.Principal.SecurityIdentifier]
    $trusted = @(
        (New-Object System.Security.Principal.SecurityIdentifier($wk::LocalSystemSid, $null)),
        (New-Object System.Security.Principal.SecurityIdentifier($wk::BuiltinAdministratorsSid, $null)),
        (New-Object System.Security.Principal.NTAccount('NT SERVICE\TrustedInstaller')).Translate($sidType),
        [Security.Principal.WindowsIdentity]::GetCurrent().User)
    $adminMembers = Get-LocalAdministratorsDirectMemberSids
    if ($adminMembers) { $trusted += $adminMembers }
    return $trusted
}

# The accounts the service runs as, for Get-UntrustedWriteGrantees -ServiceSids (#5627): the SID this product's
# own service gets, 'NT SERVICE\<serviceName>', whether or not that service is registered right now and whatever
# account it logs on as today, plus $existingServiceAccount, the CURRENT logon account of an ALREADY-REGISTERED
# service, when the caller has one (round-1 review, #4043). A re-run of install-darling.ps1 over a tree #4038
# already locked - a repair, or this script used as its own upgrade path - is not a fresh extraction: the lock
# already granted that account Modify on its folders. The service extracted pg-runtime and owns it by design, and
# that owner stays whoever ran the service WHEN it extracted - which is not the current logon account once the
# service has been deleted, renamed or pointed at another account since. Only OUR service name is derived: no
# other NT SERVICE\* SID, and not the NT SERVICE authority as a whole, so a tree owned by a different service's
# SID is still a finding. The account is resolved through Resolve-DarlingServiceAccountSid; a name that will not
# translate is left out rather than thrown on here - see Get-DarlingPreLockTrustedSidsForRerun for the caller
# that refuses instead of silently dropping it (L4).
function Get-DarlingServiceSids([string]$existingServiceAccount, [string]$serviceName) {
    $sids = @()
    if ($existingServiceAccount) {
        $serviceSid = Resolve-DarlingServiceAccountSid $existingServiceAccount
        if ($serviceSid) { $sids += $serviceSid }
    }
    if ($serviceName) {
        # Computed, not looked up: Windows answers 'NT SERVICE\<name>' only while a service of that name is
        # registered, and the SID that owns pg-runtime outlives the registration. The SID is the one Windows
        # derives from the name (what sc.exe showsid prints): SHA-1 of the upper-cased name in UTF-16LE, its first
        # 20 bytes read as five little-endian integers under S-1-5-80. Windows folds case with its own table and
        # .NET with the invariant culture; they agree for plain ASCII, so a name outside it is not computed.
        try {
            if ($serviceName -notmatch '^[\x20-\x7E]+$') { throw 'the service name is not plain ASCII' }
            $nameHash = [System.Security.Cryptography.SHA1]::Create().ComputeHash([System.Text.Encoding]::Unicode.GetBytes($serviceName.ToUpperInvariant()))
            $nameParts = 0..4 | ForEach-Object { [BitConverter]::ToUInt32($nameHash, $_ * 4) }
            $sids += New-Object System.Security.Principal.SecurityIdentifier("S-1-5-80-$($nameParts -join '-')")
        }
        catch {
            Write-Host "WARNING: could not work out the Windows SID of NT SERVICE\$serviceName ($($_.Exception.Message)), so files that account owns will be listed." -ForegroundColor Yellow
        }
    }
    return $sids
}

# The pre-lock trusted sets for a RE-RUN over a possibly-already-registered service, failing closed with a
# clear message instead of silently mis-trusting or mis-refusing (round-1 review, #4043, L3/L4). Two
# distinct ways the existing service's account can defeat the pre-lock check if let through quietly:
# Windows cannot say what it is AT ALL (L3 - Get-DarlingServiceLogonName returns nothing; this is 1b2's own
# failure, reached here first and worded the same way so it is recognisable as the same problem), or it
# names an account that will not translate to a SID (L4 - most often a gMSA whose domain controller this
# box cannot reach right now). Either one, left unresolved, makes the lock's own grant to that account look
# exactly like a stranger's - a misleading "ordinary users can already write here" refusal that sends an
# operator to re-extract a perfectly good install, or worse, trains them to reach for
# -AcceptWritableExtraction on sight.
#
# Returns Trusted (the base set, for Get-UntrustedWriteGrantees) and ServiceSids (for its -ServiceSids).
# $existingService is the Get-Service result (or $null) the caller already has, not re-queried here, so a
# caller that already asked does not ask Windows the same question again on every call.
function Get-DarlingPreLockTrustedSidsForRerun([string]$serviceName, $existingService) {
    if (-not $existingService) {
        return [pscustomobject]@{ Trusted = @(Get-DarlingPreLockTrustedSids); ServiceSids = @(Get-DarlingServiceSids $null $serviceName) }
    }

    $existingAccount = Get-DarlingServiceLogonName $serviceName
    if (-not $existingAccount) {
        Fail "Could not read which account the existing '$serviceName' service logs on as, so the install folder cannot be locked without taking that account's access away. Nothing was changed. Check it with: sc.exe qc `"$serviceName`", then re-run this script."
    }
    if (-not (Resolve-DarlingServiceAccountSid $existingAccount)) {
        Fail "The existing '$serviceName' service logs on as '$existingAccount', which could not be resolved to a SID right now (its domain may be unreachable, or the account may no longer exist). The install folder cannot be safely checked or locked without knowing whether its own grant belongs to that account. Verify the account is reachable, then re-run this script."
    }
    return [pscustomobject]@{ Trusted = @(Get-DarlingPreLockTrustedSids); ServiceSids = @(Get-DarlingServiceSids $existingAccount $serviceName) }
}

# The absolute paths darling.json names that sit inside $folder (#5627): the store (postgres.dataDirectory), a
# certificate or key (a tls pfxPath, certPath or keyPath) and any 'file:' reference. Returns Lines, each one
# '"path" (what names it)', and Incomplete, true when a value was left out or the list was cut. A regex over the
# comment-stripped text, as Get-DarlingExtraServiceWriteDirectories does, because Windows PowerShell 5.1's
# ConvertFrom-Json rejects comments and trailing commas. Each value is read on its own, so one that cannot be read as a path
# is left out and the rest still print: a value holding a control character, a line break or any of < > | " is
# left out, so is one over 260 characters, and a value that starts with two slashes or two backslashes (a network share
# or device path) is not looked up and counts as Incomplete, and at most 10 are listed. A darling.json that cannot be read counts
# as Incomplete; a missing one names nothing.
function Get-DarlingConfiguredPathsUnder([string]$folder) {
    $config = Join-Path $folder 'darling.json'
    if (-not (Test-Path -LiteralPath $config -PathType Leaf)) { return [pscustomobject]@{ Lines = @(); Incomplete = $false } }
    try { $text = Get-Content -LiteralPath $config -Raw -ErrorAction Stop }
    catch { return [pscustomobject]@{ Lines = @(); Incomplete = $true } }
    $stripped = ($text -split "`r?`n" | ForEach-Object { $_ -replace '(?<!:)//.*$', '' }) -join "`n"
    $named = @()
    foreach ($match in [regex]::Matches($stripped, '"(dataDirectory|pfxPath|certPath|keyPath)"\s*:\s*"((?:[^"\\]|\\.)*)"', 'IgnoreCase')) {
        $what = if ($match.Groups[1].Value -ieq 'dataDirectory') { 'postgres.dataDirectory' } else { $match.Groups[1].Value }
        $named += , @($what, $match.Groups[2].Value)
    }
    foreach ($match in [regex]::Matches($stripped, '"file:\s*((?:[^"\\]|\\.)*)"')) {
        $named += , @('a file: reference', $match.Groups[1].Value)
    }
    $found = @()
    $incomplete = $false
    foreach ($pair in $named) {
        try {
            $value = ($pair[1] -replace '\\\\', '\').Trim()
            if ($value.Length -gt 260 -or $value -match '[\p{C}\p{Zl}\p{Zp}<>|"]') { $incomplete = $true; continue }
            if ($value -match '^(\\\\|//)') { $incomplete = $true; continue }
            if ($value -and [IO.Path]::IsPathRooted($value) -and (Test-PathIsAtOrUnder $value $folder)) {
                $found += "`"$value`" ($($pair[0]))"
            }
        }
        catch { $incomplete = $true }
    }
    $found = @($found | Select-Object -Unique)
    if ($found.Count -gt 10) { $found = @($found | Select-Object -First 10); $incomplete = $true }
    return [pscustomobject]@{ Lines = $found; Incomplete = $incomplete }
}

# The command that runs the service exe's own TLS key file verb by hand (#5700), with the darling.json it is to check.
function Get-DarlingTlsKeyFileVerbCommand([string]$exe, [string]$configPath) {
    return "& `"$exe`" --harden-files --tls-key-files-only --config `"$configPath`""
}

# Runs the service exe's own TLS key file verb (#5700): `<exe> --harden-files --tls-key-files-only --config <configPath>`. The exe is
# the one place that reads darling.json for the key files it names (a pfxPath or keyPath under the web and mcp tls blocks) and sets
# their permissions; this script reads no key path and sets no key permission itself. $configPath is the darling.json in the
# install folder, the one the service itself reads, so a DARLING_CONFIG in this session cannot point the verb at another file. The
# verb prints one line per file, which this echoes. Every line that starts with two spaces is a status line (SECURED, or one of
# REFUSED, SKIPPED, FAILED, MISSING, NOT CHANGED, STILL READABLE, LOCKED OUT, OTHER ACCESS, UNTRUSTED OWNER, and any status the verb gains
# later), and every one but SECURED is written as a warning, even when the exit code is 0. The `Config file:` line, the
# parenthesised DARLING_CONFIG note and the `No TLS key files` line stay plain output. The exit code is 0 when it ran, whatever
# it reported per file, and nonzero only when it could not run.
# Returns $null when it ran, otherwise the sentence to warn with, which carries the verb to run by hand. It never throws, so an
# install or upgrade is never failed over it.
function Invoke-DarlingTlsKeyFileHardening([string]$exe, [string]$configPath) {
    $priorErrorAction = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    $reason = $null
    try {
        & $exe --harden-files --tls-key-files-only --config $configPath 2>&1 | ForEach-Object {
            $line = "$_"
            if ($line -match '^  ' -and $line -notmatch '^  (SECURED  |\()') { Write-Warning $line }
            else { Write-Host $line }
        }
        if ($LASTEXITCODE -ne 0) { $reason = "exit code $LASTEXITCODE" }
    }
    catch { $reason = $_.Exception.Message }
    finally { $ErrorActionPreference = $priorErrorAction }
    if ($null -eq $reason) { return $null }
    return "The service could not check the TLS key files darling.json names ($reason), so their permissions were not changed. Run from an elevated prompt: $(Get-DarlingTlsKeyFileVerbCommand $exe $configPath)"
}

# Where the new zip goes (#5627). Under C:\Program Files already, the folder to use is a different one.
function Get-DarlingNewFolderPhrase([string]$oldFolder) {
    if (Test-PathIsAtOrUnder $oldFolder $env:ProgramFiles) { return 'a new, empty folder with a different name under C:\Program Files.' }
    return 'a new, empty folder named C:\Program Files\PerformanceMonitorDarling. If that name is taken, use another new name under C:\Program Files.'
}

# The numbered steps for replacing the folder of an EXISTING install whose pre-lock check refused (#5627), for a
# service that runs from that folder: the service, its darling.json and its store are kept and only the program folder
# is replaced. Everything the steps rely on was read from install-darling.ps1: the service is re-pointed in place (only
# its binary path changes, its logon account and credentials are left alone), darling.json is the one file the zip does
# not ship that an install needs (without it the sample config is copied in), pg-runtime comes back from the new
# zip's pg-runtime.zip, and the store lives under %ProgramData%\PerformanceMonitorDarling unless darling.json sets
# postgres.dataDirectory. Anything darling.json names inside the old folder is listed in the last step, so the
# folder is deleted only after it has been moved; when a value could not be listed, the step says to check darling.json
# for paths inside the folder.
function Get-DarlingExistingInstallSteps([string]$oldFolder, [string]$serviceName) {
    $newFolder = Get-DarlingNewFolderPhrase $oldFolder
    $configured = Get-DarlingConfiguredPathsUnder $oldFolder
    $inside = @($configured.Lines)
    $last = if ($inside.Count -gt 0) {
        $list = ($inside | ForEach-Object { "       $_." }) -join "`n"
        $unlisted = if ($configured.Incomplete) { "`n     Not every value in darling.json was listed here. Check it for other paths inside $oldFolder." } else { '' }
        "  6. Do not delete $oldFolder yet. darling.json names these paths inside it:`n$list$unlisted`n     Move each one to a folder outside it, and update darling.json to the new place.`n     Then, once the service is collecting, delete $oldFolder."
    }
    elseif ($configured.Incomplete) {
        "  6. Do not delete $oldFolder yet. Not every value in darling.json was listed here. Check it for paths`n     inside $oldFolder. Move each one to a folder outside it, and update darling.json to the new place.`n     Then, once the service is collecting, delete $oldFolder."
    }
    else {
        "  6. Delete $oldFolder once the service is collecting."
    }
    return @"
This folder already holds an install, so the installed folder itself needs replacing. Your service, your
darling.json and your store are kept. To move to a new folder:

  1. Stop the '$serviceName' service and leave it stopped until step 5.
  2. In an elevated session, extract the new zip into
     $newFolder
  3. Open darling.json in $oldFolder
     and check that every setting in it is yours. Then copy it into the new folder before anything else,
     and go straight on to step 4. Without it, install-darling.ps1 copies the SAMPLE config in.
     If darling.json names a certificate or key file in this folder, make a new one. Keep it outside the
     install folder, and point darling.json at it. These are the tls pfxPath, certPath and keyPath settings.
     Do not copy a darling-keys folder: the service makes its own.
     A darling.json.bak-* backup is optional.
  4. In an elevated session, run install-darling.ps1 from the new folder. It points the existing service
     at the new folder. It changes only the service's program path. Its logon account, its credentials and
     its store are not touched. The store is in C:\ProgramData\PerformanceMonitorDarling. If darling.json
     sets postgres.dataDirectory, it is there instead.
  5. Start the service and check that it collects.
$last

Do NOT try to repair this folder's permissions in place.
"@
}

# The refusal's advice when the service is NOT registered, or runs from some other folder, so this folder is not
# an install to keep (#5627): a fresh folder.
function Get-DarlingFreshFolderAdvice([string]$folder) {
    $where = if (Test-PathIsAtOrUnder $folder $env:ProgramFiles) { 'a new, empty folder with a different name under C:\Program Files' } else { 'a new folder under C:\Program Files, or another folder only an administrator can write to' }
    return @"
Do NOT try to repair this folder's permissions in place. Extract the zip into $where.
Then run install-darling.ps1 from there.
"@
}

# The file names, when EVERY finding of a refusal is on a darling.json.bak-* file directly in $root (#5649). $findings
# are the records Get-UntrustedWriteGrantees returns with -AsRecords, and the decision is made from each record's Kind
# and Path, never from its text: only a Grant or an Owner finding on a file (as the walk listed it) sitting directly in
# $root with a backup name counts. Anything else among the findings, a folder, a link, a file with more than one
# name, a file that is not a backup, a finding about a path that could not be read or listed, returns nothing, and
# the refusal keeps its standard advice alone.
function Get-DarlingBackupFileFindingNames([string]$root, [array]$findings) {
    if (@($findings).Count -eq 0) { return @() }
    $names = @()
    foreach ($finding in @($findings)) {
        if ($finding.Kind -ne 'Grant' -and $finding.Kind -ne 'Owner') { return @() }
        if (-not $finding.IsFile) { return @() }
        $segments = Get-DarlingSegmentsBelowRoot $root "$($finding.Path)"
        if ($null -eq $segments -or $segments.Count -ne 1) { return @() }
        $leaf = $segments[0]
        if (-not (Test-DarlingServiceWrittenFileName $leaf) -or -not $leaf.StartsWith((Get-DarlingServiceWrittenNames).BackupPrefix, [StringComparison]::OrdinalIgnoreCase)) { return @() }
        if ($names -notcontains $leaf) { $names += $leaf }
    }
    return @($names)
}

# The note a refusal that lists only darling.json.bak-* files carries ahead of its standard advice (#5649). With the
# service's own backups trusted, a file listed here belongs to, or is writable by, some other account.
function Get-DarlingBackupFileAdvice([string[]]$names) {
    $shown = (@($names) | Select-Object -First 10) -join ', '
    $more = if (@($names).Count -gt 10) { " and $(@($names).Count - 10) more" } else { '' }
    return @"
Every entry above is a darling.json.bak-* backup file in this folder: $shown$more.
A backup can hold the secrets that were in darling.json. These files can be moved out of this folder, into a
folder only Administrators can read.
"@
}

# The refusal's advice (#5627): the numbered steps when the registered service runs from $folder itself, that is,
# when its ImagePath folder ($registeredFolder, from Get-DarlingInstallRootFromService) is $folder, so this folder IS
# the install being replaced; a fresh folder otherwise, including when no service is registered or its path cannot be
# read. When every finding is a backup file (Get-DarlingBackupFileFindingNames), the note on those files comes first
# and the advice above follows it unchanged (#5649). $findings are the records from Get-UntrustedWriteGrantees
# -AsRecords.
function Get-DarlingRefusalAdvice([string]$folder, [string]$serviceName, [string]$registeredFolder, [array]$findings = @()) {
    $default = if ($registeredFolder -and (Test-DarlingSamePath $registeredFolder $folder)) { Get-DarlingExistingInstallSteps $folder $serviceName } else { Get-DarlingFreshFolderAdvice $folder }
    $backupNames = @(Get-DarlingBackupFileFindingNames $folder $findings)
    if ($backupNames.Count -gt 0) { return (Get-DarlingBackupFileAdvice $backupNames) + "`n`n" + $default }
    return $default
}

# True when two paths name the same directory: both go through Get-DarlingCanonicalPath (#5673), so a folder typed as a
# short path (C:\PROGRA~1\x), with a trailing backslash or in another case gives the same answer as its long spelling, and
# the two are then compared without regard to case. A path Get-DarlingCanonicalPath cannot work out is compared as
# GetFullPath spells it. The separator comes from the runtime rather than a hardcoded backslash, so the rule can be run off
# Windows.
function Test-DarlingSamePath([string]$left, [string]$right) {
    if ([string]::IsNullOrWhiteSpace($left) -or [string]::IsNullOrWhiteSpace($right)) { return $false }

    $sep = [IO.Path]::DirectorySeparatorChar
    $alt = [IO.Path]::AltDirectorySeparatorChar

    try {
        # The canonical long spelling (#5673); GetFullPath's answer for a path it cannot work out.
        $l = Get-DarlingCanonicalPath $left
        if ($null -eq $l) { $l = [IO.Path]::GetFullPath($left) }
        $r = Get-DarlingCanonicalPath $right
        if ($null -eq $r) { $r = [IO.Path]::GetFullPath($right) }
        $l = $l.TrimEnd($sep, $alt)
        $r = $r.TrimEnd($sep, $alt)
    }
    catch {
        return $false
    }

    return $l.Equals($r, [StringComparison]::OrdinalIgnoreCase)
}

# Where the service is ACTUALLY installed, read from the registered ImagePath. Returns $null when the service is not
# installed or its path cannot be parsed. The ImagePath is quoted when it contains spaces, so both spellings are
# handled.
function Get-DarlingInstallRootFromService([string]$name) {
    try {
        $service = Get-CimInstance -ClassName Win32_Service -Filter "Name='$name'" -ErrorAction Stop
    }
    catch {
        return $null
    }

    if (-not $service) { return $null }

    $imagePath = $service.PathName
    if ([string]::IsNullOrWhiteSpace($imagePath)) { return $null }

    $imagePath = $imagePath.Trim()
    if ($imagePath.StartsWith('"')) {
        $close = $imagePath.IndexOf('"', 1)
        if ($close -gt 1) { $imagePath = $imagePath.Substring(1, $close - 1) }
    }
    else {
        # An unquoted path with arguments after it: everything up to the .exe is the executable.
        $exe = $imagePath.IndexOf('.exe', [StringComparison]::OrdinalIgnoreCase)
        if ($exe -ge 0) { $imagePath = $imagePath.Substring(0, $exe + 4) }
    }

    try { return [IO.Path]::GetDirectoryName([IO.Path]::GetFullPath($imagePath)) }
    catch { return $null }
}

# True when $candidate IS $parent or sits underneath it.
#
# The separator is appended before the prefix test on purpose: a bare StartsWith reads C:\UsersData as
# living under C:\Users and would refuse a perfectly good install directory. A false refusal is a worse
# failure than the one this check exists to catch - it strands someone whose install would have worked -
# so the boundary is the one thing here worth being exact about. Equality counts as under: an install
# root sitting AT the profile root is exactly as unreadable as one below it.
function Test-PathIsAtOrUnder([string]$candidate, [string]$parent) {
    if ([string]::IsNullOrWhiteSpace($candidate) -or [string]::IsNullOrWhiteSpace($parent)) { return $false }

    try {
        # Normalizes separators, resolves . and .., spells 8.3 short names out and makes the comparison
        # independent of how the path was typed (Get-DarlingCanonicalPath, #5673). A path it cannot work out is
        # compared as GetFullPath spells it, and anything GetFullPath rejects is not a path we can reason about,
        # so it is not matched.
        $c = Get-DarlingCanonicalPath $candidate
        if ($null -eq $c) { $c = [IO.Path]::GetFullPath($candidate) }
        $p = Get-DarlingCanonicalPath $parent
        if ($null -eq $p) { $p = [IO.Path]::GetFullPath($parent) }
        $c = $c.TrimEnd('\')
        $p = $p.TrimEnd('\')
    }
    catch {
        return $false
    }

    if ($c.Equals($p, [StringComparison]::OrdinalIgnoreCase)) { return $true }
    return $c.StartsWith($p + '\', [StringComparison]::OrdinalIgnoreCase)
}

# Rewrites an extended-length path to its ordinary spelling (#2348), leaving anything else alone:
# \\?\UNC\server\share -> \\server\share, and \\?\C:\dir -> C:\dir. The C# twin is
# DarlingInstallLocation.StripExtendedLengthPrefix and the two must stay identical.
#
# The UNC form is tested FIRST because it is the longer, more specific prefix - checking \\?\ first would
# strip four characters off a share and leave the nonsense UNC\server\share, which is neither a share nor a
# local path. 'UNC' is matched case-insensitively because Windows accepts \\?\unc\ too, and a miss there
# would silently re-open the hole this closes.
function Convert-ExtendedLengthPath([string]$path) {
    if ([string]::IsNullOrEmpty($path)) { return $path }
    if ($path.StartsWith('\\?\UNC\', [StringComparison]::OrdinalIgnoreCase)) { return '\\' + $path.Substring(8) }
    if ($path.StartsWith('\\?\', [StringComparison]::Ordinal)) { return $path.Substring(4) }
    return $path
}

# The logon account the Darling service is registered to run as, exactly as Windows reports it (LocalSystem,
# .\name and NT SERVICE\... spellings included), or $null when neither Win32_Service nor sc.exe qc can say.
# sc.exe qc is the non-WMI second opinion, so a broken WMI repository alone cannot hide the account; its field
# labels are localized, so a non-match there returns $null for the caller to refuse on, never a guess.
function Get-DarlingServiceLogonName([string]$name) {
    try {
        $startName = (Get-CimInstance -ClassName Win32_Service -Filter "Name='$name'" -ErrorAction Stop).StartName
        if ($startName) { return $startName }
    }
    catch {
        Write-Host "Get-CimInstance could not read the service's logon account ($($_.Exception.Message)) - falling back to sc.exe qc." -ForegroundColor Yellow
    }
    $qc = & sc.exe qc $name 2>$null
    if ($LASTEXITCODE -eq 0) {
        $match = $qc | Select-String -Pattern '^\s*SERVICE_START_NAME\s*:\s*(\S.*?)\s*$'
        if ($match) { return $match.Matches[0].Groups[1].Value }
    }
    return $null
}

# What $extraServiceDirectories should hold for a given install root (#4052): the bring-your-own-Postgres
# log-hash-key folder, DarlingLogHashKeyFile.BringYourOwnDirectoryName ('darling-keys'), beside darling.json -
# but ONLY when that install is configured for it (postgres.managed = false). A managed install's log-hash key
# lives inside the credential directory pg-runtime already covers, so granting a second directory there would
# widen the service's Modify footprint for nothing it writes.
#
# darling.json is JSONC (comments, trailing commas) and the file this runs against may not exist yet (a fresh
# extraction, or an operator who has not copied darling.sample.json over) or may not parse (hand-edited,
# mid-write) - none of those is this function's problem to solve, and guessing wrong here would silently drop
# the service's Modify grant on its own key folder in BYO mode. So every failure to read or parse falls back to
# treating the install as managed (no extra directory): that is always safe, because a BYO install with the
# grant missing is caught and reported by the same untrusted-write-grantee walk that catches everything else -
# an operator sees a finding on darling-keys\ and re-runs after fixing darling.json, rather than the lock
# silently widening access on a config it could not trust. A regex, not ConvertFrom-Json: Windows PowerShell
# 5.1's ConvertFrom-Json rejects comments and trailing commas outright, and this only ever needs one boolean
# out of one well-known key - not a general JSONC parser. It matches the LAST 'managed' key at the top level's
# "postgres" object width (a value of false explicitly disables managed mode; true or absent are both managed).
function Get-DarlingExtraServiceWriteDirectories([string]$root, [string]$configPath) {
    if (-not (Test-Path -LiteralPath $configPath -PathType Leaf)) { return @() }
    try { $text = Get-Content -LiteralPath $configPath -Raw -ErrorAction Stop }
    catch { return @() }
    # Strip // line comments (never inside a string in this file's own shipped shape) before matching, so a
    # commented-out "managed": false example above the real key can never be mistaken for it.
    $stripped = ($text -split "`r?`n" | ForEach-Object { $_ -replace '(?<!:)//.*$', '' }) -join "`n"
    $isManaged = $true
    $match = [regex]::Matches($stripped, '"managed"\s*:\s*(true|false)')
    if ($match.Count -gt 0) { $isManaged = ($match[$match.Count - 1].Groups[1].Value -eq 'true') }
    if ($isManaged) { return @() }
    # A NAME under the install root, not a path: Lock-DarlingInstallTree Join-Paths it onto the root, and Join-Path does not
    # treat a rooted child as rooted ('C:\a' + 'C:\a\b' = 'C:\a\C:\a\b'). A darling.json outside the root puts the key
    # folder outside the tree the lock covers, so it needs no grant from here.
    $configDir = Get-DarlingCanonicalPath ([System.IO.Path]::GetDirectoryName($configPath))   # Split-Path -LiteralPath -Parent is ambiguous on PowerShell 5.1
    $rootCanonical = Get-DarlingCanonicalPath $root
    if ($null -eq $configDir -or $null -eq $rootCanonical -or $configDir.TrimEnd('\') -ine $rootCanonical.TrimEnd('\')) { return @() }
    return @((Get-DarlingServiceWrittenNames).KeyDirectories)
}

# Lock the install tree against ordinary users (#4034). The tree holds the service exe, its DLLs and pg-runtime,
# all of which run as the service account, and the scripts an administrator runs elevated. A folder created
# directly under C:\ - the documented location - inherits "Authenticated Users: Modify" from the volume root,
# so any local user could replace a binary and run code as the service. This stops the root inheriting, removes
# every broad principal (Authenticated Users, Users, Everyone, INTERACTIVE), and grants back BUILTIN\Users read
# and execute, plus, when $serviceAccount is given, the service account Modify: it held that before through
# Authenticated Users and still needs it, because it extracts pg-runtime into the tree. With no account it only
# locks. install-darling.ps1 calls it that way before anything runs from the tree, and again once the service
# exists, to make the grant.
#
# Removing the broad groups is not enough on its own (#4038's review). Whoever OWNS an object can rewrite its
# DACL, and a child that grants some specific account write keeps that grant through a folder lock: a local
# user who created the folder in advance, or re-created a file while an older install was open, would still
# control it. So the whole tree is given to Administrators as owner (darling.json and its backups go back to
# the service account, which install-darling.ps1 step 4b makes their owner), every explicit write grant held
# by an account outside the trusted set (SYSTEM, Administrators, TrustedInstaller, CREATOR OWNER and the
# service) is closed where it stands, and the walk reports any owner or writer outside that set that remains.
#
# The account is normalized the way install-darling.ps1 reads it from the service (LocalSystem is NT
# AUTHORITY\SYSTEM, a leading .\ is this computer), since neither spelling translates to a SID as written.
# Returns what is still open, one string per path: a writer or owner outside the trusted set, a junction or
# link below the root (the walk does not descend it and a real install never holds one), or a root that is
# itself a junction (the lock would change the link, not the folder it points to).
#
# NARROWED (#4052): the service only ever writes under pg-runtime\ and pg-runtime-prev\ (it extracts the
# bundled runtime there and rescues the previous one on an update - see DarlingManagedPostgres and
# DarlingStoreUpgrade, whose stamp/blocked files (pg-runtime.sha256/.stamp/.blocked) all live INSIDE
# pg-runtime\, never beside it). So the service account gets Read & Execute on $root - it still needs to
# run its own exe and load its own DLLs - and Modify is granted ONLY on pg-runtime\, pg-runtime-prev\, and
# whatever $extraServiceDirectories names (the bring-your-own-Postgres log-hash-key folder,
# DarlingLogHashKeyFile.BringYourOwnDirectoryName, when that mode is configured - #4052's resolution of
# #4050's open write-site row). Every one of those directories is created ahead of time if missing, so the
# grant has something to land on and the first extraction never has to create its own root-owned folder.
function Lock-DarlingInstallTree([string]$root, [string]$serviceAccount, [string[]]$extraServiceDirectories = @()) {
    # icacls reports a file it could not change on stderr (under /C it carries on), and Windows PowerShell 5.1
    # turns redirected native stderr into a TERMINATING error when the preference is Stop, as both scripts set
    # it. So this function judges icacls by its exit code and output, and reports an unreadable object rather
    # than throwing out of the whole lock. The preference is local to this function.
    $ErrorActionPreference = 'Continue'
    # Every path below is compared with the listing's own spelling, which is the long one, so the root is put in that
    # spelling first: handed in as a short path (C:\PROGRA~1\...), the root file the service owns would not be recognised as
    # one directly in it and the service's own grant on it would be stripped (#5649). One that cannot be worked out is not locked.
    $rootCanonical = Get-DarlingCanonicalPath $root
    if ($null -eq $rootCanonical) { return @("$root (the full path of the install folder could not be worked out, so it was not locked)") }
    $root = $rootCanonical
    if ((Get-Item -LiteralPath $root -Force -ErrorAction Stop).Attributes -band [System.IO.FileAttributes]::ReparsePoint) {
        return @("$root (the install folder itself is a junction or link: run from the folder it points to)")
    }
    $wk = [System.Security.Principal.WellKnownSidType]
    $sidType = [System.Security.Principal.SecurityIdentifier]
    $broad = @(
        (New-Object System.Security.Principal.SecurityIdentifier($wk::AuthenticatedUserSid, $null)),
        (New-Object System.Security.Principal.SecurityIdentifier($wk::BuiltinUsersSid, $null)),
        (New-Object System.Security.Principal.SecurityIdentifier($wk::WorldSid, $null)),
        (New-Object System.Security.Principal.SecurityIdentifier($wk::InteractiveSid, $null)))
    $usersSid = New-Object System.Security.Principal.SecurityIdentifier($wk::BuiltinUsersSid, $null)
    $adminsSid = New-Object System.Security.Principal.SecurityIdentifier($wk::BuiltinAdministratorsSid, $null)
    $trusted = @(
        (New-Object System.Security.Principal.SecurityIdentifier($wk::LocalSystemSid, $null)),
        $adminsSid,
        (New-Object System.Security.Principal.SecurityIdentifier($wk::CreatorOwnerSid, $null)),
        (New-Object System.Security.Principal.NTAccount('NT SERVICE\TrustedInstaller')).Translate($sidType))
    $grants = @('/grant', "*$($usersSid.Value):(OI)(CI)RX")
    $serviceSid = $null
    if ($serviceAccount) {
        if ($serviceAccount -eq 'LocalSystem') { $serviceAccount = 'NT AUTHORITY\SYSTEM' }
        $serviceAccount = $serviceAccount -replace '^\.\\', "$env:COMPUTERNAME\"
        $serviceSid = (New-Object System.Security.Principal.NTAccount($serviceAccount)).Translate($sidType)
        # NOT added to $trusted here (#4052): the service is only trusted to write under $serviceWritePaths,
        # below, once that list is known - a write grant it holds anywhere else in the tree is a stranger's.
        # Read & Execute on the root only - the service still has to run its own exe and load its own DLLs -
        # not Modify: that goes only on the specific directories below, so a write anywhere else in the tree
        # is a stranger's, even from the service account itself.
        #
        # /grant:r, not /grant (#4052 round 2): plain /grant ADDS to whatever explicit ACE the SID already
        # carries on $root - it never removes one. An install locked before this fix left an explicit
        # (OI)(CI)M ACE for the service on $root (#4038's shape), and re-running the OLD /grant against that
        # tree would only have ADDED (OI)(CI)RX beside the surviving Modify, not replaced it - Modify would
        # have outlived every upgrade. /grant:r replaces the service SID's own explicit grant outright, so
        # this one call is what actually narrows a tree #4038 (or an even older build) widened.
        $grants += @('/grant:r', "*$($serviceSid.Value):(OI)(CI)RX")
    }
    $rights = [System.Security.AccessControl.FileSystemRights]
    $allow = [System.Security.AccessControl.AccessControlType]::Allow
    $open = @()
    # The directories the service actually writes to: pg-runtime\ and pg-runtime-prev\ always, plus whatever
    # $extraServiceDirectories names (the BYO-Postgres log-hash-key folder, when that mode is configured).
    # Each is created ahead of time if missing - best-effort, since a directory this lock cannot create is a
    # directory the first extraction would have had to create itself, root-owned, which is no better - and
    # then granted Modify with its own icacls call, so a failure on one directory does not lose the others.
    $serviceWriteDirectories = @((Get-DarlingServiceWrittenNames).Directories) + @($extraServiceDirectories | Where-Object { $_ })

    # icacls, not Set-Acl: Set-Acl on what Get-Acl read writes the SACL too, which needs SeSecurityPrivilege, and
    # icacls is what the warnings tell an operator to run by hand, so the fix and the remediation are the same
    # commands. /inheritance:d stops inheriting and keeps what the volume root gave as explicit ACEs, so SYSTEM
    # and Administrators keep full control. SIDs, not names, so an account name with a space needs no quoting.
    # /L acts on a link itself, never on what it points to.
    $steps = @(
        @('/inheritance:d'),
        (@('/remove:g') + @($broad | ForEach-Object { "*$($_.Value)" })),
        $grants)
    foreach ($step in $steps) {
        $output = & icacls.exe $root @step 2>&1
        if ($LASTEXITCODE -ne 0) { return @("$root (icacls $($step -join ' ') failed: $($output -join ' '))") }
    }
    # The owner step (#5677). The tree is walked here and the owner of each object is set one at a time, in this process, on the
    # handle its name count is read from (see Initialize-DarlingNativeOwner). The root is opened once, without sharing delete or
    # rename, and kept open for the whole walk; each object's real path is read from its own handle and an object that is not
    # the root or below it is left alone (result 5), so a folder swapped for a junction while the walk runs cannot send it
    # outside the tree. A file whose count is not exactly 1, or cannot be read, keeps its owner, because a file with more than one
    # name (a hard link) has one owner that every name shares, some of them outside this folder. A name ending in a dot or a
    # space is listed and not acted on (Windows would open a different name). Each such object is listed as open here and put in
    # $skipped so the walk below leaves it out (it is listed once), except the root and an object whose owner could not be set:
    # the walk below still fixes and checks those. $skipped compares by ordinal, so two names that differ only in case (a
    # case-sensitive folder) stay two. The walk does not follow a junction or link: the link itself is the object, and nothing
    # below it is listed. The two privileges are turned on for the step and put back as they were after it; without them (the
    # session does not hold them) the step is not run and the root is reported.
    $skipped = New-Object 'System.Collections.Generic.HashSet[string]' ([StringComparer]::Ordinal)
    $ownerBytes = New-Object byte[] $adminsSid.BinaryLength
    $adminsSid.GetBinaryForm($ownerBytes, 0)
    $ownerReady = $false
    try {
        Initialize-DarlingNativeOwner
        $ownerReady = [DarlingNativeOwner]::EnablePrivileges()
        if (-not $ownerReady) { $open += "$root (could not make Administrators the owner of everything below it: this elevated session does not hold SeTakeOwnershipPrivilege and SeBackupPrivilege (see whoami /priv); a policy may have removed them from Administrators)" }
        else {
            $rootError = 0
            if (-not [DarlingNativeOwner]::OpenRoot($root, [ref]$rootError)) { $open += "$root (could not make Administrators the owner of everything below it: the folder could not be pinned and its real path read, error $rootError)" }
            else {
                $pending = New-Object System.Collections.Stack
                $pending.Push((Get-Item -LiteralPath $root -Force))
                $atRoot = $true
                while ($pending.Count -gt 0) {
                    $item = $pending.Pop()
                    $ownPath = [string]$item.FullName
                    $isRoot = $atRoot
                    $atRoot = $false
                    $belowNote = if ($item.PSIsContainer) { '; nothing below it was given an owner or checked' } else { '' }
                    if ((-not $isRoot) -and ($ownPath.EndsWith('.') -or $ownPath.EndsWith(' '))) {
                        $null = $skipped.Add($ownPath)
                        $open += "$ownPath (its name ends in a dot or a space, which Windows folds into another name, so it was not given an owner or checked$belowNote)"
                        continue
                    }
                    $detail = 0
                    $attributes = [uint32]0
                    $result = [DarlingNativeOwner]::SetOwner($ownPath, $ownerBytes, [ref]$detail, [ref]$attributes)
                    if ($result -ne 0) {
                        $why = switch ($result) {
                            1 { "has $detail names (a hard link): its permissions are the same under every one, so its owner and permissions were not changed" }
                            2 { "could not be opened, error $detail$belowNote" }
                            3 { "its names could not be counted, error $detail$belowNote" }
                            4 { "its owner could not be set, error $detail" }
                            default { "its path resolved outside the install folder, so its owner was not changed$belowNote" }
                        }
                        if ($result -ne 4 -and -not $isRoot) { $null = $skipped.Add($ownPath) }
                        $open += "$ownPath ($why)"
                    }
                    if (($attributes -band 0x10) -ne 0 -and ($attributes -band 0x400) -eq 0) {
                        try { foreach ($kid in @(Get-ChildItem -LiteralPath $ownPath -Force -ErrorAction Stop)) { $pending.Push($kid) } }
                        catch { $open += "$ownPath (its contents could not be listed, so nothing below it was given an owner: $($_.Exception.Message))" }
                    }
                }
            }
        }
    }
    catch { $open += "$root (could not make Administrators the owner of everything below it: $($_.Exception.Message))" }
    finally {
        try { [DarlingNativeOwner]::CloseRoot() } catch { }
        try { $null = [DarlingNativeOwner]::RestorePrivileges() } catch { }
    }
    $serviceWritePaths = @()
    if ($serviceSid) {
        foreach ($secret in @(Get-DarlingServiceWrittenRootFiles $root)) {
            $null = & icacls.exe $secret.FullName /setowner "*$($serviceSid.Value)" /L /Q 2>&1
        }
        foreach ($dir in $serviceWriteDirectories) {
            $dirPath = Join-Path $root $dir
            if (-not (Test-Path -LiteralPath $dirPath)) {
                try { $null = New-Item -ItemType Directory -Path $dirPath -Force -ErrorAction Stop }
                catch { $open += "$dirPath (could not create this directory to grant the service Modify on it: $($_.Exception.Message))"; continue }
            }
            $grantOutput = & icacls.exe $dirPath /grant "*$($serviceSid.Value):(OI)(CI)M" 2>&1
            if ($LASTEXITCODE -ne 0) { $open += "$dirPath (icacls /grant Modify for the service failed: $($grantOutput -join ' '))"; continue }
            $serviceWritePath = Get-DarlingCanonicalPath (Get-Item -LiteralPath $dirPath -Force).FullName
            if ($null -eq $serviceWritePath) { $open += "$dirPath (its full path could not be worked out, so the service's grant on it cannot be trusted)"; continue }
            $serviceWritePaths += $serviceWritePath.TrimEnd('\')
        }
    }
    # A write grant to the service SID is only trusted under one of $serviceWritePaths (path-prefix match,
    # case-insensitive as Windows paths are); everywhere else in the tree it is treated like a stranger's and
    # closed, same as any other untrusted grant, by the walk below.
    function Test-DarlingServiceWritePath([string]$candidate) {
        foreach ($allowed in $serviceWritePaths) {
            if ($candidate -ieq $allowed -or $candidate.StartsWith("$allowed\", [StringComparison]::OrdinalIgnoreCase)) { return $true }
        }
        return $false
    }

    # VERIFY rather than assume (#1957), and close what a folder lock cannot: every directory and file is read
    # back, and one with an explicit write grant to an account outside the trusted set is fixed where it stands.
    # darling.json and its backups keep their protected DACL and lose only that grant; anything else is reset to
    # inherit the tree's ACEs, since no shipped file carries its own and emptying one would leave the service
    # unable to run it. What remains is reported. A write right includes the generic bits (GENERIC_ALL
    # 0x10000000, GENERIC_WRITE 0x40000000) an inherit-only ACE can carry.
    $write = [int64]($rights::WriteData -bor $rights::AppendData -bor $rights::WriteAttributes -bor $rights::WriteExtendedAttributes -bor $rights::Delete -bor $rights::DeleteSubdirectoriesAndFiles -bor $rights::ChangePermissions -bor $rights::TakeOwnership) -bor 0x10000000 -bor 0x40000000
    if (-not (Get-Acl -LiteralPath $root).AreAccessRulesProtected) { $open += "$root (still inherits from its parent)" }
    # The access list and the owner in one read, several times faster per object than Get-Acl (#14524).
    $sections = [System.Security.AccessControl.AccessControlSections]'Access, Owner'
    function Get-DarlingItemSecurity([string]$itemPath, [bool]$isFolder) {
        if ($isFolder) { return New-Object System.Security.AccessControl.DirectorySecurity($itemPath, $sections) }
        return New-Object System.Security.AccessControl.FileSecurity($itemPath, $sections)
    }
    $targets = @(Get-Item -LiteralPath $root -Force) + @(Get-ChildItem -LiteralPath $root -Recurse -Force -ErrorAction SilentlyContinue)
    foreach ($target in $targets) {
        if ($skipped.Contains($target.FullName)) { continue }
        $path = Get-DarlingCanonicalPath $target.FullName
        if ($null -eq $path) { $open += "$($target.FullName) (its full path could not be worked out)"; continue }
        if ($path.TrimEnd('\') -ine $root.TrimEnd('\') -and ($target.Attributes -band [System.IO.FileAttributes]::ReparsePoint)) {
            $open += "$path (a junction or link)"
            continue
        }
        # A root file the service writes that has more than one name (a hard link, or one whose names cannot be counted) is
        # reported and left alone, the way a junction is: resetting it or stripping a grant would change the permissions of
        # its other names too, and a reset makes the other name readable by every local user (#5649).
        if ((-not $target.PSIsContainer) -and ([IO.Path]::GetDirectoryName($path).TrimEnd('\') -ieq $root.TrimEnd('\')) -and (Test-DarlingServiceWrittenFileName $target.Name) -and (Get-DarlingFileNameCount $path) -ne 1) {
            $open += "$path (a hard link: this file has more than one name, or its names could not be counted, and its permissions are the same under every one)"
            continue
        }
        # The service SID is trusted here only if $path is $root itself (its RX grant) or falls under one of
        # $serviceWritePaths (its Modify grant) - everywhere else its write grant is a stranger's, same as any
        # other untrusted account, even though the SID is the same one the tree hands its own real access to.
        $trustedHere = $trusted
        $isServiceWritePath = $serviceSid -and (Test-DarlingServiceWritePath $path)
        # darling.json and its backups: step 4b gives the service an explicit FullControl there (#1647) and the setowner
        # above makes it the owner, so the service is trusted on those files too. Without this the walk strips the
        # service's own grant from its config (the explicit-ACE branch below) and the service cannot start.
        $isSecretFile = (-not $target.PSIsContainer) -and ([IO.Path]::GetDirectoryName($path).TrimEnd('\') -ieq $root.TrimEnd('\')) -and (Test-DarlingServiceWrittenFileName $target.Name)
        if ($serviceSid -and ($path.TrimEnd('\') -ieq $root.TrimEnd('\') -or $isServiceWritePath -or $isSecretFile)) { $trustedHere += $serviceSid }
        try { $acl = Get-DarlingItemSecurity $path $target.PSIsContainer }
        catch { $open += "$path (its permissions could not be read)"; continue }
        $writers = @(foreach ($rule in $acl.GetAccessRules($true, $true, $sidType)) {
            if ($rule.AccessControlType -eq $allow -and (([int64]$rule.FileSystemRights) -band $write) -ne 0 -and $trustedHere -notcontains $rule.IdentityReference) { $rule } })
        $explicit = @(foreach ($rule in $writers) { if (-not $rule.IsInherited) { $rule } })
        if ($explicit.Count -gt 0) {
            # Any file that has more than one name (a hard link anywhere in the tree, not only a backup), or whose names cannot be
            # counted, is reported and left as it is: /remove:g and /reset write to the one set of permissions all its names share,
            # and a reset would put the tree's inherited entries on the other name (#5649). Directories have one name.
            if ((-not $target.PSIsContainer) -and (Get-DarlingFileNameCount $path) -ne 1) {
                $open += "$path (a hard link: this file has more than one name, or its names could not be counted, and its permissions are the same under every one; its permissions were not changed)"
                continue
            }
            if ($isSecretFile) {
                foreach ($rule in $explicit) { $null = & icacls.exe $path /remove:g "*$($rule.IdentityReference.Value)" /L /Q 2>&1 }
            }
            else {
                $null = & icacls.exe $path /reset /L /Q 2>&1
                # /reset drops the directory's OWN explicit Modify grant along with a planted ACE, since both are
                # explicit ACEs on the same object - so a service write directory gets its real grant put straight
                # back, rather than left open until the next lock run.
                if ($isServiceWritePath) { $null = & icacls.exe $path /grant "*$($serviceSid.Value):(OI)(CI)M" 2>&1 }
            }
            # Read back after a change, so what is judged below is what the object carries.
            try { $acl = Get-DarlingItemSecurity $path $target.PSIsContainer }
            catch { $open += "$path (its permissions could not be read)"; continue }
            $writers = @(foreach ($rule in $acl.GetAccessRules($true, $true, $sidType)) {
                if ($rule.AccessControlType -eq $allow -and (([int64]$rule.FileSystemRights) -band $write) -ne 0 -and $trustedHere -notcontains $rule.IdentityReference) { $rule } })
        }
        $owner = $acl.GetOwner($sidType)
        if ($writers.Count -gt 0) { $open += $path }
        elseif ($trustedHere -notcontains $owner) { $open += "$path (owned by $($owner.Value))" }
    }
    return $open
}

# Puts back the default owner Set-DarlingInstallDefaultOwner replaced (#10562), so the PowerShell session that ran this script keeps
# its own afterwards: a folder the user makes there later is the user's again, not one only an elevated session can change.
# $previous is $null when nothing was replaced. It never throws: a failure is a warning, so it cannot hide the install's own
# result or its stop.
function Restore-DarlingInstallDefaultOwner($previous) {
    if ($null -eq $previous) { return }
    $why = $null
    try {
        $bytes = New-Object byte[] $previous.BinaryLength
        $previous.GetBinaryForm($bytes, 0)
        $result = [DarlingNativeDefaultOwner]::SetOwner($bytes)
        if ($result -ne 0) { $why = "error $result" }
    }
    catch { $why = $_.Exception.Message }
    if ($null -ne $why) {
        try { Write-Warning "Could not put this session's default owner back to $($previous.Value) ($why). Close this PowerShell window: a new one starts with its own." } catch { }
    }
}

# The MSI package (#6480) writes HKLM\SOFTWARE\PerformanceMonitor Darling, value InstalledBy = msi, and removes it at uninstall. A
# machine that holds it belongs to Windows Installer: a script install over it would leave two owners for one service. Returns the
# refusal text, or $null when the marker is absent. The registry read is a parameter so a test can stand in for the machine; the
# default reads the 64-bit view, so a 32-bit PowerShell is not sent to WOW6432Node and does not miss the marker.
function Get-DarlingMsiInstallRefusal([string]$ScriptName, [scriptblock]$ReadMarker = $null) {
    if (-not $ReadMarker) {
        $ReadMarker = {
            $base = [Microsoft.Win32.RegistryKey]::OpenBaseKey([Microsoft.Win32.RegistryHive]::LocalMachine, [Microsoft.Win32.RegistryView]::Registry64)
            try {
                $key = $base.OpenSubKey('SOFTWARE\PerformanceMonitor Darling')
                if ($key) { try { $key.GetValue('InstalledBy') } finally { $key.Dispose() } }
            }
            finally { $base.Dispose() }
        }
    }
    if ("$(& $ReadMarker)" -ne 'msi') { return $null }
    return @"
PerformanceMonitor Darling on this machine was installed by the MSI package, so $ScriptName will not change it: two installers
would then own one service.
  To update it: run the newer MSI. Windows Installer replaces the files in place and keeps darling.json and the store.
  To remove it: Settings > Apps > Installed apps > PerformanceMonitor Darling > Uninstall. That keeps the store unless you tick
  the box to remove it.
  To go back to script installs: uninstall the MSI as above, extract the zip into a fresh folder, and run install-darling.ps1 there.
Nothing was installed or changed.
"@
}

# True for a PowerShell remoting session (WinRM, Enter-PSSession, Invoke-Command). Such a session can report
# [Environment]::UserInteractive as true yet has no console to answer on, so a Read-Host there would hang. Its host is
# named ServerRemoteHost and $PSSenderInfo is set. Takes both as arguments so a test can stand in for the session.
function Test-DarlingRemoteSession([string]$HostName, $SenderInfo) {
    return ($HostName -eq 'ServerRemoteHost' -or $null -ne $SenderInfo)
}

# True only when a person can answer a prompt: an interactive window station, input that is not redirected, a host not
# started with -NonInteractive, and not a remoting session. Anything else is treated as No by the caller, never waited on.
function Test-DarlingInteractiveHost {
    if (-not [Environment]::UserInteractive) { return $false }
    if (Test-DarlingRemoteSession $Host.Name $PSSenderInfo) { return $false }
    try { if ([Console]::IsInputRedirected) { return $false } }
    catch { return $false }
    foreach ($argument in [Environment]::GetCommandLineArgs()) {
        if ($argument -match '^[-/]NonI') { return $false }
    }
    return $true
}

# The Windows product type: 1 workstation, 2 domain controller, 3 server (Win32_OperatingSystem.ProductType), or 0 when it
# cannot be read. Its own function so a test can stand in for the machine.
function Get-DarlingProductType {
    try { return [int](Get-CimInstance -ClassName Win32_OperatingSystem -ErrorAction Stop).ProductType }
    catch { return 0 }
}

# True on a domain controller. A domain controller has no local account database: a group made there with net localgroup
# is a domain group, which the machine-qualified lookup cannot find and which would exist for the whole domain. Nothing
# here creates or grants a local group on one.
function Test-DarlingDomainController {
    return ((Get-DarlingProductType) -eq 2)
}

# Runs sc.exe with one command line, handed over verbatim, and returns its exit code. Process.Start keeps the handle of the process,
# where the one from Start-Process -PassThru can have no exit code when sc.exe ends at once (#13690).
function Invoke-ScLine([string]$argLine) {
    $info = New-Object System.Diagnostics.ProcessStartInfo("$env:SystemRoot\System32\sc.exe", $argLine)
    $info.UseShellExecute = $false
    $process = [System.Diagnostics.Process]::Start($info)
    try { $process.WaitForExit(); return $process.ExitCode } finally { $process.Dispose() }
}

# #12009: whether the service already has recovery actions of any kind, read from its FailureActions registry value, the bytes SCM
# keeps: a 20-byte header (reset period, reboot message, command, action count, offset of the actions), then a type and a delay for
# each action, type 0 being no action. Not read from the text of sc.exe qfailure, which is translated. The read is a parameter so a
# test can stand in for the machine.
function Test-DarlingServiceHasRecoveryActions([string]$name, [scriptblock]$ReadBytes = $null) {
    if (-not $ReadBytes) {
        $ReadBytes = { param($n) (Get-ItemProperty -LiteralPath "HKLM:\SYSTEM\CurrentControlSet\Services\$n" -Name FailureActions -ErrorAction SilentlyContinue).FailureActions }
    }
    $bytes = [byte[]]@(& $ReadBytes $name)
    if ($bytes.Length -lt 28) { return $false }
    $count = [BitConverter]::ToInt32($bytes, 12)
    $offset = [BitConverter]::ToInt32($bytes, 16)
    for ($i = 0; $i -lt $count; $i++) {
        $at = $offset + (8 * $i)
        if ($at + 8 -gt $bytes.Length) { break }
        if ([BitConverter]::ToInt32($bytes, $at) -ne 0) { return $true }
    }
    return $false
}

# #12009: the service restarts itself after its process dies without reporting a stop (killed, crashed): restart after 60 seconds on
# the first, second and every later failure, the failure count reset after one day (86400 seconds). sc.exe failure sets the actions
# only: the flag that would also run them when the service stops with an error it reported itself is left off, so a normal stop, or
# a start the service refuses on purpose, never loops. A service that already has recovery actions (an administrator's own, or these
# from an earlier run) is left as it is. A failure to set them is a warning, never a failed install. Returns $true when the service
# ends with recovery actions. The check and the sc.exe call are parameters so a test can stand in for the machine.
function Set-DarlingServiceRecovery([string]$name, [scriptblock]$HasActions = $null, [scriptblock]$RunSc = $null) {
    try {
        if (-not $HasActions) { $HasActions = { param($n) Test-DarlingServiceHasRecoveryActions $n } }
        if (-not $RunSc) { $RunSc = { param($scArgs) $null = & "$env:SystemRoot\System32\sc.exe" $scArgs 2>&1; $LASTEXITCODE } }
        if (& $HasActions $name) {
            Write-Host "Left the recovery actions of '$name' as they are: it already has some."
            return $true
        }
        $scArgs = @('failure', $name, 'reset=', '86400', 'actions=', 'restart/60000/restart/60000/restart/60000')
        $exitCode = @(& $RunSc $scArgs)[-1]
        if ($exitCode -ne 0) {
            Write-Host "WARNING: could not set the recovery actions of '$name' (sc.exe exit $exitCode), so Windows will not restart the service if its process dies. To set them: sc.exe failure `"$name`" reset= 86400 actions= restart/60000/restart/60000/restart/60000" -ForegroundColor Yellow
            return $false
        }
        Write-Host "Set the recovery actions of '$name': Windows restarts the service 60 seconds after its process dies without a stop (the count resets after one day). A normal stop does not restart it."
        return $true
    }
    catch {
        Write-Host "WARNING: could not set the recovery actions of '$name' ($($_.Exception.Message)), so Windows will not restart the service if its process dies." -ForegroundColor Yellow
        return $false
    }
}

# What a native command wrote, as one line of text. In Windows PowerShell 5.1 the stderr lines of a redirected
# native command arrive as error records, and its blank lines stringify as a type name.
function Get-DarlingNativeText($output) {
    (@($output) | ForEach-Object { if ($_ -is [System.Management.Automation.ErrorRecord]) { $_.Exception.Message } else { "$_" } } | Where-Object { $_ -and $_.Trim() }) -join ' '
}

# The SID of the local operator group ($operatorGroupName), creating the group - empty - when it is missing.
# Throws with the reason when it cannot be created.
#
# net.exe, not New-LocalGroup: the LocalAccounts module does not load reliably in PowerShell 7, and net.exe
# behaves the same in both shells. The lookup comes first, so a re-run, an upgrade and a group an
# administrator already made all leave the group and its members exactly as they are. net.exe is judged by its
# exit code, with the error preference local to this function, for the reason Lock-DarlingInstallTree gives:
# under $ErrorActionPreference = 'Stop' Windows PowerShell 5.1 turns the redirected stderr of a native command
# into a terminating error before its exit code can be read.
function Initialize-DarlingOperatorGroup([string]$groupName) {
    $ErrorActionPreference = 'Continue'
    if (Test-DarlingDomainController) {
        throw "this machine is a domain controller, which has no local groups: a group made here with net localgroup is a domain group. No group was created or looked up, and the Viewer and the CLI must be run elevated."
    }
    $sidType = [System.Security.Principal.SecurityIdentifier]
    # Machine-qualified, so only this machine's own account database answers: an unqualified name is also looked
    # up in the domain and in trusted domains, and a group of that name made there must never be the one granted.
    $account = New-Object System.Security.Principal.NTAccount($env:COMPUTERNAME, $groupName)
    $sid = $null
    try { $sid = $account.Translate($sidType) }
    catch [System.Security.Principal.IdentityNotMappedException] { }
    if (-not $sid) {
        $comment = 'Members can run the PerformanceMonitor Darling Viewer and CLI without elevation (read access to darling.json and the store role credentials).'
        $output = & net.exe localgroup $groupName /add "/comment:$comment" 2>&1
        if ($LASTEXITCODE -ne 0) {
            throw "net localgroup `"$groupName`" /add failed with exit code $LASTEXITCODE`: $(Get-DarlingNativeText $output)"
        }
        $sid = $account.Translate($sidType)
    }
    $owner = $sid.Translate([System.Security.Principal.NTAccount]).Value
    if (-not ($owner.StartsWith("$env:COMPUTERNAME\", [System.StringComparison]::OrdinalIgnoreCase) -or $owner.StartsWith('BUILTIN\', [System.StringComparison]::OrdinalIgnoreCase))) {
        throw "the name '$groupName' resolves to $owner, which is not a group on this machine. Create the local group from an elevated prompt (net localgroup `"$groupName`" /add) and run this script again."
    }
    return $sid
}

# The data directory darling.json names, or $null when there is nothing to do here: a bring-your-own PostgreSQL
# install (postgres.managed = false) has no store folder, and a config that cannot be read, or a data
# directory that is not a plain drive-letter path, is left to the service to resolve, which does not change
# what it will do. Reads darling.json the way Get-DarlingExtraServiceWriteDirectories does, with a regex
# rather than ConvertFrom-Json, because Windows PowerShell 5.1 rejects the comments and trailing commas
# darling.json allows. Mirrors DarlingManagedPostgres.ResolveDataDirectory: a null, missing or blank
# dataDirectory is the default.
function Get-DarlingDataDirectory([string]$configPath) {
    $text = ''
    if (Test-Path -LiteralPath $configPath -PathType Leaf) {
        try { $text = Get-Content -LiteralPath $configPath -Raw -ErrorAction Stop }
        catch { return $null }
    }
    $stripped = ($text -split "`r?`n" | ForEach-Object { $_ -replace '(?<!:)//.*$', '' }) -join "`n"
    $managed = [regex]::Matches($stripped, '"managed"\s*:\s*(true|false)')
    if ($managed.Count -gt 0 -and $managed[$managed.Count - 1].Groups[1].Value -eq 'false') { return $null }
    $dataDirectory = Join-Path ([Environment]::GetFolderPath('CommonApplicationData')) 'PerformanceMonitorDarling\pg'
    $configured = [regex]::Matches($stripped, '"dataDirectory"\s*:\s*(?:null|"((?:[^"\\]|\\.)*)")')
    if ($configured.Count -gt 0 -and $configured[$configured.Count - 1].Groups[1].Success) {
        # JSON string escapes ("C:\\Data\\pg"); a value that is not valid JSON is the service's to reject.
        try { $value = [regex]::Unescape($configured[$configured.Count - 1].Groups[1].Value) }
        catch { return $null }
        if (-not [string]::IsNullOrWhiteSpace($value)) { $dataDirectory = $value }
    }
    if ($dataDirectory -notmatch '^[A-Za-z]:\\') { return $null }
    return [System.IO.Path]::GetFullPath($dataDirectory).TrimEnd('\')
}

# The store folder darling.json names: the data directory's parent, or $null when there is nothing to do here (see
# Get-DarlingDataDirectory).
function Get-DarlingStoreFolder([string]$configPath) {
    $dataDirectory = Get-DarlingDataDirectory $configPath
    if (-not $dataDirectory) { return $null }
    $parent = [System.IO.Path]::GetDirectoryName($dataDirectory)
    if ([string]::IsNullOrEmpty($parent)) { return $null }
    return $parent
}

# Opens the store folder itself, never what a junction or link at its name points to, and keeps it open without sharing
# delete or rename, so the folder cannot be moved or replaced while this script holds it. The folder's owner and
# DACL are read and written through that handle, never by name, so a link put at the name after the folder was checked has
# nothing to redirect: what was checked is what is changed. Create makes a folder with a given DACL in the same call that
# creates it (0 when it made the folder, 183 when one was already there, anything else is the Win32 error). Open takes DELETE
# and WRITE_DAC always and WRITE_OWNER on request; Error is the Win32 error when it could not open (IsOpen is false then). FinalPath is the real
# path the open handle resolves to, and ResolvedPath the real path of an existing folder with every link followed, so a
# link anywhere on the way to the folder shows as a difference between the two. ReadSecurity returns the owner, group and DACL
# as a self-relative descriptor. WriteDacl installs a protected DACL from its binary form (and passes the folder's inheritable
# entries to everything below it), WriteDaclHere installs one from a self-relative descriptor without passing anything down, WriteOwner
# an owner from a SID's binary form; all return 0 or the Win32 error. IsReparsePoint and Attributes are read from the handle. Written for the C#
# of Windows PowerShell 5.1.
function Initialize-DarlingNativeStoreFolder {
    if ('DarlingNativeStoreFolder' -as [type]) { return }
    Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
using System.Text;
using Microsoft.Win32.SafeHandles;

public sealed class DarlingNativeStoreFolder : IDisposable
{
    [StructLayout(LayoutKind.Sequential)]
    private struct SecurityAttributes { public int Length; public IntPtr Descriptor; public int InheritHandle; }

    [StructLayout(LayoutKind.Sequential)]
    private struct FileTimeValue { public uint Low; public uint High; }

    [StructLayout(LayoutKind.Sequential)]
    private struct ByHandleFileInformation
    {
        public uint FileAttributes;
        public FileTimeValue CreationTime;
        public FileTimeValue LastAccessTime;
        public FileTimeValue LastWriteTime;
        public uint VolumeSerialNumber;
        public uint FileSizeHigh;
        public uint FileSizeLow;
        public uint NumberOfLinks;
        public uint FileIndexHigh;
        public uint FileIndexLow;
    }

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern SafeFileHandle CreateFileW(string fileName, uint desiredAccess, uint shareMode, IntPtr securityAttributes, uint creationDisposition, uint flagsAndAttributes, IntPtr templateFile);

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern bool CreateDirectoryW(string path, ref SecurityAttributes attributes);

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern uint GetFinalPathNameByHandleW(SafeFileHandle file, StringBuilder path, uint length, uint flags);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GetFileInformationByHandle(SafeFileHandle file, out ByHandleFileInformation information);

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern bool GetKernelObjectSecurity(SafeFileHandle handle, uint requested, byte[] descriptor, uint length, out uint needed);

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern uint SetSecurityInfo(SafeFileHandle handle, int objectType, uint securityInfo, byte[] owner, IntPtr group, byte[] dacl, IntPtr sacl);

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern bool SetKernelObjectSecurity(SafeFileHandle handle, uint securityInformation, byte[] descriptor);

    private SafeFileHandle handle;
    public int Error;

    public bool IsOpen { get { return handle != null; } }

    // The \\?\ spelling of an absolute path (\\?\UNC\ for a UNC path), which Windows does not trim or fold.
    private static string ExtendedPath(string path)
    {
        if (path.StartsWith(@"\\?\", StringComparison.Ordinal)) { return path; }
        if (path.StartsWith(@"\\", StringComparison.Ordinal)) { return @"\\?\UNC\" + path.Substring(2); }
        return @"\\?\" + path;
    }

    private static string FinalPathOf(SafeFileHandle file)
    {
        StringBuilder buffer = new StringBuilder(1024);
        uint length = GetFinalPathNameByHandleW(file, buffer, (uint)buffer.Capacity, 0);
        if (length >= buffer.Capacity)
        {
            buffer = new StringBuilder((int)length + 1);
            length = GetFinalPathNameByHandleW(file, buffer, (uint)buffer.Capacity, 0);
        }
        if (length == 0 || length >= buffer.Capacity) { return null; }
        string path = buffer.ToString();
        if (path.StartsWith(@"\\?\UNC\", StringComparison.Ordinal)) { return @"\\" + path.Substring(8); }
        if (path.StartsWith(@"\\?\", StringComparison.Ordinal)) { return path.Substring(4); }
        return path;
    }

    // Creates the folder with the DACL in a self-relative descriptor. 0 = created, 183 = already there, else the Win32 error.
    public static int Create(string path, byte[] descriptor)
    {
        IntPtr unmanaged = Marshal.AllocHGlobal(descriptor.Length);
        try
        {
            Marshal.Copy(descriptor, 0, unmanaged, descriptor.Length);
            SecurityAttributes attributes = new SecurityAttributes();
            attributes.Length = Marshal.SizeOf(typeof(SecurityAttributes));
            attributes.Descriptor = unmanaged;
            attributes.InheritHandle = 0;
            if (CreateDirectoryW(ExtendedPath(path), ref attributes)) { return 0; }
            return Marshal.GetLastWin32Error();
        }
        finally { Marshal.FreeHGlobal(unmanaged); }
    }

    // DELETE | READ_CONTROL | WRITE_DAC | FILE_READ_ATTRIBUTES (| WRITE_OWNER); share read and write but not delete; OPEN_EXISTING;
    // FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS. DELETE is asked for so that the sharing mode counts: Windows
    // does not check the sharing of a handle that asks for nothing but attributes and permissions, and the folder could then
    // still be renamed or replaced while it is held. The folder is never deleted through this handle.
    public static DarlingNativeStoreFolder Open(string path, bool writeOwner)
    {
        DarlingNativeStoreFolder folder = new DarlingNativeStoreFolder();
        uint access = 0x00010000u | 0x00020000u | 0x00040000u | 0x80u | (writeOwner ? 0x00080000u : 0u);
        SafeFileHandle opened = CreateFileW(ExtendedPath(path), access, 3, IntPtr.Zero, 3, 0x00200000 | 0x02000000, IntPtr.Zero);
        if (opened.IsInvalid)
        {
            folder.Error = Marshal.GetLastWin32Error();
            opened.Dispose();
            return folder;
        }
        folder.handle = opened;
        return folder;
    }

    // The real path of an existing folder with every link on the way followed, or null.
    public static string ResolvedPath(string path)
    {
        using (SafeFileHandle followed = CreateFileW(ExtendedPath(path), 0x80u, 7, IntPtr.Zero, 3, 0x02000000, IntPtr.Zero))
        {
            if (followed.IsInvalid) { return null; }
            return FinalPathOf(followed);
        }
    }

    public string FinalPath { get { return handle == null ? null : FinalPathOf(handle); } }

    // The attribute bits as the handle reports them now; 0xFFFFFFFF when they cannot be read.
    public uint Attributes
    {
        get
        {
            ByHandleFileInformation information;
            if (handle == null || !GetFileInformationByHandle(handle, out information)) { return 0xFFFFFFFFu; }
            return information.FileAttributes;
        }
    }

    public bool IsReparsePoint { get { uint bits = Attributes; return bits == 0xFFFFFFFFu || (bits & 0x400u) != 0; } }

    public bool IsDirectory { get { uint bits = Attributes; return bits != 0xFFFFFFFFu && (bits & 0x10u) != 0; } }

    // OWNER | GROUP | DACL as a self-relative descriptor, or null.
    public byte[] ReadSecurity()
    {
        uint needed;
        GetKernelObjectSecurity(handle, 7u, null, 0, out needed);
        if (needed == 0) { Error = Marshal.GetLastWin32Error(); return null; }
        byte[] descriptor = new byte[needed];
        if (!GetKernelObjectSecurity(handle, 7u, descriptor, needed, out needed)) { Error = Marshal.GetLastWin32Error(); return null; }
        return descriptor;
    }

    // OWNER | GROUP | DACL of the object at the path itself, a link not followed (READ_CONTROL only; FILE_FLAG_OPEN_REPARSE_POINT |
    // FILE_FLAG_BACKUP_SEMANTICS), or null.
    public static byte[] ReadSecurityAt(string path)
    {
        using (SafeFileHandle opened = CreateFileW(ExtendedPath(path), 0x00020000u, 7, IntPtr.Zero, 3, 0x00200000 | 0x02000000, IntPtr.Zero))
        {
            if (opened.IsInvalid) { return null; }
            uint needed;
            GetKernelObjectSecurity(opened, 7u, null, 0, out needed);
            if (needed == 0) { return null; }
            byte[] descriptor = new byte[needed];
            return GetKernelObjectSecurity(opened, 7u, descriptor, needed, out needed) ? descriptor : null;
        }
    }

    // DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION. SE_FILE_OBJECT is 1.
    public int WriteDacl(byte[] dacl)
    {
        return (int)SetSecurityInfo(handle, 1, 0x00000004u | 0x80000000u, null, IntPtr.Zero, dacl, IntPtr.Zero);
    }

    // The same list as WriteDacl, from a self-relative descriptor, written with SetKernelObjectSecurity, which changes this folder only
    // and passes nothing down to what is below it (SetSecurityInfo is the call that can write a folder's inheritable entries to every
    // name below it, the other name of a hard link included). For a folder whose inheritable entries do not change. 0 or the Win32 error.
    public int WriteDaclHere(byte[] descriptor)
    {
        return SetKernelObjectSecurity(handle, 0x00000004u | 0x80000000u, descriptor) ? 0 : Marshal.GetLastWin32Error();
    }

    // OWNER_SECURITY_INFORMATION.
    public int WriteOwner(byte[] ownerSid)
    {
        return (int)SetSecurityInfo(handle, 1, 0x00000001u, ownerSid, IntPtr.Zero, null, IntPtr.Zero);
    }

    public void Dispose()
    {
        if (handle != null) { handle.Dispose(); handle = null; }
    }
}
'@
}

# The owner of a file or folder as a SID, read by name, or $null when it cannot be read. READ_CONTROL is all it asks for.
function Get-DarlingItemOwnerSid([string]$path) {
    try { return (Get-Acl -LiteralPath $path -ErrorAction Stop).GetOwner([System.Security.Principal.SecurityIdentifier]) }
    catch { return $null }
}

# The owner of a junction or link ITSELF, read without following it, so the folder it points to is never asked; $null when it
# cannot be read.
function Get-DarlingLinkOwnerSid([string]$path) {
    try {
        Initialize-DarlingNativeStoreFolder
        $bytes = [DarlingNativeStoreFolder]::ReadSecurityAt($path)
        if ($null -eq $bytes) { return $null }
        return (New-Object System.Security.AccessControl.RawSecurityDescriptor($bytes, 0)).Owner
    }
    catch { return $null }
}

# Why the store folder's contents cannot be accepted, or $null when they can. Nothing here is ever treated as empty because it
# could not be listed: a folder this script cannot list, or an item whose owner it cannot read, is a reason to stop, not a folder
# with nothing in it. Checked, directly under $folder: the PostgreSQL data directory ($dataDirectory), pg.log, server.key,
# server.crt and logs. Each one that exists must not be a link and must be owned by one of $trusted (SYSTEM, Administrators,
# TrustedInstaller or the service account: what the service leaves behind). The data directory's own entries must be
# listable and owned the same way, and a link among them (a relocated pg_wal, say) is accepted when the link's own owner is
# trusted and is never followed, as the service accepts it. Those names are the ones the service writes into, and initdb, pg_ctl and the key and certificate
# writers each open them without asking who made them, so something another user put there would be used as it is.
function Get-DarlingStoreContentsProblem([string]$folder, [string]$dataDirectory, $trusted) {
    $named = @('pg.log', 'server.key', 'server.crt', 'logs')
    $dataName = ''
    if ($dataDirectory) {
        $dataParent = [System.IO.Path]::GetDirectoryName($dataDirectory)
        if ($dataParent -and $dataParent.TrimEnd('\') -ieq $folder.TrimEnd('\')) {
            $dataName = [System.IO.Path]::GetFileName($dataDirectory)
            $named = @($dataName) + $named
        }
    }
    try { $entries = @(Get-ChildItem -LiteralPath $folder -Force -ErrorAction Stop) }
    catch { return "$folder cannot be listed by this script ($($_.Exception.Message)), so what is in it is not known. It is not treated as empty." }
    foreach ($name in $named) {
        $match = @($entries | Where-Object { $_.Name -ieq $name })
        if ($match.Count -eq 0) { continue }
        $item = $match[0]
        if ($item.Attributes -band [System.IO.FileAttributes]::ReparsePoint) { return "$($item.FullName) is a junction or link." }
        $problem = Get-DarlingItemOwnerProblem $item.FullName $trusted
        if ($problem) { return $problem }
        if ($item.PSIsContainer -and $dataName -and $name -ieq $dataName) {
            try { $children = @(Get-ChildItem -LiteralPath $item.FullName -Force -ErrorAction Stop) }
            catch { return "$($item.FullName) cannot be listed by this script ($($_.Exception.Message)), so what is in it is not known. It is not treated as empty." }
            foreach ($child in $children) {
                # A link among the entries is the operator's own relocation (pg_wal, say), which the service accepts: it is
                # allowed when its own owner is trusted, and it is never followed.
                if ($child.Attributes -band [System.IO.FileAttributes]::ReparsePoint) {
                    $linkOwner = Get-DarlingLinkOwnerSid $child.FullName
                    if ($null -eq $linkOwner -or -not ($trusted -contains $linkOwner)) { return "$($child.FullName) is a junction or link whose owner is not SYSTEM, Administrators or the service account (or cannot be read), so another user may have made it." }
                    continue
                }
                $childProblem = Get-DarlingItemOwnerProblem $child.FullName $trusted
                if ($childProblem) { return $childProblem }
            }
        }
    }
    return $null
}

# Why one file or folder's owner is not acceptable, or $null when it is one of $trusted.
function Get-DarlingItemOwnerProblem([string]$path, $trusted) {
    $owner = Get-DarlingItemOwnerSid $path
    if ($null -eq $owner) { return "The owner of $path cannot be read by this script, so it is not trusted." }
    if ($trusted -contains $owner) { return $null }
    try { $ownerName = $owner.Translate([System.Security.Principal.NTAccount]).Value }
    catch { $ownerName = $owner.Value }
    return "$path is owned by $ownerName, which is not SYSTEM, Administrators or the service account, so another user may have made it."
}

# #7267: the one command sequence that makes a whole store folder acceptable at once. A store folder made by hand carries the
# maker's owner and explicit or inherited grants on items far below the folder, and the earlier advice (one /setowner, then an
# /inheritance:r on the single item a start named) cleared one item per attempt. In order: Administrators own the folder and
# everything in it (/T), the folder itself is cleared of its own and inherited access, the folder is protected and granted to SYSTEM,
# Administrators and the service account only, and then everything below it is reset so it inherits that protected folder. The
# principals are SIDs, so no account name has to translate on the machine. $serviceSid is the service account's SID (empty leaves its
# grant out). Each step is an object with the icacls arguments (Args) and the line to show an operator (Text).
function Get-DarlingStoreRepairSteps([string]$folder, [string]$serviceSid = '') {
    $f = $folder.TrimEnd('\')
    $grants = @('*S-1-5-18:(OI)(CI)F', '*S-1-5-32-544:(OI)(CI)F')
    if ($serviceSid) { $grants += "*${serviceSid}:(OI)(CI)F" }
    $lists = New-Object System.Collections.Generic.List[object]
    $lists.Add(@($f, '/setowner', '*S-1-5-32-544', '/T', '/C', '/L'))
    $lists.Add(@($f, '/reset', '/C', '/L'))
    $lists.Add(@($f, '/inheritance:r', '/grant') + $grants)
    $lists.Add(@("$f\*", '/reset', '/T', '/C', '/L'))
    foreach ($list in $lists) {
        $shown = @($list | ForEach-Object { if ($_ -match '[\s*()]') { '"' + $_ + '"' } else { "$_" } })
        [pscustomobject]@{ Args = [string[]]$list; Text = 'icacls ' + ($shown -join ' ') }
    }
}

# The steps above as the lines an operator runs from an elevated prompt, one per line, after the one sentence about links: icacls
# follows a junction or symbolic link into whatever it points at even with /L (which governs only a link named on the command line),
# so a link anywhere under the folder sends the owner change and the reset to its target (#7267). Every printed copy of the four
# commands carries that sentence because this is the one place that builds them.
function Get-DarlingStoreRepairText([string]$folder, [string]$serviceSid = '') {
    $f = $folder.TrimEnd('\')
    $links = "icacls follows a junction or symbolic link into whatever it points at and changes that too, so list the links under the folder with dir /s /a:l `"$f`", remove each one (rmdir `"<link>`" removes the link and keeps its target), run these four commands, then make the links again:"
    return ($links + "`n" + ((Get-DarlingStoreRepairSteps $folder $serviceSid | ForEach-Object { '    ' + $_.Text }) -join "`n"))
}

# Creates $folder if it is missing, makes Administrators its owner, and gives it the DACL described above.
# Throws with the reason when it cannot leave the folder in that state, so the caller stops before the
# service starts. Nothing about the folder is decided by name: the folder is created with its DACL in the call that
# creates it, or opened once without following a link and kept open without sharing delete or rename, and the
# owner and the DACL are read and written through that one handle (DarlingNativeStoreFolder). A junction or link
# at the name is refused, the folder's real path must still be its own path, and both are checked again after the
# write. A folder that already exists is trusted only if its owner is SYSTEM, Administrators, TrustedInstaller, the
# service account or this service's own service SID (see $trusted below): that is what the service leaves behind, so an
# upgrade passes, including one after the Log On account was changed. A folder owned by anyone else is what a pre-created folder looks like, and it is refused whether
# or not it is empty: taking it over cannot make what its owner holds, or can still do through a handle opened
# earlier, trustworthy. What is in the folder is judged by Get-DarlingStoreContentsProblem before the ACL is
# written and again once it is in place.
function Initialize-DarlingStoreFolder([string]$folder, [string]$serviceAccount, $operatorSid, [string]$dataDirectory = '', [string]$serviceName = '') {
    $ErrorActionPreference = 'Continue'
    $wk = [System.Security.Principal.WellKnownSidType]
    $sidType = [System.Security.Principal.SecurityIdentifier]
    $systemSid = New-Object System.Security.Principal.SecurityIdentifier($wk::LocalSystemSid, $null)
    $adminsSid = New-Object System.Security.Principal.SecurityIdentifier($wk::BuiltinAdministratorsSid, $null)
    $serviceSid = (New-Object System.Security.Principal.NTAccount($serviceAccount)).Translate($sidType)
    # The owners a store left by an earlier run can have: SYSTEM, Administrators, TrustedInstaller, the account the service
    # logs on as now, and this service's own service SID (S-1-5-80-...), which owns everything the service made while it ran
    # as the default virtual account. The Log On account can be changed to a domain account or a gMSA afterwards, and the
    # items stay owned by that SID. Only this service's processes (or a holder of SeRestorePrivilege) can make something
    # owned by it, so trusting it gives another user nothing. The service trusts exactly this list.
    $trusted = @($systemSid, $adminsSid, $serviceSid, (New-Object System.Security.Principal.NTAccount('NT SERVICE\TrustedInstaller')).Translate($sidType)) + @(Get-DarlingServiceSids '' $serviceName)

    $full = [System.IO.Path]::GetFullPath($folder).TrimEnd('\')
    $parent = [System.IO.Path]::GetDirectoryName($full)
    if ([string]::IsNullOrEmpty($parent)) { throw "$folder is a drive root, not a folder this script will lock. Point postgres.dataDirectory in darling.json at a folder below it." }

    $rights = [System.Security.AccessControl.FileSystemRights]
    $inheritFlags = [System.Security.AccessControl.InheritanceFlags]
    $none = [System.Security.AccessControl.PropagationFlags]::None
    $allow = [System.Security.AccessControl.AccessControlType]::Allow
    $acl = New-Object System.Security.AccessControl.DirectorySecurity
    $acl.SetAccessRuleProtection($true, $false)
    foreach ($sid in @($systemSid, $adminsSid, $serviceSid)) {
        $acl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($sid, $rights::FullControl, ($inheritFlags::ContainerInherit -bor $inheritFlags::ObjectInherit), $none, $allow)))
    }
    if ($operatorSid) {
        $acl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($operatorSid, ($rights::Traverse -bor $rights::Synchronize), $inheritFlags::None, $none, $allow)))
    }
    $descriptor = $acl.GetSecurityDescriptorBinaryForm()
    $raw = New-Object System.Security.AccessControl.RawSecurityDescriptor($descriptor, 0)
    $daclBytes = New-Object byte[] $raw.DiscretionaryAcl.BinaryLength
    $raw.DiscretionaryAcl.GetBinaryForm($daclBytes, 0)
    $adminsBytes = New-Object byte[] $adminsSid.BinaryLength
    $adminsSid.GetBinaryForm($adminsBytes, 0)

    Initialize-DarlingNativeStoreFolder
    if (-not (Test-Path -LiteralPath $parent -PathType Container)) { $null = [System.IO.Directory]::CreateDirectory($parent) }
    # Create, never "create if missing": a folder that appeared between a check and this call is reported as already there
    # (183), and then judged as one that existed, rather than being adopted as the folder this script made.
    $created = [DarlingNativeStoreFolder]::Create($full, $descriptor)
    if ($created -ne 0 -and $created -ne 183) { throw "$folder could not be created (Windows error $created)." }
    $existed = ($created -eq 183)

    $lock = [DarlingNativeStoreFolder]::Open($full, $true)
    if (-not $lock.IsOpen) {
        throw "$folder could not be opened to change its permissions (Windows error $($lock.Error)). If another program has it open, close that and re-run this script. If you did not create it, delete it. If it is your existing store, give Administrators full control of it first."
    }
    try {
        # What was opened must be the folder at this name and nothing a link redirects: not a reparse point itself, and its
        # real path is the real path of its parent plus its own name.
        $realParent = [DarlingNativeStoreFolder]::ResolvedPath($parent)
        if (-not $realParent) { throw "$parent could not be resolved." }
        $expectedPath = (Join-Path $realParent ([System.IO.Path]::GetFileName($full)))
        $assertSame = {
            param([string]$when)
            if (-not $lock.IsDirectory) { throw "$folder exists and is a file, not a folder ($when)." }
            if ($lock.IsReparsePoint) { throw "$folder is a junction or link ($when). Remove it, or point postgres.dataDirectory in darling.json at a real folder, then re-run this script." }
            if (-not [string]::Equals($lock.FinalPath, $expectedPath, [System.StringComparison]::OrdinalIgnoreCase)) {
                throw "$folder resolves to $($lock.FinalPath) ($when), not to $expectedPath, so a junction or link is on its path. Nothing was changed through it. Remove the link, or point postgres.dataDirectory in darling.json at a real folder, then re-run this script."
            }
        }
        & $assertSame 'before the permissions were changed'

        $before = New-Object System.Security.AccessControl.DirectorySecurity
        $securityBytes = $lock.ReadSecurity()
        if ($null -eq $securityBytes) { throw "the permissions of $folder could not be read (Windows error $($lock.Error))." }
        $before.SetSecurityDescriptorBinaryForm($securityBytes)
        $owner = $before.GetOwner($sidType)
        if ($existed -and $trusted -notcontains $owner) {
            try { $ownerName = $owner.Translate([System.Security.Principal.NTAccount]).Value }
            catch { $ownerName = $owner.Value }
            throw "$folder already exists and is owned by $ownerName, which is not SYSTEM, Administrators or the service account, so another user may have made it. If you did not create it, delete it and re-run this script: this script does not take over a folder it did not make. If it is your existing store (for example you made the folder yourself, or you changed the service's Log On account), fix the whole folder at once from an elevated prompt, then re-run this script.`n$(Get-DarlingStoreRepairText $full $serviceSid.Value)"
        }
        if ($existed) {
            $contents = Get-DarlingStoreContentsProblem $full $dataDirectory $trusted
            if ($contents) { throw "$contents If you did not create $folder, delete it (take ownership first if Windows refuses) and re-run this script. If it is your existing store, fix the whole folder at once from an elevated prompt, then re-run this script.`n$(Get-DarlingStoreRepairText $full $serviceSid.Value)" }
        }

        # A folder this script made is owned by whoever created it: Administrators, or the installing user's own account
        # where policy gives the object's creator ownership. The owner is set before the DACL is, through the same handle.
        if ($owner -ne $adminsSid) {
            if ($trusted -notcontains $owner -and ($existed -or $owner -ne [System.Security.Principal.WindowsIdentity]::GetCurrent().User)) {
                throw "$folder is owned by $($owner.Value), which is not SYSTEM, Administrators or the service account."
            }
            $error1 = $lock.WriteOwner($adminsBytes)
            if ($error1 -ne 0) { throw "could not make Administrators the owner of ${folder} (Windows error $error1)." }
        }
        # SetSecurityInfo (WriteDacl) is the call that can hand the folder's inheritable entries to everything below it, through a hard
        # link's outside name too, which is a window for a link planted after the walk that judged the tree (#7267). It is only needed
        # when those entries change. A folder that is already protected and already carries exactly the inheritable entries this lock grants (the upgrade's
        # in-place repair has just written them to the folder and reset everything below it) only gets the operator's traverse entry,
        # and that one is not inherited, so it is written to this folder alone (WriteDaclHere).
        $inheritableOf = {
            param($security)
            @($security.GetAccessRules($true, $true, $sidType) | Where-Object { $_.InheritanceFlags -ne $inheritFlags::None } | ForEach-Object { '{0}|{1}|{2}|{3}|{4}|{5}' -f $_.IdentityReference.Value, [int]$_.FileSystemRights, [int]$_.InheritanceFlags, [int]$_.PropagationFlags, $_.AccessControlType, $_.IsInherited } | Sort-Object)
        }
        $sameInheritable = $before.AreAccessRulesProtected -and ((& $inheritableOf $before) -join ';') -eq ((& $inheritableOf $acl) -join ';')
        if ($sameInheritable) { $error2 = $lock.WriteDaclHere($descriptor) } else { $error2 = $lock.WriteDacl($daclBytes) }
        if ($error2 -ne 0) { throw "could not set the permissions of ${folder} (Windows error $error2)." }

        # VERIFY rather than assume, through the same handle: the folder must now be protected, owned by Administrators,
        # and grant exactly the principals above, and it must still be the folder that was checked.
        & $assertSame 'after the permissions were changed'
        $after = New-Object System.Security.AccessControl.DirectorySecurity
        $afterBytes = $lock.ReadSecurity()
        if ($null -eq $afterBytes) { throw "the permissions of $folder could not be read back (Windows error $($lock.Error))." }
        $after.SetSecurityDescriptorBinaryForm($afterBytes)
        $expected = @(@($systemSid, $adminsSid, $serviceSid) + @($operatorSid | Where-Object { $_ }) | ForEach-Object { $_.Value } | Sort-Object -Unique)
        $actual = @($after.GetAccessRules($true, $true, $sidType) | ForEach-Object { $_.IdentityReference.Value } | Sort-Object -Unique)
        if (-not $after.AreAccessRulesProtected -or $after.GetOwner($sidType) -ne $adminsSid -or @(Compare-Object $expected $actual).Count -gt 0) {
            throw "$folder was not left protected, owned by Administrators, and granting only SYSTEM, Administrators, the service account and the operator group."
        }
        # What a user could put in the folder while it was still open to them is looked at once more under the lock.
        $contents = Get-DarlingStoreContentsProblem $full $dataDirectory $trusted
        if ($contents) { throw "$contents This was found after $folder was locked. Delete $folder and re-run this script." }
    }
    finally { $lock.Dispose() }
}

# The 'Darling Viewer' shortcut paths under the named special folders (#6475). A folder that does not resolve (GetFolderPath
# returns '' when there is no such folder for the account) is left out. The folder lookup is a parameter so a test can stand in
# for the machine.
function Get-DarlingShortcutPaths([string[]]$Folders, [scriptblock]$GetFolder = $null) {
    if (-not $GetFolder) { $GetFolder = { param($name) [Environment]::GetFolderPath($name) } }
    $paths = @()
    foreach ($folder in $Folders) {
        $base = & $GetFolder $folder
        if ($base) { $paths += (Join-Path $base 'Darling Viewer.lnk') }
    }
    return $paths
}

# #12009: stops the PostgreSQL left running from THIS install's own runtime folder after the service stopped, which a service that
# did not stop it (its own process died first, or an older build adopted it) leaves behind. Only processes whose program is under
# $RuntimeFolder count, so a postgres.exe from anywhere else is never looked at, and the stop is that runtime's pg_ctl stop for the
# one store at $DataDirectory, never a kill by name. It waits a bounded time for the processes to go. Says what it did, and returns
# 'none' (nothing of this install was running), 'stopped' or 'remaining' (still running, or pg_ctl could not be run). The process
# list and the pg_ctl call are parameters so a test can stand in for the machine.
function Stop-DarlingLeftoverStore([string]$RuntimeFolder, [string]$DataDirectory, [int]$WaitSeconds = 60, [scriptblock]$GetProcesses = $null, [scriptblock]$RunPgCtl = $null) {
    if (-not $GetProcesses) {
        $GetProcesses = { @(Get-CimInstance -ClassName Win32_Process -Filter "Name = 'postgres.exe'" -ErrorAction SilentlyContinue | ForEach-Object { [pscustomobject]@{ ProcessId = $_.ProcessId; Path = $_.ExecutablePath } }) }
    }
    # 'Continue' for the call: under 'Stop' Windows PowerShell 5.1 turns a line pg_ctl writes to stderr into a terminating error, and
    # the wait below would never run for a server that is on its way out.
    if (-not $RunPgCtl) { $RunPgCtl = { param($exe, $pgArgs) $ErrorActionPreference = 'Continue'; & $exe $pgArgs 2>&1 | ForEach-Object { Write-Host "  $_" }; $LASTEXITCODE } }
    $prefix = [System.IO.Path]::GetFullPath($RuntimeFolder).TrimEnd('\') + '\'
    $own = { @(& $GetProcesses | Where-Object { $_.Path -and ([System.IO.Path]::GetFullPath($_.Path)).StartsWith($prefix, [StringComparison]::OrdinalIgnoreCase) }) }
    $running = @(& $own)
    if ($running.Count -eq 0) { return 'none' }
    Write-Host "PostgreSQL from this install's own runtime is still running ($($running.Count) process(es)), which the service did not stop. Stopping the store at $DataDirectory with pg_ctl stop -m fast..."
    $pgCtl = Join-Path $prefix 'pgsql\bin\pg_ctl.exe'
    $stopped = $false
    try {
        if (-not (Test-Path -LiteralPath $pgCtl)) { throw "$pgCtl does not exist" }
        $exitCode = @(& $RunPgCtl $pgCtl @('stop', '-D', $DataDirectory, '-m', 'fast', '-w', '-t', "$WaitSeconds"))[-1]
        if ($exitCode -ne 0) { Write-Host "pg_ctl stop exited with $exitCode." -ForegroundColor Yellow }
        $deadline = (Get-Date).AddSeconds($WaitSeconds)
        while ((Get-Date) -lt $deadline) {
            if (@(& $own).Count -eq 0) { $stopped = $true; break }
            Start-Sleep -Milliseconds 500
        }
        if (-not $stopped) { $stopped = (@(& $own).Count -eq 0) }
    }
    catch { Write-Host "Could not run pg_ctl stop ($($_.Exception.Message))." -ForegroundColor Yellow }
    if ($stopped) {
        Write-Host 'The PostgreSQL left running from this install is stopped.'
        return 'stopped'
    }
    Write-Host "WARNING: PostgreSQL from this install is still running. Stop it by hand, then run this script again: & `"$pgCtl`" stop -D `"$DataDirectory`" -m fast -w" -ForegroundColor Yellow
    return 'remaining'
}
