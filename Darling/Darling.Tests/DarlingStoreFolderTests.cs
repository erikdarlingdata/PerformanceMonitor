/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Security.AccessControl;
using System.Security.Principal;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Service;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// Installer step 4b3 (the store folder is made, owned and locked before the service starts) and the matching check in
/// the service. The installer half runs the script's own functions under Windows PowerShell 5.1 against temp folders:
/// a link at the folder's name, a folder this account cannot list, items another user made, and a folder that cannot
/// be moved while the script holds it. The order of step 4b3 against the service start, and the branches that must not
/// be removed, are pinned in the script text.
/// </summary>
public sealed class DarlingStoreFolderScriptTests
{
    private static string Script => ReadRepoFile("Darling", "tools", "install-darling.ps1").Replace("\r\n", "\n", StringComparison.Ordinal);

    private static string UpgradeScript => ReadRepoFile("Darling", "tools", "upgrade-darling.ps1").Replace("\r\n", "\n", StringComparison.Ordinal);

    private static readonly string[] s_functions =
    {
        "Get-DarlingDataDirectory", "Get-DarlingStoreFolder", "Initialize-DarlingNativeStoreFolder", "Get-DarlingItemOwnerSid", "Get-DarlingLinkOwnerSid",
        "Get-DarlingStoreContentsProblem", "Get-DarlingItemOwnerProblem", "Get-DarlingStoreRepairSteps", "Get-DarlingStoreRepairText", "Initialize-DarlingStoreFolder", "Get-DarlingServiceSids",
        "Get-DarlingNativeText", "Get-DarlingProductType", "Test-DarlingDomainController", "Initialize-DarlingOperatorGroup",
    };

    private static bool IsElevated() => new WindowsPrincipal(WindowsIdentity.GetCurrent()).IsInRole(WindowsBuiltInRole.Administrator);

    /// <summary>The folder is made, owned and locked after the install tree is locked and the operator group exists, and
    /// before the service is started; a refusal stops the install with the service still stopped.</summary>
    [Fact]
    public void TheStoreFolderStep_RunsBeforeTheServiceStarts_AndAStopMeansNoStart()
    {
        var script = Script;
        var treeLock = script.IndexOf("Invoke-InstallTreeLock $serviceAccount", StringComparison.Ordinal);
        var call = script.IndexOf("try { Initialize-DarlingStoreFolder $storeFolder $serviceAccount $operatorSid", StringComparison.Ordinal);
        var start = script.IndexOf("Start-Service -Name $serviceName", StringComparison.Ordinal);
        var operatorSid = script.IndexOf("$operatorSid =", StringComparison.Ordinal);

        Assert.True(treeLock >= 0 && call > treeLock, "the store folder is secured after the install tree is locked");
        Assert.True(operatorSid >= 0 && operatorSid < call, "the operator group's SID is known before the store folder is locked");
        Assert.True(start > call, "the store folder must be secured before the service is started");

        var refusal = script.Substring(call, script.IndexOf("Write-Host \"Store folder", call, StringComparison.Ordinal) - call);
        Assert.Contains("Fail @\"", refusal, StringComparison.Ordinal);
        Assert.Contains("The service was not started", refusal, StringComparison.Ordinal);
    }

    /// <summary>The branches of the store-folder code that must not go: a listing failure is never read as an empty
    /// folder, a link is refused before and after the write, the owner is judged, the contents are judged before and
    /// after the lock, and the owner and the DACL are written only through the handle that was checked.</summary>
    [Fact]
    public void TheStoreFolderFunctions_RefuseWhatTheyCannotListOrTrust_AndWriteOnlyThroughTheCheckedHandle()
    {
        var script = Script;
        var initialize = ExtractFunction(script, "Initialize-DarlingStoreFolder");
        var contents = ExtractFunction(script, "Get-DarlingStoreContentsProblem");

        Assert.DoesNotContain("SilentlyContinue", initialize, StringComparison.Ordinal);
        Assert.DoesNotContain("SilentlyContinue", contents, StringComparison.Ordinal);
        Assert.Contains("Get-ChildItem -LiteralPath $folder -Force -ErrorAction Stop", contents, StringComparison.Ordinal);
        Assert.Contains("It is not treated as empty.", contents, StringComparison.Ordinal);

        Assert.DoesNotContain("Set-Acl", initialize, StringComparison.Ordinal);
        Assert.DoesNotContain("icacls.exe", initialize, StringComparison.Ordinal);
        Assert.Contains("[DarlingNativeStoreFolder]::Create($full, $descriptor)", initialize, StringComparison.Ordinal);
        Assert.Contains("[DarlingNativeStoreFolder]::Open($full, $true)", initialize, StringComparison.Ordinal);
        Assert.Contains("$lock.WriteOwner(", initialize, StringComparison.Ordinal);
        Assert.Contains("$lock.WriteDacl(", initialize, StringComparison.Ordinal);

        var write = initialize.IndexOf("$lock.WriteDacl(", StringComparison.Ordinal);
        var before = initialize.IndexOf("& $assertSame 'before the permissions were changed'", StringComparison.Ordinal);
        var after = initialize.IndexOf("& $assertSame 'after the permissions were changed'", StringComparison.Ordinal);
        Assert.True(before >= 0 && before < write && write < after, "the link and real-path checks run before the write and again after it");
        Assert.Contains("$lock.IsReparsePoint", initialize, StringComparison.Ordinal);
        Assert.Contains("[DarlingNativeStoreFolder]::ResolvedPath($parent)", initialize, StringComparison.Ordinal);

        var firstContents = initialize.IndexOf("Get-DarlingStoreContentsProblem $full", StringComparison.Ordinal);
        var lastContents = initialize.LastIndexOf("Get-DarlingStoreContentsProblem $full", StringComparison.Ordinal);
        Assert.True(firstContents >= 0 && firstContents < write && lastContents > write, "the contents are judged before the DACL is written and again once it is in place");
        Assert.Contains("$trusted -notcontains $owner", initialize, StringComparison.Ordinal);
        Assert.Contains("already exists and is owned by", initialize, StringComparison.Ordinal);

        /* The names the service writes into are the ones judged. */
        foreach (var name in new[] { "pg.log", "server.key", "server.crt", "logs" })
        {
            Assert.Contains($"'{name}'", contents, StringComparison.Ordinal);
        }
    }

    /// <summary>The installer and the service must agree on which folder is the store folder.</summary>
    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData(@"D:\Data\pg")]
    [InlineData(@"D:\Data\pg\")]
    [InlineData(@"E:\Monitor Store\Darling\data")]
    public void TheInstallersStoreFolder_IsTheParentOfTheDataDirectoryTheServiceResolves(string? dataDirectory)
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell and Windows paths");

        var json = dataDirectory is null
            ? "{ \"postgres\": { \"managed\": true } }"
            : "{ \"postgres\": { \"dataDirectory\": \"" + dataDirectory.Replace("\\", "\\\\", StringComparison.Ordinal) + "\" } }";
        var probe = string.Join("\n", ExtractFunctions(Script, "Get-DarlingDataDirectory", "Get-DarlingStoreFolder"), $$"""
            $path = Join-Path $env:TEMP ('darling-config-' + [guid]::NewGuid().ToString('N') + '.json')
            [System.IO.File]::WriteAllText($path, '{{json.Replace("'", "''", StringComparison.Ordinal)}}')
            try { 'folder=' + (Get-DarlingStoreFolder $path) } finally { Remove-Item -LiteralPath $path -Force }
            """);

        var answers = RunWindowsPowerShell(probe);

        var expected = Path.GetDirectoryName(DarlingManagedPostgres.ResolveDataDirectory(new PostgresConfig { DataDirectory = dataDirectory }));
        Assert.Contains("folder=" + expected, answers);
    }

    /// <summary>A link at the folder's name is refused before anything is changed, and what it points to keeps its
    /// permissions.</summary>
    [Fact]
    public void AJunctionAtTheStoreFolder_IsRefused_AndItsTargetIsNotTouched()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs and junctions are Windows-only.");

        var answers = RunWindowsPowerShell(Probe($$"""
            $real = Join-Path $base 'real'
            $link = Join-Path $base 'link'
            New-Item -ItemType Directory $real | Out-Null
            cmd /c mklink /J "$link" "$real" | Out-Null
            $before = (Get-Acl -LiteralPath $real).Sddl
            try { Initialize-DarlingStoreFolder $link $me $null ''; 'outcome=accepted' } catch { 'outcome=refused'; 'message=' + $_.Exception.Message }
            'unchanged=' + ((Get-Acl -LiteralPath $real).Sddl -eq $before)
            cmd /c rmdir "$link" | Out-Null
            """));

        Assert.Contains("outcome=refused", answers);
        Assert.Contains(answers, a => a.StartsWith("message=", StringComparison.Ordinal) && a.Contains("junction or link", StringComparison.Ordinal));
        Assert.Contains("unchanged=True", answers);
    }

    /// <summary>A file at the folder's name is refused, as it was before the folder was handled through a handle.</summary>
    [Fact]
    public void AFileAtTheStoreFolder_IsRefused()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows paths");

        var answers = RunWindowsPowerShell(Probe("""
            $file = Join-Path $base 'afile'
            Set-Content -LiteralPath $file 'x'
            try { Initialize-DarlingStoreFolder $file $me $null ''; 'outcome=accepted' } catch { 'outcome=refused'; 'message=' + $_.Exception.Message }
            """));

        Assert.Contains("outcome=refused", answers);
        Assert.Contains(answers, a => a.StartsWith("message=", StringComparison.Ordinal) && a.Contains("is a file", StringComparison.Ordinal));
    }

    /// <summary>A folder this account cannot list is refused, with the reason, and is never read as empty.</summary>
    [Fact]
    public void AFolderThatCannotBeListed_IsRefused_NeverTreatedAsEmpty()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        TokenPrivilegeProbe.SkipWhenAnyEnabled();

        var answers = RunWindowsPowerShell(Probe($$"""
            $folder = Join-Path $base 'denied'
            New-Item -ItemType Directory $folder | Out-Null
            Set-Content -LiteralPath (Join-Path $folder 'f.txt') 'x'
            $acl = Get-Acl -LiteralPath $folder
            $acl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($meSid, 'ListDirectory', 'Deny')))
            Set-Acl -LiteralPath $folder -AclObject $acl
            try { Initialize-DarlingStoreFolder $folder $me $null ''; 'outcome=accepted' } catch { 'outcome=refused'; 'message=' + $_.Exception.Message }
            $acl = Get-Acl -LiteralPath $folder
            $null = $acl.PurgeAccessRules($meSid)
            Set-Acl -LiteralPath $folder -AclObject $acl
            """));

        Assert.Contains("outcome=refused", answers);
        Assert.Contains(answers, a => a.StartsWith("message=", StringComparison.Ordinal) && a.Contains("cannot be listed", StringComparison.Ordinal) && a.Contains("not treated as empty", StringComparison.Ordinal));
    }

    /// <summary>The names the service writes into are refused when someone else owns them, when they are links, and when
    /// they cannot be listed; the same folder passes when the owner is trusted.</summary>
    [Fact]
    public void TheDataDirectoryPgLogServerKeyAndLogs_AreRefusedUnlessTrustedAndReadable()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs and junctions are Windows-only.");
        TokenPrivilegeProbe.SkipWhenAnyEnabled();

        var answers = RunWindowsPowerShell(Probe($$"""
            $system = New-Object System.Security.Principal.SecurityIdentifier([System.Security.Principal.WellKnownSidType]::LocalSystemSid, $null)
            function New-Store([string]$name, [string[]]$items) {
                $store = Join-Path $base $name
                New-Item -ItemType Directory (Join-Path $store 'pg') | Out-Null
                Set-Content -LiteralPath (Join-Path $store 'pg\postgresql.auto.conf') 'x'
                foreach ($item in $items) { Set-Content -LiteralPath (Join-Path $store $item) 'x' }
                return $store
            }
            $owner = (Get-Acl -LiteralPath $base).GetOwner([System.Security.Principal.SecurityIdentifier])
            foreach ($item in @('pg.log', 'server.key', 'server.crt')) {
                $store = New-Store ('own-' + $item) @($item)
                "trusted-$item=" + [bool](Get-DarlingStoreContentsProblem $store (Join-Path $store 'pg') @($owner))
                "untrusted-$item=" + (Get-DarlingStoreContentsProblem $store (Join-Path $store 'pg') @($system))
            }
            $store = New-Store 'logs' @()
            New-Item -ItemType Directory (Join-Path $store 'logs') | Out-Null
            "logsOwner=" + (Get-DarlingStoreContentsProblem $store '' @($system))
            $store = New-Store 'linked' @()
            $target = Join-Path $base 'elsewhere'
            New-Item -ItemType Directory $target | Out-Null
            cmd /c mklink /J (Join-Path $store 'logs') "$target" | Out-Null
            "linked=" + (Get-DarlingStoreContentsProblem $store (Join-Path $store 'pg') @($owner, $system))
            $store = New-Store 'unlistable' @()
            $acl = Get-Acl -LiteralPath (Join-Path $store 'pg')
            $acl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($meSid, 'ListDirectory', 'Deny')))
            Set-Acl -LiteralPath (Join-Path $store 'pg') -AclObject $acl
            "unlistable=" + (Get-DarlingStoreContentsProblem $store (Join-Path $store 'pg') @($owner, $system))
            $acl = Get-Acl -LiteralPath (Join-Path $store 'pg')
            $null = $acl.PurgeAccessRules($meSid)
            Set-Acl -LiteralPath (Join-Path $store 'pg') -AclObject $acl
            cmd /c rmdir (Join-Path (Join-Path $base 'linked') 'logs') | Out-Null
            """));

        foreach (var item in new[] { "pg.log", "server.key", "server.crt" })
        {
            Assert.Contains($"trusted-{item}=False", answers);
            Assert.Contains(answers, a => a.StartsWith($"untrusted-{item}=", StringComparison.Ordinal) && a.Contains("is owned by", StringComparison.Ordinal));
        }

        Assert.Contains(answers, a => a.StartsWith("logsOwner=", StringComparison.Ordinal) && a.Contains(@"logs is owned by", StringComparison.Ordinal));
        Assert.Contains(answers, a => a.StartsWith("linked=", StringComparison.Ordinal) && a.Contains("is a junction or link", StringComparison.Ordinal));
        Assert.Contains(answers, a => a.StartsWith("unlistable=", StringComparison.Ordinal) && a.Contains("cannot be listed", StringComparison.Ordinal));
    }

    /// <summary>An existing folder whose owner is not trusted is refused, empty or not. The folder here is owned by
    /// the account running the test; an elevated account owns it as Administrators, which is trusted, so only a plain
    /// account can set this up.</summary>
    [Fact]
    public void AnExistingFolderOwnedByAnUntrustedAccount_IsRefused_EvenWhenEmpty()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        Assert.SkipWhen(IsElevated(), "an elevated account creates folders owned by Administrators, which is trusted");

        var answers = RunWindowsPowerShell(Probe($$"""
            $folder = Join-Path $base 'owned-by-me'
            New-Item -ItemType Directory $folder | Out-Null
            $before = (Get-Acl -LiteralPath $folder).Sddl
            try { Initialize-DarlingStoreFolder $folder 'NT AUTHORITY\NETWORK SERVICE' $null ''; 'outcome=accepted' } catch { 'outcome=refused'; 'message=' + $_.Exception.Message }
            'unchanged=' + ((Get-Acl -LiteralPath $folder).Sddl -eq $before)
            """));

        Assert.Contains("outcome=refused", answers);
        Assert.Contains(answers, a => a.StartsWith("message=", StringComparison.Ordinal) && a.Contains("already exists and is owned by", StringComparison.Ordinal));
        Assert.Contains(answers, a => a.Contains("icacls follows a junction or symbolic link into whatever it points at", StringComparison.Ordinal));
        Assert.Contains("unchanged=True", answers);
    }

    /// <summary>A folder the script holds cannot be moved or replaced, so a link cannot be put at its name between the
    /// check and the write; once it is released it can.</summary>
    [Fact]
    public void AFolderTheScriptHolds_CannotBeMovedAwayUntilItIsReleased()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows file handles");

        var answers = RunWindowsPowerShell(Probe($$"""
            Initialize-DarlingNativeStoreFolder
            $folder = Join-Path $base 'held'
            New-Item -ItemType Directory $folder | Out-Null
            $lock = [DarlingNativeStoreFolder]::Open($folder, $false)
            'open=' + $lock.IsOpen
            'reparse=' + $lock.IsReparsePoint
            try { [System.IO.Directory]::Move($folder, $folder + '-moved'); 'moved=True' } catch { 'moved=False' }
            $lock.Dispose()
            try { [System.IO.Directory]::Move($folder, $folder + '-moved'); 'movedAfter=True' } catch { 'movedAfter=False' }
            """));

        Assert.Contains("open=True", answers);
        Assert.Contains("reparse=False", answers);
        Assert.Contains("moved=False", answers);
        Assert.Contains("movedAfter=True", answers);
    }

    /// <summary>A new folder is made with its DACL in the call that creates it and ends owned by Administrators with
    /// exactly the trusted principals. Needs an elevated account: only one can make Administrators the owner.</summary>
    [Fact]
    public void ANewStoreFolder_IsCreatedOwnedByAdministrators_WithExactlyTheTrustedAccess()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        Assert.SkipUnless(IsElevated(), "making Administrators the owner needs an elevated account");

        var answers = RunWindowsPowerShell(Probe($$"""
            $folder = Join-Path $base 'fresh\store'
            Initialize-DarlingStoreFolder $folder $me $null (Join-Path $folder 'pg')
            $acl = Get-Acl -LiteralPath $folder
            'owner=' + $acl.GetOwner([System.Security.Principal.SecurityIdentifier]).Value
            'protected=' + $acl.AreAccessRulesProtected
            'rules=' + ((@($acl.GetAccessRules($true, $true, [System.Security.Principal.SecurityIdentifier])) | ForEach-Object { $_.IdentityReference.Value } | Sort-Object -Unique) -join ',')
            'meSid=' + $meSid.Value
            Initialize-DarlingStoreFolder $folder $me $null (Join-Path $folder 'pg')
            'again=ok'
            """));

        Assert.Contains("owner=S-1-5-32-544", answers);
        Assert.Contains("protected=True", answers);
        var me = answers.Single(a => a.StartsWith("meSid=", StringComparison.Ordinal))[6..];
        var expected = string.Join(",", new[] { "S-1-5-18", "S-1-5-32-544", me }.Distinct().OrderBy(x => x, StringComparer.Ordinal));
        Assert.Contains("rules=" + expected, answers);
        Assert.Contains("again=ok", answers);
    }

    /// <summary>The owners the installer accepts on an existing store are SYSTEM, Administrators, TrustedInstaller, the
    /// account the service logs on as and this service's own service SID, the owner of everything the service made while
    /// it ran as the default virtual account. A store whose Log On account was changed to a domain account or a gMSA is
    /// owned by that SID, and the service trusts the same list, so the re-install and the upgrade accept it.</summary>
    [Fact]
    public void TheTrustedOwners_AreSystemAdministratorsTrustedInstallerTheServiceAccountAndTheServicesOwnSid()
    {
        var initialize = ExtractFunction(Script, "Initialize-DarlingStoreFolder");
        var line = initialize.Split('\n').Single(l => l.TrimStart().StartsWith("$trusted = @(", StringComparison.Ordinal));

        Assert.Contains("$systemSid", line, StringComparison.Ordinal);
        Assert.Contains("$adminsSid", line, StringComparison.Ordinal);
        Assert.Contains("$serviceSid", line, StringComparison.Ordinal);
        Assert.Contains("NT SERVICE\\TrustedInstaller", line, StringComparison.Ordinal);
        Assert.Contains("Get-DarlingServiceSids '' $serviceName", line, StringComparison.Ordinal);
        Assert.Contains("[string]$serviceName = ''", initialize.Split('\n')[0], StringComparison.Ordinal);

        /* The installer hands the function the service's name. */
        Assert.Contains("(Get-DarlingDataDirectory $configPath) $serviceName }", Script, StringComparison.Ordinal);
    }

    /// <summary>The service SID the script trusts is the one Windows derives from the service's name: the SHA-1 of the
    /// upper-cased name in UTF-16LE, read as five little-endian integers under S-1-5-80. The service name is computed, not
    /// looked up, so it is the same whether or not the service is registered.</summary>
    [Fact]
    public void TheServicesOwnSid_IsTheOneWindowsDerivesFromTheServiceName()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell");

        const string serviceName = "PerformanceMonitor Darling";
        var hash = System.Security.Cryptography.SHA1.HashData(System.Text.Encoding.Unicode.GetBytes(serviceName.ToUpperInvariant()));
        var expected = "S-1-5-80-" + string.Join("-", Enumerable.Range(0, 5).Select(i => BitConverter.ToUInt32(hash, i * 4)));

        var answers = RunWindowsPowerShell(Probe($$"""
            'sids=' + ((@(Get-DarlingServiceSids '' '{{serviceName}}') | ForEach-Object { $_.Value }) -join ',')
            'none=' + @(Get-DarlingServiceSids '' '').Count
            """));

        Assert.Contains("sids=" + expected, answers);
        Assert.Contains("none=0", answers);
    }

    /// <summary>A link among the data directory's entries, at any name, is accepted when its own owner is trusted and
    /// refused when it is not; a link at the data directory or at a named item is refused. The owner of a link is read by
    /// a function the probe redefines, so the untrusted case needs no second account.</summary>
    [Fact]
    public void ALinkAmongTheDataDirectorysEntries_IsAcceptedForATrustedOwner_AndRefusedForAnotherOne()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs and junctions are Windows-only.");

        var answers = RunWindowsPowerShell(Probe($$"""
            $owner = (Get-Acl -LiteralPath $base).GetOwner([System.Security.Principal.SecurityIdentifier])
            $target = Join-Path $base 'elsewhere'
            New-Item -ItemType Directory $target | Out-Null
            function New-Store([string]$name, [string]$link) {
                $store = Join-Path $base $name
                New-Item -ItemType Directory (Join-Path $store 'pg') | Out-Null
                Set-Content -LiteralPath (Join-Path $store 'pg\postgresql.auto.conf') 'x'
                if ($link) { cmd /c mklink /J (Join-Path $store $link) "$target" | Out-Null }
                return $store
            }
            foreach ($case in @(@('wal', 'pg\pg_wal'), @('walupper', 'pg\PG_WAL'), @('other', 'pg\pg_other'))) {
                $store = New-Store $case[0] $case[1]
                ($case[0] + 'Problem=') + [bool](Get-DarlingStoreContentsProblem $store (Join-Path $store 'pg') @($owner))
            }
            $store = Join-Path $base 'other'
            $real = Get-DarlingLinkOwnerSid (Join-Path $store 'pg\pg_other')
            'ownLinkOwnerRead=' + ($real -eq $owner)
            function Get-DarlingLinkOwnerSid([string]$path) { New-Object System.Security.Principal.SecurityIdentifier('S-1-5-32-545') }
            'otherOwner=' + (Get-DarlingStoreContentsProblem $store (Join-Path $store 'pg') @($owner))
            $store = New-Store 'plain' ''
            'plainProblem=' + [bool](Get-DarlingStoreContentsProblem $store (Join-Path $store 'pg') @($owner))
            foreach ($name in @('pg.log', 'server.key', 'server.crt', 'logs')) {
                $store = New-Store ('link' + $name) ''
                cmd /c mklink /J (Join-Path $store $name) "$target" | Out-Null
                ('link' + $name + '=') + (Get-DarlingStoreContentsProblem $store (Join-Path $store 'pg') @($owner))
            }
            $store = New-Store 'linkdata' ''
            Remove-Item -Recurse -Force (Join-Path $store 'pg')
            cmd /c mklink /J (Join-Path $store 'pg') "$target" | Out-Null
            'linkdata=' + (Get-DarlingStoreContentsProblem $store (Join-Path $store 'pg') @($owner))
            foreach ($junction in @('wal\pg\pg_wal', 'walupper\pg\PG_WAL', 'other\pg\pg_other', 'linkpg.log\pg.log', 'linkserver.key\server.key', 'linkserver.crt\server.crt', 'linklogs\logs', 'linkdata\pg')) { cmd /c rmdir (Join-Path $base $junction) | Out-Null }
            """));

        Assert.Contains("walProblem=False", answers);
        Assert.Contains("walupperProblem=False", answers);
        Assert.Contains("otherProblem=False", answers);
        Assert.Contains("ownLinkOwnerRead=True", answers);
        Assert.Contains(answers, a => a.StartsWith("otherOwner=", StringComparison.Ordinal) && a.Contains("pg_other is a junction or link whose owner", StringComparison.Ordinal));
        Assert.Contains("plainProblem=False", answers);
        foreach (var name in new[] { "pg.log", "server.key", "server.crt", "logs" })
        {
            Assert.Contains(answers, a => a.StartsWith("link" + name + "=", StringComparison.Ordinal) && a.Contains("is a junction or link.", StringComparison.Ordinal));
        }

        Assert.Contains(answers, a => a.StartsWith("linkdata=", StringComparison.Ordinal) && a.Contains("is a junction or link.", StringComparison.Ordinal));
    }

    /// <summary>On a domain controller (product type 2) the local operator group is neither looked up nor created, because
    /// net localgroup there makes a domain group; other product types still reach the lookup. The product type is
    /// faked by redefining the function that reads it, and net.exe by a function of the same name, so nothing is
    /// created whatever this machine is.</summary>
    [Fact]
    public void OnADomainController_NoLocalGroupIsLookedUpOrCreated_AndOtherProductTypesStillGetIt()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell");

        var answers = RunWindowsPowerShell(Probe("""
            $script:netCalled = $false
            function net.exe { $script:netCalled = $true; $global:LASTEXITCODE = 0 }
            $adminsName = (New-Object System.Security.Principal.SecurityIdentifier('S-1-5-32-544')).Translate([System.Security.Principal.NTAccount]).Value.Split('\')[1]
            function Get-DarlingProductType { 2 }
            'domainController=' + (Test-DarlingDomainController)
            try { $null = Initialize-DarlingOperatorGroup 'PerformanceMonitor Darling Operators'; 'outcome=returned' }
            catch { 'outcome=refused'; 'message=' + $_.Exception.Message }
            'netCalledOnController=' + $script:netCalled
            foreach ($type in 0, 1, 3) {
                Set-Item -Path function:Get-DarlingProductType -Value ([scriptblock]::Create("$type"))
                "controller$type=" + (Test-DarlingDomainController)
            }
            $env:COMPUTERNAME = 'BUILTIN'
            'sid=' + (Initialize-DarlingOperatorGroup $adminsName).Value
            'netCalledElsewhere=' + $script:netCalled
            """));

        Assert.Contains("domainController=True", answers);
        Assert.Contains("outcome=refused", answers);
        Assert.Contains(answers, a => a.StartsWith("message=", StringComparison.Ordinal) && a.Contains("domain controller", StringComparison.Ordinal));
        Assert.Contains("netCalledOnController=False", answers);
        Assert.Contains("controller0=False", answers);
        Assert.Contains("controller1=False", answers);
        Assert.Contains("controller3=False", answers);
        Assert.Contains("sid=S-1-5-32-544", answers);
        Assert.Contains("netCalledElsewhere=False", answers);
    }

    /// <summary>The upgrade script locks the store folder with the installer's own functions (the same text, so they
    /// cannot drift), so an upgrade from a release that could not lock the folder ends with it locked. A folder it cannot
    /// lock ends the upgrade with the service stopped (#7267, see
    /// TheUpgrade_FailsAndLeavesTheServiceStopped_WhenTheStoreCannotBeFixedOrLocked).</summary>
    [Fact]
    public void TheUpgradeLocksTheStoreFolder_WithTheInstallersFunctions()
    {
        var upgrade = UpgradeScript;
        foreach (var name in new[]
        {
            "Get-DarlingDataDirectory", "Get-DarlingStoreFolder", "Initialize-DarlingNativeStoreFolder", "Get-DarlingItemOwnerSid", "Get-DarlingLinkOwnerSid",
            "Get-DarlingStoreContentsProblem", "Get-DarlingItemOwnerProblem", "Initialize-DarlingStoreFolder", "Get-DarlingServiceSids",
            "Get-DarlingProductType", "Test-DarlingDomainController", "Initialize-DarlingOperatorGroup",
        })
        {
            Assert.Equal(ExtractFunction(Script, name), ExtractFunction(upgrade, name));
            Assert.Single(Regex.Matches(upgrade, @"(?m)^function " + Regex.Escape(name) + @"\b"));
        }

        Assert.Single(Regex.Matches(upgrade, @"(?<!function )Initialize-DarlingStoreFolder (\S+)"));
    }

    /// <summary>The upgrade skips the local operator group on a domain controller, with a warning, and goes on to start the
    /// service.</summary>
    [Fact]
    public void TheUpgradeSkipsTheOperatorGroupOnADomainController_AndStillStartsTheService()
    {
        var upgrade = UpgradeScript;
        var decide = upgrade.IndexOf("$onDomainController = Test-DarlingDomainController", StringComparison.Ordinal);
        var call = upgrade.IndexOf("Initialize-DarlingOperatorGroup $operatorGroupName", StringComparison.Ordinal);
        var start = upgrade.IndexOf("Start-Service -Name $serviceName", StringComparison.Ordinal);

        Assert.True(decide >= 0 && decide < call && call < start);
        Assert.Matches(@"if \(-not \$onDomainController\) \{\s+try \{ \$operatorSid = Initialize-DarlingOperatorGroup \$operatorGroupName \}", upgrade);
        Assert.Contains("elseif ($onDomainController) {\n    Warn \"This machine is a domain controller", upgrade, StringComparison.Ordinal);
    }

    /// <summary>#7267: the upgrade judges the store folder before it stops anything. A hand-made store whose items carry a
    /// grant to Users is one it takes over in place (the four steps, printed, the owner step stood in for because it needs
    /// an elevated token), and the plan afterwards is clean. A store owned by an account that is neither the one running
    /// the script nor an administrator, one with no PG_VERSION, and one behind a link are refused, not taken over.</summary>
    [Fact]
    public void TheUpgrade_TakesOverTheStoreThePreviousReleaseRan_AndRefusesTheRest()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell, ACLs and junctions");

        var answers = RunWindowsPowerShell(UpgradeProbe("""
            $system = New-Object System.Security.Principal.SecurityIdentifier([System.Security.Principal.WellKnownSidType]::LocalSystemSid, $null)
            $admins = New-Object System.Security.Principal.SecurityIdentifier([System.Security.Principal.WellKnownSidType]::BuiltinAdministratorsSid, $null)
            $users = New-Object System.Security.Principal.SecurityIdentifier([System.Security.Principal.WellKnownSidType]::BuiltinUsersSid, $null)
            function New-Store([string]$name, [bool]$existingCluster) {
                $store = Join-Path $base $name
                $data = Join-Path $store 'pg'
                New-Item -ItemType Directory $data | Out-Null
                if ($existingCluster) { Set-Content -LiteralPath (Join-Path $data 'PG_VERSION') '17' }
                Set-Content -LiteralPath (Join-Path $data 'postgresql.conf') 'x'
                Set-Content -LiteralPath (Join-Path $store 'pg.log') 'x'
                Set-Content -LiteralPath (Join-Path $store 'server.key') 'x'
                return $store
            }
            function Expose([string]$path) {
                # What a hand-made folder's items carry: Users read, explicit, with inheritance cut.
                $acl = Get-Acl -LiteralPath $path
                $acl.SetAccessRuleProtection($true, $true)
                $acl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($users, 'Read', 'Allow')))
                Set-Acl -LiteralPath $path -AclObject $acl
            }

            # A store owned by an account the trusted list leaves out: taken over only for that account or an administrator. The items
            # belong to whoever created them, which is this account, or Administrators when the token is elevated (CI), so the trusted
            # list leaves out whichever one it is.
            $stranger = New-Store 'stranger' $true
            $owner = Get-DarlingItemOwnerSid $stranger
            $trustedWithoutMe = @(@($system, $admins, $meSid) | Where-Object { $_ -ne $owner })
            $p = Get-DarlingStoreAdoptionPlan $stranger (Join-Path $stranger 'pg') $trustedWithoutMe @($owner)
            'strangerAdopter=' + $p.State
            $p = Get-DarlingStoreAdoptionPlan $stranger (Join-Path $stranger 'pg') $trustedWithoutMe @()
            'strangerOther=' + $p.State
            'strangerOtherReason=' + $p.Reason
            $fresh = New-Store 'fresh' $false
            $p = Get-DarlingStoreAdoptionPlan $fresh (Join-Path $fresh 'pg') $trustedWithoutMe @($owner)
            'noClusterState=' + $p.State
            'noClusterReason=' + $p.Reason
            $linked = New-Store 'linked' $true
            $elsewhere = Join-Path $base 'elsewhere'
            New-Item -ItemType Directory $elsewhere | Out-Null
            Remove-Item -LiteralPath (Join-Path $linked 'logs') -Force -ErrorAction SilentlyContinue
            cmd /c mklink /J (Join-Path $linked 'logs') "$elsewhere" | Out-Null
            $p = Get-DarlingStoreAdoptionPlan $linked (Join-Path $linked 'pg') @($system, $admins, $meSid) @($meSid)
            'linkedState=' + $p.State
            cmd /c rmdir (Join-Path $linked 'logs') | Out-Null

            # A store whose owners are trusted but whose items grant Users: taken over, and clean after the steps.
            $store = New-Store 'exposed' $true
            $data = Join-Path $store 'pg'
            $trusted = @($meSid, $system, $admins)
            $p = Get-DarlingStoreAdoptionPlan $store $data $trusted @($meSid)
            'cleanBefore=' + $p.State
            foreach ($path in @($data, (Join-Path $store 'pg.log'), (Join-Path $store 'server.key'))) { Expose $path }
            $plan = Get-DarlingStoreAdoptionPlan $store $data $trusted @($meSid)
            'exposedState=' + $plan.State
            'exposedItems=' + @($plan.Findings).Count
            $ran = New-Object System.Collections.Generic.List[string]
            try {
                Invoke-DarlingStoreAdoption $store $data $meSid $trusted @($meSid) $plan $null $meSid
                'adoption=done'
            }
            catch { 'adoption=' + $_.Exception.Message }
            $after = Get-DarlingStoreAdoptionPlan $store $data $trusted @($meSid)
            'afterState=' + $after.State
            """));

        Assert.Contains("strangerAdopter=Adopt", answers);
        Assert.Contains("strangerOther=Refuse", answers);
        Assert.Contains(answers, line => line.StartsWith("strangerOtherReason=", StringComparison.Ordinal) && line.Contains("not the account running this script", StringComparison.Ordinal));
        Assert.Contains("noClusterState=Refuse", answers);
        Assert.Contains(answers, line => line.StartsWith("noClusterReason=", StringComparison.Ordinal) && line.Contains("PG_VERSION", StringComparison.Ordinal));
        Assert.Contains("linkedState=Refuse", answers);
        Assert.Contains("cleanBefore=Clean", answers);
        Assert.Contains("exposedState=Adopt", answers);
        Assert.Contains("exposedItems=3", answers);
        Assert.Contains("adoption=done", answers);
        Assert.Contains("afterState=Clean", answers);

        var steps = answers.Where(line => line.StartsWith("Step ", StringComparison.Ordinal)).ToList();
        Assert.Equal(4, steps.Count);
        Assert.Contains("the owner of the folder and of everything in it, one file or folder at a time", steps[0], StringComparison.Ordinal);
        Assert.DoesNotContain("/T", steps[0], StringComparison.Ordinal);
        Assert.Contains("protect the folder and grant SYSTEM, Administrators and the service account full control", steps[2], StringComparison.Ordinal);
        Assert.Contains("Nothing is passed down to what is below it.", steps[2], StringComparison.Ordinal);
        Assert.Contains("reset the permissions of everything below the folder to what it inherits, one file or folder at a time", steps[3], StringComparison.Ordinal);
        Assert.DoesNotContain("/T", steps[3], StringComparison.Ordinal);
    }

    private const string StoreProbeHelpers = """
        $system = New-Object System.Security.Principal.SecurityIdentifier([System.Security.Principal.WellKnownSidType]::LocalSystemSid, $null)
        $admins = New-Object System.Security.Principal.SecurityIdentifier([System.Security.Principal.WellKnownSidType]::BuiltinAdministratorsSid, $null)
        $users = New-Object System.Security.Principal.SecurityIdentifier([System.Security.Principal.WellKnownSidType]::BuiltinUsersSid, $null)
        $trusted = @($meSid, $system, $admins)
        function New-Store([string]$name, [bool]$existingCluster) {
            $store = Join-Path $base $name
            $data = Join-Path $store 'pg'
            New-Item -ItemType Directory $data | Out-Null
            if ($existingCluster) { Set-Content -LiteralPath (Join-Path $data 'PG_VERSION') '17' }
            Set-Content -LiteralPath (Join-Path $data 'postgresql.conf') 'x'
            Set-Content -LiteralPath (Join-Path $store 'pg.log') 'x'
            Set-Content -LiteralPath (Join-Path $store 'server.key') 'x'
            return $store
        }
        function Expose([string]$path, [string]$rights) {
            # What a hand-made folder's items carry: an explicit grant to Users, with inheritance cut.
            $acl = Get-Acl -LiteralPath $path
            $acl.SetAccessRuleProtection($true, $true)
            $acl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($users, $rights, 'Allow')))
            Set-Acl -LiteralPath $path -AclObject $acl
        }
        """;

    /// <summary>#7267: icacls /T follows a junction below the data directory into its target even with /L, so the upgrade
    /// does not take over a store that holds a link anywhere, however deep and whoever owns it, and the refusal names the
    /// link. A link in a store with nothing to fix changes nothing, so that store stays clean.</summary>
    [Fact]
    public void TheUpgrade_RefusesAStoreWithALinkAnywhereBelowIt_AndNamesTheLink()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell, ACLs and junctions");

        var answers = RunWindowsPowerShell(UpgradeProbe(StoreProbeHelpers + """
            $elsewhere = Join-Path $base 'elsewhere'
            New-Item -ItemType Directory (Join-Path $elsewhere 'inner') | Out-Null
            $marker = Join-Path $elsewhere 'inner\file.txt'
            Set-Content -LiteralPath $marker 'x'
            $markerBefore = (Get-Acl -LiteralPath $marker).Sddl

            $plain = New-Store 'plain' $true
            Expose (Join-Path $plain 'pg') 'Read'
            $p = Get-DarlingStoreAdoptionPlan $plain (Join-Path $plain 'pg') $trusted @($meSid)
            'plainState=' + $p.State

            $deep = New-Store 'deep' $true
            Expose (Join-Path $deep 'pg') 'Read'
            New-Item -ItemType Directory (Join-Path $deep 'pg\pg_tblspc') | Out-Null
            $deepLink = Join-Path $deep 'pg\pg_tblspc\16384'
            cmd /c mklink /J $deepLink $elsewhere | Out-Null
            $p = Get-DarlingStoreAdoptionPlan $deep (Join-Path $deep 'pg') $trusted @($meSid)
            'deepState=' + $p.State
            # The reason names a link in its long spelling, and this probe's temp folder may be an 8.3 name (CI's runner temp).
            'deepNamesLink=' + $p.Reason.Contains((Get-DarlingCanonicalPath $deepLink))
            'deepByHand=' + $p.FixByHand
            'deepFindings=' + @($p.Findings).Count

            $near = New-Store 'near' $true
            Expose (Join-Path $near 'pg') 'Read'
            $nearLink = Join-Path $near 'pg\pg_wal'
            cmd /c mklink /J $nearLink $elsewhere | Out-Null
            $p = Get-DarlingStoreAdoptionPlan $near (Join-Path $near 'pg') $trusted @($meSid)
            'nearState=' + $p.State
            'nearNamesLink=' + $p.Reason.Contains((Get-DarlingCanonicalPath $nearLink))

            $quiet = New-Store 'quiet' $true
            $quietLink = Join-Path $quiet 'pg\pg_wal'
            cmd /c mklink /J $quietLink $elsewhere | Out-Null
            $p = Get-DarlingStoreAdoptionPlan $quiet (Join-Path $quiet 'pg') $trusted @($meSid)
            'quietState=' + $p.State

            $walk = Find-DarlingStoreLinks $deep
            'walkLinks=' + @($walk.Links).Count
            'walkFoundTheDeepLink=' + (@($walk.Links) -contains (Get-DarlingCanonicalPath $deepLink))
            'walkUnreadable=[' + $walk.Unreadable + ']'
            'targetUntouched=' + ((Get-Acl -LiteralPath $marker).Sddl -eq $markerBefore)

            foreach ($link in @($deepLink, $nearLink, $quietLink)) { cmd /c rmdir $link | Out-Null }
            """));

        Assert.Contains("plainState=Adopt", answers);
        Assert.Contains("deepState=Refuse", answers);
        Assert.Contains("deepNamesLink=True", answers);
        Assert.Contains("deepByHand=True", answers);
        Assert.Contains("nearState=Refuse", answers);
        Assert.Contains("nearNamesLink=True", answers);
        Assert.Contains("quietState=Clean", answers);
        Assert.Contains("walkLinks=1", answers);
        Assert.Contains("walkFoundTheDeepLink=True", answers);
        Assert.Contains("walkUnreadable=[]", answers);
        Assert.Contains("targetUntouched=True", answers);
    }

    /// <summary>#5677, #7267: a file with more than one name is not a reparse point, and its owner and access list are the same
    /// under every name, so changing it through the store's name changes it outside the store too. The plan refuses such a file
    /// and names it with its count (no four commands: the script does the fix once the name is gone), a store with nothing to
    /// fix and a hard link stays clean, and the two steps that act on every item judge each item when they change it: a hard
    /// link planted after the plan is refused by the owner step before any icacls step runs, and one planted between step 3
    /// and step 4 is refused by the reset step. In every case the file outside the store keeps its owner and its access list
    /// (read before and after).</summary>
    [Fact]
    public void TheUpgrade_RefusesAHardLinkToAFileOutsideTheStore_AtEveryPoint_AndNeverChangesTheOutsideFile()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell, ACLs and hard links");

        var answers = RunWindowsPowerShell(UpgradeProbe(StoreProbeHelpers + """
            $elsewhere = Join-Path $base 'elsewhere'
            New-Item -ItemType Directory $elsewhere | Out-Null
            function New-Outside([string]$name) {
                # A file outside every store with an explicit, protected access list: a reset would visibly change it.
                $outside = Join-Path $elsewhere $name
                Set-Content -LiteralPath $outside 'x'
                Expose $outside 'Read'
                return $outside
            }
            function Get-Plain([string]$text) { return ($text -replace '\r|\n', ' ') }

            $s = New-Store 'plan' $true
            Expose (Join-Path $s 'pg') 'Read'
            $o1 = New-Outside 'one.txt'
            $before1 = (Get-Acl -LiteralPath $o1).Sddl
            $planted1 = Join-Path $s 'pg\base.dat'
            cmd /c mklink /H $planted1 $o1 | Out-Null
            $p = Get-DarlingStoreAdoptionPlan $s (Join-Path $s 'pg') $trusted @($meSid)
            'planState=' + $p.State
            'planNamesFile=' + $p.Reason.Contains((Get-DarlingCanonicalPath $planted1))
            'planNamesCount=' + $p.Reason.Contains('2 names')
            'planByHand=' + $p.FixByHand
            'planOutsideUnchanged=' + ((Get-Acl -LiteralPath $o1).Sddl -eq $before1)
            $walk = Find-DarlingStoreLinks $s
            'walkHardLinks=' + @($walk.HardLinks).Count
            'walkUncounted=[' + $walk.Uncounted + ']'

            $q = New-Store 'quiet' $true
            $o2 = Join-Path $elsewhere 'two.txt'
            Set-Content -LiteralPath $o2 'x'
            cmd /c mklink /H (Join-Path $q 'pg\base.dat') $o2 | Out-Null
            'quietState=' + (Get-DarlingStoreAdoptionPlan $q (Join-Path $q 'pg') $trusted @($meSid)).State

            # Planted after the plan: the owner step refuses it, and no icacls step has run by then.
            $s2 = New-Store 'after-plan' $true
            $d2 = Join-Path $s2 'pg'
            Expose $d2 'Read'
            $plan2 = Get-DarlingStoreAdoptionPlan $s2 $d2 $trusted @($meSid)
            'afterPlanState=' + $plan2.State
            $o3 = New-Outside 'three.txt'
            $before3 = (Get-Acl -LiteralPath $o3).Sddl
            cmd /c mklink /H (Join-Path $d2 'planted.dat') $o3 | Out-Null
            $ran = New-Object System.Collections.Generic.List[string]
            $seam2 = { param($number) $ran.Add("$number") }
            try { Invoke-DarlingStoreAdoption $s2 $d2 $meSid $trusted @($meSid) $plan2 $seam2 $meSid; 'afterPlan=done' } catch { 'afterPlan=' + (Get-Plain $_.Exception.Message) }
            'afterPlanStepsFinished=' + $ran.Count
            'afterPlanOutsideUnchanged=' + ((Get-Acl -LiteralPath $o3).Sddl -eq $before3)

            # Planted between step 3 and step 4: the reset step refuses it.
            $s3 = New-Store 'between' $true
            $d3 = Join-Path $s3 'pg'
            Expose $d3 'Read'
            $plan3 = Get-DarlingStoreAdoptionPlan $s3 $d3 $trusted @($meSid)
            $o4 = New-Outside 'four.txt'
            $before4 = (Get-Acl -LiteralPath $o4).Sddl
            $seam3 = { param($number) if ($number -eq 3) { cmd /c mklink /H (Join-Path $d3 'planted.dat') $o4 | Out-Null } }
            try { Invoke-DarlingStoreAdoption $s3 $d3 $meSid $trusted @($meSid) $plan3 $seam3 $meSid; 'between=done' } catch { 'between=' + (Get-Plain $_.Exception.Message) }
            'betweenOutsideUnchanged=' + ((Get-Acl -LiteralPath $o4).Sddl -eq $before4)

            # The same, with an outside file whose list is NOT protected: it inherits from its own folder, which is the list a
            # folder reset above the planted link would have written an entry into (#7267: SetSecurityInfo passes a folder's
            # inheritable entries to every name below it). The store folder gets an entry with inheritance after the plan, so
            # resetting the data directory to what it inherits would hand that entry to the planted link's other name.
            $s4 = New-Store 'between-inheriting' $true
            $d4 = Join-Path $s4 'pg'
            Expose $d4 'Read'
            $plan4 = Get-DarlingStoreAdoptionPlan $s4 $d4 $trusted @($meSid)
            $o5 = Join-Path $elsewhere 'five.txt'
            Set-Content -LiteralPath $o5 'x'
            $before5 = (Get-Acl -LiteralPath $o5).Sddl
            $marker = New-Object System.Security.Principal.SecurityIdentifier('S-1-5-32-547')
            $acl4 = Get-Acl -LiteralPath $s4
            $acl4.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($marker, 'ReadAndExecute', 'ContainerInherit, ObjectInherit', 'None', 'Allow')))
            Set-Acl -LiteralPath $s4 -AclObject $acl4
            $seam4 = { param($number) if ($number -eq 3) { cmd /c mklink /H (Join-Path $d4 'planted.dat') $o5 | Out-Null } }
            try { Invoke-DarlingStoreAdoption $s4 $d4 $meSid $trusted @($meSid) $plan4 $seam4 $meSid; 'inheriting=done' } catch { 'inheriting=' + (Get-Plain $_.Exception.Message) }
            'inheritingOutsideUnchanged=' + ((Get-Acl -LiteralPath $o5).Sddl -eq $before5)
            """));

        Assert.Contains("planState=Refuse", answers);
        Assert.Contains("planNamesFile=True", answers);
        Assert.Contains("planNamesCount=True", answers);
        Assert.Contains("planByHand=False", answers);
        Assert.Contains("planOutsideUnchanged=True", answers);
        Assert.Contains("walkHardLinks=1", answers);
        Assert.Contains("walkUncounted=[]", answers);
        Assert.Contains("quietState=Clean", answers);
        Assert.Contains("afterPlanState=Adopt", answers);
        Assert.Contains(answers, line => line.StartsWith("afterPlan=", StringComparison.Ordinal) && line.Contains("step 1", StringComparison.Ordinal) && line.Contains("planted.dat", StringComparison.Ordinal) && line.Contains("2 names", StringComparison.Ordinal));
        Assert.Contains("afterPlanStepsFinished=0", answers);
        Assert.Contains("afterPlanOutsideUnchanged=True", answers);
        Assert.Contains(answers, line => line.StartsWith("between=", StringComparison.Ordinal) && line.Contains("step 4", StringComparison.Ordinal) && line.Contains("planted.dat", StringComparison.Ordinal) && line.Contains("2 names", StringComparison.Ordinal));
        Assert.Contains("betweenOutsideUnchanged=True", answers);
        Assert.Contains(answers, line => line.StartsWith("inheriting=", StringComparison.Ordinal) && line.Contains("step 4", StringComparison.Ordinal) && line.Contains("planted.dat", StringComparison.Ordinal));
        Assert.Contains("inheritingOutsideUnchanged=True", answers);
    }

    /// <summary>#7267: the pre-stop judgement walks the store while the previous release's postgres is still running, and that process
    /// deletes and renames files all the time (a WAL segment recycled at a checkpoint, a temp file, a parallel-hash folder). A file
    /// that is gone by the time it is counted, or a folder that is gone by the time it is listed, is skipped and does not make the plan
    /// Refuse. Anything else that stops a count or a listing (access denied here) is still reported as before. The hook is called with each
    /// entry right after the listing returned it, so it removes the entry between the listing and the count.</summary>
    [Fact]
    public void TheWalk_SkipsAFileOrFolderThatIsGoneMidWalk_AndStillReportsOneItCannotRead()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell and ACLs");
        TokenPrivilegeProbe.SkipWhenAnyEnabled();

        var answers = RunWindowsPowerShell(UpgradeProbe(StoreProbeHelpers + """
            $s = New-Store 'gone' $true
            $d = Join-Path $s 'pg'
            Expose $d 'Read'
            Set-Content -LiteralPath (Join-Path $d 'recycled.seg') 'x'
            $fileset = Join-Path $d 'pgsql_tmp.fileset'
            New-Item -ItemType Directory $fileset | Out-Null
            Set-Content -LiteralPath (Join-Path $fileset 'part') 'x'
            $hook = {
                param($path)
                if ($path -like '*\recycled.seg') { Remove-Item -LiteralPath $path -Force }
                elseif ($path -like '*\pgsql_tmp.fileset') { Remove-Item -LiteralPath $path -Recurse -Force }
            }
            $walk = Find-DarlingStoreLinks $s $hook
            'goneUncounted=[' + $walk.Uncounted + ']'
            'goneUnreadable=[' + $walk.Unreadable + ']'
            # The hook removed both; put them back so the plan walk meets them too.
            Set-Content -LiteralPath (Join-Path $d 'recycled.seg') 'x'
            New-Item -ItemType Directory $fileset | Out-Null
            Set-Content -LiteralPath (Join-Path $fileset 'part') 'x'
            $plan = Get-DarlingStoreAdoptionPlan $s $d $trusted @($meSid) $hook
            'gonePlan=' + $plan.State + ' ' + $plan.Reason

            # A folder this account may not list is still reported, and so is a file that exists and whose names cannot be counted (the
            # count is stood in for here: windows grants the attribute read to anyone who may list the folder, so a real denial is not
            # reachable from a file).
            $t = New-Store 'denied' $true
            $td = Join-Path $t 'pg'
            $lockedDir = Join-Path $td 'lockedDir'
            New-Item -ItemType Directory $lockedDir | Out-Null
            $acl = Get-Acl -LiteralPath $lockedDir
            $acl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($meSid, 'ListDirectory', 'Deny')))
            Set-Acl -LiteralPath $lockedDir -AclObject $acl
            $deniedFolder = Find-DarlingStoreLinks $t
            # The walk reports the folder's full path, which spells out an 8.3 short name in the runner's temp path, so compare against the full form.
            'deniedUnreadable=' + $deniedFolder.Unreadable.StartsWith([System.IO.Path]::GetFullPath($lockedDir), [System.StringComparison]::OrdinalIgnoreCase)
            'deniedUnreadableText=' + $deniedFolder.Unreadable
            $acl = Get-Acl -LiteralPath $lockedDir
            foreach ($rule in @($acl.Access | Where-Object { $_.AccessControlType -eq 'Deny' })) { [void]$acl.RemoveAccessRule($rule) }
            Set-Acl -LiteralPath $lockedDir -AclObject $acl
            function Get-DarlingFileNameCount([string]$path) { return -1 }
            $deniedFile = Find-DarlingStoreLinks $t
            'deniedUncounted=' + $deniedFile.Uncounted
            """));

        Assert.Contains("goneUncounted=[]", answers);
        Assert.Contains("goneUnreadable=[]", answers);
        Assert.Contains(answers, line => line.StartsWith("gonePlan=Adopt", StringComparison.Ordinal));
        Assert.Contains(answers, line => line.StartsWith("deniedUncounted=", StringComparison.Ordinal) && line.Length > "deniedUncounted=".Length);
        Assert.Contains("deniedUnreadable=True", answers);
    }

    /// <summary>#7267: WriteDaclHere (SetKernelObjectSecurity) writes the store folder's protected list through the folder's handle and
    /// changes nothing below it, a hard link's outside name included, and it leaves the folder protected with the operator's traverse
    /// entry in place. This is the write Initialize-DarlingStoreFolder uses when the folder is already protected and already carries
    /// exactly the inheritable entries it would grant (what the adoption's step 3 leaves). Measured here: SetSecurityInfo (WriteDacl) with
    /// the protected flag did not pass the entries down either, in the layouts this test builds, so this test pins the contract of the
    /// non-passing write and cannot tell the two calls apart.</summary>
    [Fact]
    public void TheFolderLocksNonPassingWrite_ChangesTheFolderAlone_AndLeavesAHardLinkedOutsideFileAsItWas()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell, ACLs and hard links");

        var answers = RunWindowsPowerShell(Probe($$"""
            Initialize-DarlingNativeStoreFolder
            $other = New-Object System.Security.Principal.SecurityIdentifier('S-1-5-32-551')
            $marker = New-Object System.Security.Principal.SecurityIdentifier('S-1-5-32-547')
            $system = New-Object System.Security.Principal.SecurityIdentifier('S-1-5-18')
            # An outside file that inherits from its own folder, with an entry (the marker) the store's list does not have.
            $elsewhere = Join-Path $base 'elsewhere'
            New-Item -ItemType Directory $elsewhere | Out-Null
            $eacl = Get-Acl -LiteralPath $elsewhere
            $eacl.SetAccessRuleProtection($true, $false)
            $eacl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($meSid, 'FullControl', 'ContainerInherit, ObjectInherit', 'None', 'Allow')))
            $eacl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($marker, 'ReadAndExecute', 'ContainerInherit, ObjectInherit', 'None', 'Allow')))
            Set-Acl -LiteralPath $elsewhere -AclObject $eacl
            $outside = Join-Path $elsewhere 'outside.txt'
            Set-Content -LiteralPath $outside 'x'
            # A store folder already protected with the list the adoption's step 3 leaves, a hard link below it, then the lock's list:
            # the same inheritable entries plus the operator's traverse entry, which is not inherited.
            $store = Join-Path $base 'class-store'
            New-Item -ItemType Directory (Join-Path $store 'pg') -Force | Out-Null
            $acl = New-Object System.Security.AccessControl.DirectorySecurity
            $acl.SetAccessRuleProtection($true, $false)
            foreach ($sid in @($system, $meSid)) { $acl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($sid, 'FullControl', 'ContainerInherit, ObjectInherit', 'None', 'Allow'))) }
            Set-Acl -LiteralPath $store -AclObject $acl
            cmd /c mklink /H (Join-Path $store 'pg\planted.dat') $outside | Out-Null
            $before = (Get-Acl -LiteralPath $outside).Sddl
            $acl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($other, 'Traverse, Synchronize', 'None', 'None', 'Allow')))
            $descriptor = $acl.GetSecurityDescriptorBinaryForm()
            $lock = [DarlingNativeStoreFolder]::Open($store, $false)
            try {
                'hereResult=' + $lock.WriteDaclHere($descriptor)
                'hereOutsideUnchanged=' + ((Get-Acl -LiteralPath $outside).Sddl -eq $before)
                $written = Get-Acl -LiteralPath $store
                'hereProtected=' + $written.AreAccessRulesProtected
                'hereHasOperator=' + (@($written.GetAccessRules($true, $true, [System.Security.Principal.SecurityIdentifier]) | Where-Object { $_.IdentityReference -eq $other }).Count -eq 1)
            }
            finally { $lock.Dispose() }
            """));

        Assert.Contains("hereResult=0", answers);
        Assert.Contains("hereOutsideUnchanged=True", answers);
        Assert.Contains("hereProtected=True", answers);
        Assert.Contains("hereHasOperator=True", answers);
    }

    /// <summary>#7267, the whole flow: the adoption runs the four steps, then the folder lock runs. A hard link planted after the
    /// adoption's last walk and before the lock, to an outside file whose list is NOT protected (it inherits from its own folder),
    /// keeps its list through the lock, and the store's own files end with the inherited entries of the locked folder. Needs an
    /// elevated account: only one can make Administrators the owner.</summary>
    [Fact]
    public void TheLockAfterTheAdoption_DoesNotChangeAHardLinkedOutsideFile_AndTheStoresFilesStayInherited()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell, ACLs and hard links");
        Assert.SkipUnless(IsElevated(), "making Administrators the owner needs an elevated account");

        var answers = RunWindowsPowerShell(UpgradeProbe(StoreProbeHelpers + """
            $me = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
            $marker = New-Object System.Security.Principal.SecurityIdentifier('S-1-5-32-547')
            $elsewhere = Join-Path $base 'elsewhere'
            New-Item -ItemType Directory $elsewhere | Out-Null
            $eacl = Get-Acl -LiteralPath $elsewhere
            $eacl.SetAccessRuleProtection($true, $false)
            $eacl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($meSid, 'FullControl', 'ContainerInherit, ObjectInherit', 'None', 'Allow')))
            $eacl.AddAccessRule((New-Object System.Security.AccessControl.FileSystemAccessRule($marker, 'ReadAndExecute', 'ContainerInherit, ObjectInherit', 'None', 'Allow')))
            Set-Acl -LiteralPath $elsewhere -AclObject $eacl
            $outside = Join-Path $elsewhere 'outside.txt'
            Set-Content -LiteralPath $outside 'x'
            $before = (Get-Acl -LiteralPath $outside).Sddl

            $s = New-Store 'lock' $true
            $d = Join-Path $s 'pg'
            Expose $d 'Read'
            $plan = Get-DarlingStoreAdoptionPlan $s $d $trusted @($meSid)
            'planState=' + $plan.State
            $operator = New-Object System.Security.Principal.SecurityIdentifier('S-1-5-32-551')
            Invoke-DarlingStoreAdoption $s $d $meSid $trusted @($meSid) $plan $null $meSid $operator
            'adopted=ok'
            'operatorAfterStep3=' + ((Get-Acl -LiteralPath $s).GetAccessRules($true, $true, [System.Security.Principal.SecurityIdentifier]) | Where-Object { $_.IdentityReference -eq $operator } | Measure-Object).Count
            cmd /c mklink /H (Join-Path $d 'planted.dat') $outside | Out-Null
            try { Initialize-DarlingStoreFolder $s $me $operator $d; 'lock=done' } catch { 'lock=' + ($_.Exception.Message -replace '\r|\n', ' ') }
            'outsideUnchanged=' + ((Get-Acl -LiteralPath $outside).Sddl -eq $before)
            $conf = Get-Acl -LiteralPath (Join-Path $d 'postgresql.conf')
            $rules = @($conf.GetAccessRules($true, $true, [System.Security.Principal.SecurityIdentifier]))
            'confProtected=' + $conf.AreAccessRulesProtected
            'confAllInherited=' + (@($rules | Where-Object { -not $_.IsInherited }).Count -eq 0)
            'confIdentities=' + (($rules | ForEach-Object { $_.IdentityReference.Value } | Sort-Object -Unique) -join ',')
            'meSid=' + $meSid.Value
            """));

        Assert.Contains("planState=Adopt", answers);
        Assert.Contains("adopted=ok", answers);
        Assert.Contains("operatorAfterStep3=1", answers);
        Assert.Contains("lock=done", answers);
        Assert.Contains("outsideUnchanged=True", answers);
        Assert.Contains("confProtected=False", answers);
        Assert.Contains("confAllInherited=True", answers);
        var me = answers.Single(a => a.StartsWith("meSid=", StringComparison.Ordinal))[6..];
        var expected = string.Join(",", new[] { "S-1-5-18", "S-1-5-32-544", me }.Distinct().OrderBy(x => x, StringComparer.Ordinal));
        Assert.Contains("confIdentities=" + expected, answers);
    }

    /// <summary>#7267: the names of a hard link are the store's own paths, and the data directory is the live cluster, so the refusal
    /// never tells the operator to remove a name inside it. When the service's major store upgrade linked the files (pg_upgrade --link)
    /// and could not delete the old folder, every relation file has one name in the data directory and one in the retained
    /// pg-old-17 folder beside it: the refusal names that folder, says it is what is left of that upgrade, and offers rmdir of it and
    /// of nothing under the data directory. A file whose other name is outside the store gets that outside name named, and the
    /// in-store name is never offered for removal. Both refusals stay a refusal with no four commands.</summary>
    [Fact]
    public void TheUpgrade_NeverTellsTheOperatorToRemoveANameInsideTheDataDirectory_WhenAFileHasMoreThanOneName()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell, ACLs and hard links");

        var answers = RunWindowsPowerShell(UpgradeProbe(StoreProbeHelpers + """
            function Get-Plain([string]$text) { return ($text -replace '\r|\n', ' ') }
            function Test-RemovesUnder([string]$text, [string]$folder) {
                # A del or rmdir whose quoted path is the folder or something below it (pg-old-17 is not below pg).
                return [regex]::IsMatch($text, '(?i)\b(del|rmdir)\b[^"]*"' + [regex]::Escape($folder) + '(\\[^"]*)?"')
            }

            # A retained folder beside the data directory, every file in it a second name of a file in the data directory.
            $s = New-Store 'retained' $true
            $data = Join-Path $s 'pg'
            $old = Join-Path $s 'pg-old-17'
            New-Item -ItemType Directory $old | Out-Null
            Expose $data 'Read'
            Set-Content -LiteralPath (Join-Path $old 'rel.dat') 'x'
            cmd /c mklink /H (Join-Path $data 'rel.dat') (Join-Path $old 'rel.dat') | Out-Null
            $dataCanon = Get-DarlingCanonicalPath $data
            $oldCanon = Get-DarlingCanonicalPath $old
            $p = Get-DarlingStoreAdoptionPlan $s $data $trusted @($meSid)
            $r = Get-Plain $p.Reason
            'retainedState=' + $p.State
            'retainedByHand=' + $p.FixByHand
            'retainedNamesOldFolder=' + $r.Contains($oldCanon)
            'retainedRmdirOld=' + $r.Contains('rmdir /s /q "' + $oldCanon + '"')
            'retainedSaysUpgrade=' + ($r.Contains('major store upgrade') -and $r.Contains('not a rollback copy'))
            'retainedRemovesInData=' + (Test-RemovesUnder $r $dataCanon)
            # The retained folder is inside the store folder, so its closing sentence must not tell the operator to leave every name in the store alone.
            'retainedSaysNotInData=' + ($r.Contains('Do not remove anything else inside the store folder') -and $r.Contains(': the data directory in it is the live cluster.'))
            'retainedNoContradiction=' + (-not $r.Contains('Do not remove any name inside the store folder'))

            # A name outside the store: it is named, and the in-store name inside the data directory is not offered for removal.
            $elsewhere = Join-Path $base 'elsewhere'
            New-Item -ItemType Directory $elsewhere | Out-Null
            $outside = Join-Path $elsewhere 'outside.dat'
            Set-Content -LiteralPath $outside 'x'
            $s2 = New-Store 'outside' $true
            $data2 = Join-Path $s2 'pg'
            Expose $data2 'Read'
            $inStore = Join-Path $data2 'rel.dat'
            cmd /c mklink /H $inStore $outside | Out-Null
            $p2 = Get-DarlingStoreAdoptionPlan $s2 $data2 $trusted @($meSid)
            $r2 = Get-Plain $p2.Reason
            'outsideState=' + $p2.State
            'outsideByHand=' + $p2.FixByHand
            'outsideNamesOutside=' + $r2.Contains((Get-DarlingCanonicalPath $outside))
            'outsideRemovesInStoreName=' + (Test-RemovesUnder $r2 (Get-DarlingCanonicalPath $inStore))
            'outsideRemovesInData=' + (Test-RemovesUnder $r2 (Get-DarlingCanonicalPath $data2))
            'outsideNoRmdir=' + (-not $r2.Contains('rmdir'))
            'outsideSaysNotInData=' + $r2.Contains('Do not remove any name inside the store folder')

            # A file beside the data directory but inside the store folder (the credential files live there) with a name outside:
            # only the outside name is offered, never the one in the store.
            $s3 = New-Store 'beside' $true
            $data3 = Join-Path $s3 'pg'
            Expose $data3 'Read'
            $outside3 = Join-Path $elsewhere 'outside3.dat'
            Set-Content -LiteralPath $outside3 'x'
            $beside = Join-Path $s3 'server.key'
            Remove-Item -LiteralPath $beside -Force
            cmd /c mklink /H $beside $outside3 | Out-Null
            $p3 = Get-DarlingStoreAdoptionPlan $s3 $data3 $trusted @($meSid)
            $r3 = Get-Plain $p3.Reason
            $tail3 = $r3.Substring($r3.IndexOf('The names outside'))
            'besideState=' + $p3.State
            'besideNamesOutside=' + $tail3.Contains((Get-DarlingCanonicalPath $outside3))
            'besideOffersInStoreName=' + $tail3.Contains((Get-DarlingCanonicalPath $beside))

            # Every name inside the store folder, no -old- folder: nothing is offered for removal.
            $s4 = New-Store 'allinside' $true
            $data4 = Join-Path $s4 'pg'
            Expose $data4 'Read'
            $first = Join-Path $data4 'a.dat'
            Set-Content -LiteralPath $first 'x'
            cmd /c mklink /H (Join-Path $s4 'server.key.copy') $first | Out-Null
            $p4 = Get-DarlingStoreAdoptionPlan $s4 $data4 $trusted @($meSid)
            $r4 = Get-Plain $p4.Reason
            'allInsideState=' + $p4.State
            'allInsideNoOutsideSentence=' + (-not $r4.Contains('The names outside'))
            'allInsideSaysFindOut=' + $r4.Contains('Find out why the cluster holds linked files')
            'allInsideNoRemoval=' + (-not $r4.Contains('rmdir') -and -not (Test-RemovesUnder $r4 (Get-DarlingCanonicalPath $s4)))
            """));

        Assert.Contains("retainedState=Refuse", answers);
        Assert.Contains("retainedByHand=False", answers);
        Assert.Contains("retainedNamesOldFolder=True", answers);
        Assert.Contains("retainedRmdirOld=True", answers);
        Assert.Contains("retainedSaysUpgrade=True", answers);
        Assert.Contains("retainedRemovesInData=False", answers);
        Assert.Contains("retainedSaysNotInData=True", answers);
        Assert.Contains("retainedNoContradiction=True", answers);
        Assert.Contains("outsideState=Refuse", answers);
        Assert.Contains("outsideByHand=False", answers);
        Assert.Contains("outsideNamesOutside=True", answers);
        Assert.Contains("outsideRemovesInStoreName=False", answers);
        Assert.Contains("outsideRemovesInData=False", answers);
        Assert.Contains("outsideNoRmdir=True", answers);
        Assert.Contains("outsideSaysNotInData=True", answers);
        Assert.Contains("besideState=Refuse", answers);
        Assert.Contains("besideNamesOutside=True", answers);
        Assert.Contains("besideOffersInStoreName=False", answers);
        Assert.Contains("allInsideState=Refuse", answers);
        Assert.Contains("allInsideNoOutsideSentence=True", answers);
        Assert.Contains("allInsideSaysFindOut=True", answers);
        Assert.Contains("allInsideNoRemoval=True", answers);
    }

    /// <summary>#7267: the reset step changes one object at a time on its own handle. A plain file inside the folder goes back to
    /// inheriting (result 0, its explicit protected list gone), and nothing else is touched: a file with a second name (result 1,
    /// the count in detail), a junction (6), a path outside the folder (5), a missing path (2) and any path while no folder is open
    /// (5). The file outside keeps its owner and access list.</summary>
    [Fact]
    public void TheResetStep_ResetsOnlyWhatIsInsideTheFolderWithOneName_AndLeavesEverythingElseAlone()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell, ACLs, hard links and junctions");

        var answers = RunWindowsPowerShell(UpgradeProbe(StoreProbeHelpers + """
            Initialize-DarlingNativeOwner
            $root = Join-Path $base 'tree'
            $outsideDir = Join-Path $base 'outside'
            New-Item -ItemType Directory (Join-Path $root 'sub') | Out-Null
            New-Item -ItemType Directory $outsideDir | Out-Null
            $plain = Join-Path $root 'sub\plain.txt'
            Set-Content -LiteralPath $plain 'x'
            Expose $plain 'Read'
            $outsideFile = Join-Path $outsideDir 'o.txt'
            Set-Content -LiteralPath $outsideFile 'x'
            Expose $outsideFile 'Read'
            $linked = Join-Path $root 'linked.txt'
            cmd /c mklink /H $linked $outsideFile | Out-Null
            $junction = Join-Path $root 'junc'
            cmd /c mklink /J $junction $outsideDir | Out-Null
            function Reset-One([string]$p) {
                $d = 0
                $a = [uint32]0
                $r = [DarlingNativeOwner]::ResetDacl($p, [ref]$d, [ref]$a)
                return "$r,$d"
            }
            $rootError = 0
            'rootOpened=' + [DarlingNativeOwner]::OpenRoot($root, [ref]$rootError)
            $outsideBefore = (Get-Acl -LiteralPath $outsideFile).Sddl
            $plainBefore = (Get-Acl -LiteralPath $plain).Sddl
            'plainProtectedBefore=' + (Get-Acl -LiteralPath $plain).AreAccessRulesProtected
            'plain=' + (Reset-One $plain)
            'plainChanged=' + ((Get-Acl -LiteralPath $plain).Sddl -ne $plainBefore)
            'plainProtectedAfter=' + (Get-Acl -LiteralPath $plain).AreAccessRulesProtected
            'hardLink=' + (Reset-One $linked)
            'junction=' + (Reset-One $junction)
            'outside=' + (Reset-One $outsideFile)
            'missing=' + (Reset-One (Join-Path $root 'nope.txt'))
            'outsideUnchanged=' + ((Get-Acl -LiteralPath $outsideFile).Sddl -eq $outsideBefore)
            [DarlingNativeOwner]::CloseRoot()
            'noRoot=' + (Reset-One $plain)
            cmd /c rmdir $junction | Out-Null
            """));

        Assert.Contains("rootOpened=True", answers);
        Assert.Contains("plainProtectedBefore=True", answers);
        Assert.Contains("plain=0,1", answers);
        Assert.Contains("plainChanged=True", answers);
        Assert.Contains("plainProtectedAfter=False", answers);
        Assert.Contains("hardLink=1,2", answers);
        Assert.Contains("junction=6,1", answers);
        Assert.Contains(answers, line => line.StartsWith("outside=5,", StringComparison.Ordinal));
        Assert.Contains("missing=2,2", answers);
        Assert.Contains("outsideUnchanged=True", answers);
        Assert.Contains(answers, line => line.StartsWith("noRoot=5,", StringComparison.Ordinal));
    }

    /// <summary>#7267: a store folder that is a drive root is not locked and not refused. The service starts on a data directory
    /// directly below a drive root and the previous upgrade warned and went on, so the plan says 'DriveRoot' before it reads
    /// anything, the pre-stop report warns instead of calling Fail, and the step after the stop skips the adoption and the
    /// lock, warns, and returns so the upgrade carries on. The drive root's own permissions are never read or written.</summary>
    [Fact]
    public void TheUpgrade_WarnsAboutAStoreFolderThatIsADriveRoot_AndGoesOn()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "drive letters are Windows-only");

        var answers = RunWindowsPowerShell(UpgradeProbe(StoreProbeHelpers + """
            function Fail([string]$message) { throw ('FAILCALLED:' + $message) }
            function Get-DarlingDataDirectory([string]$path) { return $script:probeData }
            function Get-DarlingStoreTrustedSids([string]$account, [string]$name) { return @($meSid, $system, $admins) }
            function Get-DarlingStoreAdopterSids { return @($meSid) }
            function Invoke-DarlingStoreAdoption { 'adoption-was-called' }
            function Initialize-DarlingStoreFolder { 'initialize-was-called' }
            $root = [System.IO.Path]::GetPathRoot($base)
            $script:probeData = $root + 'pg'
            $rootAclBefore = (Get-Acl -LiteralPath $root).Sddl

            $p = Get-DarlingStoreAdoptionPlan $root $script:probeData $trusted @($meSid)
            'rootState=' + $p.State
            'rootReason=' + $p.Reason
            'rootByHand=' + $p.FixByHand
            'rootFindings=' + @($p.Findings).Count

            'check-start'
            try { Write-DarlingStoreCheckResult $root $script:probeData $p $meSid.Value; 'check=no-fail' } catch { 'check=' + $_.Exception.Message }
            'check-end'

            $me = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
            'after-start'
            try { Repair-DarlingStoreAfterStop $root 'darling.json' $me $null 'PerfSvc'; 'after=no-fail' } catch { 'after=' + $_.Exception.Message }
            'after-end'
            'rootAclUntouched=' + ((Get-Acl -LiteralPath $root).Sddl -eq $rootAclBefore)
            """));

        Assert.Contains("rootState=DriveRoot", answers);
        var reason = Assert.Single(answers, line => line.StartsWith("rootReason=", StringComparison.Ordinal));
        Assert.Contains("is a drive root", reason, StringComparison.Ordinal);
        Assert.Contains("changes nothing on it", reason, StringComparison.Ordinal);
        Assert.Contains("The service does not lock it either: it leaves the permissions of the drive root alone, logs an error at every start, and the store keeps running", reason, StringComparison.Ordinal);
        Assert.DoesNotContain("still locks", reason, StringComparison.Ordinal);
        Assert.Contains("-Check", reason, StringComparison.Ordinal);
        Assert.Contains("set postgres.dataDirectory in darling.json to the moved data directory", reason, StringComparison.Ordinal);
        Assert.Contains(Path.Combine(Path.GetPathRoot(Path.GetTempPath())!, "Darling", "pg"), reason, StringComparison.Ordinal);
        Assert.DoesNotContain("icacls ", reason, StringComparison.Ordinal);
        Assert.Contains("rootByHand=False", answers);
        Assert.Contains("rootFindings=0", answers);

        Assert.Contains("check=no-fail", answers);
        Assert.Contains(Between(answers, "check-start", "check-end"), line => line.StartsWith("WARNING: ", StringComparison.Ordinal) && line.Contains("is a drive root", StringComparison.Ordinal));

        Assert.Contains("after=no-fail", answers);
        Assert.Contains(Between(answers, "after-start", "after-end"), line => line.StartsWith("WARNING: ", StringComparison.Ordinal) && line.Contains("is a drive root", StringComparison.Ordinal));
        Assert.Contains(Between(answers, "after-start", "after-end"), line => line.Contains("The service does not lock it either: it leaves the permissions of the drive root alone, logs an error at every start, and the store keeps running", StringComparison.Ordinal)
            && line.Contains("set postgres.dataDirectory in darling.json to the moved data directory", StringComparison.Ordinal)
            && !line.Contains("still locks", StringComparison.Ordinal) && !line.Contains("-Check", StringComparison.Ordinal));
        Assert.DoesNotContain("initialize-was-called", answers);
        Assert.DoesNotContain("adoption-was-called", answers);
        Assert.Contains("rootAclUntouched=True", answers);
    }

    /// <summary>#7267: an Allow rule that gives write, modify or full control to an account outside the trusted list is
    /// reported (the plan stays Adopt and carries the account, and the adoption warns that it could change the store's
    /// files and names the four config files to review), and a read-only grant reports nothing of the kind.</summary>
    [Fact]
    public void TheUpgrade_ReportsAWriteGrant_AndDoesNotRefuseOnIt()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell and ACLs");

        var answers = RunWindowsPowerShell(UpgradeProbe(StoreProbeHelpers + """
            foreach ($right in @('Read', 'Modify', 'FullControl', 'WriteData', 'AppendData', 'Delete', 'DeleteSubdirectoriesAndFiles', 'ChangePermissions', 'TakeOwnership')) {
                $s = New-Store ('w-' + $right) $true
                Expose (Join-Path $s 'pg') $right
                $p = Get-DarlingStoreAdoptionPlan $s (Join-Path $s 'pg') $trusted @($meSid)
                "right:$right=$($p.State)/$(@($p.Writers) -contains 'BUILTIN\Users')"
            }

            # An explicit write grant on an entry INSIDE the data directory, with the data directory itself left at Read (the case a
            # grant check over the top-level names alone missed): a file, a subfolder, and a store with nothing granted inside.
            $s = New-Store 'inside-file' $true
            Expose (Join-Path $s 'pg') 'Read'
            Expose (Join-Path $s 'pg\postgresql.conf') 'Modify'
            $p = Get-DarlingStoreAdoptionPlan $s (Join-Path $s 'pg') $trusted @($meSid)
            "inside:file=$($p.State)/$(@($p.Writers) -contains 'BUILTIN\Users')"
            'insideFileFinding=' + (@($p.Findings) -join ' | ')
            $seam = { param($arguments) return 0 }
            'insideWarn-start'
            try { Invoke-DarlingStoreAdoption $s (Join-Path $s 'pg') $meSid $trusted @($meSid) $p $seam } catch { }
            'insideWarn-end'

            $s = New-Store 'inside-dir' $true
            New-Item -ItemType Directory (Join-Path $s 'pg\base') | Out-Null
            Expose (Join-Path $s 'pg') 'Read'
            Expose (Join-Path $s 'pg\base') 'Modify'
            $p = Get-DarlingStoreAdoptionPlan $s (Join-Path $s 'pg') $trusted @($meSid)
            "inside:dir=$($p.State)/$(@($p.Writers) -contains 'BUILTIN\Users')"

            $s = New-Store 'inside-read' $true
            Expose (Join-Path $s 'pg') 'Read'
            Expose (Join-Path $s 'pg\postgresql.conf') 'Read'
            $p = Get-DarlingStoreAdoptionPlan $s (Join-Path $s 'pg') $trusted @($meSid)
            "inside:read=$($p.State)/$(@($p.Writers) -contains 'BUILTIN\Users')"

            # A healthy store: every entry inherits only the trusted accounts' access, so the extra reading changes nothing.
            $s = New-Store 'inside-clean' $true
            New-Item -ItemType Directory (Join-Path $s 'pg\base\1') | Out-Null
            foreach ($name in 'pg_hba.conf', 'postgresql.auto.conf', 'pg_ident.conf') { Set-Content -LiteralPath (Join-Path $s ('pg\' + $name)) 'x' }
            $p = Get-DarlingStoreAdoptionPlan $s (Join-Path $s 'pg') $trusted @($meSid)
            'inside:clean=' + $p.State

            $store = New-Store 'modify' $true
            $data = Join-Path $store 'pg'
            Expose $data 'Modify'
            $plan = Get-DarlingStoreAdoptionPlan $store $data $trusted @($meSid)
            'finding=' + (@($plan.Findings) -join ' | ')
            'writer=' + (@($plan.Writers) -join ',')
            $seam = { param($arguments) return 0 }
            try { Invoke-DarlingStoreAdoption $store $data $meSid $trusted @($meSid) $plan $seam } catch { }
            """));

        Assert.Contains("right:Read=Adopt/False", answers);
        Assert.Contains("inside:file=Adopt/True", answers);
        Assert.Contains(answers, line => line.StartsWith("insideFileFinding=", StringComparison.Ordinal) && line.Contains("postgresql.conf grants write access to BUILTIN\\Users", StringComparison.Ordinal));
        Assert.Contains(
            Between(answers, "insideWarn-start", "insideWarn-end"),
            line => line.StartsWith("WARNING: ", StringComparison.Ordinal) && line.Contains("BUILTIN\\Users", StringComparison.Ordinal) && line.Contains("Review postgresql.conf, postgresql.auto.conf, pg_hba.conf and pg_ident.conf in ", StringComparison.Ordinal));
        Assert.Contains("inside:dir=Adopt/True", answers);
        Assert.Contains("inside:read=Adopt/False", answers);
        Assert.Contains("inside:clean=Clean", answers);
        foreach (var right in new[] { "Modify", "FullControl", "WriteData", "AppendData", "Delete", "DeleteSubdirectoriesAndFiles", "ChangePermissions", "TakeOwnership" })
        {
            Assert.Contains($"right:{right}=Adopt/True", answers);
        }

        Assert.Contains(answers, line => line.StartsWith("finding=", StringComparison.Ordinal) && line.Contains("grants write access to ", StringComparison.Ordinal) && line.Contains("BUILTIN\\Users", StringComparison.Ordinal) && line.Contains("which could change the store's files.", StringComparison.Ordinal));
        Assert.Contains(answers, line => line.StartsWith("writer=", StringComparison.Ordinal) && line.Contains("BUILTIN\\Users", StringComparison.Ordinal));
        Assert.Contains(
            answers,
            line => line.StartsWith("WARNING: ", StringComparison.Ordinal) && line.Contains("BUILTIN\\Users", StringComparison.Ordinal) && line.Contains("could change the store's files. Review postgresql.conf, postgresql.auto.conf, pg_hba.conf and pg_ident.conf in ", StringComparison.Ordinal));
    }

    /// <summary>#7267: every printed copy of the four commands starts with the sentence about links: the text both scripts print
    /// when their store folder step refuses a folder, and the upgrade's own pre-stop refusal.</summary>
    [Fact]
    public void TheRepairText_AndThePreStopRefusal_CarryTheLinkSentenceBeforeTheFourCommands()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell and ACLs");

        var answers = RunWindowsPowerShell(UpgradeProbe(StoreProbeHelpers + """
            $text = Get-DarlingStoreRepairText 'D:\Store\' 'S-1-5-80-1'
            'repair=' + ($text -replace "`n", ' | ')

            $stranger = New-Store 'stranger' $true
            $owner = Get-DarlingItemOwnerSid $stranger
            $refuse = Get-DarlingStoreAdoptionPlan $stranger (Join-Path $stranger 'pg') @(@($system, $admins, $meSid) | Where-Object { $_ -ne $owner }) @()
            'planState=' + $refuse.State
            'refusal=' + ((Get-DarlingStoreRefusalText $stranger $refuse 'S-1-5-80-1') -replace "`n", ' | ')
            """));

        // The installer carries its own copy of the same function (a standalone script), so its text is read the same way.
        var installAnswers = RunWindowsPowerShell(Probe("""
            'repair=' + ((Get-DarlingStoreRepairText 'D:\Store\' 'S-1-5-80-1') -replace "`n", ' | ')
            """));

        const string sentence = "icacls follows a junction or symbolic link into whatever it points at and changes that too, so list the links under the folder with dir /s /a:l";
        var repair = Assert.Single(answers, line => line.StartsWith("repair=", StringComparison.Ordinal));
        Assert.Contains(sentence + " \"D:\\Store\", remove each one (rmdir \"<link>\" removes the link and keeps its target), run these four commands, then make the links again: |     icacls ", repair, StringComparison.Ordinal);
        Assert.Equal(4, System.Text.RegularExpressions.Regex.Matches(repair, @"\|     icacls ").Count);

        Assert.Contains("planState=Refuse", answers);
        var refusal = Assert.Single(answers, line => line.StartsWith("refusal=", StringComparison.Ordinal));
        Assert.Contains(sentence, refusal, StringComparison.Ordinal);
        Assert.Contains("then make the links again: |     icacls ", refusal, StringComparison.Ordinal);
        // A re-run after a failure past the stop reaches this text with the service stopped and the new build in place: it says
        // what this run did, never that the service is running.
        Assert.Contains("This run has not stopped or copied anything.", refusal, StringComparison.Ordinal);
        Assert.DoesNotContain("still running", refusal, StringComparison.Ordinal);
        Assert.DoesNotContain("untouched", refusal, StringComparison.Ordinal);

        var installRepair = Assert.Single(installAnswers, line => line.StartsWith("repair=", StringComparison.Ordinal));
        Assert.Contains(sentence + " \"D:\\Store\", remove each one (rmdir \"<link>\" removes the link and keeps its target), run these four commands, then make the links again: |     icacls ", installRepair, StringComparison.Ordinal);
        Assert.Equal(4, System.Text.RegularExpressions.Regex.Matches(installRepair, @"\|     icacls ").Count);
    }

    /// <summary>#7267: what the pre-stop judgement prints matches what it found. A folder with no PG_VERSION whose items grant
    /// access to Users is not the store the previous release was running, so nothing is fixed in place, but it is not "in
    /// order" either: the line names the grant. A clean folder still gets the Good line. A store with a write grant says the
    /// script does not pause and names -Check as the way to get the report without changing anything.</summary>
    [Fact]
    public void ThePreStopReport_NamesTheGrantsItFound_AndCallsOnlyAFolderWithNothingToReportInOrder()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell and ACLs");

        var answers = RunWindowsPowerShell(UpgradeProbe(StoreProbeHelpers + """
            function Fail([string]$message) { throw ('FAILCALLED:' + $message) }

            $grants = New-Store 'grants' $false
            Expose (Join-Path $grants 'pg.log') 'Read'
            $plan = Get-DarlingStoreAdoptionPlan $grants (Join-Path $grants 'pg') $trusted @($meSid)
            'grants-start'
            Write-DarlingStoreCheckResult $grants (Join-Path $grants 'pg') $plan $meSid.Value
            'grants-end'
            'grants-state=' + $plan.State

            $clean = New-Store 'clean' $false
            $plan = Get-DarlingStoreAdoptionPlan $clean (Join-Path $clean 'pg') $trusted @($meSid)
            'clean-start'
            Write-DarlingStoreCheckResult $clean (Join-Path $clean 'pg') $plan $meSid.Value
            'clean-end'

            $writer = New-Store 'writer' $true
            Expose (Join-Path $writer 'pg') 'Modify'
            $plan = Get-DarlingStoreAdoptionPlan $writer (Join-Path $writer 'pg') $trusted @($meSid)
            'writer-start'
            Write-DarlingStoreCheckResult $writer (Join-Path $writer 'pg') $plan $meSid.Value
            'writer-end'
            """));

        var grants = Between(answers, "grants-start", "grants-end");
        Assert.Contains(grants, line => line.StartsWith("WARNING: ", StringComparison.Ordinal) && line.Contains("has no PG_VERSION", StringComparison.Ordinal) && line.Contains("leaves these grants as they are", StringComparison.Ordinal));
        Assert.Contains(grants, line => line.Contains("pg.log grants access to BUILTIN\\Users.", StringComparison.Ordinal));
        Assert.DoesNotContain(grants, line => line.Contains("every item the service checks", StringComparison.Ordinal));
        Assert.Contains("grants-state=Leave", answers);

        var clean = Between(answers, "clean-start", "clean-end");
        Assert.Contains(clean, line => line.Contains("every item the service checks is owned and granted the way it expects", StringComparison.Ordinal));
        Assert.DoesNotContain(clean, line => line.StartsWith("WARNING: ", StringComparison.Ordinal));

        var writer = Between(answers, "writer-start", "writer-end");
        Assert.Contains(writer, line => line.StartsWith("WARNING: ", StringComparison.Ordinal) && line.Contains("could change the store's files.", StringComparison.Ordinal) && line.Contains("run it with -Check", StringComparison.Ordinal));
        Assert.DoesNotContain(writer, line => line.Contains("Stop this script now", StringComparison.Ordinal));
        Assert.DoesNotContain(writer, line => line.Contains("every item the service checks", StringComparison.Ordinal));
    }

    private static List<string> Between(List<string> lines, string start, string end)
    {
        var from = lines.IndexOf(start);
        var to = lines.IndexOf(end);
        Assert.True(from >= 0 && to > from, $"the probe printed no {start} .. {end} block");
        return lines.GetRange(from + 1, to - from - 1);
    }

    /// <summary>#7267: a store the upgrade cannot fix, or cannot lock, after it has stopped the service ends the upgrade with
    /// Fail (exit 1), leaves the service stopped, prints the four commands with the link sentence, and says to run the
    /// script again with the same arguments (a bare Start-Service would skip every step after the store step). Starting a service that will refuse its store is the symptom the issue reports. A store that is
    /// fixed and locked fails nothing.</summary>
    [Fact]
    public void TheUpgrade_FailsAndLeavesTheServiceStopped_WhenTheStoreCannotBeFixedOrLocked()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell and ACLs");

        var answers = RunWindowsPowerShell(UpgradeProbe(StoreProbeHelpers + """
            function Fail([string]$message) { throw ('FAILCALLED:' + $message) }
            function Get-DarlingDataDirectory([string]$path) { return $script:probeData }
            function Get-DarlingStoreTrustedSids([string]$account, [string]$name) { return @($meSid, $system, $admins) }
            function Get-DarlingStoreAdopterSids { return @($meSid) }
            $me = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
            function Run-Case([string]$label, [string]$account) {
                try { Repair-DarlingStoreAfterStop $script:probeStore 'darling.json' $account $null 'PerfSvc'; "$label=no-fail" }
                catch { "$label=" + ($_.Exception.Message -replace "`n", ' | ') }
            }

            # The adoption throws: a store that needs taking over, with the step stood in for.
            $script:probeStore = New-Store 'adopt' $true
            $script:probeData = Join-Path $script:probeStore 'pg'
            Expose $script:probeData 'Read'
            function Invoke-DarlingStoreAdoption { throw 'step 1 failed with exit code 5.' }
            function Initialize-DarlingStoreFolder { 'initialize-was-called' }
            Run-Case 'adoption' $me

            # The lock throws: a store with nothing to fix.
            $script:probeStore = New-Store 'lock' $true
            $script:probeData = Join-Path $script:probeStore 'pg'
            function Initialize-DarlingStoreFolder { throw 'the folder cannot be locked.' }
            Run-Case 'lock' $me

            # The service account cannot be resolved.
            Run-Case 'account' 'NoSuchDomain\nobody'

            # Fixed and locked: nothing fails.
            function Initialize-DarlingStoreFolder { }
            Run-Case 'fine' $me
            """));

        var adoption = Assert.Single(answers, line => line.StartsWith("adoption=", StringComparison.Ordinal));
        Assert.Contains("FAILCALLED:", adoption, StringComparison.Ordinal);
        Assert.Contains("could not be fixed in place: step 1 failed with exit code 5.", adoption, StringComparison.Ordinal);
        Assert.DoesNotContain("initialize-was-called", answers);

        var lockFailure = Assert.Single(answers, line => line.StartsWith("lock=", StringComparison.Ordinal));
        Assert.Contains("FAILCALLED:", lockFailure, StringComparison.Ordinal);
        Assert.Contains("could not be secured: the folder cannot be locked.", lockFailure, StringComparison.Ordinal);

        foreach (var failure in new[] { adoption, lockFailure })
        {
            Assert.Contains("'PerfSvc' is STOPPED", failure, StringComparison.Ordinal);
            Assert.Contains("dir /s /a:l", failure, StringComparison.Ordinal);
            Assert.Contains("make the links again: |     icacls ", failure, StringComparison.Ordinal);
            Assert.Contains("/setowner", failure, StringComparison.Ordinal);
            Assert.EndsWith("Then run upgrade-darling.ps1 again with the same arguments: it judges the store again, finishes the upgrade and starts the service.", failure, StringComparison.Ordinal);
            Assert.DoesNotContain("Start-Service", failure, StringComparison.Ordinal);
        }

        var account = Assert.Single(answers, line => line.StartsWith("account=", StringComparison.Ordinal));
        Assert.Contains("could not be resolved", account, StringComparison.Ordinal);
        Assert.Contains("is STOPPED", account, StringComparison.Ordinal);
        Assert.DoesNotContain("icacls ", account, StringComparison.Ordinal);
        Assert.DoesNotContain("Start-Service", account, StringComparison.Ordinal);
        Assert.EndsWith("Then run upgrade-darling.ps1 again with the same arguments: it judges the store again, finishes the upgrade and starts the service.", account, StringComparison.Ordinal);

        Assert.Contains("fine=no-fail", answers);
    }

    /// <summary>#7267: a post-stop plan of Refuse ends the upgrade with the stopped-text Fail and never reaches the lock. The
    /// pre-stop judgement can be skipped (its catch only warns) or the store can change after it, and the lock's own gate checks
    /// owners and top-level links only, so a store the plan refuses would otherwise be locked, printed as Good and started. The text
    /// is the stopped text with the plan's reason: it never says "has not stopped or copied anything" (false after the stop), and the
    /// four commands appear only when the plan says they are the way forward.</summary>
    [Fact]
    public void ThePostStopPlanOfRefuse_FailsTheUpgrade_AndNeverLocksTheStore()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Windows PowerShell and ACLs");

        var answers = RunWindowsPowerShell(UpgradeProbe(StoreProbeHelpers + """
            function Fail([string]$message) { throw ('FAILCALLED:' + $message) }
            function Get-DarlingDataDirectory([string]$path) { return 'C:\store\pg' }
            function Get-DarlingStoreTrustedSids([string]$account, [string]$name) { return @($meSid, $system, $admins) }
            function Get-DarlingStoreAdopterSids { return @($meSid) }
            function Invoke-DarlingStoreAdoption { 'adoption-was-called' }
            function Initialize-DarlingStoreFolder { 'initialize-was-called' }
            $me = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
            function Run-Case([string]$label, [bool]$byHand) {
                $script:probeByHand = $byHand
                try { Repair-DarlingStoreAfterStop 'C:\store' 'darling.json' $me $null 'PerfSvc'; "$label=no-fail" }
                catch { "$label=" + ($_.Exception.Message -replace "`n", ' | ') }
            }
            function Get-DarlingStoreAdoptionPlan {
                [pscustomobject]@{ State = 'Refuse'; Reason = 'C:\store\pg\base\1 is a hard link to a file outside the store.'; Findings = @(); FixByHand = $script:probeByHand; Writers = @() }
            }

            Run-Case 'advice' $false
            Run-Case 'commands' $true
            """));

        Assert.DoesNotContain("initialize-was-called", answers);
        Assert.DoesNotContain("adoption-was-called", answers);
        Assert.DoesNotContain(answers, line => line.EndsWith("=no-fail", StringComparison.Ordinal));

        foreach (var label in new[] { "advice", "commands" })
        {
            var failure = Assert.Single(answers, line => line.StartsWith(label + "=", StringComparison.Ordinal));
            Assert.Contains("FAILCALLED:", failure, StringComparison.Ordinal);
            Assert.Contains("cannot be upgraded in place: C:\\store\\pg\\base\\1 is a hard link to a file outside the store.", failure, StringComparison.Ordinal);
            Assert.Contains("'PerfSvc' is STOPPED", failure, StringComparison.Ordinal);
            Assert.DoesNotContain("has not stopped or copied", failure, StringComparison.Ordinal);
            Assert.DoesNotContain("Start-Service", failure, StringComparison.Ordinal);
            Assert.EndsWith("Then run upgrade-darling.ps1 again with the same arguments: it judges the store again, finishes the upgrade and starts the service.", failure, StringComparison.Ordinal);
        }

        var advice = Assert.Single(answers, line => line.StartsWith("advice=", StringComparison.Ordinal));
        Assert.DoesNotContain("icacls ", advice, StringComparison.Ordinal);
        Assert.DoesNotContain("/setowner", advice, StringComparison.Ordinal);

        var commands = Assert.Single(answers, line => line.StartsWith("commands=", StringComparison.Ordinal));
        Assert.Contains("dir /s /a:l", commands, StringComparison.Ordinal);
        Assert.Contains("/setowner", commands, StringComparison.Ordinal);
    }

    private static string UpgradeProbe(string body) => string.Join(
        "\n",
        """
        function Note([string]$message) { Write-Host $message }
        function Good([string]$message) { Write-Host $message }
        function Warn([string]$message) { Write-Host "WARNING: $message" }
        """,
        ExtractFunctions(
            UpgradeScript, "Get-DarlingCanonicalPath", "Get-DarlingItemOwnerSid", "Get-DarlingLinkOwnerSid", "Initialize-DarlingNativeStoreFolder", "Initialize-DarlingNativeOwner", "Get-DarlingFileNameCount", "Get-DarlingStoreRepairSteps",
            "Get-DarlingStoreRepairText", "Find-DarlingStoreLinks", "Get-DarlingFileNames", "Get-DarlingStoreHardLinkAdvice", "Get-DarlingStoreFolderSddl", "Get-DarlingStoreWriteGrantText", "Get-DarlingStoreAdoptionPlan", "Set-DarlingStoreTreeSecurity", "Invoke-DarlingStoreAdoption",
            "Get-DarlingStoreStoppedText", "Get-DarlingNothingChangedText", "Get-DarlingStoreRefusalText", "Write-DarlingStoreCheckResult", "Repair-DarlingStoreAfterStop",
            "Test-DarlingPathGone", "Initialize-DarlingStoreFolder", "Get-DarlingStoreContentsProblem", "Get-DarlingItemOwnerProblem", "Get-DarlingServiceSids"),
        $$"""
        $base = Join-Path $env:TEMP ('darling-adopt-' + [guid]::NewGuid().ToString('N'))
        New-Item -ItemType Directory $base | Out-Null
        $meSid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
        try {
        """,
        body,
        """
        }
        finally { Remove-Item -LiteralPath $base -Recurse -Force -ErrorAction SilentlyContinue }
        """);

    private static string Probe(string body) => string.Join(
        "\n",
        ExtractFunctions(Script, s_functions),
        $$"""
        $base = Join-Path $env:TEMP ('darling-store-' + [guid]::NewGuid().ToString('N'))
        New-Item -ItemType Directory $base | Out-Null
        $me = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
        $meSid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
        try {
        """,
        body,
        """
        }
        finally { Remove-Item -LiteralPath $base -Recurse -Force -ErrorAction SilentlyContinue }
        """);

    private static string ExtractFunctions(string script, params string[] names) =>
        string.Join("\n", names.Select(name => ExtractFunction(script, name)));

    private static string ExtractFunction(string script, string name)
    {
        var start = script.IndexOf("function " + name + " ", StringComparison.Ordinal);
        if (start < 0)
        {
            start = script.IndexOf("function " + name + "(", StringComparison.Ordinal);
        }

        Assert.True(start >= 0, $"install-darling.ps1 no longer defines {name}");
        var open = script.IndexOf('{', start);
        var depth = 0;
        var inHereString = false;
        for (var i = open; i < script.Length; i++)
        {
            if (script.AsSpan(i).StartsWith("@'\n") || script.AsSpan(i).StartsWith("@\"\n"))
            {
                inHereString = true;
            }
            else if (inHereString && (script.AsSpan(i).StartsWith("\n'@") || script.AsSpan(i).StartsWith("\n\"@")))
            {
                inHereString = false;
            }

            if (inHereString)
            {
                continue;
            }

            if (script[i] == '{')
            {
                depth++;
            }
            else if (script[i] == '}' && --depth == 0)
            {
                return script.Substring(start, i - start + 1);
            }
        }

        Assert.Fail($"unbalanced braces while extracting {name}");
        return string.Empty;
    }

    private static List<string> RunWindowsPowerShell(string script)
    {
        var path = Path.Combine(Path.GetTempPath(), $"darling-store-{Guid.NewGuid():N}.ps1");
        File.WriteAllText(path, script);
        try
        {
            var startInfo = WindowsPowerShellStartInfo.ForScript(path);
            using var process = Process.Start(startInfo);
            Assert.NotNull(process);
            var stdoutTask = process!.StandardOutput.ReadToEndAsync();
            var stderrTask = process.StandardError.ReadToEndAsync();
            var exited = process.WaitForExit(120_000);
            if (!exited)
            {
                try { process.Kill(entireProcessTree: true); }
                catch (Exception ex) when (ex is InvalidOperationException or NotSupportedException or System.ComponentModel.Win32Exception)
                {
                    /* Already gone between the timeout and the kill. */
                }
            }

            var stdout = stdoutTask.GetAwaiter().GetResult();
            var stderr = stderrTask.GetAwaiter().GetResult();
            Assert.True(exited, $"powershell.exe did not exit within 120 seconds. Output so far:\n{stdout}\n{stderr}");
            Assert.True(string.IsNullOrWhiteSpace(stderr), $"powershell.exe reported an error:\n{stderr}");
            return stdout.Split('\n').Select(line => line.Trim()).Where(line => line.Length > 0).ToList();
        }
        finally
        {
            try { File.Delete(path); }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                /* A temp file that cannot be removed is not a test failure. */
            }
        }
    }
}

/// <summary>
/// The service's own check of the data directory, <c>pg.log</c>, <c>server.key</c>, <c>server.crt</c> and the log folder,
/// run before initdb and before the server starts on an existing store.
/// </summary>
[Collection("darling-config-env")]
public sealed class DarlingStoreContentsGateTests
{
    private static readonly SecurityIdentifier s_users = new(WellKnownSidType.BuiltinUsersSid, null);

    private static string NewStore(bool withLogs = true, bool lockStoreFolder = true)
    {
        var store = Path.Combine(Path.GetTempPath(), "darling-contents-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(store);
        if (lockStoreFolder)
        {
            DarlingFileSecurity.HardenDirectory(store, allowInteractiveTraverse: false);
        }

        Directory.CreateDirectory(Path.Combine(store, "pg"));
        File.WriteAllText(Path.Combine(store, "pg", "postgresql.conf"), "x");
        File.WriteAllText(Path.Combine(store, "pg.log"), "x");
        File.WriteAllText(Path.Combine(store, "server.key"), "x");
        if (withLogs)
        {
            Directory.CreateDirectory(Path.Combine(store, "logs"));
        }

        return store;
    }

    private static string? Problem(string store) =>
        DarlingManagedPostgres.StoreContentsProblem(store, Path.Combine(store, "pg"), Path.Combine(store, "pg.log"), Path.Combine(store, "logs"));

    private static void Remove(string store)
    {
        try { Directory.Delete(store, recursive: true); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* Temp cleanup is best effort. */
        }
    }

    private static void Grant(string path, FileSystemRights rights)
    {
        var info = new DirectoryInfo(path);
        var security = info.GetAccessControl();
        security.AddAccessRule(new FileSystemAccessRule(s_users, rights, InheritanceFlags.ContainerInherit | InheritanceFlags.ObjectInherit, PropagationFlags.None, AccessControlType.Allow));
        info.SetAccessControl(security);
    }

    [Fact]
    public void ALockedStoreOwnedByTheService_IsAccepted_WithOrWithoutAnExistingCluster()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var store = NewStore();
        try
        {
            Assert.Null(Problem(store));
            Directory.Delete(Path.Combine(store, "pg"), recursive: true);
            Assert.Null(Problem(store));
        }
        finally
        {
            Remove(store);
        }
    }

    private static string? ProblemWhenTheServiceCannotRestoreAnItem(string store) =>
        DarlingManagedPostgres.StoreContentsProblem(
            store, Path.Combine(store, "pg"), Path.Combine(store, "pg.log"), Path.Combine(store, "logs"), (_, _, _) => "Access is denied");

    private static int Icacls(params string[] arguments)
    {
        var startInfo = new ProcessStartInfo("icacls.exe") { UseShellExecute = false, CreateNoWindow = true, RedirectStandardOutput = true, RedirectStandardError = true }.InLocalFolder();
        foreach (var argument in arguments)
        {
            startInfo.ArgumentList.Add(argument);
        }

        using var process = Process.Start(startInfo)!;
        _ = process.StandardOutput.ReadToEnd();
        _ = process.StandardError.ReadToEnd();
        process.WaitForExit();
        return process.ExitCode;
    }

    /// <summary>The commands the refusal prints, run one by one. The owner change needs an elevated token and the test's
    /// temp tree is already owned by the account the check trusts, so that one command is left out.</summary>
    private static void RunTheRepairCommandsExceptTheOwnerChange(string store)
    {
        var lines = DarlingManagedPostgres.StoreRepairCommands(store).Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        Assert.Equal(4, lines.Length);
        foreach (var line in lines)
        {
            var arguments = Regex.Matches(line, "\"([^\"]*)\"|(\\S+)").Select(match => match.Groups[1].Success ? match.Groups[1].Value : match.Groups[2].Value).Skip(1).ToArray();
            if (!arguments.Contains("/setowner"))
            {
                Assert.Equal(0, Icacls(arguments));
            }
        }
    }

    private static void ExposeToUsers(string store, bool explicitOnTheItems)
    {
        if (!explicitOnTheItems)
        {
            /* What a folder made by hand under another drive's root gets: Users read, handed down to every item below. */
            Grant(store, FileSystemRights.Read);
            return;
        }

        foreach (var name in new[] { "pg", "logs", "pg.log", "server.key" })
        {
            var path = Path.Combine(store, name);
            var rule = new FileSystemAccessRule(s_users, FileSystemRights.Read, AccessControlType.Allow);
            if (Directory.Exists(path))
            {
                var info = new DirectoryInfo(path);
                var security = info.GetAccessControl();
                security.SetAccessRuleProtection(isProtected: true, preserveInheritance: true);
                security.AddAccessRule(rule);
                info.SetAccessControl(security);
            }
            else
            {
                var info = new FileInfo(path);
                var security = info.GetAccessControl();
                security.SetAccessRuleProtection(isProtected: true, preserveInheritance: true);
                security.AddAccessRule(rule);
                info.SetAccessControl(security);
            }
        }
    }

    /// <summary>
    /// #7267: a store folder made by hand puts Users access on every item below it, and the service cannot rewrite an item
    /// that Administrators own and that grants it nothing, so each start refused one item and the one-item advice cleared
    /// that one (or, where the access is explicit, none). The four printed commands clear the whole folder in one pass.
    /// The owner step is left out (it needs an elevated token), so this proves the exposure half. CI's elevated
    /// darling-upgrade-shapes run covers the owner half.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AStoreWithManyExposedItems_IsNotClearedItemByItem_ButOnePassOfTheRepairCommandsClearsIt(bool explicitOnTheItems)
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs and icacls are Windows-only.");
        var store = NewStore(lockStoreFolder: false);
        try
        {
            ExposeToUsers(store, explicitOnTheItems);
            Assert.NotNull(ProblemWhenTheServiceCannotRestoreAnItem(store));

            /* The earlier advice: the protected grant on the one item the start named, run again for the next. */
            var rounds = 0;
            while (rounds < 8 && ProblemWhenTheServiceCannotRestoreAnItem(store) is { } named)
            {
                var item = Regex.Match(named, "^(.+?) (is readable by|can be changed by) ").Groups[1].Value;
                Assert.NotEmpty(item);
                Assert.Equal(0, Icacls(item, "/inheritance:r", "/grant", "*S-1-5-18:(OI)(CI)F", "*S-1-5-32-544:(OI)(CI)F", DarlingFileSecurity.ServiceAccountDisplayName + ":(OI)(CI)F"));
                rounds++;
            }

            if (explicitOnTheItems)
            {
                Assert.NotNull(ProblemWhenTheServiceCannotRestoreAnItem(store));
            }
            else
            {
                Assert.True(rounds >= 3, $"inherited access made the start name a new item {rounds} times");
            }
        }
        finally
        {
            Remove(store);
        }

        var whole = NewStore(lockStoreFolder: false);
        try
        {
            ExposeToUsers(whole, explicitOnTheItems);
            Assert.NotNull(ProblemWhenTheServiceCannotRestoreAnItem(whole));

            RunTheRepairCommandsExceptTheOwnerChange(whole);

            Assert.Null(ProblemWhenTheServiceCannotRestoreAnItem(whole));
        }
        finally
        {
            Remove(whole);
        }
    }

    // #9686: Needs Windows path rules (drive letters, UNC shares, the long-path prefix), which .NET applies on Windows only.
    [Trait("Platform", "Windows")]
    [Fact]
    public void TheRefusalsRepairCommands_AreFourInOrder_AndCoverTheFolderAndEverythingBelowIt()
    {
        var lines = DarlingManagedPostgres.StoreRepairCommands(@"D:\Store\").Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

        Assert.Equal(4, lines.Length);
        Assert.StartsWith(@"icacls ""D:\Store"" /setowner ""*S-1-5-32-544"" /T /C /L", lines[0], StringComparison.Ordinal);
        Assert.Equal(@"icacls ""D:\Store"" /reset /C /L", lines[1]);
        Assert.StartsWith(@"icacls ""D:\Store"" /inheritance:r /grant ""*S-1-5-18:(OI)(CI)F"" ""*S-1-5-32-544:(OI)(CI)F"" ", lines[2], StringComparison.Ordinal);
        Assert.Equal(@"icacls ""D:\Store\*"" /reset /T /C /L", lines[3]);
    }

    /// <summary>#7267: both of the service's refusals that print the four commands put the sentence about links before them,
    /// and the sentence names the folder to list. Built through the same methods the refusals throw from.</summary>
    [Fact]
    public void TheServicesTwoRefusals_PutTheLinkSentenceBeforeTheFourCommands()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");

        var store = Path.Combine(Path.GetTempPath(), "darling-refusal-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(store);
        try
        {
            var messages = new[]
            {
                DarlingManagedPostgres.UnlockedStoreFolderRefusal(store, "the folder grants access to Users"),
                DarlingManagedPostgres.UntrustedStoreContentsRefusal(store, "pg.log is owned by someone else", Path.Combine(store, "pg")),
            };

            foreach (var message in messages)
            {
                var sentence = message.IndexOf("icacls follows a junction or symbolic link into whatever it points at", StringComparison.Ordinal);
                var firstCommand = message.IndexOf($"icacls \"{store}\" /setowner", StringComparison.Ordinal);
                Assert.True(sentence >= 0 && sentence < firstCommand, message);
                Assert.Contains($"dir /s /a:l \"{store}\"", message, StringComparison.Ordinal);
                Assert.Contains("remove each one (rmdir \"<link>\" removes the link and keeps its target), run these four commands, then make the links again:", message, StringComparison.Ordinal);
            }
        }
        finally
        {
            Directory.Delete(store, recursive: true);
        }
    }

    private static bool HasOrdinaryUserAccess(string path)
    {
        var broad = new[]
        {
            s_users,
            new SecurityIdentifier(WellKnownSidType.AuthenticatedUserSid, null),
            new SecurityIdentifier(WellKnownSidType.WorldSid, null),
            new SecurityIdentifier(WellKnownSidType.InteractiveSid, null),
        };
        FileSystemSecurity security = Directory.Exists(path) ? new DirectoryInfo(path).GetAccessControl() : new FileInfo(path).GetAccessControl();
        return security.GetAccessRules(true, true, typeof(SecurityIdentifier))
            .Cast<FileSystemAccessRule>()
            .Any(rule => rule.AccessControlType == AccessControlType.Allow && broad.Contains((SecurityIdentifier)rule.IdentityReference));
    }

    /// <summary>A directory the service owns that Users can read is given the protected ACL and accepted, and the
    /// entries below it lose the access they inherited.</summary>
    [Theory]
    [InlineData("pg")]
    [InlineData("logs")]
    public void ADirectoryReadableByUsers_IsTightened_AndAccepted(string name)
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var store = NewStore();
        try
        {
            var path = Path.Combine(store, name);
            Grant(path, FileSystemRights.Read);
            Assert.True(HasOrdinaryUserAccess(path));

            Assert.Null(Problem(store));

            Assert.False(HasOrdinaryUserAccess(path));
            Assert.True(new DirectoryInfo(path).GetAccessControl().AreAccessRulesProtected);
            if (name == "pg")
            {
                Assert.False(HasOrdinaryUserAccess(Path.Combine(path, "postgresql.conf")), "the entries below the data directory carry no inherited Users access");
            }
        }
        finally
        {
            Remove(store);
        }
    }

    [Theory]
    [InlineData("pg")]
    [InlineData("logs")]
    public void ADirectoryUsersCanWriteTo_IsTightened_AndAccepted(string name)
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var store = NewStore();
        try
        {
            var path = Path.Combine(store, name);
            Grant(path, FileSystemRights.WriteData | FileSystemRights.AppendData | FileSystemRights.ChangePermissions);
            Assert.NotNull(DarlingFileSecurity.StoreWriteAccessBeyondTrusted(path));

            Assert.Null(Problem(store));

            Assert.Null(DarlingFileSecurity.StoreWriteAccessBeyondTrusted(path));
        }
        finally
        {
            Remove(store);
        }
    }

    [Theory]
    [InlineData("pg.log")]
    [InlineData("server.key")]
    public void AFileReadableByUsers_IsTightened_AndAccepted(string name)
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var store = NewStore();
        try
        {
            var path = Path.Combine(store, name);
            var info = new FileInfo(path);
            var security = info.GetAccessControl();
            security.AddAccessRule(new FileSystemAccessRule(s_users, FileSystemRights.Read, AccessControlType.Allow));
            info.SetAccessControl(security);
            Assert.True(DarlingFileSecurity.IsReadableByOrdinaryUsers(path));

            Assert.Null(Problem(store));

            Assert.False(DarlingFileSecurity.IsReadableByOrdinaryUsers(path));
            Assert.True(new FileInfo(path).GetAccessControl().AreAccessRulesProtected);
        }
        finally
        {
            Remove(store);
        }
    }

    /// <summary>A store the previous release could not lock (its folder was left open to Users, so the data
    /// directory, pg.log, the keys and the log folder all inherited the read) is tightened item by item and starts.</summary>
    [Fact]
    public void AStoreThePreviousReleaseCouldNotLock_IsTightened_AndAccepted()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var store = NewStore(lockStoreFolder: false);
        try
        {
            File.WriteAllText(Path.Combine(store, "server.crt"), "x");
            Grant(store, FileSystemRights.Read);
            Assert.True(DarlingFileSecurity.IsReadableByOrdinaryUsers(Path.Combine(store, "pg")));
            Assert.True(DarlingFileSecurity.IsReadableByOrdinaryUsers(Path.Combine(store, "pg.log")));

            Assert.Null(Problem(store));

            foreach (var name in new[] { "pg", "pg.log", "server.key", "server.crt", "logs" })
            {
                Assert.False(DarlingFileSecurity.IsReadableByOrdinaryUsers(Path.Combine(store, name)), name);
            }

            Assert.False(HasOrdinaryUserAccess(Path.Combine(store, "pg", "postgresql.conf")));
        }
        finally
        {
            Remove(store);
        }
    }

    /// <summary>The rewrite is refused, with the reason, when it cannot be done (the service has no right to change
    /// the ACL of an item an administrator made), and when it reports success but the access is still there.</summary>
    [Theory]
    [InlineData("pg")]
    [InlineData("pg.log")]
    [InlineData("logs")]
    public void ARewriteThatFails_IsRefused_WithTheReason(string name)
    {
        const string reason = "access is denied";
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var store = NewStore();
        try
        {
            var path = Path.Combine(store, name);
            if (Directory.Exists(path))
            {
                Grant(path, FileSystemRights.Read);
            }
            else
            {
                var info = new FileInfo(path);
                var security = info.GetAccessControl();
                security.AddAccessRule(new FileSystemAccessRule(s_users, FileSystemRights.Read, AccessControlType.Allow));
                info.SetAccessControl(security);
            }

            var problem = DarlingManagedPostgres.StoreContentsProblem(
                store, Path.Combine(store, "pg"), Path.Combine(store, "pg.log"), Path.Combine(store, "logs"),
                (item, isDirectory, anchor) => item == path ? reason : null);

            Assert.NotNull(problem);
            Assert.Contains(path, problem, StringComparison.Ordinal);
            Assert.Contains("could not be restricted", problem, StringComparison.Ordinal);
            Assert.Contains(reason, problem, StringComparison.Ordinal);
        }
        finally
        {
            Remove(store);
        }
    }

    [Fact]
    public void ARewriteThatChangesNothing_IsRefused()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var store = NewStore();
        try
        {
            Grant(Path.Combine(store, "pg"), FileSystemRights.Read);

            var problem = DarlingManagedPostgres.StoreContentsProblem(
                store, Path.Combine(store, "pg"), Path.Combine(store, "pg.log"), Path.Combine(store, "logs"),
                (item, isDirectory, anchor) => null);

            Assert.NotNull(problem);
            Assert.Contains("still is after its permissions were restricted", problem, StringComparison.Ordinal);
        }
        finally
        {
            Remove(store);
        }
    }

    private static string ConfFileReadableByUsers(string store, string name)
    {
        var path = Path.Combine(store, "pg", name);
        File.WriteAllText(path, "x");
        var info = new FileInfo(path);
        var security = info.GetAccessControl();
        security.AddAccessRule(new FileSystemAccessRule(s_users, FileSystemRights.Read, AccessControlType.Allow));
        info.SetAccessControl(security);
        return path;
    }

    /// <summary>The settings files the managed server reads at start are judged and tightened like pg.log: a start that
    /// finds the store folder's ACL already right does not push it to them, so one that carries Users read from
    /// somewhere else is given the protected ACL here. The files that are not there are no problem.</summary>
    [Theory]
    [InlineData("postgresql.conf")]
    [InlineData("postgresql.auto.conf")]
    [InlineData("pg_hba.conf")]
    [InlineData("pg_ident.conf")]
    [InlineData("darling-managed.conf")]
    public void AConfFileReadableByUsers_IsTightened_AndTheStoreIsAccepted(string name)
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var store = NewStore();
        try
        {
            var path = ConfFileReadableByUsers(store, name);
            Assert.True(DarlingFileSecurity.IsReadableByOrdinaryUsers(path), "the file starts out readable by Users");

            Assert.Null(Problem(store));

            Assert.False(DarlingFileSecurity.IsReadableByOrdinaryUsers(path), "and is tightened by the check");
        }
        finally
        {
            Remove(store);
        }
    }

    [Fact]
    public void AConfFileTheServiceCannotRestrict_IsRefused_WithTheReason()
    {
        const string reason = "access is denied";
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var store = NewStore();
        try
        {
            var path = ConfFileReadableByUsers(store, "pg_hba.conf");

            var problem = DarlingManagedPostgres.StoreContentsProblem(
                store, Path.Combine(store, "pg"), Path.Combine(store, "pg.log"), Path.Combine(store, "logs"),
                (item, isDirectory, anchor) => item == path ? reason : null);

            Assert.NotNull(problem);
            Assert.Contains(path, problem, StringComparison.Ordinal);
            Assert.Contains("could not be restricted", problem, StringComparison.Ordinal);
            Assert.Contains(reason, problem, StringComparison.Ordinal);
        }
        finally
        {
            Remove(store);
        }
    }

    /// <summary>An install whose Log On account was changed still has the store owned by, and granting, the account
    /// Windows derives from the service name. It is accepted while the service runs as another account.</summary>
    [Fact]
    public void AStoreOwnedByTheServicesOwnAccount_IsAccepted_WhileRunningAsAnotherAccount()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var store = NewStore();
        var me = WindowsIdentity.GetCurrent().User!;
        var someoneElse = new SecurityIdentifier(WellKnownSidType.NetworkServiceSid, null);
        try
        {
            if (!TryOwnEverything(store, me))
            {
                return;
            }

            try
            {
                DarlingFileSecurity.UseStoreTrustForTests(runningAccount: someoneElse, ownServiceSid: me);
                Assert.Null(Problem(store));
            }
            finally
            {
                DarlingFileSecurity.UseStoreTrustForTests(null, null);
            }
        }
        finally
        {
            Remove(store);
        }
    }

    /// <summary>The same store, owned by an ordinary user: neither the running account nor the service's own.</summary>
    [Fact]
    public void AStoreAnOrdinaryUserOwns_IsStillRefused_WhileRunningAsAnotherAccount()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var store = NewStore();
        var me = WindowsIdentity.GetCurrent().User!;
        var someoneElse = new SecurityIdentifier(WellKnownSidType.NetworkServiceSid, null);
        try
        {
            if (!TryOwnEverything(store, me))
            {
                return;
            }

            try
            {
                DarlingFileSecurity.UseStoreTrustForTests(runningAccount: someoneElse, ownServiceSid: null);
                var problem = Problem(store);
                Assert.NotNull(problem);
                Assert.Contains("is not owned by", problem, StringComparison.Ordinal);
            }
            finally
            {
                DarlingFileSecurity.UseStoreTrustForTests(null, null);
            }
        }
        finally
        {
            Remove(store);
        }
    }

    /// <summary>The service-name account is derived the way Windows derives it: the same function gives
    /// TrustedInstaller's account from its name, and the name this service runs under is the one the installer uses.</summary>
    [Fact]
    public void TheServiceNameAccount_IsDerivedTheWayWindowsDerivesIt()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "NT SERVICE accounts are Windows-only.");
        var windows = (SecurityIdentifier)new NTAccount(@"NT SERVICE\TrustedInstaller").Translate(typeof(SecurityIdentifier));
        Assert.Equal(windows, DarlingFileSecurity.ServiceSidFor("TrustedInstaller"));
        Assert.Equal(windows, DarlingFileSecurity.ServiceSidFor("trustedinstaller"));
        Assert.Equal("PerformanceMonitor Darling", DarlingCliCommands.ServiceName);
        Assert.Equal(
            "S-1-5-80-3826879063-3043247242-2228279017-3709363858-944500918",
            DarlingFileSecurity.ServiceSidFor(DarlingCliCommands.ServiceName).Value);
    }

    /// <summary>Makes <paramref name="me"/> the owner of every item the gate judges; false (the test passes without
    /// checking anything) when this account may not.</summary>
    private static bool TryOwnEverything(string store, SecurityIdentifier me)
    {
        try
        {
            foreach (var name in new[] { "pg", "pg.log", "server.key", "logs", "pg/postgresql.conf" })
            {
                var path = Path.Combine(store, name.Replace('/', Path.DirectorySeparatorChar));
                if (Directory.Exists(path))
                {
                    var info = new DirectoryInfo(path);
                    var security = info.GetAccessControl();
                    security.SetOwner(me);
                    info.SetAccessControl(security);
                }
                else
                {
                    var info = new FileInfo(path);
                    var security = info.GetAccessControl();
                    security.SetOwner(me);
                    info.SetAccessControl(security);
                }
            }

            return true;
        }
        catch (Exception ex) when (ex is InvalidOperationException or UnauthorizedAccessException or IOException)
        {
            Assert.Skip("this account may not make itself the owner: " + ex.Message);
            return false;
        }
    }

    /// <summary>A link where the data directory or a file should be is refused, wherever it points.</summary>
    [Theory]
    [InlineData("pg")]
    [InlineData("logs")]
    public void ALinkInPlaceOfAnItem_IsRefused(string name)
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "junctions are Windows-only.");
        var store = NewStore();
        var target = Path.Combine(Path.GetTempPath(), "darling-contents-target-" + Guid.NewGuid().ToString("N"));
        try
        {
            Directory.CreateDirectory(target);
            Directory.Delete(Path.Combine(store, name), recursive: true);
            using var process = Process.Start(new ProcessStartInfo("cmd.exe", $"/c mklink /J \"{Path.Combine(store, name)}\" \"{target}\"")
            {
                UseShellExecute = false,
                CreateNoWindow = true,
                RedirectStandardOutput = true,
            }.InLocalFolder());
            process!.StandardOutput.ReadToEnd();
            process.WaitForExit();

            var problem = Problem(store);
            Assert.NotNull(problem);
            Assert.Contains("junction or symbolic link", problem, StringComparison.Ordinal);
        }
        finally
        {
            try { Directory.Delete(Path.Combine(store, name)); }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                /* The junction is already gone. */
            }

            Remove(store);
            Remove(target);
        }
    }

    private static void Junction(string link, string target)
    {
        using var process = Process.Start(new ProcessStartInfo("cmd.exe", $"/c mklink /J \"{link}\" \"{target}\"")
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
        }.InLocalFolder());
        process!.StandardOutput.ReadToEnd();
        process.WaitForExit();
    }

    /// <summary>A link among the data directory's own entries, at any name, is the operator's relocation: it is accepted
    /// when its own owner is trusted and is refused when it is not. It is never followed, so the folder it points to
    /// keeps its ACL.</summary>
    [Fact]
    public void ALinkAmongTheDataDirectorysEntries_IsAcceptedForATrustedOwner_AndRefusedForAnotherOne()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "junctions are Windows-only.");
        var store = NewStore();
        var target = Path.Combine(Path.GetTempPath(), "darling-contents-target-" + Guid.NewGuid().ToString("N"));
        var link = Path.Combine(store, "pg", "pg_other");
        try
        {
            Directory.CreateDirectory(target);
            Junction(link, target);
            Assert.True(DarlingManagedPostgres.IsLink(link));

            Assert.Null(Problem(store));
            Assert.False(new DirectoryInfo(target).GetAccessControl().AreAccessRulesProtected, "the folder behind the link keeps its ACL");

            try
            {
                DarlingFileSecurity.UseStoreTrustForTests(null, null, linkOwner: path => path == link ? s_users : null);
                var problem = Problem(store);
                Assert.NotNull(problem);
                Assert.Contains(link, problem, StringComparison.Ordinal);
                Assert.Contains("is not owned by", problem, StringComparison.Ordinal);
            }
            finally
            {
                DarlingFileSecurity.UseStoreTrustForTests(null, null);
            }
        }
        finally
        {
            try { Directory.Delete(link); }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                /* The junction is already gone. */
            }

            Remove(store);
            Remove(target);
        }
    }

    /// <summary>The store folder is not a link either.</summary>
    [Fact]
    public void AStoreFolderThatIsALink_IsRefused()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "junctions are Windows-only.");
        var store = NewStore();
        var link = store + "-link";
        try
        {
            Junction(link, store);
            var problem = DarlingManagedPostgres.StoreContentsProblem(
                link, Path.Combine(link, "pg"), Path.Combine(link, "pg.log"), Path.Combine(link, "logs"));
            Assert.NotNull(problem);
            Assert.Contains("junction or symbolic link", problem, StringComparison.Ordinal);
        }
        finally
        {
            try { Directory.Delete(link); }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                /* The junction is already gone. */
            }

            Remove(store);
        }
    }

    /// <summary>A real store folder, and a link to it in a folder of its own that only this account can change.</summary>
    private static (string Store, string Container, string Link) NewLinkedStore()
    {
        var store = NewStore();
        var container = Path.Combine(Path.GetTempPath(), "darling-contents-link-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(container);
        var link = Path.Combine(container, "store");
        Junction(link, store);
        return (store, container, link);
    }

    private static void RemoveLinked(string store, string container, string link)
    {
        try { Directory.Delete(link); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* The junction is already gone. */
        }

        Remove(container);
        Remove(store);
    }

    private static string? LinkedProblem(string link, ILogger? logger = null) =>
        DarlingManagedPostgres.StoreContentsProblemThroughLink(
            link, Path.Combine(link, "pg"), Path.Combine(link, "pg.log"), Path.Combine(link, "logs"), logger);

    /// <summary>A store folder that is a link is used when the link's owner is trusted, the folder it sits in is closed
    /// to ordinary users and the folder it points to has a trusted owner: it logs one warning and the judging and the
    /// locking happen on the real folder.</summary>
    [Fact]
    public void AStoreFolderLinkWithATrustedOwnerAndAClosedParent_IsAccepted_WithOneWarning()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "junctions are Windows-only.");
        var (store, container, link) = NewLinkedStore();
        try
        {
            Assert.True(DarlingManagedPostgres.IsLink(link));
            var logger = new CapturingTestLogger();
            Assert.Null(LinkedProblem(link, logger));
            Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
            Assert.Contains("darling.json", logger.Joined, StringComparison.Ordinal);
            Assert.Contains(store, logger.Joined, StringComparison.OrdinalIgnoreCase);

            /* The real folder is the one judged: an item it has that Users can read is tightened there, through the link. */
            File.WriteAllText(Path.Combine(store, "server.crt"), "x");
            Grant(Path.Combine(store, "logs"), FileSystemRights.ReadAndExecute);
            Assert.Null(LinkedProblem(link));
            Assert.False(HasOrdinaryUserAccess(Path.Combine(store, "logs")));
            Assert.Equal(Path.Combine(store, "pg"), DarlingManagedPostgres.RemapIntoTarget(Path.Combine(link, "pg"), link, store), ignoreCase: true);
        }
        finally
        {
            RemoveLinked(store, container, link);
        }
    }

    [Fact]
    public void AStoreFolderLinkWhoseOwnerIsNotTrusted_IsRefused()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "junctions are Windows-only.");
        var (store, container, link) = NewLinkedStore();
        try
        {
            DarlingFileSecurity.UseStoreTrustForTests(null, null, linkOwner: path => path == link ? s_users : null);
            var problem = LinkedProblem(link);
            Assert.NotNull(problem);
            Assert.Contains("is not owned by", problem, StringComparison.Ordinal);
        }
        finally
        {
            DarlingFileSecurity.UseStoreTrustForTests(null, null);
            RemoveLinked(store, container, link);
        }
    }

    [Theory]
    [InlineData(FileSystemRights.DeleteSubdirectoriesAndFiles)]
    [InlineData(FileSystemRights.ChangePermissions)]
    [InlineData(FileSystemRights.Modify)]
    public void AStoreFolderLinkInAFolderUsersCanChange_IsRefused(FileSystemRights rights)
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "junctions are Windows-only.");
        var (store, container, link) = NewLinkedStore();
        try
        {
            Grant(container, rights);
            var problem = LinkedProblem(link);
            Assert.NotNull(problem);
            Assert.Contains("could be replaced by", problem, StringComparison.Ordinal);
        }
        finally
        {
            RemoveLinked(store, container, link);
        }
    }

    /// <summary>%ProgramData% lets Users create files and folders in it, which cannot replace a link that is there.</summary>
    [Fact]
    public void AStoreFolderLinkInAFolderUsersCanOnlyCreateIn_IsAccepted()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "junctions are Windows-only.");
        var (store, container, link) = NewLinkedStore();
        try
        {
            Grant(container, FileSystemRights.WriteData | FileSystemRights.AppendData);
            Assert.Null(LinkedProblem(link));
        }
        finally
        {
            RemoveLinked(store, container, link);
        }
    }

    /// <summary>The target's owner is judged on its own: the service runs as another account here, so the real
    /// folder this account made is not a trusted one, while the link's owner stands in as Administrators.</summary>
    [Fact]
    public void AStoreFolderLinkToAFolderWithAnUntrustedOwner_IsRefused()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "junctions are Windows-only.");
        var (store, container, link) = NewLinkedStore();
        var someoneElse = new SecurityIdentifier(WellKnownSidType.NetworkServiceSid, null);
        var administrators = new SecurityIdentifier(WellKnownSidType.BuiltinAdministratorsSid, null);
        try
        {
            var me = WindowsIdentity.GetCurrent().User!;
            var info = new DirectoryInfo(store);
            var security = info.GetAccessControl();
            security.SetOwner(me);
            try { info.SetAccessControl(security); }
            catch (Exception ex) when (ex is InvalidOperationException or UnauthorizedAccessException or IOException)
            {
                Assert.Skip("this account may not make itself the owner: " + ex.Message);
            }

            DarlingFileSecurity.UseStoreTrustForTests(runningAccount: someoneElse, ownServiceSid: null, linkOwner: path => path == link ? administrators : null);
            var problem = LinkedProblem(link);
            Assert.NotNull(problem);
            Assert.Contains(store, problem, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("is not owned by", problem, StringComparison.Ordinal);
        }
        finally
        {
            DarlingFileSecurity.UseStoreTrustForTests(null, null);
            RemoveLinked(store, container, link);
        }
    }

    /// <summary>One hop only: a link to another link is refused, wherever that one points.</summary>
    [Fact]
    public void AStoreFolderLinkToAnotherLink_IsRefused()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "junctions are Windows-only.");
        var store = NewStore();
        var container = Path.Combine(Path.GetTempPath(), "darling-contents-chain-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(container);
        var second = Path.Combine(container, "second");
        var first = Path.Combine(container, "first");
        try
        {
            Junction(second, store);
            Junction(first, second);
            Assert.True(DarlingManagedPostgres.IsLink(first) && DarlingManagedPostgres.IsLink(second));
            var problem = LinkedProblem(first);
            Assert.NotNull(problem);
            Assert.Contains("only one link is followed", problem, StringComparison.Ordinal);
        }
        finally
        {
            foreach (var junction in new[] { first, second })
            {
                try { Directory.Delete(junction); }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    /* The junction is already gone. */
                }
            }

            Remove(container);
            Remove(store);
        }
    }

    /// <summary>The superuser credential file is judged by the store's owner list: one owned by the service's own
    /// account is accepted whichever account the service runs as, and one an ordinary user owns is refused.</summary>
    [Fact]
    public void TheCredentialFile_IsAcceptedForTheServicesOwnAccount_AndRefusedForAnOrdinaryUser()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var store = NewStore();
        var file = Path.Combine(store, DarlingManagedPostgres.CredentialFileName);
        var me = WindowsIdentity.GetCurrent().User!;
        var someoneElse = new SecurityIdentifier(WellKnownSidType.NetworkServiceSid, null);
        try
        {
            File.WriteAllText(file, "x");
            var info = new FileInfo(file);
            var security = info.GetAccessControl();
            security.SetOwner(me);
            try { info.SetAccessControl(security); }
            catch (Exception ex) when (ex is InvalidOperationException or UnauthorizedAccessException or IOException)
            {
                Assert.Skip("this account may not make itself the owner: " + ex.Message);
            }

            DarlingFileSecurity.UseStoreTrustForTests(runningAccount: someoneElse, ownServiceSid: me);
            Assert.Null(DarlingManagedPostgres.CredentialOwnerRefusal(file));

            DarlingFileSecurity.UseStoreTrustForTests(runningAccount: someoneElse, ownServiceSid: null);
            var refusal = DarlingManagedPostgres.CredentialOwnerRefusal(file);
            Assert.NotNull(refusal);
            Assert.Contains("is not owned by", refusal, StringComparison.Ordinal);
        }
        finally
        {
            DarlingFileSecurity.UseStoreTrustForTests(null, null);
            Remove(store);
        }
    }

    /// <summary>A data directory this account cannot list is refused with the reason, not read as an empty one.</summary>
    [Fact]
    public void ADataDirectoryThatCannotBeListed_IsRefused_NeverTreatedAsEmpty()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        TokenPrivilegeProbe.SkipWhenAnyEnabled();
        var store = NewStore();
        var data = Path.Combine(store, "pg");
        var me = WindowsIdentity.GetCurrent().User!;
        try
        {
            var info = new DirectoryInfo(data);
            var security = info.GetAccessControl();
            security.AddAccessRule(new FileSystemAccessRule(me, FileSystemRights.ListDirectory, AccessControlType.Deny));
            info.SetAccessControl(security);

            var problem = Problem(store);
            Assert.NotNull(problem);
            Assert.Contains("could not be listed", problem, StringComparison.Ordinal);

            security = info.GetAccessControl();
            security.PurgeAccessRules(me);
            info.SetAccessControl(security);
        }
        finally
        {
            Remove(store);
        }
    }

    /// <summary>An entry of the data directory, the directory, a file or the log folder that someone else owns is refused.
    /// Needs an account that may give an object to another owner, so a plain account skips.</summary>
    [Theory]
    [InlineData("pg")]
    [InlineData("pg.log")]
    [InlineData("server.key")]
    [InlineData("logs")]
    [InlineData("pg/postgresql.conf")]
    public void AnItemAnotherUserOwns_IsRefused(string name)
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var store = NewStore();
        try
        {
            var path = Path.Combine(store, name.Replace('/', Path.DirectorySeparatorChar));
            try
            {
                if (Directory.Exists(path))
                {
                    var info = new DirectoryInfo(path);
                    var security = info.GetAccessControl();
                    security.SetOwner(s_users);
                    info.SetAccessControl(security);
                }
                else
                {
                    var info = new FileInfo(path);
                    var security = info.GetAccessControl();
                    security.SetOwner(s_users);
                    info.SetAccessControl(security);
                }
            }
            catch (Exception ex) when (ex is InvalidOperationException or UnauthorizedAccessException or IOException)
            {
                Assert.Skip("this account may not hand an object to another owner: " + ex.Message);
            }

            var problem = Problem(store);
            Assert.NotNull(problem);
            Assert.Contains("is not owned by", problem, StringComparison.Ordinal);
        }
        finally
        {
            Remove(store);
        }
    }

}
