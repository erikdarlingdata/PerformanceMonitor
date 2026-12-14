/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Security.AccessControl;
using System.Security.Principal;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11674: the store folder lock reads the folder's ACL first and writes it, with the push to every file below, only when the
/// ACL differs from the hardened one. The tests assert what a call returns and what is on disk, never how long it took.
/// </summary>
[Collection("darling-config-env")]
public sealed class DarlingStoreFolderLockCompareFirstTests
{
    private static readonly SecurityIdentifier s_everyone = new(WellKnownSidType.WorldSid, null);
    private static readonly SecurityIdentifier s_system = new(WellKnownSidType.LocalSystemSid, null);
    private static readonly SecurityIdentifier s_administrators = new(WellKnownSidType.BuiltinAdministratorsSid, null);

    private static string NewFolder()
    {
        var folder = Path.Combine(Path.GetTempPath(), "darling-11674-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(folder);
        return folder;
    }

    private static void Remove(string folder)
    {
        try { Directory.Delete(folder, recursive: true); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* Temp cleanup is best effort. */
        }
    }

    /// <summary>A protected folder ACL with the hardened accounts plus Everyone read, inherited by everything below.</summary>
    private static void LoosenWithInheritedEveryoneRead(string folder)
    {
        var security = new DirectorySecurity();
        security.SetAccessRuleProtection(isProtected: true, preserveInheritance: false);
        var subtree = InheritanceFlags.ContainerInherit | InheritanceFlags.ObjectInherit;
        foreach (var sid in new[] { s_system, s_administrators, WindowsIdentity.GetCurrent().User! })
        {
            security.AddAccessRule(new FileSystemAccessRule(sid, FileSystemRights.FullControl, subtree, PropagationFlags.None, AccessControlType.Allow));
        }

        security.AddAccessRule(new FileSystemAccessRule(
            s_everyone, FileSystemRights.ReadAndExecute | FileSystemRights.Synchronize, subtree, PropagationFlags.None, AccessControlType.Allow));
        new DirectoryInfo(folder).SetAccessControl(security);
    }

    private static string[] Sids(FileSystemSecurity security, bool inherited) =>
        security.GetAccessRules(includeExplicit: !inherited, includeInherited: inherited, typeof(SecurityIdentifier))
            .Cast<FileSystemAccessRule>()
            .Select(rule => rule.IdentityReference.Value)
            .ToArray();

    [Fact]
    public void AnAlreadyHardenedFolder_IsNotWrittenAgain()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var folder = NewFolder();
        try
        {
            Assert.True(DarlingFileSecurity.HardenDirectoryIfDifferent(folder, allowInteractiveTraverse: false), "a folder that inherits a loose ACL is written");
            Assert.False(DarlingFileSecurity.HardenDirectoryIfDifferent(folder, allowInteractiveTraverse: false), "the hardened ACL is left alone");
            Assert.False(DarlingFileSecurity.HardenDirectoryIfDifferent(folder, allowInteractiveTraverse: false), "and stays left alone");
        }
        finally
        {
            Remove(folder);
        }
    }

    [Fact]
    public void ALoosenedFolder_IsWritten_AndTheWritePushesTheHardenedRulesToTheFilesBelow()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var folder = NewFolder();
        try
        {
            DarlingFileSecurity.HardenDirectory(folder, allowInteractiveTraverse: false);
            LoosenWithInheritedEveryoneRead(folder);
            var below = Path.Combine(folder, "pg");
            Directory.CreateDirectory(below);
            var file = Path.Combine(below, "PG_VERSION");
            File.WriteAllText(file, "17");
            Assert.Contains(s_everyone.Value, Sids(new FileInfo(file).GetAccessControl(), inherited: true));

            Assert.True(DarlingFileSecurity.HardenDirectoryIfDifferent(folder, allowInteractiveTraverse: false));

            var after = new FileInfo(file).GetAccessControl();
            Assert.DoesNotContain(s_everyone.Value, Sids(after, inherited: true));
            Assert.Contains(s_system.Value, Sids(after, inherited: true));
            Assert.Contains(s_administrators.Value, Sids(after, inherited: true));
            Assert.False(DarlingFileSecurity.HardenDirectoryIfDifferent(folder, allowInteractiveTraverse: false));
        }
        finally
        {
            Remove(folder);
        }
    }

    [Fact]
    public void AFolderWithAnEveryoneRuleOnTheFolderAlone_IsWritten()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var folder = NewFolder();
        try
        {
            DarlingFileSecurity.HardenDirectory(folder, allowInteractiveTraverse: false);
            var info = new DirectoryInfo(folder);
            var security = info.GetAccessControl();
            security.AddAccessRule(new FileSystemAccessRule(
                s_everyone, FileSystemRights.ReadData, InheritanceFlags.None, PropagationFlags.None, AccessControlType.Allow));
            info.SetAccessControl(security);

            Assert.True(DarlingFileSecurity.HardenDirectoryIfDifferent(folder, allowInteractiveTraverse: false));
            Assert.DoesNotContain(s_everyone.Value, Sids(new DirectoryInfo(folder).GetAccessControl(), inherited: false));
        }
        finally
        {
            Remove(folder);
        }
    }

    [Fact]
    public void AFolderWhereOneRuleHasDifferentRights_IsWritten()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var folder = NewFolder();
        try
        {
            DarlingFileSecurity.HardenDirectory(folder, allowInteractiveTraverse: false);
            var info = new DirectoryInfo(folder);
            var security = info.GetAccessControl();
            security.SetAccessRule(new FileSystemAccessRule(
                WindowsIdentity.GetCurrent().User!, FileSystemRights.Modify | FileSystemRights.Synchronize,
                InheritanceFlags.ContainerInherit | InheritanceFlags.ObjectInherit, PropagationFlags.None, AccessControlType.Allow));
            info.SetAccessControl(security);

            Assert.True(DarlingFileSecurity.HardenDirectoryIfDifferent(folder, allowInteractiveTraverse: false));
            Assert.False(DarlingFileSecurity.HardenDirectoryIfDifferent(folder, allowInteractiveTraverse: false));
        }
        finally
        {
            Remove(folder);
        }
    }

    [Fact]
    public void AFolderThatInheritsItsRules_IsWritten_EvenWhenTheExplicitRulesAreTheHardenedOnes()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var folder = NewFolder();
        try
        {
            DarlingFileSecurity.HardenDirectory(folder, allowInteractiveTraverse: false);
            var info = new DirectoryInfo(folder);
            var security = info.GetAccessControl();
            security.SetAccessRuleProtection(isProtected: false, preserveInheritance: true);
            info.SetAccessControl(security);

            Assert.True(DarlingFileSecurity.HardenDirectoryIfDifferent(folder, allowInteractiveTraverse: false));
            Assert.True(new DirectoryInfo(folder).GetAccessControl().AreAccessRulesProtected);
        }
        finally
        {
            Remove(folder);
        }
    }

    [Fact]
    public void ARead_ThatFails_NeverSkipsTheWrite()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var folder = NewFolder();
        try
        {
            DarlingFileSecurity.HardenDirectory(folder, allowInteractiveTraverse: false);
            var reads = 0;
            var wroteOnAnEqualFolder = DarlingFileSecurity.HardenDirectoryIfDifferent(
                folder, allowInteractiveTraverse: false, path =>
                {
                    reads++;
                    throw new UnauthorizedAccessException("the read is refused");
                });
            Assert.Equal(1, reads);
            Assert.True(wroteOnAnEqualFolder);

            LoosenWithInheritedEveryoneRead(folder);
            var wroteOnALooseFolder = DarlingFileSecurity.HardenDirectoryIfDifferent(
                folder, allowInteractiveTraverse: false, path => throw new IOException("the read fails"));
            Assert.True(wroteOnALooseFolder);
            Assert.False(DarlingFileSecurity.IsReadableByOrdinaryUsers(folder));
        }
        finally
        {
            Remove(folder);
        }
    }

    [Fact]
    public void TheLinkPath_ReadsThroughItsHandle_AndWritesOnlyWhenTheFolderDiffers()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "ACLs are Windows-only.");
        var anchor = NewFolder();
        try
        {
            var folder = Path.Combine(anchor, "store");
            Directory.CreateDirectory(folder);
            var file = Path.Combine(folder, "pg.log");
            File.WriteAllText(file, "x");

            Assert.Null(DarlingFileSecurity.HardenDirectoryWithoutFollowingLinksIfDifferent(folder, allowInteractive: false, anchor, out var first));
            Assert.True(first, "a folder that inherits a loose ACL is written");

            Assert.Null(DarlingFileSecurity.HardenDirectoryWithoutFollowingLinksIfDifferent(folder, allowInteractive: false, anchor, out var second));
            Assert.False(second, "the hardened ACL is left alone");

            LoosenWithInheritedEveryoneRead(folder);
            Assert.Contains(s_everyone.Value, Sids(new FileInfo(file).GetAccessControl(), inherited: true));

            Assert.Null(DarlingFileSecurity.HardenDirectoryWithoutFollowingLinksIfDifferent(folder, allowInteractive: false, anchor, out var third));
            Assert.True(third, "a loosened folder is written");
            Assert.DoesNotContain(s_everyone.Value, Sids(new FileInfo(file).GetAccessControl(), inherited: true));

            Assert.Null(DarlingFileSecurity.HardenDirectoryWithoutFollowingLinksIfDifferent(folder, allowInteractive: false, anchor, out var fourth));
            Assert.False(fourth);
        }
        finally
        {
            Remove(anchor);
        }
    }

    [Fact]
    public void TheLinkPath_ThatRefusesAJunction_WritesNothing()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Junctions and DACLs are Windows'.");
        var scratch = NewFolder();
        try
        {
            var anchor = Path.Combine(scratch, "anchor");
            var victim = Path.Combine(scratch, "victim");
            Directory.CreateDirectory(anchor);
            Directory.CreateDirectory(victim);
            var junction = Path.Combine(anchor, "through");
            using (var process = System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo("cmd.exe")
            {
                ArgumentList = { "/c", "mklink", "/J", junction, victim },
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            })!)
            {
                process.StandardOutput.ReadToEnd();
                process.StandardError.ReadToEnd();
                process.WaitForExit();
            }

            var before = new DirectoryInfo(victim).GetAccessControl().GetSecurityDescriptorSddlForm(AccessControlSections.Access);
            var refusal = DarlingFileSecurity.HardenDirectoryWithoutFollowingLinksIfDifferent(junction, allowInteractive: false, anchor, out var wrote);
            Assert.NotNull(refusal);
            Assert.False(wrote);
            Assert.Equal(before, new DirectoryInfo(victim).GetAccessControl().GetSecurityDescriptorSddlForm(AccessControlSections.Access));
        }
        finally
        {
            Remove(scratch);
        }
    }

    [Fact]
    public void TheStartStepsLine_NamesEveryStep_AndTheLocksOutcome()
    {
        var logger = new CapturingTestLogger();

        DarlingManagedPostgres.LogStartSteps(
            logger, runtimeCheckMs: 1, storeFolderLockMs: 2, DarlingManagedPostgres.StoreLockAlreadyHardened,
            storeContentsCheckMs: 3, retainedCopySweepMs: 4, installDirectoryReportMs: 5);

        var line = Assert.Single(logger.Lines);
        Assert.Equal(1, logger.CountAtLevel(LogLevel.Information));
        Assert.Contains("runtime check", line, StringComparison.Ordinal);
        Assert.Contains("store folder lock", line, StringComparison.Ordinal);
        Assert.Contains(DarlingManagedPostgres.StoreLockAlreadyHardened, line, StringComparison.Ordinal);
        Assert.Contains("store contents check", line, StringComparison.Ordinal);
        Assert.Contains("retained-copy sweep", line, StringComparison.Ordinal);
        Assert.Contains("install directory report", line, StringComparison.Ordinal);

        var written = new CapturingTestLogger();
        DarlingManagedPostgres.LogStartSteps(written, 0, 0, DarlingManagedPostgres.StoreLockWritten, 0, 0, 0);
        Assert.Contains(DarlingManagedPostgres.StoreLockWritten, Assert.Single(written.Lines), StringComparison.Ordinal);
    }
}
