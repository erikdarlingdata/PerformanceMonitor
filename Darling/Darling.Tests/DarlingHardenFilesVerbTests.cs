/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #2352: <c>--harden-files</c> — the actor that can actually apply the secret-file ACLs.
///
/// <para><b>Why the verb exists.</b> The service already computes the correct DACL
/// (<c>DarlingFileSecurity.HardenFile</c>) and already detects when the real one is wrong
/// (<c>IsReadableByOrdinaryUsers</c>). What it lacks is authority: re-ACLing a file it does not own needs
/// WRITE_DAC, and taking ownership needs a privilege a virtual service account is not granted. So it logs the
/// remedy and continues — correctly, since a monitoring service must not refuse to monitor over a permissions
/// problem — and until now the only thing that ever APPLIED the rule to an existing install was
/// <c>install-darling.ps1</c>. A box registered by hand through the README's own <c>sc create</c> path left the
/// operator typing three <c>icacls</c> lines out of a log message.</para>
///
/// <para>The ACL work itself is Windows-only and needs a real filesystem, so what is pinned here is everything
/// that decides whether the verb is REACHABLE and honest — the failure mode that shipped once already (#1912),
/// where a verb had a full dispatch block, appeared in the help text, and was bounced as "Unknown option"
/// because the allow-list never learned it.</para>
/// </summary>
public class DarlingHardenFilesVerbTests
{
    [Theory]
    [InlineData("--harden-files", true)]
    [InlineData("--HARDEN-FILES", true)]
    [InlineData("--Harden-Files", true)]
    [InlineData("--harden", false)]
    [InlineData("--harden-file", false)]
    [InlineData("--configure-firewall", false)]
    [InlineData("--nonsense", false)]
    public void IsHardenFilesVerb_RecognizesTheVerb_CaseInsensitive(string arg, bool expected)
    {
        Assert.Equal(expected, DarlingCliCommands.IsHardenFilesVerb(arg));
    }

    /// <summary>
    /// The allow-list must reach it or the Program.cs dispatch is dead code and the startup classifier answers
    /// "Unknown option" instead. The generic reflection pin covers this too; naming it makes the intent local.
    /// </summary>
    [Fact]
    public void IsKnownVerb_ReachesTheHardenVerb()
    {
        Assert.True(DarlingCliCommands.IsKnownVerb("--harden-files"));
    }

    /// <summary>An operator who cannot find the verb does not have it. It is the remedy for a CRITICAL log line,
    /// so it has to be listed where someone reading that line will look.</summary>
    [Fact]
    public void TheHelpText_ListsTheVerb_AndSaysItNeedsElevation()
    {
        var help = DarlingCliCommands.UsageText();

        Assert.Contains("--harden-files", help, StringComparison.Ordinal);
        Assert.Contains("elevated", help, StringComparison.OrdinalIgnoreCase);
    }





    /// <summary>
    /// The resolver reads the SCM's own <c>ObjectName</c>, which is the account the service is logged on with —
    /// and returns null rather than throwing when the service is not registered, so a console run or a
    /// pre-install harden falls back to the caller instead of failing.
    /// </summary>
    [Fact]
    public void TheResolver_ReturnsNull_WhenTheServiceIsNotRegistered()
    {
        if (!OperatingSystem.IsWindows())
        {
            return;
        }

        Assert.Null(DarlingFileSecurity.RegisteredServiceAccount(
            "PerformanceMonitor Darling NoSuchService " + Guid.NewGuid().ToString("N")));
    }


    /// <summary>
    /// #5649: the verb hardens the backups of the config it was given, named the way the config verbs and the service's
    /// start-up sweep name them (<c>prod.json.bak-x</c> for <c>prod.json</c>), not the default config's
    /// <c>darling.json.bak-*</c> that may sit in the same folder for another install. The name test is ordinal and
    /// ignores case whatever the culture (Turkish dotted and dotless I), and the service's own sweep lists the same files.
    /// </summary>
    [Fact]
    public void TheVerb_HardensTheBackupsOfTheConfigItWasGiven_ByAnOrdinalNameTest()
    {
        var directory = Path.Combine(Path.GetTempPath(), "pm5649-cli-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(directory);
        var previous = System.Globalization.CultureInfo.CurrentCulture;
        try
        {
            foreach (var name in new[]
            {
                "prod.json", "prod.json.bak-20260101-120000", "PROD.JSON.BAK-Upper", "prod.json.bak-before-edit",
                "prod.json.bak", "prod.jsonx.bak-x", "darling.json", "darling.json.bak-other-install", "DARLING.JSON.BAK-Upper",
            })
            {
                File.WriteAllText(Path.Combine(directory, name), "{}");
            }

            var expectedProd = new[] { "PROD.JSON.BAK-Upper", "prod.json.bak-20260101-120000", "prod.json.bak-before-edit" };
            var expectedDefault = new[] { "DARLING.JSON.BAK-Upper", "darling.json.bak-other-install" };

            foreach (var culture in new[] { "en-US", "tr-TR" })
            {
                System.Globalization.CultureInfo.CurrentCulture = new System.Globalization.CultureInfo(culture);

                var prod = System.Linq.Enumerable.ToArray(System.Linq.Enumerable.OrderBy(
                    System.Linq.Enumerable.Select(DarlingCliCommands.ConfigBackupFiles(directory, "prod.json"), Path.GetFileName), n => n, StringComparer.Ordinal));
                Assert.Equal(expectedProd, prod);

                var defaults = System.Linq.Enumerable.ToArray(System.Linq.Enumerable.OrderBy(
                    System.Linq.Enumerable.Select(DarlingCliCommands.ConfigBackupFiles(directory, "darling.json"), Path.GetFileName), n => n, StringComparer.Ordinal));
                Assert.Equal(expectedDefault, defaults);

                var swept = System.Linq.Enumerable.ToArray(System.Linq.Enumerable.OrderBy(
                    System.Linq.Enumerable.Select(DarlingConfigBackup.ListBackups(directory, "prod.json"), Path.GetFileName), n => n, StringComparer.Ordinal));
                Assert.Equal(expectedProd, swept);

                Assert.True(DarlingConfigBackup.IsBackupName("darling.json", "DARLING.JSON.BAK-X"), culture);
                Assert.True(DarlingConfigBackup.IsBackupName("darling.json", "darling.json.bak-x"), culture);
                Assert.False(DarlingConfigBackup.IsBackupName("darling.json", "DARLİNG.JSON.BAK-X"), culture);
                Assert.False(DarlingConfigBackup.IsBackupName("darling.json", "darling.json.bak"), culture);
                Assert.False(DarlingConfigBackup.IsBackupName("prod.json", "darling.json.bak-x"), culture);
            }

            Assert.Equal("darling.json.bak-", DarlingConfigBackup.Prefix);
        }
        finally
        {
            System.Globalization.CultureInfo.CurrentCulture = previous;
            Directory.Delete(directory, recursive: true);
        }
    }
}

/// <summary>
/// #4004's review, round 2 (M2): the documented install folder inherits Authenticated Users:(M) from C:\, so any
/// local user can create <c>darling-keys</c> there as a junction, and an ACL set by path follows it: the elevated run
/// rewrote the DACL of whatever it pointed at, a denial of service that also handed the service account full control.
/// In the <c>darling-config-env</c> collection because the key's directory depends on
/// <c>DOTNET_RUNNING_IN_CONTAINER</c>, which tests there set process-wide.
/// </summary>
[Collection("darling-config-env")]
public class DarlingHardenFilesJunctionTests
{
    /// <summary>
    /// On a bring-your-own install, where darling-keys is the key's directory, a junction there is refused with exit 1
    /// and its target's DACL is left as it was; on a managed install darling-keys is not a target at all. A scratch
    /// directory stands in for the install and for the junction's target.
    /// </summary>
    [Fact]
    public void AJunctionNamedDarlingKeys_IsRefused_AndItsTargetsAclIsUntouched()
    {
        if (!OperatingSystem.IsWindows())
        {
            Assert.Skip("Junctions and DACLs are Windows'.");
            return;
        }

        /* A registered service makes the verb harden for that account, process-wide. */
        Assert.SkipWhen(DarlingFileSecurity.RegisteredServiceAccount("PerformanceMonitor Darling") is not null,
            "The Darling service is registered on this machine.");

        var scratch = Directory.CreateTempSubdirectory("darling-4004-junction-");
        var install = Path.Combine(scratch.FullName, "install");
        var victim = Path.Combine(scratch.FullName, "victim");
        var junction = Path.Combine(install, DarlingLogHashKeyFile.BringYourOwnDirectoryName);
        try
        {
            Directory.CreateDirectory(install);
            Directory.CreateDirectory(victim);
            var victimFile = Path.Combine(victim, DarlingLogHashKeyFile.WindowsFileName);
            File.WriteAllText(victimFile, "someone else's");
            var victimAcl = Sddl(victim);
            var victimFileAcl = Sddl(victimFile);
            MakeJunction(junction, victim);
            Assert.True((File.GetAttributes(junction) & FileAttributes.ReparsePoint) != 0, "the junction was not created");

            var config = Path.Combine(install, "darling.json");
            File.WriteAllText(config, "{\"postgres\":{\"managed\":false,\"connectionString\":\"Host=127.0.0.1;Username=darling\"}}");

            var output = new StringWriter();
            var error = new StringWriter();
            var exit = DarlingCliCommands.HardenFiles(config, output, error);

            Assert.Equal(1, exit);
            Assert.Contains($"REFUSED  {junction} (the log-hash key directory): {junction} is a junction or symbolic link", error.ToString(), StringComparison.Ordinal);
            Assert.Contains($"REFUSED  {Path.Combine(junction, DarlingLogHashKeyFile.WindowsFileName)} (the log-hash key): {junction} is a junction or symbolic link", error.ToString(), StringComparison.Ordinal);
            Assert.Equal(victimAcl, Sddl(victim));
            Assert.Equal(victimFileAcl, Sddl(victimFile));

            /* A managed install: darling-keys never exists legitimately, so it is not a target at all. */
            File.WriteAllText(config, "{\"postgres\":{\"managed\":true,\"dataDirectory\":" + System.Text.Json.JsonSerializer.Serialize(Path.Combine(scratch.FullName, "store", "pg")) + "}}");
            var managedOutput = new StringWriter();
            var managedError = new StringWriter();

            DarlingCliCommands.HardenFiles(config, managedOutput, managedError);

            Assert.DoesNotContain(DarlingLogHashKeyFile.BringYourOwnDirectoryName, managedOutput.ToString() + managedError.ToString(), StringComparison.Ordinal);
            Assert.Equal(victimAcl, Sddl(victim));
            Assert.Equal(victimFileAcl, Sddl(victimFile));
        }
        finally
        {
            if (Directory.Exists(junction))
            {
                Directory.Delete(junction);
            }

            DarlingManagedPostgresTests.TryDeleteRecursive(scratch.FullName);
        }
    }

    /// <summary>
    /// The harden itself goes through a handle to exactly the checked object, so a link swapped in after the verb's
    /// path check is not followed either: a junction in the middle of the path changes the handle's final path, a link
    /// at the name itself is opened as the link, and both are refused with nothing changed. An ordinary file gets the
    /// hardened ACL.
    /// </summary>
    [Fact]
    public void TheHandleHarden_RefusesALinkAnywhereOnThePath_AndHardensAnOrdinaryFile()
    {
        if (!OperatingSystem.IsWindows())
        {
            Assert.Skip("Junctions and DACLs are Windows'.");
            return;
        }

        var scratch = Directory.CreateTempSubdirectory("darling-4004-handle-");
        var install = Path.Combine(scratch.FullName, "install");
        var victim = Path.Combine(scratch.FullName, "victim");
        var junction = Path.Combine(install, "through");
        try
        {
            Directory.CreateDirectory(install);
            Directory.CreateDirectory(victim);
            var victimFile = Path.Combine(victim, "target.txt");
            File.WriteAllText(victimFile, "someone else's");
            var victimAcl = Sddl(victim);
            var victimFileAcl = Sddl(victimFile);
            MakeJunction(junction, victim);

            var middle = DarlingFileSecurity.HardenWithoutFollowingLinks(Path.Combine(junction, "target.txt"), isDirectory: false, allowInteractive: false, install);
            Assert.NotNull(middle);
            Assert.Contains("resolves to", middle, StringComparison.Ordinal);

            var atTheName = DarlingFileSecurity.HardenWithoutFollowingLinks(junction, isDirectory: true, allowInteractive: false, install);
            Assert.Equal($"{junction} is a junction or symbolic link", atTheName);

            Assert.Equal(victimAcl, Sddl(victim));
            Assert.Equal(victimFileAcl, Sddl(victimFile));

            var ordinary = Path.Combine(install, "darling.json");
            File.WriteAllText(ordinary, "{}");
            /* A built-in group stands in for the operator group, which no build machine has. */
            DarlingFileSecurity.UseOperatorGroupForTests(() => new System.Security.Principal.SecurityIdentifier(
                System.Security.Principal.WellKnownSidType.BuiltinPerformanceLoggingUsersSid, null));
            try
            {
                Assert.Null(DarlingFileSecurity.HardenWithoutFollowingLinks(ordinary, isDirectory: false, allowInteractive: true, install));
            }
            finally
            {
                DarlingFileSecurity.UseOperatorGroupForTests(null);
            }

            Assert.False(DarlingFileSecurity.IsReadableByOrdinaryUsers(ordinary));
            Assert.True(DarlingFileSecurity.GrantsHardenedAccount(ordinary));
            var sddl = Sddl(ordinary);
            Assert.DoesNotContain(";;;IU)", sddl, StringComparison.Ordinal);
            Assert.True(
                sddl.Contains(";;;LU)", StringComparison.Ordinal) || sddl.Contains(";;;S-1-5-32-559)", StringComparison.Ordinal),
                "the operator group's read entry is missing: " + sddl);
        }
        finally
        {
            if (Directory.Exists(junction))
            {
                Directory.Delete(junction);
            }

            DarlingManagedPostgresTests.TryDeleteRecursive(scratch.FullName);
        }
    }

    /// <summary>
    /// #4004's review, round 3: a hard link is not a reparse point, and the handle's final path is the name it was
    /// opened by, so a <c>darling.json.bak-x</c> planted as a hard link to someone else's file passed both checks and
    /// would have had the hardened DACL applied to that file. A file with more than one name is refused, by the handle
    /// harden and by the verb (exit 1), and the file's DACL is untouched.
    /// </summary>
    [Fact]
    public void AHardLinkedBackup_IsRefused_AndTheFileItNamesKeepsItsAcl()
    {
        if (!OperatingSystem.IsWindows())
        {
            Assert.Skip("Hard links through CreateHardLinkW, and DACLs, are Windows'.");
            return;
        }

        /* A registered service makes the verb harden for that account, process-wide. */
        Assert.SkipWhen(DarlingFileSecurity.RegisteredServiceAccount("PerformanceMonitor Darling") is not null,
            "The Darling service is registered on this machine.");

        var scratch = Directory.CreateTempSubdirectory("darling-4004-hardlink-");
        var install = Path.Combine(scratch.FullName, "install");
        var victim = Path.Combine(scratch.FullName, "victim");
        try
        {
            Directory.CreateDirectory(install);
            Directory.CreateDirectory(victim);
            var victimFile = Path.Combine(victim, "someones.txt");
            File.WriteAllText(victimFile, "someone else's");
            var victimFileAcl = Sddl(victimFile);
            var backup = Path.Combine(install, "darling.json.bak-x");
            Assert.True(CreateHardLinkW(backup, victimFile, IntPtr.Zero), "the hard link was not created");

            var refusal = DarlingFileSecurity.HardenWithoutFollowingLinks(backup, isDirectory: false, allowInteractive: false, install);

            Assert.StartsWith($"{backup} is a hard link: the file has 2 names, and its ACL is the same under every one of them. Its other name(s): ", refusal, StringComparison.Ordinal);
            Assert.Contains(@"\victim\someones.txt", refusal, StringComparison.OrdinalIgnoreCase);
            Assert.EndsWith($". To list every name, run: fsutil hardlink list \"{backup}\"", refusal, StringComparison.Ordinal);
            Assert.Equal(victimFileAcl, Sddl(victimFile));

            /* The verb finds it as a config backup beside darling.json. The store directory is a scratch path that does
               not exist, so nothing outside the scratch directory is touched. */
            var config = Path.Combine(install, "darling.json");
            File.WriteAllText(config, "{\"postgres\":{\"managed\":false,\"connectionString\":\"Host=127.0.0.1;Username=darling\",\"dataDirectory\":"
                + System.Text.Json.JsonSerializer.Serialize(Path.Combine(scratch.FullName, "store", "pg")) + "}}");
            var output = new StringWriter();
            var error = new StringWriter();

            var exit = DarlingCliCommands.HardenFiles(config, output, error);

            Assert.Equal(1, exit);
            Assert.Contains($"REFUSED  {backup} (a config backup): {backup} is a hard link", error.ToString(), StringComparison.Ordinal);
            Assert.Contains(@"\victim\someones.txt", error.ToString(), StringComparison.OrdinalIgnoreCase);
            Assert.Contains($"fsutil hardlink list \"{backup}\"", error.ToString(), StringComparison.Ordinal);
            Assert.Contains($"SECURED  {config} (the live config)", output.ToString(), StringComparison.Ordinal);
            Assert.Equal(victimFileAcl, Sddl(victimFile));
        }
        finally
        {
            DarlingManagedPostgresTests.TryDeleteRecursive(scratch.FullName);
        }
    }

    /// <summary>
    /// #4004's review, round 3: a config directory at a volume root contained nothing, because <c>C:\</c> plus a
    /// separator is <c>C:\\</c>. Its targets then took the path-based harden, and the link walk checked only the target
    /// itself, so a junction in the middle of the path was followed. A volume root now contains what is on it, and the
    /// walk from a target up to it finds that junction.
    /// </summary>
    [Fact]
    public void AConfigDirectoryAtAVolumeRoot_ContainsWhatIsOnIt()
    {
        var root = Path.GetPathRoot(Path.GetTempPath())!;
        var separator = Path.DirectorySeparatorChar.ToString();

        Assert.True(DarlingCliCommands.IsBelow(root, Path.Combine(root, "darling.json")));
        Assert.True(DarlingCliCommands.IsBelow(root, Path.Combine(root, DarlingLogHashKeyFile.BringYourOwnDirectoryName, DarlingLogHashKeyFile.WindowsFileName)));
        Assert.False(DarlingCliCommands.IsBelow(root, root));
        Assert.True(DarlingCliCommands.IsBelow(Path.Combine(root, "cfg") + separator, Path.Combine(root, "cfg", "darling.json")));
        Assert.False(DarlingCliCommands.IsBelow(Path.Combine(root, "cfg"), Path.Combine(root, "cfgx", "darling.json")));
        Assert.False(DarlingCliCommands.IsBelow(Path.Combine(root, "cfg"), Path.Combine(root, "cfg")));

        if (!OperatingSystem.IsWindows())
        {
            return;
        }

        var scratch = Directory.CreateTempSubdirectory("darling-4004-root-");
        var junction = Path.Combine(scratch.FullName, "through");
        var victim = Path.Combine(scratch.FullName, "victim");
        try
        {
            Directory.CreateDirectory(victim);
            File.WriteAllText(Path.Combine(victim, "darling.json.bak-x"), "someone else's");
            MakeJunction(junction, victim);
            Assert.True((File.GetAttributes(junction) & FileAttributes.ReparsePoint) != 0, "the junction was not created");

            Assert.Equal(
                $"{junction} is a junction or symbolic link",
                DarlingCliCommands.ReparsePointOnPath(root, Path.Combine(junction, "darling.json.bak-x")));
        }
        finally
        {
            if (Directory.Exists(junction))
            {
                Directory.Delete(junction);
            }

            DarlingManagedPostgresTests.TryDeleteRecursive(scratch.FullName);
        }
    }

    [System.Runtime.InteropServices.DllImport("kernel32.dll", CharSet = System.Runtime.InteropServices.CharSet.Unicode, SetLastError = true)]
    [return: System.Runtime.InteropServices.MarshalAs(System.Runtime.InteropServices.UnmanagedType.Bool)]
    private static extern bool CreateHardLinkW(string lpFileName, string lpExistingFileName, IntPtr lpSecurityAttributes);

    [System.Runtime.Versioning.SupportedOSPlatform("windows")]
    private static string Sddl(string path) =>
        Directory.Exists(path)
            ? new DirectoryInfo(path).GetAccessControl().GetSecurityDescriptorSddlForm(System.Security.AccessControl.AccessControlSections.Access)
            : new FileInfo(path).GetAccessControl().GetSecurityDescriptorSddlForm(System.Security.AccessControl.AccessControlSections.Access);

    private static void MakeJunction(string link, string target)
    {
        using var process = System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo("cmd.exe")
        {
            ArgumentList = { "/c", "mklink", "/J", link, target },
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        })!;
        process.StandardOutput.ReadToEnd();
        process.StandardError.ReadToEnd();
        process.WaitForExit();
    }

    /// <summary>
    /// #5649: a name Windows folds into another (a trailing dot or a trailing space) is never a backup, the same answer the
    /// install and upgrade scripts give (<c>Test-DarlingServiceWrittenFileName</c>): it resolves to a DIFFERENT file, so the
    /// service must not harden it or the CLI list it as the config's backup. The files are made through a <c>\\?\</c> path,
    /// the only way to create such a name, and both listings (the CLI's and the service's start-up sweep) skip them while the
    /// plain backup name still counts.
    /// </summary>
    // #9686: Needs Windows path rules (drive letters, UNC shares, the long-path prefix), which .NET applies on Windows only.
    [Trait("Platform", "Windows")]
    [Fact]
    public void TheBackupNameTest_RefusesANameWindowsFolds_InTheNameTestAndBothListings()
    {
        Assert.True(DarlingConfigBackup.IsBackupName("darling.json", "darling.json.bak-x"));
        Assert.False(DarlingConfigBackup.IsBackupName("darling.json", "darling.json.bak-x."));
        Assert.False(DarlingConfigBackup.IsBackupName("darling.json", "darling.json.bak-x "));
        Assert.False(DarlingConfigBackup.IsBackupName("darling.json", "darling.json.bak-x.. "));
        Assert.False(DarlingConfigBackup.IsBackupName("darling.json", "darling.json.bak-."));
        Assert.False(DarlingConfigBackup.IsBackupName("prod.json", "prod.json.bak-x."));

        var directory = Path.Combine(Path.GetTempPath(), "pm5649-fold-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(directory);
        try
        {
            File.WriteAllText(Path.Combine(directory, "darling.json.bak-x"), "{}");
            foreach (var folded in new[] { "darling.json.bak-y.", "darling.json.bak-y " })
            {
                File.WriteAllText(@"\\?\" + Path.Combine(directory, folded), "{}");
            }

            var cli = System.Linq.Enumerable.ToArray(System.Linq.Enumerable.Select(DarlingCliCommands.ConfigBackupFiles(directory, "darling.json"), Path.GetFileName));
            var sweep = System.Linq.Enumerable.ToArray(System.Linq.Enumerable.Select(DarlingConfigBackup.ListBackups(directory, "darling.json"), Path.GetFileName));
            Assert.Equal(new[] { "darling.json.bak-x" }, cli);
            Assert.Equal(new[] { "darling.json.bak-x" }, sweep);
        }
        finally
        {
            foreach (var folded in new[] { "darling.json.bak-y.", "darling.json.bak-y " })
            {
                try { File.Delete(@"\\?\" + Path.Combine(directory, folded)); } catch (IOException) { }
            }

            Directory.Delete(directory, recursive: true);
        }
    }
}
