/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Runtime.Versioning;
using System.Security;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Win32;

namespace PerformanceMonitor.Darling.Service;

/// <summary>Why an install directory is one the service's own account cannot read. <see cref="None"/> is the
/// only value that means "this location is fine".</summary>
internal enum InstallLocationVerdict
{
    /// <summary>A machine-scoped local path. Nothing to say.</summary>
    None,

    /// <summary>At or under a user profile — the reported shape (#2185): a zip extracted to a Desktop.</summary>
    UserProfile,

    /// <summary>A UNC path (<c>\\server\share\...</c>).</summary>
    UncPath,

    /// <summary>A drive letter mapped to a network share.</summary>
    MappedDrive,
}

/// <summary>
/// Says at service start that the install directory is one the service account can never read (#2185), before the bundled
/// PostgreSQL bootstrap turns it into an unreadable exit code. A zip extracted to a profile folder produced
/// <c>initdb failed (exit code -1073741515)</c> and a misleading <c>pg-admin-credential.dpapi</c> message (see #2186, #2197).
/// <c>install-darling.ps1</c> refuses the location (#2187), but a manual <c>sc create</c> bypasses it, so the service reaches the
/// conclusion itself.
/// <para>The service runs as the virtual account <c>NT SERVICE\PerformanceMonitor Darling</c>, never LocalSystem, because the bundled
/// PostgreSQL refuses administrative privileges (#2187). A directory under a profile inherits only <c>SYSTEM</c>, <c>Administrators</c>
/// and the owner, with no <c>BUILTIN\Users</c>. A directory under <c>C:\</c> inherits <c>BUILTIN\Users:(RX)</c> from the volume root.</para>
/// <para>It diagnoses and does not refuse to start, matching the installer: an operator may have granted the tree read and execute
/// by hand (#2187), and stranding a working deployment is worse. It states the cause before the failure it predicts and goes on.</para>
/// <para>The decision table is the same one <c>install-darling.ps1</c> applies: profile root from <c>ProfileList\ProfilesDirectory</c>
/// plus <c>%USERPROFILE%</c>, UNC, and a network drive letter, all after stripping any <c>\\?\</c> prefix (#2348).
/// <c>DarlingInstallLocationTests</c> runs both over one shared table and fails if they disagree.</para>
/// </summary>
[SupportedOSPlatform("windows")]
internal static class DarlingInstallLocation
{
    /// <summary>
    /// The one message, logged critical, when <paramref name="installDirectory"/> is somewhere the service account cannot read.
    /// Never throws.
    /// </summary>
    /// <param name="installDirectory">Normally <c>AppContext.BaseDirectory</c>.</param>
    /// <param name="runningAsWindowsService">
    /// <see langword="false"/> silences this: a console run from a Desktop folder is supported (the README suggests it), and
    /// runs as the profile owner, who can read the tree.
    /// </param>
    internal static void Report(string installDirectory, bool runningAsWindowsService, ILogger logger)
    {
        if (!runningAsWindowsService)
        {
            return;
        }

        try
        {
            var verdict = Classify(
                installDirectory,
                MachineProfileRoot(),
                Environment.GetEnvironmentVariable("USERPROFILE"),
                IsNetworkDrive);

            if (verdict == InstallLocationVerdict.None)
            {
                return;
            }

            logger.LogCritical("{Diagnosis}", Describe(verdict, installDirectory, DarlingFileSecurity.ServiceAccountDisplayName));
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                "Could not check whether the install directory {Root} is one this service's account can read ({Message}).",
                installDirectory, ex.Message);
        }
    }

    /// <summary>
    /// The decision, with every environment lookup passed in so a test can drive the table. The profile answer wins over the
    /// network answer when a path is both, matching the installer.
    /// </summary>
    /// <param name="profilesDirectory">The machine's profile root, e.g. <c>C:\Users</c>.</param>
    /// <param name="userProfileDirectory">
    /// The current identity's own profile, checked because a redirected profile can sit outside <c>ProfilesDirectory</c>.
    /// Under a service it rarely fires, and it stays so the definition matches the installer's.
    /// </param>
    /// <param name="isNetworkDrive">Given a qualifier such as <c>Z:</c>, whether it maps to a share.</param>
    internal static InstallLocationVerdict Classify(
        string installDirectory,
        string? profilesDirectory,
        string? userProfileDirectory,
        Func<string, bool> isNetworkDrive)
    {
        if (string.IsNullOrWhiteSpace(installDirectory))
        {
            /* Nothing is not somewhere. An empty path must never become a relative one resolved against
               whatever the working directory happens to be. */
            return InstallLocationVerdict.None;
        }

        /* #2348: strip the extended-length prefix FIRST, so every test below sees the ordinary spelling of
           the same location. The prefix is an instruction to the path parser, never part of the identity of
           where the install lives, so classifying its stripped form is classifying the same directory.

           This replaces a wholesale `\\?\` exclusion in the UNC test below, which was correct about
           \\?\C:\PerformanceMonitorDarling (an ordinary local root written the long way, which must not be
           refused) and wrong about the two locations this class exists to catch: \\?\UNC\server\share is a
           REAL share, and \\?\C:\Users\bob is a REAL profile that `C:\Users` prefix-matching misses. Skipping
           the check is not the same as passing it, and the old exclusion conflated them.

           Normalizing at the entry rather than carving out each test is what keeps this honest: there is one
           place that knows about the prefix, and every rule downstream is written against real paths. */
        installDirectory = StripExtendedLengthPrefix(installDirectory);

        if (IsAtOrUnder(installDirectory, profilesDirectory) || IsAtOrUnder(installDirectory, userProfileDirectory))
        {
            return InstallLocationVerdict.UserProfile;
        }

        /* No `\\?\` carve-out any more: the prefix is gone by here, so an extended-length LOCAL root has
           already become C:\... and cannot reach this test, while an extended-length SHARE has become
           \\server\share and correctly does. */
        if (installDirectory.StartsWith(@"\\", StringComparison.Ordinal))
        {
            return InstallLocationVerdict.UncPath;
        }

        var qualifier = DriveQualifier(installDirectory);
        if (qualifier is not null && isNetworkDrive(qualifier))
        {
            return InstallLocationVerdict.MappedDrive;
        }

        return InstallLocationVerdict.None;
    }

    /// <summary>
    /// Rewrites an extended-length path to its ordinary spelling (#2348): <c>\\?\UNC\server\share</c> becomes <c>\\server\share</c>
    /// and <c>\\?\C:\dir</c> becomes <c>C:\dir</c>. The <c>UNC</c> form is tested first, since stripping <c>\\?\</c> alone leaves
    /// <c>UNC\server\share</c>. <c>UNC</c> matches case-insensitively because Windows accepts <c>\\?\unc\</c>.
    /// For classification only: the caller keeps its own path.
    /// </summary>
    internal static string StripExtendedLengthPrefix(string path)
    {
        const string extendedUncPrefix = @"\\?\UNC\";
        const string extendedPrefix = @"\\?\";

        if (string.IsNullOrEmpty(path))
        {
            return path;
        }

        if (path.StartsWith(extendedUncPrefix, StringComparison.OrdinalIgnoreCase))
        {
            return @"\\" + path[extendedUncPrefix.Length..];
        }

        if (path.StartsWith(extendedPrefix, StringComparison.Ordinal))
        {
            return path[extendedPrefix.Length..];
        }

        return path;
    }

    /// <summary>
    /// True when <paramref name="candidate"/> is <paramref name="parent"/> or under it. The separator is appended before the prefix test
    /// because a bare <c>StartsWith</c> reads <c>C:\UsersData</c> as under <c>C:\Users</c>, a false refusal of a working install.
    /// </summary>
    internal static bool IsAtOrUnder(string? candidate, string? parent)
    {
        if (string.IsNullOrWhiteSpace(candidate) || string.IsNullOrWhiteSpace(parent))
        {
            return false;
        }

        string child;
        string root;
        try
        {
            /* Normalizes separators, resolves . and .., and makes the answer independent of how the path was
               typed. Anything GetFullPath rejects is not a path we can reason about, so it is not matched. */
            child = Path.TrimEndingDirectorySeparator(Path.GetFullPath(candidate));
            root = Path.TrimEndingDirectorySeparator(Path.GetFullPath(parent));
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or PathTooLongException or IOException)
        {
            return false;
        }

        return child.Equals(root, StringComparison.OrdinalIgnoreCase)
            || child.StartsWith(root + Path.DirectorySeparatorChar, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// <c>Z:</c> for <c>Z:\Darling</c>, null without a drive letter, like the installer's <c>Split-Path -Qualifier</c>.
    /// Read off the string because <see cref="Path.GetPathRoot(string)"/> returns nothing for a drive letter off Windows,
    /// which would make the mapped-drive arm untestable there.
    /// </summary>
    internal static string? DriveQualifier(string path)
    {
        if (path.Length < 2 || path[1] != ':')
        {
            return null;
        }

        return char.IsLetter(path[0]) ? path.Substring(0, 2) : null;
    }

    /// <summary>
    /// The message: names the path, says why the account cannot read it, says what to do, and names the downstream messages
    /// the operator has already been chasing (#2185).
    /// </summary>
    internal static string Describe(InstallLocationVerdict verdict, string installDirectory, string serviceAccount)
    {
        var message = new StringBuilder();

        message.Append("This service is installed somewhere its own account cannot read: ")
            .Append(installDirectory).Append('.');

        switch (verdict)
        {
            case InstallLocationVerdict.UserProfile:
                message.Append(" That path is under a user profile, and this service is running as ")
                    .Append(serviceAccount)
                    .Append(" — which is not you, not SYSTEM, and not Administrators. A directory created under a profile grants access to about those three and nobody else (no BUILTIN\\Users, no Authenticated Users, no CREATOR OWNER), so the service cannot read its own program files there, and cannot even read back what it writes there itself.");
                break;

            case InstallLocationVerdict.UncPath:
                message.Append(" That path is a UNC network path, and this service is running as ")
                    .Append(serviceAccount)
                    .Append(" — a virtual service account reaches the network as the COMPUTER account rather than as the operator who installed it, so a share that opens for you is not open for it.");
                break;

            case InstallLocationVerdict.MappedDrive:
                message.Append(" That path is on a mapped network drive, and this service is running as ")
                    .Append(serviceAccount)
                    .Append(" — a drive letter belongs to the logon session that mapped it, which a service does not share and cannot see at all, and a virtual service account reaches the network as the COMPUTER account rather than as you.");
                break;

            default:
                /* Describe is only reached with a real verdict; Report returns on None. Kept explicit rather
                   than throwing, because a diagnostic must never be the thing that fails. */
                break;
        }

        /* WHAT fails next depends on postgres.managed, and this message is built BEFORE darling.json is read
           (deliberately - an unreadable tree takes the config out too), so it cannot know which. Naming both
           costs two sentences and is the difference between a diagnosis and a confident guess: an operator on
           bring-your-own Postgres has no initdb to fail, and telling them to go looking for one would spend
           the credibility this message exists to have (review catch on #2185). */
        message.Append(" What fails next depends on how this service is configured, and the location is the cause either way.")
            .Append(" With the shipped managed store (postgres.managed = true, the default) it is the bundled PostgreSQL bootstrap: initdb.exe dies at exit code -1073741515 (0xC0000135, STATUS_DLL_NOT_FOUND) in the Windows loader, before it can write a word of output — and the messages after it are downstream of THIS rather than faults of their own, including a missing pg-admin-credential.dpapi and advice to start the service once, which starting the service again will not satisfy (#2185).")
            .Append(" Pointed at your own PostgreSQL (postgres.managed = false) there is no initdb to fail, and the unreadability surfaces wherever the service next reads this folder instead — \"Cannot load configuration\", from a darling.json sitting right here that it cannot open, is the usual one.")
            .Append(" FIX: stop the service, move the install to a machine-scoped local path — ")
            .Append(DarlingInstallPaths.DocumentedInstallDirectory)
            .Append(" is the documented one, and a folder created there inherits read + execute for BUILTIN\\Users, which the service account is a member of — then re-run install-darling.ps1 from the new location. It updates the service in place; darling.json can move with the folder, and the store under %ProgramData%\\PerformanceMonitorDarling and its credentials stay exactly where they are.");

        return message.ToString();
    }

    /// <summary>
    /// The machine's profile root, read from where Windows keeps it, since <c>ProfilesDirectory</c> is relocatable.
    /// Read from the same registry value the installer reads, not from <c>%PUBLIC%</c>'s parent: <c>ProfilesDirectory</c> and
    /// <c>Public</c> are independent <c>REG_EXPAND_SZ</c> values, so relocating profiles to <c>D:\Profiles</c> leaves
    /// <c>%PUBLIC%</c> at <c>C:\Users\Public</c> and the check would pass silently (#2185).
    /// Falls back to <c>%SystemDrive%\Users</c> like the installer.
    /// </summary>
    internal static string MachineProfileRoot()
    {
        try
        {
            using var profileList = Registry.LocalMachine.OpenSubKey(
                @"SOFTWARE\Microsoft\Windows NT\CurrentVersion\ProfileList");

            /* GetValue expands a REG_EXPAND_SZ by default; expanding again is harmless and keeps this
               correct if the value is ever stored as a plain string containing %SystemDrive%. */
            if (profileList?.GetValue("ProfilesDirectory") is string configured
                && !string.IsNullOrWhiteSpace(configured))
            {
                var expanded = Environment.ExpandEnvironmentVariables(configured);
                if (!string.IsNullOrWhiteSpace(expanded))
                {
                    return expanded;
                }
            }
        }
        catch (Exception ex) when (ex is SecurityException or UnauthorizedAccessException or IOException or ObjectDisposedException or PlatformNotSupportedException)
        {
            /* An unreadable ProfileList is not a reason to skip the check — fall through to the default. */
        }

        return ProfileRootForSystemDrive(Environment.GetEnvironmentVariable("SystemDrive"));
    }

    /// <summary>
    /// The fallback root as a pure function of the system drive, so a test can reach the branch.
    /// Not <see cref="Path.Combine(string, string)"/>: <c>%SystemDrive%</c> is a bare <c>C:</c>, and <c>Path.Combine("C:", "Users")</c>
    /// is the drive-relative <c>C:Users</c>, which <see cref="Path.GetFullPath(string)"/> resolves against the current directory
    /// on that volume. PowerShell's <c>Join-Path</c> does not do this (#2185).
    /// </summary>
    internal static string ProfileRootForSystemDrive(string? systemDrive)
    {
        var drive = string.IsNullOrWhiteSpace(systemDrive) ? "C:" : systemDrive.Trim();

        /* Tolerate a drive that already carries a separator (C:\) as well as the documented bare form. */
        drive = drive.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);

        return drive + Path.DirectorySeparatorChar + "Users";
    }

    /// <summary>
    /// Whether a drive qualifier maps to a share. Unknown answers "no": a refusal needs evidence, and inventing one tells an operator
    /// a working install is broken.
    /// </summary>
    private static bool IsNetworkDrive(string qualifier)
    {
        try
        {
            return new DriveInfo(qualifier).DriveType == DriveType.Network;
        }
        catch (Exception ex) when (ex is ArgumentException or IOException or UnauthorizedAccessException)
        {
            return false;
        }
    }
}

/// <summary>
/// The documented machine-scoped install location, named in every remedy that points an operator elsewhere.
/// Outside <see cref="DarlingInstallLocation"/>, which is Windows-only, so messages built on any platform can name it
/// (as <see cref="DarlingToolExitCode"/> does).
/// </summary>
internal static class DarlingInstallPaths
{
    internal const string DocumentedInstallDirectory = @"C:\Program Files\PerformanceMonitorDarling";
}
