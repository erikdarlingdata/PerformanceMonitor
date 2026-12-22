/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Principal;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingCliCommands
{
    /// <summary>One target of <see cref="HardenFiles"/>: a path, whether the interactive operator legitimately reads it (for a directory: walks through it),
    /// and what it is called in the report. Kept as data so the list reads as a policy: which file gets INTERACTIVE read is the only judgement in this verb.</summary>
    internal readonly record struct HardenTarget(string Path, bool AllowInteractive, bool IsDirectory, string What);

    /// <summary>One file <see cref="TlsKeyFilesNamed"/> lists: the path as written, the setting that names it, and what
    /// its content has to be.</summary>
    [SupportedOSPlatform("windows")]
    internal readonly record struct TlsKeyFileEntry(string Path, string Setting, DarlingFileSecurity.KeyFileKind Kind)
    {
        /// <summary>What the report calls the file.</summary>
        internal string What => Kind == DarlingFileSecurity.KeyFileKind.PasswordFile
            ? $"the TLS key password file, {Setting}"
            : $"the TLS key file, {Setting}";
    }

    /// <summary>The TLS secret files darling.json names (#5700): the PKCS#12 bundle (<c>pfxPath</c>) and the PEM key (<c>keyPath</c>) of <c>web.network.tls</c> and <c>mcp.network.tls</c>,
    /// and the file a <c>pfxPassword</c> points at when it is a <c>file:</c> reference, trimmed as the loader trims them and listed once each.
    /// A <c>certPath</c> is a public certificate and is not listed. Each entry has the path as written, the setting that names it, and the kind of content it must hold.</summary>
    [SupportedOSPlatform("windows")]
    internal static IReadOnlyList<TlsKeyFileEntry> TlsKeyFilesNamed(DarlingConfig config)
    {
        var found = new List<TlsKeyFileEntry>();
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        void Add(string? path, string setting, DarlingFileSecurity.KeyFileKind kind)
        {
            var trimmed = path?.Trim();
            if (!string.IsNullOrEmpty(trimmed) && seen.Add(trimmed))
            {
                found.Add(new TlsKeyFileEntry(trimmed, setting, kind));
            }
        }

        foreach (var (section, tls) in new[] { ("web", config.Web?.Network?.Tls), ("mcp", config.Mcp?.Network?.Tls) })
        {
            Add(tls?.PfxPath, $"{section}.network.tls.pfxPath", DarlingFileSecurity.KeyFileKind.Pfx);
            Add(tls?.KeyPath, $"{section}.network.tls.keyPath", DarlingFileSecurity.KeyFileKind.PemKey);
            if (tls?.PfxPassword is { } password && password.StartsWith("file:", StringComparison.Ordinal))
            {
                Add(password["file:".Length..], $"{section}.network.tls.pfxPassword", DarlingFileSecurity.KeyFileKind.PasswordFile);
            }
        }

        return found;
    }

    /// <summary>The <c>icacls</c> line that leaves a TLS key file to SYSTEM and Administrators with full control and the service account with read only, nothing inherited.
    /// <see cref="HardenTlsKeyFiles"/> applies that ACL to a key inside the install folder, and an administrator runs the line for one outside it.</summary>
    [SupportedOSPlatform("windows")]
    internal static string TlsKeyFileIcaclsLine(string path) =>
        $"icacls \"{path}\" /inheritance:r /grant:r \"*S-1-5-18:F\" \"*S-1-5-32-544:F\" \"{DarlingFileSecurity.ServiceAccountDisplayName}:(R)\"";

    /// <summary>Why a TLS key path from darling.json is not changed, or null when it is a fully qualified path on a drive letter (#5700).
    /// A UNC path would rewrite a remote file's ACL (and the service reads it as the machine account).
    /// A path from the root of the current drive, relative to a drive's current directory, or relative all resolve against a directory this verb cannot know.</summary>
    internal static string? TlsKeyPathProblem(string keyFile)
    {
        var driveLetter = keyFile.Length >= 2 && char.IsAsciiLetter(keyFile[0]) && keyFile[1] == ':';
        if (driveLetter && keyFile.Length >= 3 && keyFile[2] is '\\' or '/' && Path.IsPathFullyQualified(keyFile))
        {
            return null;
        }

        const string Advice = " Use a full path that starts with a drive letter in darling.json, then re-run.";
        if (keyFile.StartsWith('\\') || keyFile.StartsWith('/'))
        {
            return "a network path or a path from the root of the current drive, which this verb does not change." + Advice;
        }

        if (driveLetter)
        {
            return "a path relative to a drive's current directory, which the service resolves from its own working directory, so this verb did not guess." + Advice;
        }

        return "a relative path, which the service resolves from its own working directory, so this verb did not guess." + Advice;
    }

    /// <summary>The tally <see cref="HardenTlsKeyFiles"/> hands <see cref="HardenFiles"/>: files examined, files readable by ordinary users or whose ACL could not be applied or locks the service out (<c>Exposed</c>),
    /// files that accounts other than SYSTEM, Administrators and the service account may access (<c>OtherAccess</c>), files with an untrusted owner (<c>UntrustedOwner</c>), files refused, and files named but not found.
    /// A file ordinary users can read counts only as readable, not also as <c>OtherAccess</c>, but can still be in the owner count. Each needs an administrator's action.</summary>
    internal readonly record struct TlsKeyFileResult(int Examined, int Exposed, int Refused, int Missing, int OtherAccess = 0, int UntrustedOwner = 0);

    /// <summary>The closing lines for the other-access and untrusted-owner counts of <paramref name="tls"/>, each in its
    /// own words, shared by <see cref="HardenFiles"/> and <see cref="HardenTlsKeyFilesOnly(string?, TextWriter, TextWriter)"/>.</summary>
    internal static IEnumerable<string> TlsKeyFileAccessCountLines(TlsKeyFileResult tls)
    {
        if (tls.OtherAccess > 0)
        {
            yield return $"{tls.OtherAccess} of {CountText.Plural(tls.Examined, "TLS key file")} {(tls.OtherAccess == 1 ? "is" : "are")} open to accounts other than SYSTEM, Administrators and the service account (see the lines above for who).";
        }

        if (tls.UntrustedOwner > 0)
        {
            yield return $"{tls.UntrustedOwner} of {CountText.Plural(tls.Examined, "TLS key file")} {(tls.UntrustedOwner == 1 ? "has" : "have")} an owner who is not SYSTEM, Administrators or the service account, so the owner can change who may read them.";
        }
    }

    /// <summary>The TLS key-file step of <see cref="HardenFiles"/> (#5700): one report line per private-key file darling.json names.
    /// A key inside <paramref name="installRoot"/> is changed through a handle to the checked file (<see cref="DarlingFileSecurity.HardenKeyFileWithoutFollowingLinks"/>).
    /// A key outside it is never changed (an ACL set by path follows junctions): the line says whether ordinary users can read it and gives the <c>icacls</c> line.
    /// A missing file is reported. A line that is not SECURED goes to <paramref name="problems"/>.</summary>
    [SupportedOSPlatform("windows")]
    internal static TlsKeyFileResult HardenTlsKeyFiles(DarlingConfig config, string installRoot, TextWriter output, TextWriter problems, string? configFile = null)
    {
        var examined = 0;
        var exposed = 0;
        var otherAccess = 0;
        var untrustedOwner = 0;
        var refused = 0;
        var missing = 0;
        var notKeyFiles = configFile is null ? new List<NotKeyTarget>() : NotKeyTargets(config, configFile);
        foreach (var entry in TlsKeyFilesNamed(config))
        {
            var (keyFile, _, kind) = entry;
            var what = entry.What;
            if (TlsKeyPathProblem(keyFile) is { } problem)
            {
                problems.WriteLine($"  SKIPPED  {keyFile} ({what}): {problem}");
                continue;
            }

            /* A colon after the drive letter's names an alternate data stream: a handle to one answers for its host file,
               so the ACL would land on a file the setting does not name. */
            if (keyFile.IndexOf(':', 2) >= 0)
            {
                problems.WriteLine($"  REFUSED  {keyFile} ({what}): names an alternate data stream, not a file, so nothing was changed. Name the key file itself in darling.json and re-run.");
                examined++;
                refused++;
                continue;
            }

            string full;
            try
            {
                full = Path.GetFullPath(keyFile);
            }
            catch (Exception ex) when (ex is ArgumentException or NotSupportedException or PathTooLongException)
            {
                problems.WriteLine($"  SKIPPED  {keyFile} ({what}): not a valid path ({OneLine(ex.Message)}).");
                continue;
            }

            if (notKeyFiles.FirstOrDefault(target => target.Names(full)) is { Path: not null } notKey)
            {
                problems.WriteLine($"  REFUSED  {full} ({what}): it is {notKey.What}, which has its own access rule and is not a key file, so nothing was changed. Name the key file in darling.json and re-run.");
                examined++;
                refused++;
                continue;
            }

            if (!File.Exists(full))
            {
                problems.WriteLine($"  MISSING  {full} ({what}): not found, so no ACL was applied. Once it is in place, run: {TlsKeyFileIcaclsLine(full)}");
                missing++;
                continue;
            }

            examined++;
            if (!IsBelow(installRoot, full))
            {
                var readable = DarlingFileSecurity.IsReadableByOrdinaryUsers(full);
                var others = DarlingFileSecurity.AccessBeyondTrusted(full);
                var ownerTrusted = DarlingFileSecurity.IsTrustedOwner(full);
                if (!readable && others is null && ownerTrusted && DarlingFileSecurity.GrantsHardenedAccount(full))
                {
                    /* #8923: nobody beyond SYSTEM, Administrators and the service account holds any entry, inherited ones included
                       (both reads go by SID and count inherited rules), the owner is one of the three, and the service account can read it. There is nothing to
                       fix, so this is a status line the installers print as plain output, not a warning. */
                    output.WriteLine($"  SECURED  {full} ({what}): only SYSTEM, Administrators and the service account have access to it (outside the install folder, so it was not changed)");
                    continue;
                }

                var note = readable ? "ordinary users can read it" : "ordinary users cannot read it";
                if (others is not null)
                {
                    note += $"; other accounts are allowed access to it: {others}";
                }

                if (!ownerTrusted)
                {
                    note += $"; its owner is not SYSTEM, Administrators or the service account{DarlingFileSecurity.DescribeOwnerAndExposure(full)}";
                }

                problems.WriteLine(
                    $"  NOT CHANGED (outside the install folder)  {full} ({what}): {note}" +
                    $". To restrict it to SYSTEM, Administrators and the service account, run from an elevated prompt: {TlsKeyFileIcaclsLine(full)}" +
                    (ownerTrusted ? string.Empty : $" and then make Administrators the owner: takeown /a /f \"{full}\""));
                if (readable)
                {
                    exposed++;
                }

                if (others is not null && !readable)
                {
                    otherAccess++;
                }

                if (!ownerTrusted)
                {
                    untrustedOwner++;
                }

                continue;
            }

            try
            {
                /* The leaf and every folder on the path up to the install folder are checked for a junction or symbolic
                   link, and the change itself checks the handle again (final path, reparse bit, one name). */
                var refusal = ReparsePointOnPath(installRoot, full)
                    ?? DarlingFileSecurity.HardenKeyFileWithoutFollowingLinks(full, installRoot, kind);
                if (refusal is not null)
                {
                    /* A file that is not what its setting says is refused by what it holds, not by a link on its path. */
                    var byContent = refusal.Contains(DarlingFileSecurity.NotAKeyFileReason, StringComparison.Ordinal)
                        || refusal.Contains(DarlingFileSecurity.NotAPasswordFileReason, StringComparison.Ordinal);
                    var hardLink = refusal.Contains(" is a hard link: ", StringComparison.Ordinal);
                    problems.WriteLine(byContent
                        ? $"  REFUSED  {full} ({what}): {OneLine(refusal)}, so nothing was changed. Name the right file in darling.json and re-run."
                        : hardLink
                            ? $"  REFUSED  {full} ({what}): {OneLine(refusal)}. Nothing was changed. Remove the other name(s) and re-run."
                            : $"  REFUSED  {full} ({what}): {OneLine(refusal)}, so nothing was changed through it. Remove it and re-run.");
                    refused++;
                    continue;
                }
            }
            catch (Exception ex)
            {
                problems.WriteLine($"  FAILED   {full} ({what}): {OneLine(ex.Message)}");
                exposed++;
                continue;
            }

            /* The claim is the re-read, not the call that returned without throwing. */
            if (TlsKeyFileUnsecured(full, what) is { } unsecured)
            {
                problems.WriteLine(unsecured);
                if (unsecured.StartsWith("  OTHER ACCESS", StringComparison.Ordinal))
                {
                    otherAccess++;
                }
                else if (unsecured.StartsWith("  UNTRUSTED OWNER", StringComparison.Ordinal))
                {
                    untrustedOwner++;
                }
                else
                {
                    exposed++;
                }
            }
            else
            {
                output.WriteLine($"  SECURED  {full} ({what})");
            }
        }

        return new TlsKeyFileResult(examined, exposed, refused, missing, otherAccess, untrustedOwner);
    }

    /// <summary>A file or folder <see cref="HardenFiles"/> hardens under a rule of its own, which a TLS key setting must not
    /// be pointed at: <see cref="Names"/> is true for the path itself and, for a folder, for anything below it.</summary>
    internal readonly record struct NotKeyTarget(string Path, bool IsFolder, string What)
    {
        internal bool Names(string full) =>
            string.Equals(System.IO.Path.TrimEndingDirectorySeparator(Path), System.IO.Path.TrimEndingDirectorySeparator(full), StringComparison.OrdinalIgnoreCase)
            || (IsFolder && IsBelow(Path, full));
    }

    /// <summary>What a TLS key setting may not name (#5700): the config file the verb loaded, its backups, the store's files (credentials and TLS key), the log-hash key and its folder.
    /// The store's own folder is not listed. A setting that named any of these would give it the key ACL instead of its own rules in <see cref="HardenFiles"/>.</summary>
    [SupportedOSPlatform("windows")]
    internal static List<NotKeyTarget> NotKeyTargets(DarlingConfig config, string configFile)
    {
        string dataDirectory;
        string? keyDirectory;
        try
        {
            dataDirectory = DarlingManagedPostgres.ResolveDataDirectory(config.Postgres);
            keyDirectory = DarlingLogHashKeyFile.DirectoryFor(config, configFile);
        }
        catch (Exception ex) when (ex is ArgumentException or InvalidOperationException or NotSupportedException or IOException)
        {
            dataDirectory = Path.Combine(
                Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData), "PerformanceMonitorDarling", "pg");
            keyDirectory = null;
        }

        return HardenTargets(configFile, dataDirectory, keyDirectory)
            .Where(target => !target.IsDirectory || target.What == "the log-hash key directory")
            .Select(target => new NotKeyTarget(Path.GetFullPath(target.Path), target.IsDirectory, target.What))
            .ToList();
    }

    /// <summary>The report line for a TLS key file not in the state <see cref="HardenTlsKeyFiles"/> leaves, or null when it is (SECURED): not readable by ordinary users,
    /// readable by the service account, every Allow entry SYSTEM, Administrators or the service account (an allowlist, so a named user or domain group does not pass),
    /// and the owner one of the three (an owner can always change who may read the file).</summary>
    [SupportedOSPlatform("windows")]
    internal static string? TlsKeyFileUnsecured(string full, string what)
    {
        if (DarlingFileSecurity.IsReadableByOrdinaryUsers(full))
        {
            return $"  STILL READABLE  {full} ({what})";
        }

        if (!DarlingFileSecurity.GrantsHardenedAccount(full))
        {
            return $"  LOCKED OUT  {full} ({what}): secured, but {DarlingFileSecurity.ServiceAccountDisplayName} cannot read it, so the service would fail on its next start. Grant that account read and re-run.";
        }

        if (DarlingFileSecurity.AccessBeyondTrusted(full) is { } others)
        {
            return $"  OTHER ACCESS  {full} ({what}): other accounts are allowed access to it: {others}. Run from an elevated prompt: {TlsKeyFileIcaclsLine(full)}";
        }

        if (!DarlingFileSecurity.IsTrustedOwner(full))
        {
            return $"  UNTRUSTED OWNER  {full} ({what}): its owner is not SYSTEM, Administrators or the service account{DarlingFileSecurity.DescribeOwnerAndExposure(full)}, so the owner can change who may read it. Run from an elevated prompt: takeown /a /f \"{full}\"";
        }

        return null;
    }

    private static string OneLine(string text) => text.ReplaceLineEndings(" ");

    /// <summary>Only the TLS key-file step of <see cref="HardenFiles"/>, for the install and upgrade scripts (<c>--harden-files --tls-key-files-only</c>, not in the help text).
    /// One line per file on standard output. The exit code is 0 whenever the step ran, whatever it reported per file, and 2 only when it could not run:
    /// not elevated, no darling.json that loads, or no registered service account to grant the read to.</summary>
    [SupportedOSPlatform("windows")]
    public static int HardenTlsKeyFilesOnly(string? configPath, TextWriter output, TextWriter error) =>
        HardenTlsKeyFilesOnly(configPath, output, error, IsElevated(), DarlingFileSecurity.RegisteredServiceAccount(ServiceName));

    [SupportedOSPlatform("windows")]
    internal static int HardenTlsKeyFilesOnly(
        string? configPath, TextWriter output, TextWriter error, bool elevated, SecurityIdentifier? serviceAccount, Func<string, string?>? environment = null)
    {
        if (!elevated)
        {
            error.WriteLine("The TLS key file step needs an elevated prompt (Run as administrator).");
            return 2;
        }

        environment ??= Environment.GetEnvironmentVariable;
        var resolvedConfig = DarlingConfig.ResolveConfigPath(configPath, environment);
        WriteConfigSource(output, configPath, resolvedConfig, environment);
        DarlingConfig config;
        try
        {
            config = DarlingConfig.Load(resolvedConfig);
        }
        catch (Exception ex)
        {
            error.WriteLine($"The TLS key file step could not load {resolvedConfig}: {OneLine(ex.Message)}");
            return 2;
        }

        if (serviceAccount is null)
        {
            error.WriteLine($"The TLS key file step needs the '{ServiceName}' service to be registered, so it knows which account reads the key. Install the service first.");
            return 2;
        }

        DarlingFileSecurity.HardenForAccount(serviceAccount);
        if (TlsKeyFilesNamed(config).Count == 0)
        {
            output.WriteLine("No TLS key files are named in darling.json.");
            return 0;
        }

        var installRoot = Path.GetDirectoryName(Path.GetFullPath(resolvedConfig)) ?? AppContext.BaseDirectory;
        var tls = HardenTlsKeyFiles(config, installRoot, output, output, resolvedConfig);

        /* The exit code is 0 whenever the step ran (the scripts read a nonzero code as "could not run"); the counts that
           need an administrator are in the closing lines. */
        if (tls.Exposed > 0)
        {
            output.WriteLine($"{tls.Exposed} of {CountText.Plural(tls.Examined, "TLS key file")} {(tls.Exposed == 1 ? "is" : "are")} STILL readable by ordinary users or could not be secured.");
        }

        foreach (var line in TlsKeyFileAccessCountLines(tls))
        {
            output.WriteLine(line);
        }

        return 0;
    }

    /// <summary>The files and folders <see cref="HardenFiles"/> hardens that are not TLS key files (#5700): the live config, its backups, the store's folder and credentials,
    /// the store's own TLS key and the log-hash key. Built from the loaded config's data and key folders, or the documented default store location when the config did not load.</summary>
    [SupportedOSPlatform("windows")]
    internal static List<HardenTarget> HardenTargets(string resolvedConfig, string dataDirectory, string? keyDirectory)
    {
        var storeRoot = Path.GetDirectoryName(Path.GetFullPath(dataDirectory));
        var targets = new List<HardenTarget>
        {
            /* Operator-group read (the local group DarlingFileSecurity.OperatorGroupName, when it exists): the Viewer
               (ViewerSettings.ResolveConfigPath) and the CLI verbs run as the operator and must still read the live
               config. Nothing reads a backup (#1769). */
            new(resolvedConfig, AllowInteractive: true, IsDirectory: false, "the live config"),
        };

        foreach (var backup in ConfigBackupFiles(Path.GetDirectoryName(resolvedConfig), Path.GetFileName(resolvedConfig)))
        {
            targets.Add(new(backup, AllowInteractive: false, IsDirectory: false, "a config backup"));
        }

        if (!string.IsNullOrEmpty(storeRoot))
        {
            /* Operator-group traverse, never list: the operator walks through it to the admin and viewer credentials,
               never to the rest. Mirrors DarlingManagedPostgres' own call, which leaves a drive root alone (#7363): its
               permissions are the whole drive's, and the files beside the data directory are hardened one by one below. */
            if (!DarlingManagedPostgres.IsDriveRoot(storeRoot))
            {
                targets.Add(new(storeRoot, AllowInteractive: true, IsDirectory: true, "the store directory"));
            }

            targets.Add(new(Path.Combine(storeRoot, "pg-credential.dpapi"), false, false, "the store credential"));
            /* The same posture the service applies on every start (DarlingManagedRoles.EnsureProvisionedAsync): the
               admin and viewer credentials are read by the operator's Viewer, the mcp credential only by the service. */
            targets.Add(new(Path.Combine(storeRoot, "pg-admin-credential.dpapi"), AllowInteractive: true, IsDirectory: false, "the admin credential"));
            targets.Add(new(Path.Combine(storeRoot, "pg-viewer-credential.dpapi"), AllowInteractive: true, IsDirectory: false, "the viewer credential"));
            targets.Add(new(Path.Combine(storeRoot, "pg-mcp-credential.dpapi"), AllowInteractive: false, IsDirectory: false, "the mcp credential"));
            targets.Add(new(Path.Combine(storeRoot, "pg-web-credential.dpapi"), AllowInteractive: false, IsDirectory: false, "the web credential"));
            targets.Add(new(Path.Combine(storeRoot, DarlingLogHashKeyFile.WindowsFileName), AllowInteractive: false, IsDirectory: false, "the log-hash key"));
            /* #5700: the store's own TLS key, read only by the service like the mcp credential. Absent until the store
               has TLS on, and then skipped like every other store file that is not there. */
            targets.Add(new(Path.Combine(storeRoot, DarlingManagedPostgres.ServerKeyFileName), AllowInteractive: false, IsDirectory: false, "the store's TLS key"));
            /* #4253/#4280 Low 2: the last major upgrade's pre-upgrade postgresql.auto.conf, which File.Copy does
               not ACL on its own. Kept until the NEXT major upgrade replaces it (DarlingStoreUpgrade.CarryAutoConfAsync). */
            targets.Add(new(Path.Combine(storeRoot, DarlingStoreUpgrade.PreUpgradeAutoConfFileName), false, false, "the pre-upgrade postgresql.auto.conf"));
            /* The same for the last major upgrade's pre-upgrade postgresql.conf, which carries the operator's own
               lines below the darling-managed.conf include (DarlingStoreUpgrade.CarryConfAfterSwapAsync). */
            targets.Add(new(Path.Combine(storeRoot, DarlingStoreUpgrade.PreUpgradeConfFileName), false, false, "the pre-upgrade postgresql.conf"));
        }

        /* #4004: a bring-your-own service keeps its log-hash key in darling-keys beside darling.json, a directory the
           service creates with no INTERACTIVE access at all, so it gets none here either. Only when darling-keys IS
           this install's key directory (#4004 review): on a managed install it never exists legitimately, and the
           config's folder can let any local user create one, as a junction to anything. */
        var configDirectory = Path.GetDirectoryName(Path.GetFullPath(resolvedConfig)) ?? AppContext.BaseDirectory;
        if (keyDirectory is not null
            && string.Equals(
                Path.GetFullPath(keyDirectory), Path.Combine(configDirectory, DarlingLogHashKeyFile.BringYourOwnDirectoryName),
                StringComparison.OrdinalIgnoreCase))
        {
            targets.Add(new(keyDirectory, AllowInteractive: false, IsDirectory: true, "the log-hash key directory"));
            targets.Add(new(Path.Combine(keyDirectory, DarlingLogHashKeyFile.WindowsFileName), AllowInteractive: false, IsDirectory: false, "the log-hash key"));
        }

        return targets;
    }

    /// <summary>Re-applies the secret-file ACLs, elevated (#2352), for installs registered by hand (the README's <c>sc create</c> path).
    /// The service detects a wrong DACL (<see cref="DarlingFileSecurity.IsReadableByOrdinaryUsers"/>) but a virtual service account cannot take ownership to fix one.
    /// Every target is re-read and reported SECURED or STILL READABLE, exit 1 if any is exposed (see <see cref="ConfirmExportedSecretIsProtected"/>). Idempotent, missing targets skipped.</summary>
    [SupportedOSPlatform("windows")]
    public static int HardenFiles(string? configPath, TextWriter output, TextWriter error, Func<string, string?>? environment = null)
    {
        environment ??= Environment.GetEnvironmentVariable;
        var resolvedConfig = DarlingConfig.ResolveConfigPath(configPath, environment);
        WriteConfigSource(output, configPath, resolvedConfig, environment);

        /* The managed store's directory is derived from config when it loads, but this verb has to work when
           darling.json is exactly what is unreadable — that is the failure it exists to repair. So a config that
           will not load is a warning, not a stop: the config file itself is still hardened, and the store
           targets fall back to the documented default location. */
        string? dataDirectory = null;
        string? keyDirectory = null;
        DarlingConfig? loadedConfig = null;
        try
        {
            var config = DarlingConfig.Load(resolvedConfig);
            loadedConfig = config;
            dataDirectory = DarlingManagedPostgres.ResolveDataDirectory(config.Postgres);
            keyDirectory = DarlingLogHashKeyFile.DirectoryFor(config, resolvedConfig);
        }
        catch (Exception ex)
        {
            output.WriteLine($"NOTE: could not load {resolvedConfig} ({ex.Message}).");
            output.WriteLine("      Continuing with the documented default store location — hardening darling.json");
            output.WriteLine("      is very often what makes it loadable again.");
            dataDirectory = Path.Combine(
                Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData),
                "PerformanceMonitorDarling", "pg");
        }

        var targets = HardenTargets(resolvedConfig, dataDirectory, keyDirectory);
        var configDirectory = Path.GetDirectoryName(Path.GetFullPath(resolvedConfig)) ?? AppContext.BaseDirectory;
        if (Path.GetDirectoryName(Path.GetFullPath(dataDirectory)) is { Length: > 0 } driveRootCandidate
            && DarlingManagedPostgres.IsDriveRoot(driveRootCandidate))
        {
            output.WriteLine(
                $"NOTE: the store directory {driveRootCandidate} is a drive root, so its permissions were not changed: they are the whole drive's. " +
                "The credential files beside the data directory are hardened one by one below. " +
                DarlingManagedPostgres.DriveRootMoveText(driveRootCandidate, dataDirectory));
            output.WriteLine();
        }

        /* #2371: harden for the account the SERVICE runs as, not for whoever is running THIS. The verb is
           documented to be run elevated and exists because the service cannot re-ACL a file it does not own,
           so the caller is never the service — and resolving from the caller granted the operator and stripped
           the service, leaving an install that worked until its next restart. Falls back to the caller when
           the service is not registered (a console run, or hardening a tree before install), which is the only
           case where those two are legitimately the same account. */
        var registered = DarlingFileSecurity.RegisteredServiceAccount(ServiceName);
        if (registered is not null)
        {
            DarlingFileSecurity.HardenForAccount(registered);
        }

        output.WriteLine($"Hardening for service account: {DarlingFileSecurity.ServiceAccountDisplayName}");
        if (registered is null)
        {
            output.WriteLine(
                $"  (the '{ServiceName}' service is not registered on this machine, so this is the account " +
                "you are running as - install the service first if you expected its own account here)");
        }

        output.WriteLine();

        var exposed = 0;
        var touched = 0;
        var refused = 0;

        foreach (var target in targets)
        {
            var exists = target.IsDirectory ? Directory.Exists(target.Path) : File.Exists(target.Path);
            if (!exists)
            {
                continue;
            }

            touched++;

            /* #4004 review: an ACL set by path follows every junction and symbolic link on it, so one planted in the
               config's folder would have this elevated run rewrite whatever it points at. */
            if (ReparsePointOnPath(configDirectory, target.Path) is { } link)
            {
                error.WriteLine($"  REFUSED  {target.Path} ({target.What}): {link}, so nothing was changed through it. Remove it and re-run.");
                refused++;
                continue;
            }

            try
            {
                if (IsBelow(configDirectory, target.Path))
                {
                    /* Through a handle to exactly the checked object, so a link swapped in after the check above is
                       not followed either. A directory's AllowInteractive is traverse, never read. */
                    if (DarlingFileSecurity.HardenWithoutFollowingLinks(target.Path, target.IsDirectory, target.AllowInteractive, configDirectory) is { } swapped)
                    {
                        error.WriteLine($"  REFUSED  {target.Path} ({target.What}): {swapped}, so nothing was changed through it. Remove it and re-run.");
                        refused++;
                        continue;
                    }
                }
                else if (target.IsDirectory)
                {
                    /* A directory's AllowInteractive is traverse, never read (the store directory's, above); a
                       directory the service keeps from the operator entirely (darling-keys) keeps even that. */
                    DarlingFileSecurity.HardenDirectory(target.Path, allowInteractiveTraverse: target.AllowInteractive);
                }
                else
                {
                    DarlingFileSecurity.HardenFile(target.Path, target.AllowInteractive);
                }
            }
            catch (Exception ex)
            {
                error.WriteLine($"  FAILED   {target.Path} ({target.What}): {ex.Message}");
                error.WriteLine($"           {DarlingFileSecurity.DescribeOwnerAndExposure(target.Path)}");
                exposed++;
                continue;
            }

            /* The claim is the re-read, not the call that returned without throwing. */
            if (DarlingFileSecurity.IsReadableByOrdinaryUsers(target.Path))
            {
                error.WriteLine($"  STILL READABLE  {target.Path} ({target.What})");
                error.WriteLine($"           {DarlingFileSecurity.DescribeOwnerAndExposure(target.Path)}");
                exposed++;
            }
            else if (!DarlingFileSecurity.GrantsHardenedAccount(target.Path))
            {
                /* #2371: private is only half of correct. An ACL that excludes ordinary users but also excludes
                   the service is a locked-out install, and it reports as SECURED under the readability check
                   alone — then fails on the next start, far enough away that nobody connects the two. */
                error.WriteLine($"  LOCKED OUT  {target.Path} ({target.What})");
                error.WriteLine(
                    $"           secured, but {DarlingFileSecurity.ServiceAccountDisplayName} cannot read it - " +
                    "the service would fail on its next start. Grant that account and re-run.");
                exposed++;
            }
            else
            {
                output.WriteLine($"  SECURED  {target.Path} ({target.What})");
            }
        }

        /* #5700: the TLS private-key files darling.json names. */
        var tlsExamined = 0;
        var tlsResult = default(TlsKeyFileResult);
        if (loadedConfig is null)
        {
            error.WriteLine("The TLS key files named in darling.json were not checked, because darling.json did not load. Fix it and re-run --harden-files.");
        }
        else
        {
            var tls = HardenTlsKeyFiles(loadedConfig, configDirectory, output, error, resolvedConfig);
            tlsExamined = tls.Examined;
            touched += tls.Examined;
            exposed += tls.Exposed;
            tlsResult = tls;
            refused += tls.Refused;
            if (tls.Missing > 0)
            {
                error.WriteLine($"{CountText.Plural(tls.Missing, "TLS key file")} named in darling.json {(tls.Missing == 1 ? "was" : "were")} not found.");
            }
        }

        output.WriteLine();

        if (touched == 0)
        {
            error.WriteLine("Nothing to harden: no config and no store files were found at the expected paths.");
            error.WriteLine($"Looked for the config at {resolvedConfig}. Pass an explicit path as the second argument.");
            return 1;
        }

        if (refused > 0)
        {
            error.WriteLine($"{refused} of {CountText.Plural(touched, "item")} {(refused == 1 ? "was" : "were")} REFUSED: a junction or symbolic link is on the path, or the file has another name (a hard link), and nothing is changed through one.");
        }

        if (exposed > 0)
        {
            error.WriteLine($"{exposed} of {CountText.Plural(touched, "item")} {(exposed == 1 ? "is" : "are")} STILL readable by ordinary users.");
            error.WriteLine("Run this from an ELEVATED prompt. If it was already elevated, the owner is the");
            error.WriteLine("problem: ownership carries WRITE_DAC, so take ownership first, then re-run.");
        }

        /* Each count needs an administrator's action, so each ends the run with exit 1. */
        foreach (var line in TlsKeyFileAccessCountLines(tlsResult))
        {
            error.WriteLine(line);
        }

        if (exposed > 0 || tlsResult.OtherAccess > 0 || tlsResult.UntrustedOwner > 0 || refused > 0)
        {
            return 1;
        }

        /* The service re-asserts the store and config ACLs at every start; it only warns about a TLS key file, and a
           renewed certificate arrives with the folder's ACL. */
        output.WriteLine(tlsExamined == 0
            ? $"All {CountText.Plural(touched, "item")} secured. The service re-asserts these ACLs at every start."
            : touched == tlsExamined
                ? $"All {CountText.Plural(touched, "item")} secured. Re-run --harden-files after replacing a TLS key file."
                : $"All {CountText.Plural(touched, "item")} secured. The service re-asserts the ACLs of the {CountText.Plural(touched - tlsExamined, "item")} that {(touched - tlsExamined == 1 ? "is not a TLS key file" : "are not TLS key files")} at every start. Re-run --harden-files after replacing a TLS key file.");
        return 0;
    }

    /// <summary>Why <paramref name="target"/> must not be hardened by path: the first junction or symbolic link (any reparse point) on its path below <paramref name="configDirectory"/>,
    /// the target itself included, or a component that could not be checked for one. Null when there is none (#4004).
    /// An ACL set by path follows every one of them and the config's folder can let any local user create one, so <see cref="HardenFiles"/> refuses such a target.
    /// A target outside that folder (the store's) is checked itself.</summary>
    internal static string? ReparsePointOnPath(string configDirectory, string target)
    {
        var root = Path.TrimEndingDirectorySeparator(Path.GetFullPath(configDirectory));
        var path = Path.TrimEndingDirectorySeparator(Path.GetFullPath(target));
        var inside = IsBelow(root, path);

        for (var current = path; current is not null; current = Path.GetDirectoryName(current))
        {
            if (inside && current.Length <= root.Length)
            {
                break;
            }

            try
            {
                if ((File.GetAttributes(current) & FileAttributes.ReparsePoint) != 0)
                {
                    return $"{current} is a junction or symbolic link";
                }
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                /* Fail closed: a path that cannot be checked is not known to be free of one. */
                return $"{current} could not be checked for a junction or symbolic link ({ex.Message})";
            }

            if (!inside)
            {
                break;
            }
        }

        return null;
    }

    /// <summary>Whether <paramref name="path"/> is strictly below <paramref name="directory"/>, a volume root included
    /// (<see cref="DarlingPathContainment.IsStrictlyBelow"/>, #4004 review, round 3).</summary>
    internal static bool IsBelow(string directory, string path) => DarlingPathContainment.IsStrictlyBelow(directory, path);

    /// <summary>The backups of the config file named <paramref name="configFileName"/> in <paramref name="directory"/>
    /// (#5649): the files that start with that file's own name plus <c>.bak-</c> (<c>prod.json.bak-x</c> for
    /// <c>prod.json</c>), which is what the config verbs write and what the service's start-up hardening takes, not the
    /// default config's backups. The directory listing's pattern only narrows the list; the ordinal name test decides.</summary>
    internal static IEnumerable<string> ConfigBackupFiles(string? directory, string configFileName) =>
        SafeEnumerate(directory, configFileName + DarlingConfigBackup.GlobSuffix)
            .Where(file => DarlingConfigBackup.IsBackupName(configFileName, Path.GetFileName(file)));

    /// <summary>Directory enumeration that treats an unreadable or missing folder as empty — this verb runs
    /// precisely when permissions are broken, so a throw here would defeat its purpose.</summary>
    private static IEnumerable<string> SafeEnumerate(string? directory, string pattern)
    {
        if (string.IsNullOrEmpty(directory) || !Directory.Exists(directory))
        {
            return Array.Empty<string>();
        }

        try
        {
            return Directory.EnumerateFiles(directory, pattern, DarlingConfigBackup.ListingOptions).ToList();
        }
        catch (Exception)
        {
            return Array.Empty<string>();
        }
    }
}
