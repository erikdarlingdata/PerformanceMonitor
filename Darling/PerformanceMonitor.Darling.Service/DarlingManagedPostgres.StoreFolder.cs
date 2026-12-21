/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using WindowsVacuumTick = PerformanceMonitor.Common.WindowsVacuumTick;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingManagedPostgres
{
    [SupportedOSPlatform("windows")]
    private string ReadStoredPassword()
    {
        if (!File.Exists(_credentialPath))
        {
            throw new InvalidOperationException(
                $"The managed Postgres data directory {_dataDirectory} is initialized but its credential file " +
                $"{_credentialPath} is missing, so the service cannot authenticate. Restore the file from backup, " +
                "or stop the service and move/delete the data directory to re-initialize (destroys collected history), " +
                "or switch to unmanaged mode (postgres.connectionString) against a server you manage.");
        }

        /* Pre-plant guard: never trust a superuser credential file owned by an arbitrary local user
           (SYSTEM / Administrators / the service account only). A file someone else owns may have been
           planted to feed the service a password they know — refuse rather than authenticate with it.

           Two very different causes share this symptom, and the benign one is the common one: after an
           operator re-homes the service to a domain account or gMSA (#1823), the file is still owned by
           the PREVIOUS service account — the runbook's icacls grants change permissions, never ownership.
           The message leads with that case and its runnable fix (ownership to Administrators, which stays
           trusted across any future account change), because the field report behind it read "tampered
           with or pre-planted" and reached for re-initializing a healthy store. The service cannot fix
           this itself: taking ownership needs a privilege a service account is not granted. */
        if (CredentialOwnerRefusal(_credentialPath) is { } refusal)
        {
            throw new InvalidOperationException(refusal);
        }

        return DarlingSecrets.Unprotect(File.ReadAllText(_credentialPath).Trim());
    }

    /// <summary>Why the superuser credential file must not be read, or null when its owner is one the service trusts:
    /// the store's list (SYSTEM, Administrators, TrustedInstaller, the account the service runs as and the service's own
    /// service SID), through the same helper.</summary>
    [SupportedOSPlatform("windows")]
    internal static string? CredentialOwnerRefusal(string credentialPath)
    {
        if (DarlingFileSecurity.IsTrustedStoreOwner(credentialPath))
        {
            return null;
        }

        return
            $"The managed Postgres credential file {credentialPath} is not owned by SYSTEM, Administrators, TrustedInstaller, the " +
            $"service account or the service's own account{DarlingFileSecurity.DescribeOwnerAndExposure(credentialPath)}. If you changed the " +
            "service's Log On account twice, that is the previous service account still owning the file — from an ELEVATED " +
            $"prompt run   takeown /f \"{credentialPath}\" /a   then   " +
            $"icacls \"{credentialPath}\" /grant \"{DarlingFileSecurity.ServiceAccountDisplayName}:(F)\"   and start " +
            "the service again. If you did NOT change the service account, treat the file as tampered with or " +
            "pre-planted: investigate, then restore it from backup or re-initialize the data directory (destroys " +
            "collected history).";
    }

    /// <summary>
    /// Best-effort restrictive ACL on the credential directory (V8 hardening). A failure is logged loud but never bricks the service: the
    /// fresh-install path succeeds because the service account owns the new directory, and the trusted-owner read guard is the complementary
    /// defense.
    /// </summary>
    /// <returns>Whether the ACL was applied; a first start refuses initdb when it was not.</returns>
    [SupportedOSPlatform("windows")]
    private bool TryHardenDirectory(string path, bool viaLink = false)
    {
        try
        {
            if (viaLink)
            {
                /* The real folder a store-folder link points to: opened without following a further link, its ACL read
                   through that handle and written, while the handle is still open, only when it differs (#11674). */
                if (DarlingFileSecurity.HardenDirectoryWithoutFollowingLinksIfDifferent(
                        path, allowInteractive: true, Path.GetDirectoryName(path)!, out var wroteThroughLink) is { } why)
                {
                    throw new InvalidOperationException(why);
                }

                _storeFolderLockWrote = wroteThroughLink;
                return true;
            }

            _storeFolderLockWrote = DarlingFileSecurity.HardenDirectoryIfDifferent(path, allowInteractiveTraverse: true);
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, 
                "Could not restrict the ACL on {Path}{Detail} ({Message}). The DPAPI credential files it holds may be " +
                "readable by other local users. If the owner is not this service, the re-ACL can never succeed — it " +
                "needs ownership or FullControl — so restarting will not clear this; grant the service account " +
                "FullControl or make it the owner (SYSTEM/Administrators/the service account only).",
                path, DarlingFileSecurity.DescribeOwnerAndExposure(path), ex.Message);
            return false;
        }
    }

    /// <summary>
    /// Why a first initdb must not run under <paramref name="storeFolder"/>, or null when it may. The data directory initdb creates inherits
    /// this folder's ACL and holds query text, plans and every monitored server's encrypted password. An ordinary user can create and own a
    /// folder under ProgramData before the service starts, and the service cannot re-ACL what it does not own. Only a fresh cluster is
    /// judged: refusing an existing store would stop collection without protecting anything.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static string? StoreFolderProblem(string storeFolder, bool lockedDown)
    {
        if (IsDriveRoot(storeFolder))
        {
            return "it is a drive root, whose permissions are the whole drive's and are never changed by the service";
        }

        if (IsLink(storeFolder))
        {
            return "it is a link (a junction or symbolic link) to another folder";
        }

        if (!lockedDown)
        {
            return "its permissions could not be restricted";
        }

        if (!DarlingFileSecurity.IsTrustedStoreOwner(storeFolder))
        {
            return "it is not owned by SYSTEM, Administrators, TrustedInstaller, the service account or the service's own account";
        }

        if (DarlingFileSecurity.IsReadableByOrdinaryUsers(storeFolder))
        {
            return "it is readable by Users, Authenticated Users, Everyone or INTERACTIVE";
        }

        return null;
    }

    /// <summary>Is <paramref name="path"/> a junction or symbolic link? False when it does not exist or cannot be read.</summary>
    internal static bool IsLink(string path)
    {
        try
        {
            return (File.GetAttributes(path) & FileAttributes.ReparsePoint) != 0;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            return false;
        }
    }

    /// <summary>
    /// Settles which folder is the store folder. A real folder is itself. A junction or symbolic link is the real folder it points to, but
    /// only when the link's own owner is trusted (read without following the link), the folder holding the link grants Users, Everyone and
    /// Authenticated Users no right to remove or replace an entry or change permissions, the link points straight at a directory (not
    /// another link, not a drive root) and that directory's owner is trusted. Anything else is refused with the reason. A link store logs one
    /// warning that the supported way to place the store elsewhere is the data directory in <c>darling.json</c>. Every later check and
    /// permission write runs on the returned folder, never on the link.
    /// </summary>
    /// <returns>Null when the store may be used, with <paramref name="effectiveFolder"/> the folder to judge and
    /// restrict; otherwise why not.</returns>
    [SupportedOSPlatform("windows")]
    internal static string? ResolveStoreFolder(string storeFolder, ILogger? logger, out string effectiveFolder)
    {
        effectiveFolder = storeFolder;
        if (!IsLink(storeFolder))
        {
            return null;
        }

        var link = Path.TrimEndingDirectorySeparator(Path.GetFullPath(storeFolder));
        string target;
        try
        {
            var next = new DirectoryInfo(link).ResolveLinkTarget(returnFinalTarget: false);
            if (next is null)
            {
                return $"{link} is a junction or symbolic link whose target could not be read";
            }

            var full = Path.GetFullPath(next.FullName);
            if (IsDriveRoot(full))
            {
                return $"{link} is a junction or symbolic link to a drive root, {full}";
            }

            target = Path.TrimEndingDirectorySeparator(full);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            return $"{link} is a junction or symbolic link whose target could not be read ({ex.Message})";
        }

        if (!DarlingFileSecurity.IsTrustedStoreLinkOwner(link))
        {
            return $"{link} is a junction or symbolic link that is not owned by SYSTEM, Administrators, TrustedInstaller, the service account or the service's own account";
        }

        var parent = Path.GetDirectoryName(link);
        if (parent is null)
        {
            return $"{link} is a junction or symbolic link with no folder above it";
        }

        if (DarlingFileSecurity.EntryChangeByOrdinaryUsers(parent) is { } writers)
        {
            return $"{link} is a junction or symbolic link in {parent}, where it could be replaced by {writers}";
        }

        if (!Directory.Exists(target))
        {
            return $"{link} is a junction or symbolic link to {target}, which is not a directory that exists";
        }

        if (IsLink(target))
        {
            return $"{link} is a junction or symbolic link to {target}, which is itself a link: only one link is followed";
        }

        if (!DarlingFileSecurity.IsTrustedStoreOwner(target))
        {
            return $"{link} is a junction or symbolic link to {target}, which is not owned by SYSTEM, Administrators, TrustedInstaller, the service account or the service's own account{DarlingFileSecurity.DescribeOwnerAndExposure(target)}";
        }

        logger?.LogWarning(
            "The store folder {StoreFolder} is a junction or symbolic link to {Target}. The service uses the folder it points to " +
            "as the store folder and judges and restricts it there. Setting the data directory in darling.json to the real " +
            "folder is the supported way to place the store elsewhere.",
            link, target);
        effectiveFolder = target;
        return null;
    }

    /// <summary>A path under <paramref name="linkFolder"/> as the same path under <paramref name="target"/>; any other path as it is.</summary>
    internal static string RemapIntoTarget(string path, string linkFolder, string target)
    {
        var link = Path.TrimEndingDirectorySeparator(Path.GetFullPath(linkFolder));
        var full = Path.TrimEndingDirectorySeparator(Path.GetFullPath(path));
        return DarlingPathContainment.IsStrictlyBelow(link, full) ? Path.Join(target, full[(link.Length + 1)..]) : path;
    }

    /// <summary><see cref="StoreContentsProblem"/> for a store folder that may be a link: the link is settled first
    /// (<see cref="ResolveStoreFolder"/>) and every path is then judged under the folder it points to.</summary>
    [SupportedOSPlatform("windows")]
    internal static string? StoreContentsProblemThroughLink(
        string storeFolder, string dataDirectory, string serverLogPath, string logFolder,
        ILogger? logger = null, Func<string, bool, string, string?>? tightenItem = null)
    {
        if (ResolveStoreFolder(storeFolder, logger, out var effective) is { } problem)
        {
            return problem;
        }

        if (string.Equals(effective, storeFolder, StringComparison.Ordinal))
        {
            return StoreContentsProblem(storeFolder, dataDirectory, serverLogPath, logFolder, tightenItem);
        }

        return StoreContentsProblem(
            effective,
            RemapIntoTarget(dataDirectory, storeFolder, effective),
            RemapIntoTarget(serverLogPath, storeFolder, effective),
            RemapIntoTarget(logFolder, storeFolder, effective),
            tightenItem);
    }

    /// <summary>The fresh-cluster gate on <see cref="StoreFolderProblem"/>: a startup error that names the folder and
    /// the fix. The worker logs it critical and exits, like every other failure of the managed start.</summary>
    [SupportedOSPlatform("windows")]
    internal static void RefuseInitdbOnUnlockedStoreFolder(string storeFolder, bool lockedDown, string dataDirectory)
    {
        if (StoreFolderProblem(storeFolder, lockedDown) is not { } reason)
        {
            return;
        }

        if (IsDriveRoot(storeFolder))
        {
            /* takeown and icacls on a drive root would change the whole drive, so the usual fix below is the wrong one. */
            throw new InvalidOperationException(
                $"Refusing to initialize a new store at {dataDirectory}: its store folder, {storeFolder}, is a drive root. " +
                "The service locks the folder that holds the data directory and its credential files, and on a drive root " +
                "that would change the permissions of every file and folder on the drive, so it never does. " +
                DriveRootMoveText(storeFolder, dataDirectory));
        }

        if (IsLink(storeFolder))
        {
            /* icacls and takeown follow a link, so the usual fix would change the folder the link points to. */
            throw new InvalidOperationException(
                $"Refusing to initialize a new store under {storeFolder}: {reason}. Do not run icacls or takeown on it: " +
                "they would change the folder it points to. From an ELEVATED prompt remove the link itself (rmdir " +
                $"\"{storeFolder}\" removes the link and leaves the folder it points to as it is), then start the " +
                "service again. install-darling.ps1 creates this folder itself.");
        }

        throw new InvalidOperationException(UnlockedStoreFolderRefusal(storeFolder, reason));
    }

    /// <summary>The refusal text for a new store under a folder that is not locked down (#7267): why, the two ways out, and for
    /// keeping the folder the link advice and the four commands.</summary>
    [SupportedOSPlatform("windows")]
    internal static string UnlockedStoreFolderRefusal(string storeFolder, string reason) =>
        $"Refusing to initialize a new store under {storeFolder}: {reason}" +
        $"{DarlingFileSecurity.DescribeOwnerAndExposure(storeFolder)}. A data directory created there would inherit " +
        "that access, and it holds query text, plans and every monitored server's encrypted password. If you did not " +
        "create the folder, find out who did and delete it, then run install-darling.ps1, which creates the folder " +
        "with that owner and ACL before the first start. If you did create it, delete it and run install-darling.ps1 " +
        "the same way, or, to keep the folder, fix the folder and everything under it at once from an ELEVATED " +
        $"prompt (#7267):{StoreRepairInstructions(storeFolder)}{Environment.NewLine}and start the " +
        "service again. Either way the service then checks the data directory, pg.log, server.key and the logs folder " +
        "before it uses them.";

    /// <summary>
    /// The sentence about links followed by <see cref="StoreRepairCommands"/> (#7267). <c>icacls</c> follows a junction or symbolic link into
    /// its target even with <c>/L</c>, which governs only a link named on the command line (a reset with <c>/T /C /L</c> reset the files
    /// inside a junction's target). So every refusal that prints the commands says to take the links out first and make them again after.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static string StoreRepairInstructions(string storeFolder)
    {
        var folder = Path.TrimEndingDirectorySeparator(storeFolder);
        return $"{Environment.NewLine}icacls follows a junction or symbolic link into whatever it points at and changes that too, " +
               $"so list the links under the folder with dir /s /a:l \"{folder}\", remove each one (rmdir \"<link>\" removes " +
               "the link and keeps its target), run these four commands, then make the links again:" +
               StoreRepairCommands(storeFolder);
    }

    /// <summary>
    /// The one command sequence that makes a whole store folder acceptable to <see cref="StoreContentsProblem"/> at once (#7267), one command
    /// per line. The service cannot rewrite an item that Administrators own and that grants it nothing, so one-item advice would make each
    /// start name the next item. The sequence: Administrators own everything, the folder is cleared of its own and inherited access,
    /// protected and granted to SYSTEM, Administrators and the service account, and everything below resets to inherit that. Principals are
    /// SIDs except the service account.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static string StoreRepairCommands(string storeFolder)
    {
        var folder = Path.TrimEndingDirectorySeparator(storeFolder);
        var grants = $"\"*S-1-5-18:(OI)(CI)F\" \"*S-1-5-32-544:(OI)(CI)F\" \"{DarlingFileSecurity.ServiceAccountDisplayName}:(OI)(CI)F\"";
        var newLine = Environment.NewLine + "    ";
        return $"{newLine}icacls \"{folder}\" /setowner \"*S-1-5-32-544\" /T /C /L" +
               $"{newLine}icacls \"{folder}\" /reset /C /L" +
               $"{newLine}icacls \"{folder}\" /inheritance:r /grant {grants}" +
               $"{newLine}icacls \"{folder}\\*\" /reset /T /C /L";
    }

    /// <summary>
    /// Why the managed store must not be initialized or started under <paramref name="storeFolder"/>, or null when it may. Judges what the
    /// service writes into the folder and opens on every start: the data directory, its settings files (<see cref="StoreConfFileNames"/>),
    /// <c>pg.log</c>, <c>server.key</c>, <c>server.crt</c> and the service log folder. Each existing one must not be a junction or link and
    /// must be owned by SYSTEM, Administrators, TrustedInstaller, the service account or this service's own account
    /// (<c>NT SERVICE\&lt;service name&gt;</c>, which still owns files after a Log On change). The data directory's own entries must be owned
    /// the same way, because initdb, pg_ctl and the key writers open these names without asking who made them and PostgreSQL does not check
    /// data directory ownership on Windows. An item that cannot be opened, listed or read is reported, never skipped as empty.
    ///
    /// <para>An item readable by Users, Authenticated Users, Everyone or INTERACTIVE, or a directory writable by anyone beyond the trusted
    /// accounts, is not refused outright. The service owns or can restore it, so it is given the protected ACL through a handle opened without
    /// following links and judged again, and refused only when that fails or the second look still finds the access. Unlike
    /// <see cref="StoreFolderProblem"/> this judges an existing store too.</para>
    /// </summary>
    /// <param name="tightenItem">Gives <paramref name="path"/> (a file or directory under the store folder) the
    /// protected ACL; null on success, otherwise why not. A seam: production uses
    /// <see cref="DarlingFileSecurity.HardenWithoutFollowingLinks"/>.</param>
    [SupportedOSPlatform("windows")]
    internal static string? StoreContentsProblem(
        string storeFolder, string dataDirectory, string serverLogPath, string logFolder,
        Func<string, bool, string, string?>? tightenItem = null)
    {
        tightenItem ??= TightenStoreItem;

        /* The store folder is a real folder: the permissions below are written by path, and a link at it would
           send them, and every judgement of what is inside, to wherever it points. */
        if (IsLink(storeFolder))
        {
            return $"{storeFolder} is a junction or symbolic link";
        }
        var items = new List<(string Path, bool IsDirectory)>
        {
            (dataDirectory, true),
            (serverLogPath, false),
            (Path.Combine(storeFolder, ServerKeyFileName), false),
            (Path.Combine(storeFolder, ServerCertFileName), false),
        };

        /* The settings files the server reads at start are judged like the items above: exposure, then the same tighten.
           The folder-level lock does not push its ACL to the files below on a start that finds it already hardened, so a
           conf file that carries stale inherited access (a restored or moved-in data directory) is repaired here. A file
           that is missing is no problem (a new store before initdb). A link among them is the operator's own relocation,
           judged by its owner in the listing below and never followed. */
        foreach (var name in StoreConfFileNames)
        {
            var confPath = Path.Combine(dataDirectory, name);
            if (!IsLink(confPath))
            {
                items.Add((confPath, false));
            }
        }

        /* The service log folder is judged where it sits in the store folder, which is where the default layout puts it. */
        var logFolderFull = Path.TrimEndingDirectorySeparator(Path.GetFullPath(logFolder));
        if (string.Equals(
                Path.GetDirectoryName(logFolderFull),
                Path.TrimEndingDirectorySeparator(Path.GetFullPath(storeFolder)),
                StringComparison.OrdinalIgnoreCase))
        {
            items.Add((logFolderFull, true));
        }

        var anchor = Path.TrimEndingDirectorySeparator(Path.GetFullPath(storeFolder));
        foreach (var (path, isDirectory) in items)
        {
            if (StoreItemProblem(path, isDirectory, anchor, tightenItem) is { } problem)
            {
                return problem;
            }
        }

        try
        {
            foreach (var entry in Directory.EnumerateFileSystemEntries(dataDirectory))
            {
                /* A data directory's own entries are the ones PostgreSQL reads on start. A link among them is the
                   operator's own relocation (pg_wal, say), so it is allowed when its own owner is trusted; it is never
                   followed, and nothing here changes its permissions or owner. Every other name must not be a link. */
                var entryTrusted = IsLink(entry)
                    ? DarlingFileSecurity.IsTrustedStoreLinkOwner(entry)
                    : DarlingFileSecurity.IsTrustedStoreOwner(entry);
                if (!entryTrusted)
                {
                    return $"{entry} is not owned by SYSTEM, Administrators, TrustedInstaller, the service account or the service's own account{DarlingFileSecurity.DescribeOwnerAndExposure(entry)}";
                }
            }
        }
        catch (DirectoryNotFoundException)
        {
            /* No data directory yet: a first start makes it. */
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return $"{dataDirectory} could not be listed ({ex.Message}), so what is in it is not known";
        }

        return null;
    }

    [SupportedOSPlatform("windows")]
    private static string? StoreItemProblem(string path, bool isDirectory, string anchor, Func<string, bool, string, string?> tightenItem)
    {
        FileAttributes attributes;
        try
        {
            attributes = File.GetAttributes(path);
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            return null;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            return $"{path} could not be read ({ex.Message})";
        }

        if ((attributes & FileAttributes.ReparsePoint) != 0)
        {
            return $"{path} is a junction or symbolic link";
        }

        if (!DarlingFileSecurity.IsTrustedStoreOwner(path))
        {
            return $"{path} is not owned by SYSTEM, Administrators, TrustedInstaller, the service account or the service's own account{DarlingFileSecurity.DescribeOwnerAndExposure(path)}";
        }

        if (StoreItemExposure(path, isDirectory) is not { } exposure)
        {
            return null;
        }

        /* Owned by someone the service trusts, so the service can give it the protected ACL itself. The anchor is the
           store folder, or the folder above the item when it sits elsewhere. */
        var below = DarlingPathContainment.IsStrictlyBelow(anchor, Path.TrimEndingDirectorySeparator(Path.GetFullPath(path)));
        var why = tightenItem(path, isDirectory, below ? anchor : Path.GetDirectoryName(Path.GetFullPath(path))!);
        if (why is not null)
        {
            return $"{exposure}, and its permissions could not be restricted ({why})";
        }

        return StoreItemExposure(path, isDirectory) is { } still
            ? $"{still}, and still is after its permissions were restricted"
            : null;
    }

    /// <summary>How an item the service owns or trusts the owner of is open to other accounts: readable by the
    /// four "anyone on this box" groups, or, for a directory, writable by an account beyond the trusted ones. Null
    /// when it is not.</summary>
    [SupportedOSPlatform("windows")]
    internal static string? StoreItemExposure(string path, bool isDirectory)
    {
        if (DarlingFileSecurity.IsReadableByOrdinaryUsers(path))
        {
            return $"{path} is readable by Users, Authenticated Users, Everyone or INTERACTIVE";
        }

        if (isDirectory && DarlingFileSecurity.StoreWriteAccessBeyondTrusted(path) is { } others)
        {
            return $"{path} can be changed by {others}";
        }

        return null;
    }

    /// <summary>The protected ACL on one store item, through a handle opened without following links, the way
    /// <c>--harden-files</c> applies it. Null on success, otherwise why not.</summary>
    [SupportedOSPlatform("windows")]
    internal static string? TightenStoreItem(string path, bool isDirectory, string anchor)
    {
        try
        {
            return DarlingFileSecurity.HardenWithoutFollowingLinks(path, isDirectory, allowInteractive: false, anchor);
        }
        catch (Exception ex) when (ex is System.ComponentModel.Win32Exception or IOException or UnauthorizedAccessException or InvalidOperationException or ArgumentException)
        {
            return ex.Message;
        }
    }

    /// <summary>The gate on <see cref="StoreContentsProblem"/>, before initdb on a new store and before the server is
    /// started on an existing one: a startup error that names the item and both fixes. The worker logs it critical and
    /// exits, like every other failure of the managed start.</summary>
    [SupportedOSPlatform("windows")]
    private void RefuseUntrustedStoreContents(string storeFolder)
    {
        if (StoreContentsProblemThroughLink(storeFolder, _dataDirectory, _serverLogPath, DarlingFileLoggerProvider.DefaultLogDirectory()) is not { } problem)
        {
            return;
        }

        throw new InvalidOperationException(UntrustedStoreContentsRefusal(storeFolder, problem, _dataDirectory));
    }

    /// <summary>The refusal text for a store item the service cannot tell is its own (#7267): the item, why it matters, and the
    /// link advice with the four commands that fix the whole store folder at once.</summary>
    [SupportedOSPlatform("windows")]
    internal static string UntrustedStoreContentsRefusal(string storeFolder, string problem, string dataDirectory) =>
        $"Refusing to initialize or start the managed store under {storeFolder}: {problem}. The data directory holds query " +
        "text, plans and every monitored server's encrypted password, PostgreSQL does not check who owns its data " +
        "directory on Windows, and the service runs what it finds in these files, so it will not use ones it cannot " +
        "tell are its own. If the item named above is owned by an account that is not SYSTEM, Administrators or " +
        "this service (the previous Log On account of an earlier install, or the account that made the folder by " +
        "hand, say), or it is readable or changeable by other accounts and the service could not restrict it, " +
        "fix the whole store folder at once from an ELEVATED prompt, so the next start does not name another item " +
        $"under it:{StoreRepairInstructions(storeFolder)}{Environment.NewLine}and " +
        "start the service again. If it is a " +
        "link, or another user may have made it first, do not keep it: stop the service, delete the " +
        $"item named above (deleting {dataDirectory} destroys the collected history), and run install-darling.ps1 " +
        "again, which creates the store folder with the right owner and ACL before the first start.";

    /// <summary>
    /// Writes a secret to a file that carries the hardened ACL from its first byte, UTF-8 without a BOM. A leftover from a failed attempt is
    /// removed first, because the create refuses to open an existing file.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static void WriteHardenedText(string path, string text)
    {
        File.Delete(path);
        using var stream = DarlingFileSecurity.CreateHardenedFile(path, allowInteractiveRead: false);
        stream.Write(new System.Text.UTF8Encoding(encoderShouldEmitUTF8Identifier: false).GetBytes(text));
    }

    /// <summary>
    /// Best-effort restrictive ACL on one credential file (see <see cref="TryHardenDirectory"/>). The harden is attempted, then the RESULT is
    /// checked, because these blobs are machine-scoped DPAPI and read access IS the secret.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private void TryHardenCredentialFile(string path, bool allowInteractiveRead)
    {
        try
        {
            DarlingFileSecurity.HardenFile(path, allowInteractiveRead);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, 
                "Could not restrict the ACL on {Path}{Detail} ({Message}). If the owner is not this service, the " +
                "re-ACL can never succeed — it needs ownership or FullControl — so restarting will not clear this; " +
                "grant the service account FullControl or make it the owner.",
                path, DarlingFileSecurity.DescribeOwnerAndExposure(path), ex.Message);
        }

        if (DarlingFileSecurity.IsReadableByOrdinaryUsers(path))
        {
            _logger.LogCritical(
                "{Path} is READABLE by ordinary local users{Detail}. It holds a machine-scoped DPAPI credential, " +
                "which any local process can decrypt — so read access to this file IS the credential. Remove the " +
                "inherited read access.",
                path, DarlingFileSecurity.DescribeOwnerAndExposure(path));
        }
    }

    private static string ParentOf(string dataDirectory)
    {
        var parent = Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(Path.GetFullPath(dataDirectory)));
        if (string.IsNullOrEmpty(parent))
        {
            throw new InvalidOperationException(
                $"postgres.dataDirectory '{dataDirectory}' has no parent directory — use a subdirectory " +
                "(the credential and server log live beside the data directory), not a drive root.");
        }

        return parent;
    }

    /// <summary>
    /// Whether <paramref name="folder"/> is the root of a volume: <c>D:\</c>, a UNC share root (<c>\\server\share</c>, which
    /// <see cref="Path.GetPathRoot(string)"/> returns without the trailing separator) or a volume path (<c>\\?\Volume{...}\</c>). A folder
    /// that mounts a volume, such as <c>C:\mnt\data</c>, is judged by its link in <see cref="ResolveStoreFolder"/>. Pure string work.
    /// </summary>
    internal static bool IsDriveRoot(string folder)
    {
        var full = Path.GetFullPath(folder);
        var root = Path.GetPathRoot(full);
        return !string.IsNullOrEmpty(root)
            && string.Equals(root.TrimEnd('\\', '/'), full.TrimEnd('\\', '/'), StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>What to do about a store whose folder is a drive root, in the words <c>upgrade-darling.ps1</c> uses: move the
    /// data directory and the files beside it into a folder of its own and point <c>postgres.dataDirectory</c> at it.</summary>
    internal static string DriveRootMoveText(string storeFolder, string dataDirectory) =>
        "To use this layout, stop the service, move the data directory and the files beside it (pg.log, server.key, " +
        "server.crt, the logs folder and the pg-*.dpapi credential files) into a folder of its own such as " +
        $"{Path.Join(storeFolder, "Darling")} (the data directory becomes " +
        $"{Path.Join(storeFolder, "Darling", Path.GetFileName(Path.TrimEndingDirectorySeparator(dataDirectory)))}), " +
        "set postgres.dataDirectory in darling.json to the moved data directory, and start the service again.";

    /// <summary>The store folder lock's outcome in the start-steps line when it wrote the folder's ACL.</summary>
    internal const string StoreLockWritten = "written";

    /// <summary>The store folder lock's outcome in the start-steps line when the folder's ACL was already the hardened one.</summary>
    internal const string StoreLockAlreadyHardened = "already hardened";

    /// <summary>The store folder lock's outcome in the start-steps line when the folder was not locked (a drive root, or a lock that failed).</summary>
    internal const string StoreLockNotLocked = "not locked";

    private static long ElapsedMs(ref long stepStart)
    {
        var now = System.Diagnostics.Stopwatch.GetTimestamp();
        var elapsed = (long)System.Diagnostics.Stopwatch.GetElapsedTime(stepStart, now).TotalMilliseconds;
        stepStart = now;
        return elapsed;
    }

    /// <summary>The one Information line the start logs after the install directory report and before the store starts: each
    /// step's time in ms, and whether the store folder lock wrote its ACL (#11674).</summary>
    internal static void LogStartSteps(
        ILogger logger, long runtimeCheckMs, long storeFolderLockMs, string storeFolderLockOutcome, long storeContentsCheckMs,
        long retainedCopySweepMs, long installDirectoryReportMs) =>
        logger.LogInformation(
            "Start steps before the store starts (ms): runtime check {RuntimeCheckMs}, store folder lock {StoreFolderLockMs} ({StoreFolderLockOutcome}), " +
            "store contents check {StoreContentsCheckMs}, retained-copy sweep {RetainedCopySweepMs}, install directory report {InstallDirectoryReportMs}.",
            runtimeCheckMs, storeFolderLockMs, storeFolderLockOutcome, storeContentsCheckMs, retainedCopySweepMs, installDirectoryReportMs);

    /// <summary>
    /// Locks the store folder, except a drive root (#7363): the lock drops inherited access and writes entries every file below inherits, so
    /// on a drive root it would rewrite the whole drive's access on every start. An existing store goes on and logs an error, because the data
    /// directory, pg.log, server.key and each credential file are still restricted one by one at every start, and a major upgrade's new
    /// cluster as soon as initdb has made it (<c>DarlingStoreUpgrade.InitializeNewClusterAsync</c>). A new store under a drive root is refused
    /// before initdb by <see cref="RefuseInitdbOnUnlockedStoreFolder"/>.
    /// </summary>
    /// <param name="harden">Locks one folder (<see cref="TryHardenDirectory"/> in production); never called for a drive root.</param>
    /// <returns>Whether the folder was locked.</returns>
    internal static bool LockStoreFolder(string storeFolder, bool viaLink, string dataDirectory, ILogger logger, Func<string, bool, bool> harden)
    {
        if (!IsDriveRoot(storeFolder))
        {
            return harden(storeFolder, viaLink);
        }

        if (File.Exists(Path.Combine(dataDirectory, "PG_VERSION")))
        {
            logger.LogError(
                "The store folder {StoreFolder} is a drive root, so the service did not lock it: that would change the " +
                "permissions of every file and folder on the drive. The store keeps running. The data directory {DataDirectory}, " +
                "pg.log, server.key and the credential files beside it are checked and restricted at every start, and the new " +
                "cluster of a major upgrade is restricted as soon as initdb has made it, but the drive root itself keeps the " +
                "access it has. {Move}",
                storeFolder, dataDirectory, DriveRootMoveText(storeFolder, dataDirectory));
        }

        return false;
    }
}
