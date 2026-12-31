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
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

internal sealed partial class DarlingStoreUpgrade
{
    /// <summary>The extracted runtime's <c>pg_ctl --version</c> line, or null when it will not report one. A held file throws,
    /// because it says nothing about the runtime and the bootstrap tries again (#14277).</summary>
    private static async Task<string?> ReadRuntimeVersionLineAsync(string binDirectory, CancellationToken cancellationToken)
    {
        try
        {
            var (exitCode, output) = await DarlingManagedPostgres.RunBootstrapToolAsync(
                Path.Combine(binDirectory, "pg_ctl.exe"), "--version", s_toolTimeout, cancellationToken);
            return exitCode == 0 ? output : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !StartupFailureTriage.IsHeldFileOrFullDisk(ex))
        {
            return null;
        }
    }

    /// <summary>
    /// Keeps <see cref="LegacyRuntimeStampFileName"/> holding <see cref="LegacyRuntimePackageHash"/> (#3908) so a rollback to
    /// 3.3 through 3.8 keeps its runtime. Called on every start. Best effort.
    /// </summary>
    internal static void PinLegacyRuntimeStamp(string runtimeRoot, ILogger logger)
    {
        var legacyPath = Path.Combine(runtimeRoot, LegacyRuntimeStampFileName);
        try
        {
            if (!string.Equals(ReadTrimmedOrNull(legacyPath), LegacyRuntimePackageHash, StringComparison.OrdinalIgnoreCase))
            {
                File.WriteAllText(legacyPath, LegacyRuntimePackageHash);
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            logger.LogWarning(
                "Could not pin {Path} ({Message}). Only a rollback to 3.3 through 3.8 depends on it: such a release could swap in a runtime that cannot load this store.",
                legacyPath, ex.Message);
        }
    }

    private void TryWriteStamp(string stampPath, string zipHash)
    {
        try
        {
            File.WriteAllText(stampPath, zipHash);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* An unwritable stamp only costs this probe again next start. */
            _logger.LogWarning("Could not record the runtime stamp at {Path} ({Message}).", stampPath, ex.Message);
        }
    }

    private static string? ReadTrimmedOrNull(string path)
    {
        try
        {
            return File.Exists(path) ? File.ReadAllText(path).Trim() : null;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    internal static void TryDeleteDirectory(string path)
    {
        try
        {
            if (Directory.Exists(path))
            {
                Directory.Delete(path, recursive: true);
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* Best effort — the caller logs the consequence that matters. */
        }
    }

    /// <summary>
    /// Empties <paramref name="path"/> recursively without deleting the folder itself, creating it only if missing (#4052): the
    /// service account cannot add a child to the install root, so delete-then-recreate can fail.
    /// </summary>
    /// <exception cref="UnauthorizedAccessException">The folder does not exist and cannot be created. The installer must pre-create it.</exception>
    internal static void EmptyDirectory(string path)
    {
        if (Directory.Exists(path))
        {
            foreach (var entry in Directory.EnumerateFileSystemEntries(path))
            {
                if (Directory.Exists(entry))
                {
                    Directory.Delete(entry, recursive: true);
                }
                else
                {
                    File.Delete(entry);
                }
            }

            return;
        }

        try
        {
            Directory.CreateDirectory(path);
        }
        catch (UnauthorizedAccessException ex)
        {
            throw new UnauthorizedAccessException(
                $"{path} does not exist and this service account cannot create it under the narrowed install root. Re-run the installer or upgrade script to pre-create it.",
                ex);
        }
    }

    /// <summary>
    /// Best-effort <see cref="EmptyDirectory"/> — never throws, matching <see cref="TryDeleteDirectory"/>'s
    /// contract for the cleanup call sites that only log a warning on failure.
    /// </summary>
    internal static void TryEmptyDirectory(string path)
    {
        try
        {
            EmptyDirectory(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* Best effort — the caller logs the consequence that matters. */
        }
    }

    /* ============================ retained rollback copies ============================ */

    /// <summary>
    /// Ages out the pre-upgrade data directories kept for rollback: each service start bumps a copy's counter and the copy is
    /// deleted after <see cref="RollbackRetentionStarts"/> starts. Runs on EVERY start, since that advances the countdown.
    /// Each copy is considered independently (#1770).
    /// Nothing ages while no cluster is at the data directory: a retained copy beside an empty data path is the store itself,
    /// moved aside by a swap that could not move it back.
    /// </summary>
    internal void SweepRetainedDataDirectories(string dataDirectory)
    {
        string liveDataDirectory;
        string parent;
        string prefix;
        string[] retained;

        try
        {
            liveDataDirectory = Path.TrimEndingDirectorySeparator(Path.GetFullPath(dataDirectory));
            parent = Path.GetDirectoryName(liveDataDirectory) ?? string.Empty;
            prefix = Path.GetFileName(liveDataDirectory) + RetainedDataDirectorySuffix;
            if (string.IsNullOrEmpty(parent) || !Directory.Exists(parent))
            {
                return;
            }

            retained = Directory.GetDirectories(parent, prefix + "*");
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "Could not look for retained pre-upgrade data directories ({Message}) — any that exist are safe to delete by hand.",
                ex.Message);
            return;
        }

        if (retained.Length > 0 && !File.Exists(Path.Combine(liveDataDirectory, "PG_VERSION")))
        {
            _logger.LogWarning(
                "Not aging out the {Count} retained pre-upgrade store data directory(ies) beside {DataDirectory}: no cluster is at the data directory, so a retained copy may be the store itself, moved aside by an upgrade that could not move it back. Their counters do not advance and none is deleted until a cluster is back at the data directory.",
                retained.Length, liveDataDirectory);
        }
        else
        {
            foreach (var copy in retained)
            {
                /* A wildcard is not what a delete should be trusting. Directory.GetDirectories' pattern also
                   matches a directory's Windows 8.3 SHORT name, so the real name is re-checked against the
                   prefix before this touches anything: the only directories this deletes are the ones
                   RetainedDataDirectoryFor names. */
                if (!Path.GetFileName(copy).StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                try
                {
                    AgeOutRetainedDataDirectory(copy);
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(
                        "Could not age out the retained pre-upgrade store data directory {Path} ({Message}). The other retained copies were still swept, and this one is retried on the next service start — it is safe to delete by hand.",
                        copy, ex.Message);
                }
            }
        }

        ReportUnmanagedStoreCopies(parent, liveDataDirectory, retained);
    }

    /// <summary>
    /// The sibling directories of <paramref name="dataDirectory"/> that hold a cluster under a name the upgrade gives a
    /// moved-aside store: retained copies (<see cref="RetainedDataDirectorySuffix"/>), then half-built new clusters
    /// (<see cref="UpgradeStagingDirectorySuffix"/>). A credential file alone is NOT evidence, since it is written before initdb.
    /// </summary>
    internal static IReadOnlyList<string> FindDisplacedStoreCopies(string dataDirectory)
    {
        var found = new List<string>();
        try
        {
            var liveDataDirectory = Path.TrimEndingDirectorySeparator(Path.GetFullPath(dataDirectory));
            var parent = Path.GetDirectoryName(liveDataDirectory);
            if (string.IsNullOrEmpty(parent) || !Directory.Exists(parent))
            {
                return found;
            }

            var name = Path.GetFileName(liveDataDirectory);
            foreach (var suffix in new[] { RetainedDataDirectorySuffix, UpgradeStagingDirectorySuffix })
            {
                var prefix = name + suffix;
                foreach (var candidate in Directory.GetDirectories(parent, prefix + "*"))
                {
                    /* The same 8.3 short-name caveat as the sweep: the real name decides. */
                    if (Path.GetFileName(candidate).StartsWith(prefix, StringComparison.OrdinalIgnoreCase)
                        && File.Exists(Path.Combine(candidate, "PG_VERSION")))
                    {
                        found.Add(candidate);
                    }
                }
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* A parent that will not list is the next step's problem; what was found still counts. */
        }

        return found;
    }

    /// <summary>
    /// The refusal for a start that finds no cluster at the data directory and one under a name
    /// <see cref="FindDisplacedStoreCopies"/> looks for. Names every copy, which to put back, the rename, and how to start over.
    /// </summary>
    internal static string DescribeDisplacedStore(string dataDirectory, IReadOnlyList<string> copies)
    {
        var liveDataDirectory = Path.TrimEndingDirectorySeparator(Path.GetFullPath(dataDirectory));
        var name = Path.GetFileName(liveDataDirectory);
        var parent = Path.GetDirectoryName(liveDataDirectory) ?? string.Empty;

        /* The newest pre-upgrade copy is the store as it was before the upgrade that moved it aside. */
        var putBack = copies
            .Where(copy => Path.GetFileName(copy).StartsWith(name + RetainedDataDirectorySuffix, StringComparison.OrdinalIgnoreCase))
            .OrderByDescending(copy => TryReadDataDirectoryMajor(copy) ?? 0)
            .FirstOrDefault() ?? copies[0];

        var linkedControlFile = File.Exists(Path.Combine(putBack, "global", "pg_control.old"))
            && !File.Exists(Path.Combine(putBack, "global", "pg_control"));

        return $"No PostgreSQL cluster is at the store's data directory {liveDataDirectory}, but one is at {string.Join(" and ", copies)}: " +
               "an in-place upgrade moved the store aside and did not put it back. The service is stopping here instead of initializing an empty store at the data directory, " +
               "which would replace the store's superuser credential and later delete the real store as an expired rollback copy. " +
               $"With the service stopped, rename {putBack} to {liveDataDirectory}" +
               (linkedControlFile
                   ? ", then rename global\\pg_control.old inside it back to global\\pg_control (pg_upgrade renamed it when hard-link mode began linking)"
                   : string.Empty) +
               ", then start the service: the store starts on its own PostgreSQL major, and the upgrade runs again if the package is newer. " +
               $"To start over with an empty store instead, first move every directory under {parent} whose name starts with {name}{RetainedDataDirectorySuffix} or {name}{UpgradeStagingDirectorySuffix} somewhere else.";
    }

    /// <summary>
    /// One retained copy's turn: bump its counter, or delete it after <see cref="RollbackRetentionStarts"/> starts. Throws
    /// on I/O trouble so the caller reports THIS directory and carries on.
    /// </summary>
    private void AgeOutRetainedDataDirectory(string retained)
    {
        var counterPath = retained + ".starts";
        var starts = int.TryParse(ReadTrimmedOrNull(counterPath), NumberStyles.None, CultureInfo.InvariantCulture, out var parsed)
            ? parsed + 1
            : 1;

        if (starts < RollbackRetentionStarts)
        {
            File.WriteAllText(counterPath, starts.ToString(CultureInfo.InvariantCulture));
            _logger.LogInformation(
                "Keeping the pre-upgrade store data directory {Path} for {Remaining} more service start(s) as a rollback copy.",
                retained, RollbackRetentionStarts - starts);
            return;
        }

        var reclaimed = MeasureDirectoryBytes(retained);
        Directory.Delete(retained, recursive: true);
        TryDeleteFile(counterPath);
        _logger.LogInformation(
            "Deleted the pre-upgrade store data directory {Path} after {Starts} service starts on the upgraded store, reclaiming {Size}.",
            retained, RollbackRetentionStarts, FormatBytes(reclaimed));
    }

    /// <summary>
    /// Names the store-shaped directories beside the live data directory that this service did not create, with their disk
    /// cost, and deletes none of them. A hand-made copy is the operator's decision, so it is reported every start until
    /// removed, since copies can leave less than the 2x free space a copy-mode upgrade needs.
    /// Identified by a <c>PG_VERSION</c> file, never a name pattern, so a wrong report stays harmless.
    /// </summary>
    private void ReportUnmanagedStoreCopies(string parent, string liveDataDirectory, string[] managed)
    {
        try
        {
            /* An upgrade's half-built cluster is OURS, not a stranger's, and saying otherwise in a
               diagnostic is how a diagnostic stops being believed. UpgradeDataDirectoryAsync deletes it on
               every failure path, but only best-effort — so a held file, or a machine that lost power
               mid-upgrade, leaves one behind and this is the next thing to see it. */
            var upgradePrefix = Path.GetFileName(liveDataDirectory) + UpgradeStagingDirectorySuffix;

            /* ONE budget for the whole report, not one per directory: what has to be bounded is the delay
               this adds to a service start, and seven directories each given their own ceiling would multiply
               it by seven. Whatever is left when the budget runs out is reported without a size rather than
               with a wrong one. */
            var deadline = DateTime.UtcNow + s_sizeProbeBudget;

            var found = new List<(string Path, DirectoryMeasurement Walk, bool Ours)>();
            foreach (var candidate in Directory.GetDirectories(parent))
            {
                if (string.Equals(candidate, liveDataDirectory, StringComparison.OrdinalIgnoreCase)
                    || IsOneOf(managed, candidate)
                    || !File.Exists(Path.Combine(candidate, "PG_VERSION")))
                {
                    continue;
                }

                var ours = Path.GetFileName(candidate).StartsWith(upgradePrefix, StringComparison.OrdinalIgnoreCase);
                found.Add((candidate, MeasureDirectory(candidate, deadline), ours));
            }

            if (found.Count == 0)
            {
                return;
            }

            /* A walk an error ended has no size to state, and its bytes are only what was readable before it
               stopped. The total says so rather than presenting that floor as the size (#11675). */
            var sizeText = DescribeTotalSize(found.Select(static item => (item.Path, item.Walk)));

            found.Sort(static (left, right) => right.Walk.Bytes.CompareTo(left.Walk.Bytes));

            _logger.LogWarning(
                "{Count} store data director(ies) beside {Live} are not part of the running store, and are holding {Size}. NONE of them is deleted automatically. Remove the ones you no longer need: a major store upgrade in copy mode needs roughly twice the data directory in free space.",
                found.Count, liveDataDirectory, sizeText);

            foreach (var (path, walk, ours) in found)
            {
                var bytes = walk.Bytes;
                if (walk.EndedOnError)
                {
                    /* An error ended the walk, which the budget did not, so saying the probe ran out of time
                       would send an operator after the wrong cause. */
                    _logger.LogWarning(
                        "Store data directory not part of the running store: {Path} (its size could not be read: {Error}; {Size} was counted before the walk stopped).",
                        path, DescribeWalkError(walk, path), FormatBytes(bytes));
                    continue;
                }

                if (!walk.Complete)
                {
                    /* Say what was actually established. A size probe that ran out of budget knows a lower
                       bound and nothing more, and rounding that up to a stated total is how a diagnostic
                       teaches people to distrust its numbers. */
                    _logger.LogWarning(
                        "Store data directory not part of the running store: {Path} (at least {Size}; the {Budget}-second size probe did not finish walking it).",
                        path, FormatBytes(bytes), (int)s_sizeProbeBudget.TotalSeconds);
                    continue;
                }

                if (ours)
                {
                    /* Deliberately NOT deleted, and this is the reason. The commit point is two moves — the
                       live directory aside, then the upgraded one into its place — so a process that died
                       between them leaves the UPGRADED cluster under this name with nothing at the live
                       path. Deleting it there would destroy the only good copy, and in hard-link mode the
                       pre-upgrade directory beside it is not a usable fallback either (pg_upgrade's linked
                       old cluster must not be started). A human can tell those apart from the log; a sweep
                       running before the store is up cannot. */
                    _logger.LogWarning(
                        "Leftover store data directory from an interrupted upgrade: {Path} ({Size}). Check that {Live} is the cluster you want BEFORE removing it — if a previous upgrade died between swapping the directories, this one is the upgraded store.",
                        path, FormatBytes(bytes), liveDataDirectory);
                    continue;
                }

                _logger.LogWarning(
                    "Store data directory this service did not create: {Path} ({Size}). It is left alone — a copy made by hand is someone's decision to reverse, not this service's.",
                    path, FormatBytes(bytes));
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "Could not check for store data directories beside {Live} ({Message}).", liveDataDirectory, ex.Message);
        }
    }

    private static bool IsOneOf(string[] paths, string candidate)
    {
        foreach (var path in paths)
        {
            if (string.Equals(path, candidate, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }
}
