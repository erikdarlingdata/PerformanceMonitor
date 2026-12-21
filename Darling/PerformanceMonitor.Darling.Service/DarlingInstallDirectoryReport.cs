/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.Versioning;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Names directories in the INSTALL directory that are not part of the product's layout, with their disk cost. Deletes none, ever.
/// <para>The store-copy report (#1775) only sees store-shaped directories beside the DATA directory, so it could not see
/// hand-made snapshots here. This report identifies by elimination against a known layout, with no store semantics.
/// A directory it cannot account for may be anything, so reporting is the only safe verdict.</para>
/// <para>Rollback backups are recognised but not owned (#2525): a box carried 46 <c>_rollback_manual_*</c> directories that each
/// got a line, burying real layout problems. A directory in the deploy procedure's namespace (<see cref="DarlingRollbackBackups"/>)
/// gets one line for the set: count, total size, oldest age and the prune command. At or under
/// <see cref="DarlingRollbackBackups.DefaultRetained"/> that line is informational, past it a warning.</para>
/// </summary>
[SupportedOSPlatform("windows")]
internal static class DarlingInstallDirectoryReport
{
    /// <summary>
    /// Its own budget, not shared with the store-copy report: one huge store copy could spend a shared budget and leave this
    /// report's directories unmeasured. Costs up to ten seconds at startup instead of five.
    /// </summary>
    private static readonly TimeSpan s_sizeProbeBudget = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The directories the product's own layout puts at the top level of the install directory:
    /// <list type="bullet">
    /// <item><c>viewer</c>: the packaging step copies the viewer publish into it (<c>build.yml</c> "Stage Darling for signing", <c>nightly.yml</c>).</item>
    /// <item><c>runtimes</c>: .NET's native-asset directory.</item>
    /// <item><c>wwwroot</c>: the dashboard's static assets (<c>PerformanceMonitor.Darling.Service.csproj</c>).</item>
    /// <item><c>pg-runtime</c>: extracted from <c>pg-runtime.zip</c> on first run (<c>DarlingManagedPostgres</c>).</item>
    /// <item><c>pg-runtime-prev</c>: the rescued previous runtime (<see cref="DarlingStoreUpgrade.PreviousRuntimeSuffix"/>).</item>
    /// </list>
    /// Satellite-resource directories are not listed (see <see cref="IsSatelliteResourceDirectory"/>). Logs live under
    /// <c>%ProgramData%\PerformanceMonitorDarling\logs</c>, not here.
    /// </summary>
    private static readonly string[] s_productDirectories =
    [
        "viewer",
        "runtimes",
        "wwwroot",
        "pg-runtime",
        "pg-runtime" + DarlingStoreUpgrade.PreviousRuntimeSuffix,
    ];

    /// <summary>
    /// Reports every top-level directory of <paramref name="installDirectory"/> the layout does not account for.
    /// Never throws: a failed report must not cost the service its start.
    /// </summary>
    internal static void Report(string installDirectory, ILogger logger)
        => Report(installDirectory, logger, s_sizeProbeBudget);

    /// <summary>
    /// The budget is a parameter so a test can force the exhausted path. A spent budget must degrade a directory's size and
    /// never drop the directory. Production passes <see cref="s_sizeProbeBudget"/>.
    /// </summary>
    internal static void Report(string installDirectory, ILogger logger, TimeSpan sizeProbeBudget)
    {
        try
        {
            var root = Path.TrimEndingDirectorySeparator(Path.GetFullPath(installDirectory));
            if (!Directory.Exists(root))
            {
                return;
            }

            var deadline = DateTime.UtcNow + sizeProbeBudget;
            var unaccountedFor = new List<string>();
            var rollbackBackups = new List<string>();

            foreach (var candidate in Directory.GetDirectories(root))
            {
                if (IsProductDirectory(candidate))
                {
                    continue;
                }

                /* Ahead of the satellite test on purpose, and the order is worth a line. The satellite test
                   is a directory WALK; the rollback test is a string comparison. On the box that produced
                   #2525 that ordering is the difference between classifying forty-six backups for nothing
                   and walking 5.48 GB of binaries to learn what their name already said. */
                if (DarlingRollbackBackups.IsRollbackBackup(candidate))
                {
                    rollbackBackups.Add(candidate);
                    continue;
                }

                if (IsSatelliteResourceDirectory(candidate))
                {
                    continue;
                }

                unaccountedFor.Add(candidate);
            }

            /* Classify everything first, then measure the unaccounted-for directories BEFORE the backups.
               The budget is finite and shared, and the enumeration order of a directory is the filesystem's
               business — so measuring in discovery order lets forty-six backups spend the whole budget and
               leave the one stray directory, the only line here anybody has to act on, reporting "at least
               0 bytes". The report that carries the signal gets first call on the budget. */
            ReportUnaccountedFor(root, Measure(unaccountedFor, deadline), logger, sizeProbeBudget);
            ReportRollbackBackups(root, Measure(rollbackBackups, deadline), logger);
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                "Could not check the install directory {Root} for directories outside the product's layout ({Message}).",
                installDirectory, ex.Message);
        }
    }

    /// <summary>
    /// Sizes each directory against the shared <paramref name="deadline"/>. A caller says "at least" for a walk the budget cut
    /// short, and says the size could not be read for a walk an error ended (#11675).
    /// </summary>
    private static List<(string Path, DarlingStoreUpgrade.DirectoryMeasurement Walk)> Measure(List<string> directories, DateTime deadline)
    {
        var measured = new List<(string Path, DarlingStoreUpgrade.DirectoryMeasurement Walk)>(directories.Count);
        foreach (var directory in directories)
        {
            measured.Add((directory, DarlingStoreUpgrade.MeasureDirectory(directory, deadline)));
        }

        return measured;
    }

    /// <summary>
    /// One summary line and one line per directory, biggest first, for every directory the layout cannot account for.
    /// Per-directory lines belong here: the path is the whole message. Rollback backups are reported apart so these stay findable.
    /// </summary>
    private static void ReportUnaccountedFor(
        string root,
        List<(string Path, DarlingStoreUpgrade.DirectoryMeasurement Walk)> found,
        ILogger logger,
        TimeSpan sizeProbeBudget)
    {
        if (found.Count == 0)
        {
            return;
        }

        found.Sort(static (left, right) => right.Walk.Bytes.CompareTo(left.Walk.Bytes));

        logger.LogWarning(
            "{Count} director(ies) in the install directory {Root} are not part of the product's layout, and are holding {Size}. NONE of them is deleted automatically — the product does not know what they are, only that it did not put them there. Remove the ones you no longer need: a major store upgrade in copy mode needs roughly twice the data directory in free space.",
            found.Count, root, DarlingStoreUpgrade.DescribeTotalSize(found));

        foreach (var (path, walk) in found)
        {
            var bytes = walk.Bytes;

            /* An error degrades a directory's SIZE and never its presence either, and it says so: a walk an
               error ended has no size to state, only what was readable before it stopped. Reporting that
               floor as "at least" with the budget as the reason would name the wrong cause (#11675). */
            if (walk.EndedOnError)
            {
                logger.LogWarning(
                    "Directory not part of the product's layout: {Path} (its size could not be read: {Error}; {Size} was counted before the walk stopped). It is never deleted automatically.",
                    path, DarlingStoreUpgrade.DescribeWalkError(walk, path), DarlingStoreUpgrade.FormatBytes(bytes));
                continue;
            }

            /* An exhausted budget degrades a directory's SIZE and never its presence in this list. The
               whole point of the report is that the operator learns these exist; letting a slow walk
               silence one would be the report failing at the only job it has. */
            if (!walk.Complete)
            {
                logger.LogWarning(
                    "Directory not part of the product's layout: {Path} (at least {Size}; the {Budget}-second size probe did not finish walking it). It is never deleted automatically.",
                    path, DarlingStoreUpgrade.FormatBytes(bytes), (int)sizeProbeBudget.TotalSeconds);
                continue;
            }

            logger.LogWarning(
                "Directory not part of the product's layout: {Path} ({Size}). It is never deleted automatically.",
                path, DarlingStoreUpgrade.FormatBytes(bytes));
        }
    }

    /// <summary>
    /// The whole set of deploy rollback backups in one line: count, total cost, oldest, and the prune command (#2525).
    /// No per-directory lines, since the name says what they are.
    /// <para>Severity follows the retention decision, not disk cost: at or under retention it is the intended state, past it one warning per start.</para>
    /// <para>The total says "at least" when the budget ran out. When an error ended a walk the line says the size could not be read
    /// and names the error type and directory (#11675).</para>
    /// </summary>
    private static void ReportRollbackBackups(
        string root,
        List<(string Path, DarlingStoreUpgrade.DirectoryMeasurement Walk)> backups,
        ILogger logger)
    {
        if (backups.Count == 0)
        {
            return;
        }

        var size = DarlingStoreUpgrade.DescribeTotalSize(backups);

        if (backups.Count <= DarlingRollbackBackups.DefaultRetained)
        {
            logger.LogInformation(
                "{Count} deploy rollback backup(s) in the install directory {Root}, holding {Size} — within the {Keep} the deploy procedure keeps. It creates and prunes them; the service never touches one.",
                backups.Count, root, size, DarlingRollbackBackups.DefaultRetained);
            return;
        }

        logger.LogWarning(
            "{Count} deploy rollback backups in the install directory {Root}, holding {Size} — {Excess} more than the deploy procedure keeps, and the oldest of them is {Oldest}. Reported once with a running total rather than one warning each: our own deploy script made every one of these, so there is nothing in the list to diagnose, and a line each would bury the directories above that DO need looking at. Prune them with {Prune}, which keeps the newest {Keep}. The service never creates or deletes one.",
            backups.Count,
            root,
            size,
            backups.Count - DarlingRollbackBackups.DefaultRetained,
            OldestBackupName(backups),
            DarlingRollbackBackups.PruneCommand,
            DarlingRollbackBackups.DefaultRetained);
    }

    /// <summary>
    /// The name of the oldest backup, chosen by last-write time, not by the stamp in the name (#2525's box has more than one stamp spelling).
    /// It is the ordering <c>upgrade-darling.ps1</c> prunes by, so this is the directory the script would remove first.
    /// </summary>
    private static string OldestBackupName(List<(string Path, DarlingStoreUpgrade.DirectoryMeasurement Walk)> backups)
    {
        var oldestPath = backups[0].Path;
        var oldestWhen = Directory.GetLastWriteTimeUtc(oldestPath);

        for (var i = 1; i < backups.Count; i++)
        {
            var when = Directory.GetLastWriteTimeUtc(backups[i].Path);
            if (when < oldestWhen)
            {
                oldestWhen = when;
                oldestPath = backups[i].Path;
            }
        }

        return Path.GetFileName(oldestPath);
    }

    private static bool IsProductDirectory(string candidate)
    {
        var name = Path.GetFileName(candidate);
        foreach (var known in s_productDirectories)
        {
            if (string.Equals(name, known, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// True for a .NET satellite-resource directory, one holding nothing but <c>*.resources.dll</c>.
    /// <para>Structural, not a list of culture names: the set depends on which cultures our dependencies localize into, so a package
    /// update can add one, and a hardcoded list would report the product's own directory as foreign.</para>
    /// <para>An empty directory is not one, so it is reported. A dependency shipping a non-satellite file inside a culture-named
    /// directory is also reported as foreign. That is one wrong line in a report that never deletes, and the alternative is trusting a name.</para>
    /// </summary>
    private static bool IsSatelliteResourceDirectory(string candidate)
    {
        try
        {
            var any = false;
            foreach (var file in Directory.EnumerateFiles(candidate, "*", SearchOption.AllDirectories))
            {
                any = true;
                if (!file.EndsWith(".resources.dll", StringComparison.OrdinalIgnoreCase))
                {
                    return false;
                }
            }

            return any;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* Unreadable means unclassifiable, and unclassifiable must fall to REPORTED rather than
               silently excused — a directory the service cannot even enumerate is more worth an
               operator's attention, not less. */
            return false;
        }
    }
}
