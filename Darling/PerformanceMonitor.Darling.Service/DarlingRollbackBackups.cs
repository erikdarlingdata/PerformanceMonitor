/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The deploy procedure's rollback-backup naming convention, shared by <c>upgrade-darling.ps1</c> (creates and prunes
/// these directories) and <see cref="DarlingInstallDirectoryReport"/> (recognises them). The C# side owns the string
/// so the two cannot drift (#2525), and <c>DarlingDeployRollbackRetentionTests</c> runs the script's predicate against it.
///
/// <para>Not covered: the store-copy report (#1775) lists <c>&lt;datadir&gt;_rollback_manual_&lt;stamp&gt;</c> beside the
/// store data directory individually, because each holds a whole PostgreSQL cluster and is identified by <c>PG_VERSION</c>.</para>
/// </summary>
internal static class DarlingRollbackBackups
{
    /// <summary>The deploy procedure's pre-copy backup prefix. Matched case-insensitively, as Windows paths are.</summary>
    internal const string Prefix = "_rollback_manual_";

    /// <summary>
    /// How many backups <c>upgrade-darling.ps1</c> keeps. The script's <c>-KeepRollbacks</c> default must equal it
    /// (<c>DarlingDeployRollbackRetentionTests</c> pins them).
    /// </summary>
    internal const int DefaultRetained = 3;

    /// <summary>The command an operator runs to act on what the report just told them.</summary>
    internal const string PruneCommand = "upgrade-darling.ps1 -PruneOnly";

    /// <summary>
    /// True when <paramref name="directoryPath"/> is one of the deploy procedure's rollback backups: the prefix plus at
    /// least one more character. The stamp format is not parsed because the procedure has spelled it more than one way.
    /// A bare prefix with no stamp stays in the unaccounted-for report.
    /// </summary>
    internal static bool IsRollbackBackup(string directoryPath)
    {
        if (string.IsNullOrEmpty(directoryPath))
        {
            return false;
        }

        /* GetFileName on a path with a trailing separator returns empty, so the separator comes off first —
           the caller may be handing over a directory path spelled either way. */
        var name = Path.GetFileName(Path.TrimEndingDirectorySeparator(directoryPath));

        return name.Length > Prefix.Length
            && name.StartsWith(Prefix, StringComparison.OrdinalIgnoreCase);
    }
}
