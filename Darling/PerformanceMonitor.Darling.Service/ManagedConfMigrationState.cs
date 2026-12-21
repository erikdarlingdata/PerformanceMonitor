/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.IO;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The pure gate <see cref="Classify"/> reads once per start, before <see cref="DarlingManagedPostgres.EnsureConfAppended"/>
/// runs (#4336): the state of this data directory's conf, which decides whether the legacy appenders may run, whether
/// Step A's write runs, and which migration action follows.
/// </summary>
internal static class ManagedConfMigrationState
{
    /// <summary>
    /// <list type="bullet">
    /// <item><see cref="Legacy"/>: a v-marker is present in <c>postgresql.conf</c>, or the managed <c>include</c> is
    /// missing. Only this state may run the legacy appenders (<see cref="DarlingManagedPostgres.EnsureConfAppended"/>).</item>
    /// <item><see cref="PendingVerify"/>: the include is present, no v-marker, and
    /// <see cref="ManagedConfMigrationSteps.PendingFileName"/> exists, so a crash landed between
    /// <see cref="ManagedConfMigrationSteps.WriteTwoSteps"/> and the stamp. Resume, never re-append.</item>
    /// <item><see cref="Verified"/>: include, no v-marker, no pending file, and
    /// <see cref="ManagedConfMigrationSteps.IsVerified"/> is true. Step B (#4336) runs from here.</item>
    /// <item><see cref="MigratedUnstamped"/>: include, no v-marker, no pending file, but the stamp is missing or stale
    /// (a hand edit of <c>darling-managed.conf</c>, or a crash inside Step B). Re-verify, never re-append.</item>
    /// </list>
    /// </summary>
    internal enum Kind
    {
        Legacy,
        PendingVerify,
        Verified,
        MigratedUnstamped,
    }

    /// <summary>
    /// Classifies <paramref name="dataDir"/>'s <c>postgresql.conf</c>. A v-marker or a missing managed include is
    /// <see cref="Kind.Legacy"/>, checked first so a re-appended v-marker is never read as migrated. Then the pending
    /// file, then the stamp, decide the rest.
    /// </summary>
    internal static Kind Classify(string dataDir)
    {
        var postgresqlConfPath = Path.Combine(dataDir, "postgresql.conf");
        var postgresqlConfText = File.Exists(postgresqlConfPath) ? File.ReadAllText(postgresqlConfPath) : string.Empty;

        if (HasAnyMarker(postgresqlConfText) || !ManagedConfFile.HasManagedInclude(postgresqlConfText))
        {
            return Kind.Legacy;
        }

        var pendingPath = Path.Combine(dataDir, ManagedConfMigrationSteps.PendingFileName);
        if (File.Exists(pendingPath))
        {
            return Kind.PendingVerify;
        }

        return ManagedConfMigrationSteps.IsVerified(dataDir) ? Kind.Verified : Kind.MigratedUnstamped;
    }

    private static bool HasAnyMarker(string postgresqlConfText)
    {
        foreach (var marker in DarlingManagedPostgres.AllManagedConfMarkers)
        {
            if (postgresqlConfText.Contains(marker, System.StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }
}
