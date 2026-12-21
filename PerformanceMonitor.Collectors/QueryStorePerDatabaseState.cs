/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Every <c>collector_state</c> key query_store owns that is keyed by database name (#2188), the set both hosts prune
/// when a database is dropped or renamed.
///
/// <para>Shared rather than one list per host: the stores prune in different dialects (Postgres anti-join, DuckDB
/// <c>NOT IN</c>) and a per-host list makes a new prefix a two-place edit whose omission fails nothing. A no-op delete
/// on a SKU that never writes a prefix is the cost.</para>
///
/// <para>A key must be <c>&lt;prefix&gt;&lt;databaseName&gt;</c>, because both prunes rebuild it that way. A
/// server-scoped key added here would match no database and be deleted every cycle, see
/// <see cref="NotKeyedByDatabase"/>.</para>
/// </summary>
public static class QueryStorePerDatabaseState
{
    /// <summary>
    /// The (state owner, key prefix) pairs to prune, in the order the hosts run them. Owner and prefix travel together
    /// because a prefix pruned under the wrong <c>collector_name</c> silently deletes nothing.
    /// </summary>
    public static readonly IReadOnlyList<(string Owner, string Prefix)> PrunableKeys = new[]
    {
        (QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.DoneKeyPrefix),
        (QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.HoleKeyPrefix),
        /* #9359: the last clamped read a database landed, so a restart does not forget it. */
        (QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.LandedKeyPrefix),
        /* #2312: the open-interval refresh stamp, per database like the pair above, under its own owner
           because a prefix pruned under the wrong collector name silently deletes nothing. */
        (QueryStoreOpenIntervalState.StateCollectorName, QueryStoreOpenIntervalState.WatermarkKeyPrefix),
        /* #8865: the newest CHECKDB remembered per database, keyed checkdb:<database>. The owner is the
           definition's name, read off it rather than retyped, because a prefix pruned under the wrong
           collector name silently deletes nothing. */
        (DatabaseProtectionCollector.Instance.Name, DatabaseProtectionErrorLogState.CheckKeyPrefix),
    };

    /// <summary>
    /// Key prefixes deliberately NOT pruned, because a prune cannot rebuild their keys as
    /// <c>&lt;prefix&gt;&lt;databaseName&gt;</c>. The drift guard demands every declared <c>*KeyPrefix</c> appear in one
    /// list or the other.
    ///
    /// <para><see cref="LegacyLongQuerySession.StateKeyPrefix"/> (#4961) is the record that the long-query session was
    /// dropped once. The server-scope record is the bare prefix, so a prune that appends a database name would delete it
    /// every cycle and the one-time drop would rerun. An Azure SQL Database's record is one row per database name and is
    /// kept.</para>
    /// </summary>
    public static readonly IReadOnlyList<string> NotKeyedByDatabase = new[]
    {
        LegacyLongQuerySession.StateKeyPrefix,
    };
}
