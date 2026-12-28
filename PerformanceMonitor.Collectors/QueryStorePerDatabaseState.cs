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
/// Every <c>collector_state</c> key query_store keys by database name (#2188), pruned by both hosts when a database is dropped or renamed.
/// One shared list, because with a list per host a missed prefix fails nothing. A key must be <c>&lt;prefix&gt;&lt;databaseName&gt;</c>, as
/// both prunes rebuild it that way: a server-scoped key here is deleted every cycle (see <see cref="NotKeyedByDatabase"/>).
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
        (QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.LostKeyPrefix),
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
    /// Key prefixes deliberately NOT pruned, as their keys are not <c>&lt;prefix&gt;&lt;databaseName&gt;</c>. Every <c>*KeyPrefix</c> must
    /// be in one list. <see cref="LegacyLongQuerySession.StateKeyPrefix"/> (#4961) records the one-time long-query
    /// session drop: its server-scope record is
    /// the bare prefix, so a prune would delete it and rerun the drop. Azure SQL Database records are per database and are kept.
    /// </summary>
    public static readonly IReadOnlyList<string> NotKeyedByDatabase = new[]
    {
        LegacyLongQuerySession.StateKeyPrefix,
    };
}
