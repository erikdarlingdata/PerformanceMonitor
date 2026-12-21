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

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Per-database stamp of the last cycle that read the open Query Store interval (#2312), the third sibling of
/// <see cref="QueryStorePlanXmlState"/> and <see cref="QueryStoreTextState"/> with the same key shape and its own
/// state owner.
///
/// <para>Runtime stats are cumulative per-interval snapshots and only the latest is kept (<c>rn = 1</c>), so
/// re-reading the open interval every cycle is the costly part (#2312). Closed intervals are immutable and the time
/// watermark already skips them. Most cycles ship only closed intervals (<c>i.end_time &lt;= SYSUTCDATETIME()</c>),
/// and the open one is included when this stamp is at least <see cref="RefreshEvery"/> old. A newly closed interval
/// that changed holds executions newer than the watermark, and one that did not change is our last snapshot.</para>
///
/// <para>Time-based, so it survives cadence changes. Include is the conservative default: an absent, malformed or
/// future-stamped row reads as "include now". Both hosts land the stamp only after that database's read and flush
/// succeed, so a tolerated per-database fault re-includes next cycle.</para>
/// </summary>
public static class QueryStoreOpenIntervalState
{
    /// <summary>
    /// The collector name this state is stored under, its own owner like the plan and text watermarks: a prefix pruned
    /// under the wrong owner silently deletes nothing.
    /// </summary>
    public const string StateCollectorName = "query_store_open_interval";

    /// <summary>Prefix for the per-database state key.</summary>
    public const string WatermarkKeyPrefix = "qsowm:";

    /// <summary>
    /// How stale the open interval's stored snapshot may grow before a cycle refreshes it (#2759). Not configurable
    /// per server. Readers of closed history lose nothing, and the current interval lags real time by at most this much.
    /// </summary>
    public static readonly TimeSpan RefreshEvery = TimeSpan.FromMinutes(30);

    /// <summary>The state key for one database.</summary>
    public static string KeyFor(string databaseName) => WatermarkKeyPrefix + databaseName;

    /// <summary>
    /// Whether this cycle should read the open interval for one database. True for an absent, malformed or future stamp
    /// (clock skew must not pin the snapshot stale), or one at least <see cref="RefreshEvery"/> old.
    /// </summary>
    public static bool ShouldIncludeOpenInterval(
        IReadOnlyDictionary<string, string>? state, string databaseName, DateTime utcNow)
    {
        if (state is null || !state.TryGetValue(KeyFor(databaseName), out var raw) || string.IsNullOrWhiteSpace(raw))
        {
            return true;
        }

        if (!long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var unixSeconds)
            || unixSeconds <= 0)
        {
            return true;
        }

        /* Same guard as QueryStoreTextState.TryParse: long.TryParse accepts values far outside
           FromUnixTimeSeconds's year-0001..9999 range, and an out-of-range-but-numeric stamp is just
           another flavor of corrupt row — the conservative include, not an exception. */
        try
        {
            var stamped = DateTimeOffset.FromUnixTimeSeconds(unixSeconds).UtcDateTime;
            return stamped > utcNow || utcNow - stamped >= RefreshEvery;
        }
        catch (ArgumentOutOfRangeException)
        {
            return true;
        }
    }

    /// <summary>Formats the stamp for one inclusion of the open interval.</summary>
    public static string Format(DateTime includedAtUtc) =>
        new DateTimeOffset(DateTime.SpecifyKind(includedAtUtc, DateTimeKind.Utc)).ToUnixTimeSeconds()
            .ToString(CultureInfo.InvariantCulture);
}
