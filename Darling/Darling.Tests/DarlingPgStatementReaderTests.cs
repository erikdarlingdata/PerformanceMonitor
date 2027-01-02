/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the read side of pg_statement_stats: every counter covers the WINDOW — the rate columns from
/// stored deltas, the block/WAL columns differenced here — the difference is reset-safe, and the
/// grouping matches the collector's identity.
/// </summary>
public class DarlingPgStatementReaderTests
{
    private static string Sql => DarlingPgStatementReader.PgTopQueriesSql;

    /// <summary>
    /// GREATEST(..., 0) is what makes the differencing safe. A counter reset — an explicit
    /// pg_stat_statements_reset(), an eviction and re-entry, or a major-version upgrade (queryid is not
    /// stable across majors) — makes one interval negative, and an unclamped difference would report
    /// that as a large negative figure. Clamping drops the reset interval and keeps the rest, the same
    /// rule the stored delta machinery applies.
    /// </summary>
    [Fact]
    public void ClampsEachIntervalAtZeroSoACounterResetCannotGoNegative()
    {
        var clamped = Sql.Split("GREATEST(").Length - 1;

        /* One per differenced column — ten of them (the seven block and WAL ones and, since #12054, the JIT functions, the JIT time and the sum of squares), all clamped, none left bare. */
        /* One more GREATEST, the window variance's clamp at 0 against rounding, outside the per-interval ones. */
        Assert.Equal(11, clamped);
        Assert.Equal(10, Sql.Split("OVER series, 0)").Length - 1);
    }

    /// <summary>
    /// The LAG partition must be the FULL series identity, matching how the stored deltas are keyed. The
    /// same normalized statement run by another user or against another database is a separate
    /// pg_stat_statements entry with its own counters, so differencing across those would interleave
    /// unrelated series and produce garbage intervals.
    /// </summary>
    [Fact]
    public void DifferencesWithinTheFullSeriesIdentityNotJustTheQueryId()
    {
        Assert.Contains("PARTITION BY queryid, database_id, user_id, toplevel", Sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY collection_time", Sql, StringComparison.Ordinal);

        /* Rolled up to the coarser grain a "top queries" answer wants, AFTER the differencing. */
        var windowAt = Sql.IndexOf("WINDOW series AS", StringComparison.Ordinal);
        var groupAt = Sql.IndexOf("GROUP BY differenced.queryid, database_id", StringComparison.Ordinal);
        Assert.True(windowAt < groupAt);
    }
}
