/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the FinOps-tab reads (copy-parity program) against the Darling store contract, no live Postgres.
/// The nine ported sub-tabs' SQL is Lite's DuckDB SQL rewritten to Postgres; these tests guard the two
/// things a silent DuckDB→PG rewrite can break: (1) the load-bearing clauses/params survive the port, and
/// (2) every column the reads reference actually exists in the generated collector DDL (column parity).
/// The one substantive rewrite — Utilization/Server-Inventory reading the collected <c>server_properties</c>
/// base table instead of Lite's non-existent <c>v_server_properties</c> view — is pinned explicitly.
/// </summary>
public sealed class ViewerFinOpsSqlTests
{
    // ── Storage (Database Sizes / Storage Growth / object drill / tempdb / idle) ──

    [Fact]
    public void ObjectGrowthReads_RankTopN_AndBuildDailySeries()
    {
        Assert.Contains("FROM v_index_object_stats", ViewerDataService.ObjectGrowthSummarySql, StringComparison.Ordinal);
        Assert.Contains("LIMIT $5", ViewerDataService.ObjectGrowthSummarySql, StringComparison.Ordinal);
        /* The series buckets each sample into the day the caller's days table holds it in, so a column is a day of the caller's calendar. */
        Assert.Contains("JOIN days d", ViewerDataService.ObjectGrowthSeriesSql, StringComparison.Ordinal);
        Assert.Contains("GROUP BY ios.schema_name, ios.table_name, d.day", ViewerDataService.ObjectGrowthSeriesSql, StringComparison.Ordinal);
        Assert.Contains("LIMIT $6", ViewerDataService.ObjectGrowthSeriesSql, StringComparison.Ordinal);
        Assert.Contains("GREATEST(last_user_seek, last_user_scan, last_user_lookup, last_user_update)",
            ViewerDataService.ObjectIndexDetailSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4227: the summary and series statements each used to recompute their own <c>bounds</c> CTE
    /// (<c>MAX</c>/<c>MIN(collection_time)</c>) — 89ms and 21.3k buffers apiece on a seeded store, because no
    /// index led (server_id, collection_time). <see cref="ViewerDataService.GetObjectGrowthHeatmapDataAsync"/>
    /// now computes it once via <see cref="ViewerDataService.ObjectGrowthBoundsSql"/> and passes both instants
    /// down as plain parameters, so neither statement's own SQL text may still compute MAX/MIN(collection_time).
    /// </summary>
    [Fact]
    public void ObjectGrowthSummaryAndSeriesSql_DoNotRecomputeTheirOwnBounds()
    {
        Assert.DoesNotContain("MAX(collection_time)", ViewerDataService.ObjectGrowthSummarySql, StringComparison.Ordinal);
        Assert.DoesNotContain("MIN(collection_time)", ViewerDataService.ObjectGrowthSummarySql, StringComparison.Ordinal);
        Assert.DoesNotContain("MAX(collection_time)", ViewerDataService.ObjectGrowthSeriesSql, StringComparison.Ordinal);
        Assert.DoesNotContain("MIN(collection_time)", ViewerDataService.ObjectGrowthSeriesSql, StringComparison.Ordinal);

        Assert.Contains("MAX(collection_time)", ViewerDataService.ObjectGrowthBoundsSql, StringComparison.Ordinal);
        Assert.Contains("MIN(collection_time)", ViewerDataService.ObjectGrowthBoundsSql, StringComparison.Ordinal);
    }

    /* ── #1591: the Hardware Note ── */

    /// <summary>
    /// A collector that could not read <c>sys.dm_os_sys_info</c> stores NULL hardware, and the grid's
    /// <c>IsDBNull ? 0</c> coalesce would otherwise render that as a literal 0 — indistinguishable from a real
    /// zero, and reading as "this server has no CPUs" rather than "we were not allowed to look".
    /// </summary>
    [Fact]
    public void HardwareNote_ExplainsAbsentHardware_WhenBothColumnsAreNull()
    {
        var note = ViewerDataService.HardwareNoteFor(cpuCountIsNull: true, physicalMemoryIsNull: true);

        Assert.NotNull(note);
        Assert.Contains("VIEW SERVER STATE", note, StringComparison.Ordinal);
        Assert.Contains("VIEW DATABASE STATE", note, StringComparison.Ordinal);
    }

    /// <summary>
    /// Present hardware must produce no note — the column stays empty for the normal case, which is what makes it
    /// non-alarming rather than noise on every row.
    /// </summary>
    [Fact]
    public void HardwareNote_IsNull_WhenHardwareIsPresent() =>
        Assert.Null(ViewerDataService.HardwareNoteFor(cpuCountIsNull: false, physicalMemoryIsNull: false));

    /// <summary>
    /// Both columns come from the SAME guarded DMV read, so a single odd NULL is not a permission failure and must
    /// not be annotated as one.
    /// </summary>
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public void HardwareNote_IsNull_WhenOnlyOneColumnIsMissing(bool cpuNull, bool memNull) =>
        Assert.Null(ViewerDataService.HardwareNoteFor(cpuNull, memNull));

    /// <summary>
    /// The note is only reachable because #1663 made the hardware columns nullable. Before it, a login without the
    /// grant lost the ENTIRE server_properties row, so there was no row left to annotate — pin that the collector
    /// still types them nullable.
    /// </summary>
    [Fact]
    public void HardwareColumns_AreStillNullable_WhichIsWhatMakesTheNoteReachable()
    {
        foreach (var name in new[] { "CpuCount", "PhysicalMemoryMb" })
        {
            var property = typeof(PerformanceMonitor.Collectors.ServerPropertiesCollector.Row).GetProperty(name);
            Assert.NotNull(property);
            Assert.True(
                Nullable.GetUnderlyingType(property!.PropertyType) is not null,
                $"{name} must stay nullable — the Hardware Note depends on distinguishing unknown from zero (#1591/#1663).");
        }
    }
}
