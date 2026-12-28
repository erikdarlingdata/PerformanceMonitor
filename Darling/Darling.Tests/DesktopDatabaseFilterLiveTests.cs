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
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using ScottPlot.WPF;
using Xunit;
using static Darling.Tests.DesktopDatabaseFilterLiveTests;

namespace Darling.Tests;

/// <summary>
/// #5312: the Darling viewer's saved per-server database filter narrows the database-scoped reads the web filter narrows (object
/// locking) and the ones the web is about to narrow (file I/O latency and throughput, database sizes and storage growth, the
/// persistent version store). Every read keeps its unfiltered SQL and rows when the filter is null, and a filter keeps exactly the
/// chosen databases (the same <c>database_name = ANY($n)</c> predicate the other desktop reads use, so a NULL database never
/// matches a filter). The seed is three databases (A, B and C) per read, so [A, B] must return A's and B's rows and none of C's.
///
/// <para>The parity checks compare against Darling's MCP reader on the same seed: object locking against
/// <see cref="DarlingObjectStatsReader.GetIndexLockingAsync(NpgsqlDataSource,int,int,DatabaseFilter,CancellationToken)"/> with the
/// same set, file I/O against the MCP series list for one database, and database sizes and the PVS against the MCP reader's
/// unfiltered database set. Skips without <c>DARLING_TEST_PG</c>, like its siblings.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class DesktopDatabaseFilterLiveTests
{
    /* #1776 own-store: this class owns the rows of its one deterministic server, seeds them itself and removes them. */
    internal const string ServerName = "darling-desktop-dbfilter-e2e";
    internal static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    internal const string DbA = "DeskDbA";
    internal const string DbB = "DeskDbB";
    private const string DbC = "DeskDbC";
    internal static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");
    internal const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the live desktop database-filter test.";

    private static readonly string[] AB = { DbA, DbB };

    [Fact]
    public async Task IndexLocking_Filter_NarrowsGridAndSelector_MatchesTheMcpReader_TheBoxAndTheFilterBothApply()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        await using var viewer = new ViewerDataService(cs!);
        var bodySucceeded = false;
        try
        {
            using var connection = await SeedAsync(cs!, ct);
            var t = Naive(DateTime.UtcNow.AddMinutes(-2));
            foreach (var db in new[] { DbA, DbB, DbC })
            {
                await InsertIndexRowAsync(connection, ct, t, db, "Orders_" + db, rowLockWaitMs: 50_000);
            }

            /* A row whose database name is NULL: kept with no filter (read as ""), never matched by a filter, like the MCP reader. */
            await InsertIndexRowAsync(connection, ct, t, null, "Orders_NullDb", rowLockWaitMs: 50_000);

            var all = await viewer.GetIndexLockingAsync(ServerId, 200, null, cancellationToken: ct);
            Assert.Equal(new[] { "", DbA, DbB, DbC }, all.Select(r => r.DatabaseName).Order(StringComparer.Ordinal).ToArray());
            Assert.Equal(4, (await DarlingObjectStatsReader.GetIndexLockingAsync(postgres, ServerId, 200, DatabaseFilter.All, ct)).Count);

            /* The same rows as the MCP reader for the same set. */
            var ab = await viewer.GetIndexLockingAsync(ServerId, 200, null, AB, ct);
            var mcp = await DarlingObjectStatsReader.GetIndexLockingAsync(postgres, ServerId, 200, DatabaseFilter.Of(AB), ct);
            Assert.Equal(new[] { DbA, DbB }, ab.Select(r => r.DatabaseName).Order().ToArray());
            Assert.Equal(
                mcp.Select(r => (r.DatabaseName, r.TableName)).Order().ToArray(),
                ab.Select(r => (r.DatabaseName, r.TableName)).Order().ToArray());

            /* The selector lists only databases inside the filter, and an unfiltered one lists all three. */
            Assert.Equal(new[] { DbA, DbB }, (await viewer.GetIndexLockingDatabasesAsync(ServerId, AB, ct)).Order().ToArray());
            Assert.Equal(new[] { DbA, DbB, DbC }, (await viewer.GetIndexLockingDatabasesAsync(ServerId, cancellationToken: ct)).Order().ToArray());

            /* The box AND the filter: a box name inside the filter shows its rows, one outside shows none. */
            var boxInside = await viewer.GetIndexLockingAsync(ServerId, 200, DbA, AB, ct);
            Assert.Equal(new[] { DbA }, boxInside.Select(r => r.DatabaseName).Distinct().ToArray());
            Assert.Empty(await viewer.GetIndexLockingAsync(ServerId, 200, DbC, AB, ct));
            Assert.Single(await viewer.GetIndexLockingAsync(ServerId, 200, DbC, null, ct));

            /* The optimized-locking note reads only the chosen databases (OptimizedLockingFlagsSql, $2). A is off, B is on, and the NULL
               database is on: [A] must say nothing, [B] must say it, and no filter must say it (B and the NULL row are in the read). */
            await InsertConfigAsync(connection, ct, t, DbA, optimizedLocking: false);
            await InsertConfigAsync(connection, ct, t, DbB, optimizedLocking: true);
            await InsertConfigAsync(connection, ct, t, null, optimizedLocking: true);
            Assert.Null(await viewer.GetOptimizedLockingNoteAsync(ServerId, new[] { DbA }, ct));
            Assert.NotNull(await viewer.GetOptimizedLockingNoteAsync(ServerId, new[] { DbB }, ct));
            Assert.NotNull(await viewer.GetOptimizedLockingNoteAsync(ServerId, new[] { DbA, DbB }, ct));
            Assert.NotNull(await viewer.GetOptimizedLockingNoteAsync(ServerId, cancellationToken: ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task IndexLocking_TiedRows_TheCapPicksTheSameRowsAsTheMcpReader_InTheSameOrder()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        await using var viewer = new ViewerDataService(cs!);
        var bodySucceeded = false;
        try
        {
            using var connection = await SeedAsync(cs!, ct);
            var t = Naive(DateTime.UtcNow.AddMinutes(-2));
            /* Every row ties on the wait sum and the promotion count. Inserted in the reverse of the tie-break order (C, B, A, then a NULL
               database, which sorts last), so a statement with no tie-break would hand the cap whatever the heap held first. */
            foreach (var db in new[] { DbC, DbB, DbA })
            {
                await InsertIndexRowAsync(connection, ct, t, db, "Orders_" + db, rowLockWaitMs: 50_000);
            }

            await InsertIndexRowAsync(connection, ct, t, null, "Orders_NullDb", rowLockWaitMs: 50_000);

            var viewerTop = await viewer.GetIndexLockingAsync(ServerId, 2, null, cancellationToken: ct);
            var mcpTop = await DarlingObjectStatsReader.GetIndexLockingAsync(postgres, ServerId, 2, DatabaseFilter.All, ct);
            Assert.Equal(new[] { DbA, DbB }, viewerTop.Select(r => r.DatabaseName).ToArray());
            Assert.Equal(
                mcpTop.Select(r => (r.DatabaseName, r.TableName)).ToArray(),
                viewerTop.Select(r => (r.DatabaseName, r.TableName)).ToArray());

            /* The same cap under a filter: [B, C] has two rows and a cap of one keeps B. */
            var filtered = await viewer.GetIndexLockingAsync(ServerId, 1, null, new[] { DbB, DbC }, ct);
            Assert.Equal(new[] { DbB }, filtered.Select(r => r.DatabaseName).ToArray());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task FileIo_Trends_Filter_SitsInsideTheTopFiles_AndNoFilterIsUnchanged_MatchesTheMcpSeries()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        await using var viewer = new ViewerDataService(cs!);
        var bodySucceeded = false;
        try
        {
            using var connection = await SeedAsync(cs!, ct);
            var end = DateTime.UtcNow;
            var t1 = end.AddMinutes(-20);
            var t2 = end.AddMinutes(-10);

            /* A has one quiet file and B one a little busier; C has twelve busy ones, so C's files fill the unfiltered top ten and a
               filter applied AFTER the ranking would find nothing of A and B. */
            foreach (var t in new[] { t1, t2 })
            {
                await InsertFileIoAsync(connection, ct, t, DbA, "a.mdf", reads: 10);
                await InsertFileIoAsync(connection, ct, t, DbB, "b.mdf", reads: 20);
                for (var i = 0; i < 12; i++)
                {
                    await InsertFileIoAsync(connection, ct, t, DbC, $"c{i}.mdf", reads: 1000 + i);
                }
            }

            var start = end.AddHours(-1);
            var unfilteredLatency = await viewer.GetFileIoLatencyTrendAsync(ServerId, start, end, cancellationToken: ct);
            Assert.Equal(new[] { DbC }, unfilteredLatency.Select(p => p.DatabaseName).Distinct().ToArray());
            Assert.Equal(10, unfilteredLatency.Select(p => p.FileName).Distinct().Count());

            var latency = await viewer.GetFileIoLatencyTrendAsync(ServerId, start, end, AB, ct);
            Assert.Equal(new[] { DbA, DbB }, latency.Select(p => p.DatabaseName).Distinct().Order().ToArray());
            var throughput = await viewer.GetFileIoThroughputTrendAsync(ServerId, start, end, AB, ct);
            Assert.All(throughput, p => Assert.DoesNotContain(DbC, p.FileLabel));
            Assert.Equal(new[] { DbA + ".a.mdf", DbB + ".b.mdf" }, throughput.Select(p => p.FileLabel).Distinct().Order().ToArray());
            var unfilteredThroughput = await viewer.GetFileIoThroughputTrendAsync(ServerId, start, end, cancellationToken: ct);
            Assert.All(unfilteredThroughput, p => Assert.StartsWith(DbC + ".", p.FileLabel, StringComparison.Ordinal));

            /* Parity: the MCP's series for one database names the same database the viewer draws for that one database. */
            var viewerA = await viewer.GetFileIoLatencyTrendAsync(ServerId, start, end, new[] { DbA }, ct);
            var mcpA = await DarlingTrendReader.GetFileIoSeriesAsync(postgres, ServerId, start, end, DatabaseFilter.One(DbA), ct);
            Assert.Equal(mcpA.Select(s => s.DatabaseName).Distinct().ToArray(), viewerA.Select(p => p.DatabaseName).Distinct().ToArray());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task DatabaseSizes_CostShare_IsOfTheWholeServer_NotOfTheFilteredRows()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var viewer = new ViewerDataService(cs!);
        var bodySucceeded = false;
        try
        {
            using var connection = await SeedAsync(cs!, ct);
            var t = DateTime.UtcNow.AddMinutes(-5);
            await InsertSizeAsync(connection, ct, t, DbA, 100m);
            await InsertSizeAsync(connection, ct, t, DbB, 200m);
            await InsertSizeAsync(connection, ct, t, DbC, 300m);

            /* #7174: DbA is 100 of the server's 600 MB. One database picked must cost a sixth of the budget, not all of it. */
            var picked = await viewer.GetDatabaseSizeLatestWithCostShareAsync(ServerId, new[] { DbA }, 600m, cancellationToken: ct);
            Assert.Equal(100m, Math.Round((decimal)Assert.Single(picked).MonthlyCostShare!, 6));

            var ab = await viewer.GetDatabaseSizeLatestWithCostShareAsync(ServerId, AB, 600m, cancellationToken: ct);
            Assert.Equal(new[] { 100m, 200m }, ab.OrderBy(r => r.TotalSizeMb).Select(r => Math.Round((decimal)r.MonthlyCostShare!, 6)).ToArray());

            var all = await viewer.GetDatabaseSizeLatestWithCostShareAsync(ServerId, null, 600m, cancellationToken: ct);
            Assert.Equal(600m, Math.Round(all.Sum(r => (decimal)r.MonthlyCostShare!), 6));

            var noCost = await viewer.GetDatabaseSizeLatestWithCostShareAsync(ServerId, new[] { DbA }, 0m, cancellationToken: ct);
            Assert.Equal((decimal?)null, Assert.Single(noCost).MonthlyCostShare);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#13802: a recommendation captured on every run is one row at its newest state. A name the engine used again for another
    /// query stays its own row, a row without a query id or score is found too, and the filter still applies.</summary>
    [Fact]
    public async Task PlanCorrections_ARecommendationCapturedOnEveryRun_IsOneRowAtItsNewestState()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var viewer = new ViewerDataService(cs!);
        var bodySucceeded = false;
        try
        {
            using var connection = await SeedAsync(cs!, ct);
            var end = Naive(DateTime.UtcNow);
            Task Capture(string db, int minutesAgo, long? queryId, int? score, string state) => DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO plan_correction (collection_id, collection_time, server_id, server_name, database_name, recommendation_name, query_id, score, recommendation_state, implementation_script)
VALUES ($1,$2,$3,$4,$5,'PR_1',$6::bigint,$7::integer,$8,$9)",
                CollectionIdGenerator.Next(), end.AddMinutes(-minutesAgo), ServerId, ServerName, db,
                (object?)queryId ?? DBNull.Value, (object?)score ?? DBNull.Value, state, "script " + state);

            await Capture(DbA, 20, 11, 50, "Verifying");
            await Capture(DbA, 10, 11, 60, "Success");
            await Capture(DbA, 15, 11, 90, "Verifying");
            await Capture(DbA, 20, 22, 50, "Active");
            await Capture(DbA, 15, 22, 50, "Expired");
            await Capture(DbB, 18, null, null, "Active");

            var all = await viewer.GetPlanCorrectionsAsync(ServerId, end.AddHours(-1), end, cancellationToken: ct);
            Assert.Equal(
                new[] { (DbA, 11L, "Success", "script Success"), (DbA, 22L, "Expired", "script Expired"), (DbB, 0L, "Active", "script Active") },
                all.Select(r => (r.DatabaseName, r.QueryId ?? 0, r.RecommendationState, r.ImplementationScript)).ToArray());
            Assert.Equal(DbB, Assert.Single(await viewer.GetPlanCorrectionsAsync(ServerId, end.AddHours(-1), end, new[] { DbB }, ct)).DatabaseName);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#13802: when one capture holds more recommendations than the grid lists, the score decides which stay. Two rows of one
    /// recommendation at one instant are one row, the higher score. A row without a score is cut first.</summary>
    [Fact]
    public async Task PlanCorrections_ACaptureLargerThanTheGrid_KeepsTheHighestScores()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var viewer = new ViewerDataService(cs!);
        var bodySucceeded = false;
        try
        {
            using var connection = await SeedAsync(cs!, ct);
            var end = Naive(DateTime.UtcNow);
            const int cap = ViewerDataService.PlanCorrectionsRowCap;
            /* One instant, inserted low to high: name n has score 2n, and a second row one below it. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO plan_correction (collection_id, collection_time, server_id, server_name, database_name, recommendation_name, query_id, score, recommendation_state)
SELECT $1::bigint + 2 * n + copy, $2, $3, $4, $5, 'PR_' || n, n, 2 * n - copy, CASE copy WHEN 0 THEN 'High' ELSE 'Low' END
FROM generate_series(1, $6::integer) AS n CROSS JOIN generate_series(0, 1) AS copy",
                CollectionIdGenerator.Next(), end.AddMinutes(-10), ServerId, ServerName, DbA, cap + 5);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO plan_correction (collection_id, collection_time, server_id, server_name, database_name, recommendation_name, query_id, recommendation_state)
VALUES ($1, $2, $3, $4, $5, 'PR_none', 1, 'None')",
                CollectionIdGenerator.Next() + 1000, end.AddMinutes(-10), ServerId, ServerName, DbA);

            var rows = await viewer.GetPlanCorrectionsAsync(ServerId, end.AddHours(-1), end, cancellationToken: ct);
            Assert.Equal(Enumerable.Range(6, cap).Reverse().Select(n => ((int?)(2 * n), "High")).ToArray(), rows.Select(r => (r.Score, r.RecommendationState)).ToArray());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task DatabaseSizes_CostShare_UsesOneSnapshot_WhenANewCollectionLandsBetweenTheReads()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var viewer = new ViewerDataService(cs!);
        var bodySucceeded = false;
        try
        {
            using var connection = await SeedAsync(cs!, ct);
            var t = DateTime.UtcNow.AddMinutes(-5);
            await InsertSizeAsync(connection, ct, t, DbA, 100m);
            await InsertSizeAsync(connection, ct, t, DbB, 200m);

            /* #7174: a newer snapshot (DbA grown to 900 MB) lands after the filtered rows are read and before the server total is.
               DbA's share stays 100 of 300 MB, not 100 of 900. */
            var picked = await viewer.GetDatabaseSizeLatestWithCostShareAsync(
                ServerId, new[] { DbA }, 300m,
                betweenReads: () => InsertSizeAsync(connection, ct, DateTime.UtcNow.AddMinutes(-1), DbA, 900m),
                cancellationToken: ct);

            var a = Assert.Single(picked);
            Assert.Equal(100m, a.TotalSizeMb);
            Assert.Equal(100m, Math.Round((decimal)a.MonthlyCostShare!, 6));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task DatabaseSizes_AndStorageGrowth_Filter_KeepTheChosen_NoFilterIsUnchanged_MatchesTheMcpDatabaseSet()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        await using var viewer = new ViewerDataService(cs!);
        var bodySucceeded = false;
        try
        {
            using var connection = await SeedAsync(cs!, ct);
            var t = DateTime.UtcNow.AddMinutes(-5);
            await InsertSizeAsync(connection, ct, t, DbA, 100m);
            await InsertSizeAsync(connection, ct, t, DbB, 200m);
            await InsertSizeAsync(connection, ct, t, DbC, 300m);

            var all = await viewer.GetDatabaseSizeLatestAsync(ServerId, cancellationToken: ct);
            Assert.Equal(new[] { DbA, DbB, DbC }, all.Select(r => r.DatabaseName).Distinct().Order().ToArray());

            /* The MCP reader (unfiltered on this surface) names the same databases the unfiltered viewer read does. */
            var mcp = await DarlingObjectStatsReader.GetLatestDatabaseSizesAsync(postgres, ServerId, ct);
            Assert.Equal(mcp.Select(r => r.DatabaseName).Distinct().Order().ToArray(), all.Select(r => r.DatabaseName).Distinct().Order().ToArray());

            var ab = await viewer.GetDatabaseSizeLatestAsync(ServerId, AB, ct);
            Assert.Equal(new[] { DbA, DbB }, ab.Select(r => r.DatabaseName).Distinct().Order().ToArray());

            var summaryAll = await viewer.GetDatabaseSizeSummaryAsync(ServerId, 10, cancellationToken: ct);
            Assert.Equal(3, summaryAll.Count);
            var summary = await viewer.GetDatabaseSizeSummaryAsync(ServerId, 10, AB, ct);
            Assert.Equal(new[] { DbA, DbB }, summary.Select(r => r.DatabaseName).Order().ToArray());
            /* The cap applies after the filter: one slot of [A, B] is the bigger of the two, not C. */
            var capped = await viewer.GetDatabaseSizeSummaryAsync(ServerId, 1, AB, ct);
            Assert.Equal(new[] { DbB }, capped.Select(r => r.DatabaseName).ToArray());

            var growthAll = await viewer.GetStorageGrowthAsync(ServerId, cancellationToken: ct);
            Assert.Equal(new[] { DbA, DbB, DbC }, growthAll.Select(r => r.DatabaseName).Order().ToArray());
            var growth = await viewer.GetStorageGrowthAsync(ServerId, AB, ct);
            Assert.Equal(new[] { DbA, DbB }, growth.Select(r => r.DatabaseName).Order().ToArray());
            Assert.Empty(await viewer.GetStorageGrowthAsync(ServerId, new[] { "NoSuchDb", DbA.ToLowerInvariant() }, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task Pvs_Filter_NarrowsTheLatestGridAndTheTrend_TheTopFiveAreOfTheChosen()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var viewer = new ViewerDataService(cs!);
        var bodySucceeded = false;
        try
        {
            using var connection = await SeedAsync(cs!, ct);
            var now = DateTime.UtcNow;
            foreach (var t in new[] { now.AddHours(-2), now.AddMinutes(-5) })
            {
                await InsertPvsAsync(connection, ct, t, DbA, 10m);
                await InsertPvsAsync(connection, ct, t, DbB, 20m);
                await InsertPvsAsync(connection, ct, t, DbC, 30m);
                /* Six more databases bigger than A and B: unfiltered, the top five of the trend are all of these. */
                for (var i = 0; i < 6; i++)
                {
                    await InsertPvsAsync(connection, ct, t, $"DeskBig{i}", 100m + i);
                }
            }

            var all = await viewer.GetPvsStatsLatestAsync(ServerId, cancellationToken: ct);
            Assert.Equal(9, all.Count);
            var ab = await viewer.GetPvsStatsLatestAsync(ServerId, AB, ct);
            Assert.Equal(new[] { DbB, DbA }, ab.Select(r => r.DatabaseName).ToArray());

            var trendAll = await viewer.GetPvsTrendAsync(ServerId, now.AddDays(-1), cancellationToken: ct);
            Assert.DoesNotContain(trendAll, p => p.DatabaseName is DbA or DbB);
            var trend = await viewer.GetPvsTrendAsync(ServerId, now.AddDays(-1), AB, ct);
            Assert.Equal(new[] { DbA, DbB }, trend.Select(p => p.DatabaseName).Distinct().Order().ToArray());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    internal static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    internal static async Task<NpgsqlConnection> SeedAsync(string cs, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        return connection;
    }

    internal static Task InsertIndexRowAsync(NpgsqlConnection connection, CancellationToken ct, DateTime t, string? db, string table, long rowLockWaitMs) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO index_object_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_id, table_name, index_id, index_name, index_type_desc, reserved_mb, used_mb, total_rows, row_lock_wait_count, row_lock_wait_in_ms, page_lock_wait_count, page_lock_wait_in_ms, index_lock_promotion_count, page_latch_wait_in_ms, page_io_latch_wait_in_ms)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21)",
            CollectionIdGenerator.Next(), t, ServerId, ServerName, db, "dbo", 100, table, 1,
            "PK_" + table, "CLUSTERED", 90m, 85m, 500_000L, 80L, rowLockWaitMs, 5L, 60L, 2L, 30L, 10L);

    internal static Task InsertConfigAsync(NpgsqlConnection connection, CancellationToken ct, DateTime t, string? db, bool optimizedLocking) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO database_config (config_id, capture_time, server_id, server_name, database_name, is_optimized_locking_on) VALUES ($1,$2,$3,$4,$5,$6)",
            CollectionIdGenerator.Next(), Naive(t), ServerId, ServerName, db, optimizedLocking);

    internal static Task InsertFileIoAsync(NpgsqlConnection connection, CancellationToken ct, DateTime t, string db, string file, long reads) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb, delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)",
            CollectionIdGenerator.Next(), Naive(t), ServerId, ServerName, db, file, "ROWS", "D:\\data\\" + file, 1000m, reads, 5L, reads * 8192, 40960L, reads * 2, 10L, 60);

    internal static Task InsertSizeAsync(NpgsqlConnection connection, CancellationToken ct, DateTime t, string db, decimal sizeMb) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, file_id, file_type_desc, file_name, physical_name, total_size_mb, used_size_mb)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
            CollectionIdGenerator.Next(), Naive(t), ServerId, ServerName, db, 5, 1, "ROWS", db + "_data", "C:\\data\\" + db + ".mdf", sizeMb, sizeMb / 2);

    internal static Task InsertPvsAsync(NpgsqlConnection connection, CancellationToken ct, DateTime t, string db, decimal pvsMb) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pvs_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, is_accelerated_database_recovery_on, persistent_version_store_size_mb, database_data_size_mb)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
            CollectionIdGenerator.Next(), Naive(t), ServerId, ServerName, db, 7, true, pvsMb, 1000m);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM index_object_stats WHERE server_id = {ServerId}; DELETE FROM file_io_stats WHERE server_id = {ServerId}; "
            + $"DELETE FROM database_size_stats WHERE server_id = {ServerId}; DELETE FROM pvs_stats WHERE server_id = {ServerId}; DELETE FROM database_config WHERE server_id = {ServerId}; "
            + $"DELETE FROM plan_correction WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};",
            connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}

/* #1776 own-store: the one test here mints its own database, so it cannot race the shared one. */
/// <summary>
/// #5312: the Darling viewer's tabs hand the saved database filter to their reads. Own database
/// (<see cref="ScratchPostgres"/>), and the theme collection because the tabs are built with the viewer's resources.
/// </summary>
[Collection("application-theme")]
public sealed class DesktopDatabaseFilterTabLiveTests
{
    /// <summary>
    /// The tabs' own loads, run unshown against the store: the File I/O sub-tabs and the FinOps reads (sizes, size chart,
    /// PVS grid and trend, storage growth, locking) show the saved filter's database alone. The health score's free-space
    /// read stays server wide, so the filter does not move the score.
    /// </summary>
    [Fact]
    public async Task TheViewersTabs_ReadOnlyTheSavedFilterDatabases_AndTheHealthScoreStaysServerWide()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var storeDir = Path.Combine(Path.GetTempPath(), "FilterTabs_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(storeDir);
        try
        {
            using var connection = await SeedAsync(scratch.ConnectionString, ct);
            var now = DateTime.UtcNow;
            foreach (var (db, size, on) in new[] { (DbA, 100m, false), (DbB, 1000m, true) })
            {
                await InsertFileIoAsync(connection, ct, now.AddMinutes(-20), db, db + ".mdf", 100);
                await InsertFileIoAsync(connection, ct, now.AddMinutes(-10), db, db + ".mdf", 100);
                await InsertSizeAsync(connection, ct, now.AddMinutes(-5), db, size);
                await InsertPvsAsync(connection, ct, now.AddMinutes(-5), db, 10m);
                await InsertIndexRowAsync(connection, ct, Naive(now.AddMinutes(-5)), db, "t", 100);
                await InsertConfigAsync(connection, ct, now.AddMinutes(-5), db, on);
            }

            /* A's file is full and B's is empty, so the server's free-space score differs from A's own. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE database_size_stats SET used_size_mb = CASE WHEN database_name = $2 THEN total_size_mb ELSE 0 END WHERE server_id = $1", ServerId, DbA);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization) VALUES ($1, $2, $3, $4, $2, 40, 1)",
                CollectionIdGenerator.Next(), Naive(now.AddMinutes(-5)), ServerId, ServerName);

            /* The utilization read returns no row without a memory sample. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb, target_server_memory_mb, total_server_memory_mb, buffer_pool_mb) VALUES ($1, $2, $3, $4, 16000, 8000, 12000, 12000, 8000)",
                CollectionIdGenerator.Next(), Naive(now.AddMinutes(-5)), ServerId, ServerName);

            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, deadlock_graph_xml) VALUES ($1, $2, $3, $4, $2, '<deadlock/>')",
                CollectionIdGenerator.Next(), Naive(now.AddMinutes(-5)), ServerId, ServerName);

            var server = new DarlingServer(ServerId, ServerName, ServerName, isEnabled: true, sqlMajorVersion: 16);
            var unfilteredStore = new ViewerServerStore(Path.Combine(storeDir, "unfiltered.json"));
            var filteredStore = new ViewerServerStore(Path.Combine(storeDir, "filtered.json"));
            filteredStore.SetViewFilterDatabases(ServerName, [DbA]);

            StaTestThread.Run(async () =>
            {
                var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
                ResourceDictionary[] theme =
                [
                    new() { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") },
                    new() { Source = ThemeManager.SharedStylesUri },
                ];
                foreach (var dictionary in theme)
                {
                    app.Resources.MergedDictionaries.Add(dictionary);
                }

                try
                {
                    var serverTab = new ViewerServerTab(viewer, server, serverStore: filteredStore);
                    try
                    {
                        var subTabs = Named<TabControl>(serverTab, "FileIoSubTabs");
                        foreach (var (index, charts) in new[]
                        {
                            (0, new[] { "FileIoReadChart", "FileIoWriteChart" }),
                            (1, new[] { "FileIoReadThroughputChart", "FileIoWriteThroughputChart" }),
                        })
                        {
                            subTabs.SelectedIndex = index;
                            await Load(serverTab, "LoadFileIoAsync", new object?[] { null });
                            foreach (var chart in charts)
                            {
                                var drawn = Legends(serverTab, chart);
                                Assert.NotEmpty(drawn);
                                Assert.All(drawn, legend => Assert.StartsWith(DbA, legend, StringComparison.Ordinal));
                            }
                        }
                    }
                    finally
                    {
                        serverTab.Dispose();
                    }

                    /* #13967: the sub-tabs that chart deadlocks say that the filter does not limit them. The two lists, which it does limit, do not. */
                    foreach (var (store, line) in new[] { (filteredStore, DeadlockScopeNote.Screen), (unfilteredStore, "") })
                    {
                        var blockingTab = new ViewerServerTab(viewer, server, serverStore: store);
                        try
                        {
                            foreach (var (index, note, expected) in new[]
                            {
                                (0, "BlockingTrendsSeparatelyMonitoredNote", line),
                                (1, "BlockingStatsSeparatelyMonitoredNote", line),
                                (3, "BlockingSeparatelyMonitoredNote", ""),
                                (4, "DeadlockSeparatelyMonitoredNote", ""),
                            })
                            {
                                Named<TabControl>(blockingTab, "BlockingSubTabs").SelectedIndex = index;
                                await Load(blockingTab, "LoadBlockingAsync", new object?[] { null });
                                var shown = Named<TextBlock>(blockingTab, note);
                                Assert.Equal(expected, shown.Text);
                                Assert.Equal(expected.Length == 0 ? Visibility.Collapsed : Visibility.Visible, shown.Visibility);
                            }

                            /* The strip above the Deadlocks list counts every database, so its own label says so. */
                            Assert.Equal(DeadlockScopeNote.StripLabel(ReferenceEquals(store, filteredStore)),
                                ((TextBlock)Named<FrameworkElement>(blockingTab, "DeadlockSlicer").FindName("MetricLabel")).Text);
                        }
                        finally
                        {
                            blockingTab.Dispose();
                        }
                    }

                    async Task<(FinOpsTab Tab, string Score)> Utilization(ViewerServerStore store)
                    {
                        var tab = new FinOpsTab();
                        tab.Initialize(viewer, store);
                        tab.SetServers([server], ServerId);
                        await Load(tab, "LoadFinOpsUtilizationAsync", [null]);
                        return (tab, Named<TextBlock>(tab, "FinOpsHealthScoreText").Text);
                    }

                    var unfiltered = await Utilization(unfilteredStore);
                    var (finOps, score) = await Utilization(filteredStore);
                    Assert.StartsWith("Health: ", score, StringComparison.Ordinal);
                    Assert.Equal(unfiltered.Score, score);
                    Assert.Equal(new[] { DbA }, Named<ItemsControl>(finOps, "FinOpsDbSizeChart").Items.OfType<DatabaseSizeSummaryRow>().Select(r => r.DatabaseName));

                    await Load(finOps, "LoadFinOpsDatabaseSizesAsync");
                    Assert.Equal(new[] { DbA }, Named<DataGrid>(finOps, "FinOpsDatabaseSizesDataGrid").Items.OfType<DatabaseSizeRow>().Select(r => r.DatabaseName));

                    await Load(finOps, "LoadFinOpsPvsStatsAsync");
                    Assert.Equal(new[] { DbA }, Named<DataGrid>(finOps, "FinOpsPvsStatsDataGrid").Items.OfType<PvsStatsRow>().Select(r => r.DatabaseName));
                    var trend = Legends(finOps, "FinOpsPvsTrendChart");
                    Assert.NotEmpty(trend);
                    Assert.All(trend, legend => Assert.StartsWith(DbA, legend, StringComparison.Ordinal));

                    await Load(finOps, "LoadFinOpsStorageGrowthAsync", new object?[] { null });
                    Assert.Equal(new[] { DbA }, Named<DataGrid>(finOps, "FinOpsStorageGrowthDataGrid").Items.OfType<StorageGrowthRow>().Select(r => r.DatabaseName));

                    await Load(finOps, "LoadFinOpsIndexLockingAsync");
                    Assert.Equal(new[] { "All databases", DbA }, Named<ComboBox>(finOps, "FinOpsLockingDbSelector").Items.OfType<string>());
                    Assert.Equal(new[] { DbA }, Named<DataGrid>(finOps, "FinOpsIndexLockingDataGrid").Items.OfType<IndexLockingRow>().Select(r => r.DatabaseName));
                    Assert.Equal("", Named<TextBlock>(finOps, "FinOpsOptimizedLockingNote").Text);   // only B has optimized locking
                }
                finally
                {
                    foreach (var dictionary in theme)
                    {
                        app.Resources.MergedDictionaries.Remove(dictionary);
                    }
                }
            });
        }
        finally
        {
            try { Directory.Delete(storeDir, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }

    private static Task Load(object tab, string method, object?[]? args = null) =>
        (Task)tab.GetType().GetMethods(BindingFlags.Instance | BindingFlags.NonPublic)
            .Single(m => m.Name == method && m.GetParameters().Length == (args?.Length ?? 0))
            .Invoke(tab, args)!;

    private static T Named<T>(FrameworkElement tab, string name) => (T)tab.FindName(name);

    private static List<string> Legends(FrameworkElement tab, string chart) =>
        Named<WpfPlot>(tab, chart).Plot.PlottableList.SelectMany(p => p.LegendItems).Select(i => i.LabelText)
            .Where(t => t.StartsWith("Desk", StringComparison.Ordinal)).ToList();
}
