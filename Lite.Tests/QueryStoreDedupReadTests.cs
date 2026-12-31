/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;
using QueryStoreBackfillState = PerformanceMonitor.Collectors.QueryStoreBackfillState;

namespace Lite.Tests;

/// <summary>
/// Real-DuckDB round-trip pins for #1841: the Query Store aggregate reads must count a re-collected
/// runtime-stats interval ONCE, at its latest cumulative values.
///
/// <para>query_store_stats rows are CUMULATIVE per-interval snapshots. The collector is incremental on
/// last_execution_time, so the OPEN interval is re-fetched every cycle and stored again with a growing
/// execution_count. Live evidence on issue #1841: the same (server, database, query_id, plan_id) appeared
/// up to 496 times inside ONE hour bucket. Every read that SUMs raw rows counted that interval's work 496
/// times.</para>
///
/// <para>The seed reproduces both live shapes at once: interval A is collected four times with a
/// FLAT execution_count of 1 (the 496x shape — one interval, many collections), and interval B is
/// collected three times with a GROWING execution_count (10 -> 25 -> 40, the cumulative shape). The
/// assertions are written against the true totals, so they fail loudly against an un-deduped read.</para>
/// </summary>
public sealed class QueryStoreDedupReadTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = 8841;
    private const string Db = "DedupDb";

    private readonly DuckDbInitializer _duckDb;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public QueryStoreDedupReadTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    public void Dispose() => _seedConn?.Dispose();

    /* Every seeded collection lands inside ONE date_trunc('hour') bucket so the slicer assertion is about
       dedup and not about bucket boundaries, and the whole bucket sits comfortably inside hoursBack: 24.
       hoursBack (not fromDate/toDate) on purpose: GetTimeRange applies ServerTimeHelper.UtcOffsetMinutes
       to an explicit range, which would make these fixed timestamps depend on the machine's server-time
       offset. Floored to the hour, then to whole seconds by construction — DuckDB TIMESTAMP is
       microsecond-resolution, so raw DateTime ticks would not survive the round trip. */
    private static readonly DateTime BucketStart = HourFloor(DateTime.UtcNow.AddHours(-3));

    private static DateTime HourFloor(DateTime t) =>
        DateTime.SpecifyKind(new DateTime(t.Ticks - (t.Ticks % TimeSpan.TicksPerHour)), DateTimeKind.Unspecified);

    /* Interval identity: a runtime-stats interval has a stable first_execution_time. */
    private static readonly DateTime FirstExecA = BucketStart.AddMinutes(1);
    private static readonly DateTime FirstExecB = BucketStart.AddMinutes(2);

    private async Task<DuckDBConnection> SeedConnectionAsync()
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }
        return _seedConn;
    }

    /// <param name="intervalId">
    /// #1841 tier 2's real interval identity. NULL seeds a LEGACY row — one collected before the collector
    /// stored the identity — which is what the mixed-window arms have to keep handling.
    /// </param>
    /// <param name="intervalStart">
    /// When the interval STARTED (UTC). NULL alongside a NULL id is the legacy shape; the reads fall back
    /// to collection_time placement for exactly these rows.
    /// </param>
    /// <param name="intervalEnd">
    /// When the interval ENDED (UTC, #4765). NULL is a row collected before the column existed; the duration
    /// trend then rates the point over the spacing to the previous stored point, as it always did.
    /// </param>
    private async Task SeedAsync(
        DateTime collectionTime,
        long queryId,
        long planId,
        DateTime? firstExecutionTime,
        long executionCount,
        long avgCpuUs,
        long avgDurationUs,
        long avgReads,
        string? queryHash,
        long? intervalId = null,
        DateTime? intervalStart = null,
        DateTime? intervalEnd = null,
        long avgWrites = 0,
        long avgPhysicalReads = 0,
        string executionType = "Regular",
        string? moduleName = null,
        string? replicaRole = null,
        string databaseName = Db,
        string? queryText = null,
        bool withoutText = false)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     module_name, query_text, query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
     avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads,
     query_plan_hash, is_forced_plan, force_failure_count,
     runtime_stats_interval_id, interval_start_time_utc, interval_end_time_utc, replica_role)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = "DedupSrv" });
        cmd.Parameters.Add(new DuckDBParameter { Value = databaseName });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryId });
        cmd.Parameters.Add(new DuckDBParameter { Value = planId });
        cmd.Parameters.Add(new DuckDBParameter { Value = executionType });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)firstExecutionTime ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)moduleName ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = withoutText ? DBNull.Value : queryText ?? $"SELECT {queryId}" });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)queryHash ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = executionCount });
        cmd.Parameters.Add(new DuckDBParameter { Value = avgCpuUs });
        cmd.Parameters.Add(new DuckDBParameter { Value = avgDurationUs });
        cmd.Parameters.Add(new DuckDBParameter { Value = avgReads });
        cmd.Parameters.Add(new DuckDBParameter { Value = avgWrites });
        cmd.Parameters.Add(new DuckDBParameter { Value = avgPhysicalReads });
        cmd.Parameters.Add(new DuckDBParameter { Value = $"0xPLAN{planId}" });
        cmd.Parameters.Add(new DuckDBParameter { Value = false });
        cmd.Parameters.Add(new DuckDBParameter { Value = 0L });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)intervalId ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)intervalStart ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)intervalEnd ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)replicaRole ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>
    /// Interval A — the 496x shape: ONE interval, execution_count never moves off 1, collected four times.
    /// True work: 1 execution, 1,000us CPU, 2,000us duration, 7 reads. An un-deduped SUM reports 4x that.
    /// Interval B — the cumulative shape: execution_count and the averages both grow as the interval
    /// accumulates. True work is the LAST snapshot only: 40 x 300us CPU, 40 x 7,000us duration, 40 x 5 reads.
    /// An un-deduped SUM reports 10x100 + 25x200 + 40x300 = 18,000us of CPU against a true 12,000us.
    /// </summary>
    /* Both intervals START in BucketStart's hour and are collected inside it, so the bucket assertions
       below are about DEDUP and not about placement — the placement fix has its own test, where the two
       hours deliberately disagree. Seeded WITH the tier-2 identity so the reads exercise the real key;
       the legacy (identity-NULL) generation has its own coverage. */
    private const long IntervalIdA = 9101;
    private const long IntervalIdB = 9102;

    private async Task SeedBothIntervalShapesAsync()
    {
        foreach (var minute in new[] { 5, 10, 15, 20 })
        {
            await SeedAsync(BucketStart.AddMinutes(minute), queryId: 1, planId: 11, FirstExecA,
                executionCount: 1, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 7, queryHash: "0xHASH_A",
                intervalId: IntervalIdA, intervalStart: BucketStart);
        }

        var growth = new (int Minute, long Execs, long Cpu, long Dur)[]
        {
            (5, 10L, 100L, 5_000L),
            (10, 25L, 200L, 6_000L),
            (15, 40L, 300L, 7_000L),
        };
        foreach (var g in growth)
        {
            await SeedAsync(BucketStart.AddMinutes(g.Minute), queryId: 2, planId: 22, FirstExecB,
                executionCount: g.Execs, avgCpuUs: g.Cpu, avgDurationUs: g.Dur, avgReads: 5, queryHash: "0xHASH_B",
                intervalId: IntervalIdB, intervalStart: BucketStart);
        }
    }

    /* True deduped totals for the single hour bucket, in the units the reads return. The un-deduped
       figures beside them are what the pre-#1841 queries returned for this same seed (4 collections of
       interval A, plus B's 10x, 25x and 40x snapshots all summed).
       CPU:      (1 x 1,000 + 40 x 300) / 1000                                   = 13 ms   (un-deduped: 22 ms)
       Duration: (1 x 2,000 + 40 x 7,000) / 1000                                 = 282 ms  (un-deduped: 488 ms)
       Reads:     1 x 7 + 40 x 5                                                 = 207     (un-deduped: 403) */
    private const double TrueBucketCpuMs = 13.0;
    private const double TrueBucketDurationMs = 282.0;
    private const double TrueBucketReads = 207.0;

    [Fact]
    public async Task SlicerBucket_CountsARecollectedIntervalOnce_AtItsLatestValues()
    {
        await SeedBothIntervalShapesAsync();

        var buckets = await new LocalDataService(_duckDb).GetQueryStoreSlicerDataAsync(ServerId, hoursBack: 24);

        var bucket = Assert.Single(buckets);
        Assert.Equal(2, bucket.SessionCount); /* COUNT(DISTINCT query_id) — unaffected, guards the seed */
        Assert.Equal(TrueBucketCpuMs, bucket.TotalCpu, precision: 6);
        Assert.Equal(TrueBucketDurationMs, bucket.TotalElapsed, precision: 6);
        Assert.Equal(TrueBucketReads, bucket.TotalReads, precision: 6);
    }

    /// <summary>#12644: query_id starts at 1 in each database, so the same id in two databases is two queries.</summary>
    [Fact]
    public async Task SlicerBucket_CountsTheSameQueryIdInTwoDatabasesAsTwoQueries()
    {
        foreach (var database in new[] { Db, "OtherDb" })
        {
            await SeedAsync(BucketStart.AddMinutes(5), queryId: 7, planId: 77, FirstExecA,
                executionCount: 1, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 1, queryHash: "0xTWO",
                intervalId: 9401, intervalStart: BucketStart, databaseName: database);
        }

        var bucket = Assert.Single(await new LocalDataService(_duckDb).GetQueryStoreSlicerDataAsync(ServerId, hoursBack: 24));

        Assert.Equal(2, bucket.SessionCount);
    }

    /// <summary>
    /// #3530: the slicer's reader mapped BOTH read fields to ordinal 4 and never read ordinal 6, so the
    /// SELECT's total_physical_reads was computed and dropped on the floor. The seed's three I/O columns
    /// carry values no other column can reproduce — equal fixture values are exactly how the slip stayed
    /// invisible, so distinct-per-column is the point of this test, not a nicety.
    /// </summary>
    [Fact]
    public async Task SlicerBucket_MapsWritesAndPhysicalReads_ToTheirOwnColumns()
    {
        await SeedAsync(BucketStart.AddMinutes(5), queryId: 7, planId: 77, FirstExecA,
            executionCount: 10, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 11, queryHash: "0xIOMAP",
            intervalId: 9301, intervalStart: BucketStart, avgWrites: 3, avgPhysicalReads: 5);

        var service = new LocalDataService(_duckDb);
        var bucket = Assert.Single(await service.GetQueryStoreSlicerDataAsync(ServerId, hoursBack: 24));

        /* 10 executions x the averages: logical 110, writes 30, physical 50 — all pairwise distinct.
           TotalReads and TotalLogicalReads are deliberate aliases of the LOGICAL aggregate (ordinal 4),
           the same shape the query-stats slicer maps; physical rides its own column at ordinal 6. */
        Assert.Equal(110.0, bucket.TotalReads, precision: 6);
        Assert.Equal(110.0, bucket.TotalLogicalReads, precision: 6);
        Assert.Equal(30.0, bucket.TotalWrites, precision: 6);
        Assert.Equal(50.0, bucket.TotalPhysicalReads, precision: 6);

        /* #3547's data half: the slicer OVERLAY reads the same rows through the timeline, whose SELECT
           carried no physical column at all — so a physical-sorted chart had nothing honest to draw.
           Same distinct values, so a logical/physical swap on either side goes red here. (The overlay's
           metric->field switch itself is WPF code-behind, untestable here like its sibling arms.) */
        var point = Assert.Single(await service.GetQueryStoreItemTimelineAsync(ServerId, Db, queryId: 7, planId: 77, hoursBack: 24));
        Assert.Equal(110.0, point.Reads, precision: 6);
        Assert.Equal(50.0, point.PhysicalReads, precision: 6);
    }

    [Fact]
    public async Task TopQueries_ReportTheLatestCumulativeExecutionCount_NotTheSumOfSnapshots()
    {
        await SeedBothIntervalShapesAsync();

        var rows = await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(ServerId, hoursBack: 24);

        var a = Assert.Single(rows, r => r.QueryId == 1);
        var b = Assert.Single(rows, r => r.QueryId == 2);

        /* Four collections of one 1-execution interval is ONE execution, not four. */
        Assert.Equal(1L, a.TotalExecutions);
        /* 10 -> 25 -> 40 is one interval that reached 40, not 75 executions. */
        Assert.Equal(40L, b.TotalExecutions);

        /* The averages must come from the LATEST snapshot of the interval, not be an avg-of-avgs across
           re-collections (which would give B (5000+6000+7000)/3 = 6.0 ms). */
        Assert.Equal(2.0, a.AvgDurationMs, precision: 6);
        Assert.Equal(7.0, b.AvgDurationMs, precision: 6);
        Assert.Equal(0.3, b.AvgCpuTimeMs, precision: 6);
    }

    /// <summary>#14177: a cleared Query Store gives a query_id to another statement. Each hash of the id shows its own text, also when its
    /// newest row holds none and when the hash is NULL.</summary>
    [Fact]
    public async Task TopQueries_AReusedQueryId_ShowsEachHashWithItsOwnText()
    {
        Task RowAsync(int minute, long planId, string? hash, string? text) =>
            SeedAsync(BucketStart.AddMinutes(minute), 5, planId, BucketStart.AddMinutes(minute - 1), 10, 100, 1_000, 1, hash,
                intervalId: 9200 + minute, intervalStart: BucketStart, queryText: text, withoutText: text is null);

        await RowAsync(5, 51, "0xOLD", "SELECT old_statement");
        await RowAsync(10, 51, "0xOLD", null);
        await RowAsync(15, 52, null, "SELECT no_hash");
        await RowAsync(20, 53, "0xNEW", "SELECT new_statement");

        var rows = await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(ServerId, hoursBack: 24);

        var texts = rows.ToDictionary(r => r.QueryHash, r => r.QueryText);
        Assert.Equal(3, texts.Count);
        Assert.Equal("SELECT old_statement", texts["0xOLD"]);
        Assert.Equal("SELECT no_hash", texts[""]);
        Assert.Equal("SELECT new_statement", texts["0xNEW"]);
    }

    /// <summary>#13415: the store holds 0 for three Query Store figures that SQL Server 2016 does not have. The grid and the history give null
    /// for them there, and the stored 0 for a newer or an unknown version.</summary>
    [Theory]
    [InlineData("13.0.5026.0", null)]
    [InlineData("14.0.3456.2", 0.0)]
    [InlineData(null, 0.0)]
    public async Task TheFigures2016DoesNotHave_AreNullOnlyThere(string? productVersion, double? expected)
    {
        await SeedBothIntervalShapesAsync();
        using (_duckDb.AcquireReadLock())
        {
            var connection = await SeedConnectionAsync();
            using var setup = connection.CreateCommand();
            setup.CommandText = "UPDATE query_store_stats SET avg_num_physical_io_reads = 0, min_num_physical_io_reads = 0, max_num_physical_io_reads = 0, avg_log_bytes_used = 0, min_log_bytes_used = 0, max_log_bytes_used = 0, avg_tempdb_space_used = 0, min_tempdb_space_used = 0, max_tempdb_space_used = 0";
            await setup.ExecuteNonQueryAsync();
            if (productVersion is not null)
            {
                setup.CommandText = $"INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition) VALUES (1, TIMESTAMP '2026-01-01', {ServerId}, 's', 'Enterprise Edition', '{productVersion}', 'RTM', 3)";
                await setup.ExecuteNonQueryAsync();
            }
        }

        var service = new LocalDataService(_duckDb);
        var grid = Assert.Single(await service.GetQueryStoreTopQueriesAsync(ServerId, hoursBack: 24), r => r.QueryId == 1);
        var history = (await service.GetQueryStoreHistoryAsync(ServerId, Db, 1, hoursBack: 24))[0];

        double?[] figures =
        [
            history.AvgNumPhysicalReads, history.MinNumPhysicalReads, history.MaxNumPhysicalReads, history.AvgLogMb, history.MinLogMb, history.MaxLogMb,
            history.AvgTempdbMb, history.MinTempdbMb, history.MaxTempdbMb,
            grid.AvgNumPhysicalIoReads, grid.MinNumPhysicalIoReads, grid.MaxNumPhysicalIoReads, grid.AvgLogBytesUsed, grid.MinLogBytesUsed, grid.MaxLogBytesUsed,
            grid.AvgTempdbSpaceUsed, grid.MinTempdbSpaceUsed, grid.MaxTempdbSpaceUsed,
        ];
        Assert.All(figures, figure => Assert.Equal(expected, figure));
        Assert.Equal(2.0, grid.AvgDurationMs, precision: 6);
    }

    [Fact]
    public async Task TopQueries_ExecutionTypeFilterSeparatesOutcomesBeforeRanking()
    {
        await SeedAsync(BucketStart.AddMinutes(5), 201, 2001, FirstExecA, 100, 1_000, 2_000, 1,
            "0xREG", intervalId: 9401, intervalStart: BucketStart, executionType: "Regular");
        await SeedAsync(BucketStart.AddMinutes(6), 202, 2002, FirstExecB, 3, 200, 500, 1,
            "0xABORT", intervalId: 9402, intervalStart: BucketStart, executionType: "Aborted");
        await SeedAsync(BucketStart.AddMinutes(7), 203, 2003, FirstExecB.AddMinutes(1), 2, 300, 700, 1,
            "0xEX", intervalId: 9403, intervalStart: BucketStart, executionType: "Exception");

        var service = new LocalDataService(_duckDb);
        var aborted = Assert.Single(await service.GetQueryStoreTopQueriesAsync(ServerId, 24, executionType: "Aborted"));
        var exception = Assert.Single(await service.GetQueryStoreTopQueriesAsync(ServerId, 24, executionType: "Exception"));

        Assert.Equal("Aborted", aborted.ExecutionTypeDesc);
        Assert.Equal("Exception", exception.ExecutionTypeDesc);
    }

    /// <summary>
    /// The case the outcome split exists for: ONE plan, ONE interval, two outcomes. Query Store writes a
    /// runtime-stats row per (plan, interval, execution type), and the grouping used to MAX() the outcome, so
    /// this pair came back as one "Regular" row of 103 executions whose average blended the aborted executions'
    /// 30-second duration into the plan's 2 ms one. The test above seeds one outcome per query and cannot see
    /// that; this one fails on the old grouping.
    /// </summary>
    [Fact]
    public async Task TopQueries_OnePlanWithTwoOutcomes_ReturnsOneRowPerOutcome()
    {
        await SeedAsync(BucketStart.AddMinutes(5), 301, 3001, FirstExecA, 100, 1_000, 2_000, 1,
            "0xMIXED", intervalId: 9501, intervalStart: BucketStart, executionType: "Regular");
        await SeedAsync(BucketStart.AddMinutes(5), 301, 3001, FirstExecA, 3, 30_000, 30_000_000, 1,
            "0xMIXED", intervalId: 9501, intervalStart: BucketStart, executionType: "Aborted");

        var service = new LocalDataService(_duckDb);
        var rows = (await service.GetQueryStoreTopQueriesAsync(ServerId, 24)).Where(r => r.QueryId == 301).ToList();

        Assert.Equal(2, rows.Count);
        var regular = Assert.Single(rows, r => r.ExecutionTypeDesc == "Regular");
        var abortedRow = Assert.Single(rows, r => r.ExecutionTypeDesc == "Aborted");
        Assert.Equal(100L, regular.TotalExecutions);
        Assert.Equal(2.0, regular.AvgDurationMs, precision: 6);
        Assert.Equal(3L, abortedRow.TotalExecutions);
        Assert.Equal(30_000.0, abortedRow.AvgDurationMs, precision: 6);

        /* Filtered, the plan's aborted executions alone: the filter runs before the dedup's ROW_NUMBER, which
           cannot change the winner because the outcome is in the partition. */
        var onlyAborted = Assert.Single(await service.GetQueryStoreTopQueriesAsync(ServerId, 24, executionType: "Aborted"));
        Assert.Equal(3001L, onlyAborted.PlanId);
        Assert.Equal(3L, onlyAborted.TotalExecutions);
    }

    [Fact]
    public async Task TopQueries_ModuleFilterRunsBeforeRankingAndReturnsModuleName()
    {
        await SeedAsync(BucketStart.AddMinutes(5), 101, 1001, FirstExecA, 100, 20_000, 50_000, 1,
            "0xHIGH", intervalId: 9301, intervalStart: BucketStart, moduleName: "dbo.usp_HighCost");
        await SeedAsync(BucketStart.AddMinutes(6), 102, 1002, FirstExecB, 2, 100, 200, 1,
            "0xTARGET", intervalId: 9302, intervalStart: BucketStart, moduleName: "dbo.usp_Target");

        var rows = await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(
            ServerId, hoursBack: 24, top: 1, moduleName: "dbo.usp_Target");

        var row = Assert.Single(rows);
        Assert.Equal(102L, row.QueryId);
        Assert.Equal("dbo.usp_Target", row.ModuleName);
    }

    [Fact]
    public async Task TopQueries_ModuleFilterRunsAfterIntervalDedup()
    {
        await SeedAsync(BucketStart.AddMinutes(5), 104, 1004, FirstExecA, 10, 100, 200, 1,
            "0xRENAMED", intervalId: 9304, intervalStart: BucketStart, moduleName: "dbo.usp_OldName");
        await SeedAsync(BucketStart.AddMinutes(10), 104, 1004, FirstExecA, 40, 200, 300, 1,
            "0xRENAMED", intervalId: 9304, intervalStart: BucketStart, moduleName: "dbo.usp_NewName");

        var service = new LocalDataService(_duckDb);
        Assert.Empty(await service.GetQueryStoreTopQueriesAsync(ServerId, 24, moduleName: "dbo.usp_OldName"));
        var current = Assert.Single(await service.GetQueryStoreTopQueriesAsync(ServerId, 24, moduleName: "dbo.usp_NewName"));
        Assert.Equal(40L, current.TotalExecutions);
        Assert.Equal("dbo.usp_NewName", current.ModuleName);
    }

    /// <summary>
    /// Both filters at once, behind a database list (#4057 on top of #4060). DuckDB binds $N by position, so the
    /// database names, the outcome and the module must each land in their own slot; one slot off binds the module
    /// name to execution_type_desc and nothing matches.
    /// </summary>
    [Fact]
    public async Task TopQueries_DatabaseOutcomeAndModuleFilters_EachBindTheirOwnSlot()
    {
        await SeedAsync(BucketStart.AddMinutes(5), 401, 4001, FirstExecA, 50, 1_000, 2_000, 1,
            "0xTARGET2", intervalId: 9601, intervalStart: BucketStart, moduleName: "dbo.usp_Target");
        await SeedAsync(BucketStart.AddMinutes(5), 401, 4001, FirstExecA, 2, 30_000, 30_000_000, 1,
            "0xTARGET2", intervalId: 9601, intervalStart: BucketStart, executionType: "Aborted", moduleName: "dbo.usp_Target");
        await SeedAsync(BucketStart.AddMinutes(6), 402, 4002, FirstExecB, 9, 1_000, 60_000_000, 1,
            "0xOTHER2", intervalId: 9602, intervalStart: BucketStart, executionType: "Aborted", moduleName: "dbo.usp_Other");

        var row = Assert.Single(await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(
            ServerId, 24, databaseNames: new[] { Db }, executionType: "Aborted", moduleName: "dbo.usp_Target"));
        Assert.Equal(401L, row.QueryId);
        Assert.Equal("Aborted", row.ExecutionTypeDesc);
        Assert.Equal("dbo.usp_Target", row.ModuleName);
        Assert.Equal(2L, row.TotalExecutions);
    }

    [Fact]
    public async Task Comparison_WeightsEachIntervalOnce_InBothWindows()
    {
        await SeedBothIntervalShapesAsync();

        /* The comparison takes explicit UTC ranges rather than hoursBack. Both windows cover the same
           seeded bucket, so a correct read reports identical current and baseline numbers — any dedup
           asymmetry between the two arms would show up as a spurious delta. */
        var start = BucketStart.AddMinutes(-1);
        var end = BucketStart.AddMinutes(59);

        var rows = await new LocalDataService(_duckDb)
            .GetQueryStoreComparisonAsync(ServerId, start, end, start, end);

        var b = Assert.Single(rows, r => r.QueryHash == "0xHASH_B");
        Assert.Equal(40L, b.ExecutionCount);
        Assert.Equal(40L, b.BaselineExecutionCount);
        Assert.Equal(7.0, b.AvgDurationMs, precision: 6);
        Assert.Equal(0.3, b.AvgCpuMs, precision: 6);

        var a = Assert.Single(rows, r => r.QueryHash == "0xHASH_A");
        Assert.Equal(1L, a.ExecutionCount);
        Assert.Equal(2.0, a.AvgDurationMs, precision: 6);
    }

    [Fact]
    public async Task DurationTrend_PlacesEachIntervalsWorkAtTheHourItRan_DedupedOnce()
    {
        /* DELIBERATE FLIP of the #1845 pin that lived here (#1841 tier 2). That pin recorded the one
           Query Store aggregate left un-deduped, and its reasoning was sound but rested on a premise that
           was FALSE: that placing work at the interval's own clock would trade a magnitude bug for a
           timezone bug, because the interval clock is the monitored server's LOCAL wall time. It is not.
           sys.query_store_runtime_stats_interval.start_time and first_execution_time are both
           datetimeoffset, verified on a live server reading +00:00 while the host sat at UTC-4, and the
           collector normalizes through DateTimeOffset.UtcDateTime before storing either way. So the
           interval clock shares an axis with collection_time and the honest fix was available all along
           once the identity was collected.

           Two intervals, one hour apart, EACH collected twice and straddling the hour boundary — the
           shape that made the old query overstate. Interval 1 ran in hour 0 and was collected at 0:50 and
           1:10; interval 2 ran in hour 1 and was collected at 1:50 and 2:10.

           Un-deduped at collection_time (the pre-tier-2 read) that is FOUR points carrying every
           cumulative restatement. Deduped and placed at the interval start it is TWO points, each holding
           its interval's true final total, at the hour that work actually ran. */
        var h0 = BucketStart;
        var h1 = BucketStart.AddHours(1);

        await SeedAsync(h0.AddMinutes(50), queryId: 1, planId: 11, FirstExecA,
            executionCount: 10, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xT1",
            intervalId: 7001, intervalStart: h0);
        await SeedAsync(h1.AddMinutes(10), queryId: 1, planId: 11, FirstExecA,
            executionCount: 40, avgCpuUs: 300, avgDurationUs: 7_000, avgReads: 0, queryHash: "0xT1",
            intervalId: 7001, intervalStart: h0);

        await SeedAsync(h1.AddMinutes(50), queryId: 2, planId: 22, FirstExecB,
            executionCount: 3, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xT2",
            intervalId: 7002, intervalStart: h1);
        await SeedAsync(h1.AddHours(1).AddMinutes(10), queryId: 2, planId: 22, FirstExecB,
            executionCount: 9, avgCpuUs: 200, avgDurationUs: 2_000, avgReads: 0, queryHash: "0xT2",
            intervalId: 7002, intervalStart: h1);

        var points = await new LocalDataService(_duckDb).GetQueryStoreDurationTrendAsync(ServerId, hoursBack: 24);

        Assert.Equal(2, points.Count);
        Assert.Equal(h0, points[0].CollectionTime);
        Assert.Equal(h1, points[1].CollectionTime);

        /* The first point has no predecessor, so its rate is UNKNOWABLE — null, not the 0 the query_stats and
           procedure_stats trends (and this one) used to fabricate (#3541 A12). The point itself is kept:
           the interval ran, only its rate is undefined. */
        Assert.False(points[0].HasRate);
        Assert.Null(points[0].Value);
        Assert.Null(points[0].ExecutionsPerSecond);

        /* Interval 2's FINAL snapshot only: 9 executions x 2,000us = 18 ms of work, over the 3,600s
           between interval starts. Un-deduped this point would also carry interval 2's earlier 3x1,000us
           restatement AND interval 1's rows that were collected in this hour. */
        Assert.Equal(18.0 / 3600.0, points[1].Value!.Value, precision: 9);
    }

    [Fact]
    public async Task DurationTrend_LegacyRowsKeepThePreTier2Treatment_AndTheArmsDoNotOverlap()
    {
        /* The mixed-window boundary (#1841 tier 2), pinned so it can neither lie nor crash. Rows with no
           interval identity cannot be placed at an interval start — nothing can reconstruct one — so they
           keep the pre-tier-2 behavior exactly: un-deduped, one point per collection_time. The arms split
           on interval_start_time_utc IS NULL, which partitions the rows with NO overlap and NO gap, so a
           window spanning the upgrade counts every row exactly once.

           Two legacy collections of one interval (the cumulative shape) plus one identified interval an
           hour later. Legacy contributes its TWO restatement points; the identified interval contributes
           ONE, at its start. If the arms overlapped, a legacy row would appear twice; if they had a gap,
           one would vanish. */
        var h0 = BucketStart;
        var h1 = BucketStart.AddHours(1);

        await SeedAsync(h0.AddMinutes(10), queryId: 1, planId: 11, FirstExecA,
            executionCount: 10, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xL1");
        await SeedAsync(h0.AddMinutes(20), queryId: 1, planId: 11, FirstExecA,
            executionCount: 25, avgCpuUs: 200, avgDurationUs: 2_000, avgReads: 0, queryHash: "0xL1");

        await SeedAsync(h1.AddMinutes(10), queryId: 2, planId: 22, FirstExecB,
            executionCount: 4, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xN1",
            intervalId: 7101, intervalStart: h1);

        var points = await new LocalDataService(_duckDb).GetQueryStoreDurationTrendAsync(ServerId, hoursBack: 24);

        Assert.Equal(3, points.Count);
        Assert.Equal(h0.AddMinutes(10), points[0].CollectionTime);   /* legacy, at collection_time */
        Assert.Equal(h0.AddMinutes(20), points[1].CollectionTime);   /* legacy, still restated */
        Assert.Equal(h1, points[2].CollectionTime);                  /* identified, at its interval START */
    }

    /// <summary>
    /// #4765: an interval that follows a quiet one is rated over ITS OWN length. Query Store stores no row for
    /// an interval with no executions, so the previous STORED interval is two hours back, and the spacing to it
    /// is the interval's own hour plus the quiet hour before it: dividing by that read the interval at half its
    /// true rate. Both intervals here store their end, so each is rated over its own 3,600 seconds, and the
    /// window's first point has a rate too (a spacing to a previous point would open it unrated).
    /// </summary>
    [Fact]
    public async Task DurationTrend_AnIntervalAfterAQuietOne_IsRatedOverItsOwnLength()
    {
        var h0 = BucketStart;
        var h2 = BucketStart.AddHours(2);   /* h1 is QUIET: Query Store stores no row for it */

        await SeedAsync(h0.AddMinutes(50), queryId: 1, planId: 11, FirstExecA,
            executionCount: 30, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xR1",
            intervalId: 7401, intervalStart: h0, intervalEnd: h0.AddHours(1));
        await SeedAsync(h2.AddMinutes(50), queryId: 2, planId: 22, FirstExecB,
            executionCount: 36, avgCpuUs: 100, avgDurationUs: 2_000, avgReads: 0, queryHash: "0xR2",
            intervalId: 7402, intervalStart: h2, intervalEnd: h2.AddHours(1));

        /* A later run that found nothing new: both intervals are whole. */
        await LogQueryStoreRunAsync(h2.AddMinutes(65), "SUCCESS");

        var points = await new LocalDataService(_duckDb).GetQueryStoreDurationTrendAsync(ServerId, hoursBack: 24);

        Assert.Equal(2, points.Count);
        Assert.Equal(h0, points[0].CollectionTime);
        Assert.Equal(h2, points[1].CollectionTime);

        /* 30 executions x 1,000us = 30 ms of work over the interval's own 3,600 seconds. */
        Assert.Equal(30.0 / 3600.0, points[0].ExecutionsPerSecond!.Value, precision: 9);
        Assert.Equal(30.0 / 3600.0, points[0].Value!.Value, precision: 9);

        /* THE assertion: 36 executions x 2,000us = 72 ms over the interval's own 3,600 seconds, not over the
           7,200 since the previous stored interval. */
        Assert.Equal(36.0 / 3600.0, points[1].ExecutionsPerSecond!.Value, precision: 9);
        Assert.Equal(72.0 / 3600.0, points[1].Value!.Value, precision: 9);
    }

    /// <summary>
    /// #4765, the other half: a row that stored no interval end (collected before the column existed) has no
    /// length of its own, so it keeps the seconds since the previous stored point, exactly as it did before.
    /// The first interval stores its end and is rated over its own hour; the second stores none and follows a
    /// quiet hour, so it reads 36 / 7,200. Only the row without an end falls back.
    /// </summary>
    [Fact]
    public async Task DurationTrend_ARowWithNoStoredEnd_KeepsTheGapToThePreviousInterval()
    {
        var h0 = BucketStart;
        var h2 = BucketStart.AddHours(2);   /* h1 is QUIET: Query Store stores no row for it */

        await SeedAsync(h0.AddMinutes(50), queryId: 1, planId: 11, FirstExecA,
            executionCount: 30, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xR3",
            intervalId: 7411, intervalStart: h0, intervalEnd: h0.AddHours(1));
        await SeedAsync(h2.AddMinutes(50), queryId: 2, planId: 22, FirstExecB,
            executionCount: 36, avgCpuUs: 100, avgDurationUs: 2_000, avgReads: 0, queryHash: "0xR4",
            intervalId: 7412, intervalStart: h2);

        var points = await new LocalDataService(_duckDb).GetQueryStoreDurationTrendAsync(ServerId, hoursBack: 24);

        Assert.Equal(2, points.Count);

        /* Has an end: its own hour. */
        Assert.Equal(30.0 / 3600.0, points[0].ExecutionsPerSecond!.Value, precision: 9);

        /* No end: the 7,200 seconds between the two interval starts, as before the column existed. */
        Assert.Equal(36.0 / 7200.0, points[1].ExecutionsPerSecond!.Value, precision: 9);
        Assert.Equal(72.0 / 7200.0, points[1].Value!.Value, precision: 9);
    }

    /// <summary>
    /// #4765: an interval's length is counted in WHOLE seconds. The read truncates the start and the end each to
    /// its second before it subtracts, so a stored fraction of a second moves the length by up to a second in
    /// either direction: a true 3,599.000002 seconds reads 3,600, a true 58.2 reads 59, and a true 0.8 reads 0,
    /// which leaves the point unrated (a NULL rate, never a divide by zero). Query Store intervals are whole
    /// minutes, so the product never stores a fraction and the read stays as it is; this pins what it does with
    /// one, so changing it is a decision and not an accident. DuckDB TIMESTAMP keeps microseconds, so every
    /// seeded instant is a whole number of them.
    /// </summary>
    [Fact]
    public async Task DurationTrend_AFractionalSecondLength_IsRatedOverWholeSeconds()
    {
        var h0 = BucketStart;
        var h1 = BucketStart.AddHours(1);
        var h2 = BucketStart.AddHours(2);

        /* 3,599.000002 seconds long: starts 0.999999 s past the hour, ends 3,600.000001 s past it. The whole
           seconds are 0 and 3,600, so it reads 3,600. */
        var start1 = h0.AddTicks(9_999_990);
        await SeedAsync(h0.AddMinutes(50), queryId: 1, planId: 11, FirstExecA,
            executionCount: 30, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xF1",
            intervalId: 7421, intervalStart: start1, intervalEnd: start1.AddTicks(35_990_000_020));

        /* 58.2 seconds long: starts 0.9 s past the hour, ends 59.1 s past it. The whole seconds are 0 and 59,
           so it reads 59. */
        var start2 = h1.AddTicks(9_000_000);
        await SeedAsync(h1.AddMinutes(50), queryId: 2, planId: 22, FirstExecB,
            executionCount: 118, avgCpuUs: 100, avgDurationUs: 2_000, avgReads: 0, queryHash: "0xF2",
            intervalId: 7422, intervalStart: start2, intervalEnd: start2.AddTicks(582_000_000));

        /* 0.8 seconds long: starts 0.1 s past the hour and ends 0.9 s past it. Both are second 0, so it reads 0. */
        var start3 = h2.AddTicks(1_000_000);
        await SeedAsync(h2.AddMinutes(50), queryId: 3, planId: 33, FirstExecA,
            executionCount: 5, avgCpuUs: 100, avgDurationUs: 3_000, avgReads: 0, queryHash: "0xF3",
            intervalId: 7423, intervalStart: start3, intervalEnd: start3.AddTicks(8_000_000));

        var points = await new LocalDataService(_duckDb).GetQueryStoreDurationTrendAsync(ServerId, hoursBack: 24);

        Assert.Equal(3, points.Count);

        /* Over 3,600 whole seconds, not the true 3,599.000002. */
        Assert.Equal(30.0 / 3600.0, points[0].ExecutionsPerSecond!.Value, precision: 12);
        Assert.Equal(30.0 / 3600.0, points[0].Value!.Value, precision: 12);

        /* 118 executions x 2,000us = 236 ms, over 59 whole seconds, not the true 58.2. */
        Assert.Equal(118.0 / 59.0, points[1].ExecutionsPerSecond!.Value, precision: 12);
        Assert.Equal(236.0 / 59.0, points[1].Value!.Value, precision: 12);

        /* A length that truncates to 0 has no denominator: unrated, and it does NOT fall back to the gap to the
           previous interval (the length is stored, it is just under a second). */
        Assert.False(points[2].HasRate);
        Assert.Null(points[2].ExecutionsPerSecond);
        Assert.Null(points[2].Value);
    }

    [Fact]
    public async Task SlicerBucket_PlacesAnIntervalInTheHourItRan_NotTheHourItWasCollected()
    {
        /* The one-bucket placement lag (#1841 tier 2). Query Store's default interval is 60 minutes and
           the closing fetch lands in the cycle AFTER the interval ends, so an interval that ran in hour 0
           was reliably drawn in hour 1. Here the disagreement is explicit: the interval STARTED at hour 0
           and every one of its collections landed in hour 1.

           Pre-tier-2 this produced a single bucket at h1. Now it produces a single bucket at h0, because
           interval_start_time_utc is the interval's own start converted to UTC at collection — the same
           clock as collection_time, so this is a placement fix and not a timezone trade. */
        var h0 = BucketStart;
        var h1 = BucketStart.AddHours(1);

        await SeedAsync(h1.AddMinutes(5), queryId: 1, planId: 11, FirstExecA,
            executionCount: 3, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 6, queryHash: "0xP1",
            intervalId: 7201, intervalStart: h0);
        await SeedAsync(h1.AddMinutes(10), queryId: 1, planId: 11, FirstExecA,
            executionCount: 5, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 6, queryHash: "0xP1",
            intervalId: 7201, intervalStart: h0);

        var buckets = await new LocalDataService(_duckDb).GetQueryStoreSlicerDataAsync(ServerId, hoursBack: 24);

        var bucket = Assert.Single(buckets);
        Assert.Equal(h0, bucket.BucketTime);
        /* And still deduped: the LATEST snapshot only, 5 executions x 1,000us = 5 ms, not 8 x. */
        Assert.Equal(5.0, bucket.TotalCpu, precision: 6);
    }

    /// <summary>
    /// WATCHED (mutation): put the window filter back on collection_time and this goes red.
    ///
    /// <para>#1892's left edge. Once the bars were keyed on the interval's start (#1841 tier 2) but the window
    /// was still filtered on collection_time, the two stopped agreeing: an interval that STARTED before the
    /// requested range but whose closing fetch landed inside it passed the filter and then drew a bar dated
    /// before the range began. A "last 24 hours" chart grew a bar to the left of 24 hours ago.</para>
    ///
    /// <para>The seeded row is deliberately well clear of the edge in both directions -- the interval starts
    /// 26 hours back, the collection lands 22 hours back -- so the window moving by however long the test
    /// takes to run cannot decide the outcome.</para>
    /// </summary>
    [Fact]
    public async Task Slicer_DropsAnIntervalThatStartedBeforeTheWindow_EvenWhenItWasCollectedInsideIt()
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var startedBeforeWindow = HourFloor(now.AddHours(-26));
        var collectedInsideWindow = now.AddHours(-22);

        await SeedAsync(collectedInsideWindow, queryId: 90, planId: 990, FirstExecA,
            executionCount: 4, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 6, queryHash: "0xEDGE",
            intervalId: 9001, intervalStart: startedBeforeWindow);

        /* One row in the window on the old filter, none on the new one. */
        var buckets = await new LocalDataService(_duckDb).GetQueryStoreSlicerDataAsync(ServerId, hoursBack: 24);

        Assert.DoesNotContain(buckets, b => b.BucketTime == startedBeforeWindow);
        Assert.Empty(buckets);
    }

    /// <summary>
    /// WATCHED (mutation): restore the collection_time ceiling and this goes red.
    ///
    /// <para>#1892's right edge, and the half that COSTS data rather than adding it. A window's final interval
    /// is still open when the window ends, so its closing fetch happens afterwards -- and a
    /// <c>collection_time &lt;= end</c> filter therefore dropped the newest bar entirely. That is the
    /// collection lag #1841 set out to remove, reappearing one layer down as a missing bar instead of a
    /// misplaced one.</para>
    ///
    /// <para>The collection is seeded AFTER the window's end, which for a "last N hours" window means a
    /// timestamp in the future. That is a stand-in, stated plainly: the shape occurs for real whenever the
    /// requested range ends in the past, which is every historical window the date pickers produce. Using
    /// hoursBack keeps the test off <c>ServerTimeHelper.UtcOffsetMinutes</c>, a process-wide mutable static
    /// that an explicit range would drag in.</para>
    /// </summary>
    [Fact]
    public async Task Slicer_KeepsAnIntervalThatStartedInsideTheWindow_ThoughItsClosingFetchLandedAfterIt()
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var startedInsideWindow = HourFloor(now.AddHours(-2));
        var collectedAfterWindow = now.AddHours(2);

        await SeedAsync(collectedAfterWindow, queryId: 91, planId: 991, FirstExecB,
            executionCount: 6, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 6, queryHash: "0xEDGE2",
            intervalId: 9002, intervalStart: startedInsideWindow);

        var buckets = await new LocalDataService(_duckDb).GetQueryStoreSlicerDataAsync(ServerId, hoursBack: 24);

        var bucket = Assert.Single(buckets);
        Assert.Equal(startedInsideWindow, bucket.BucketTime);
        Assert.Equal(6.0, bucket.TotalCpu, precision: 6);
    }

    /// <summary>
    /// #7776: the grid bounds its window on the same interval start the bars are keyed on, so an interval that started before the
    /// window but was collected inside it is not a grid row (the left edge the slicer test above pins for the bars).
    /// </summary>
    [Fact]
    public async Task Grid_DropsAnIntervalThatStartedBeforeTheWindow_EvenWhenItWasCollectedInsideIt()
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var startedBeforeWindow = HourFloor(now.AddHours(-26));
        var collectedInsideWindow = now.AddHours(-22);

        await SeedAsync(collectedInsideWindow, queryId: 92, planId: 992, FirstExecA,
            executionCount: 4, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 6, queryHash: "0xEDGE3",
            intervalId: 9003, intervalStart: startedBeforeWindow);

        var rows = await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(ServerId, hoursBack: 24);

        Assert.Empty(rows);
    }

    /// <summary>
    /// #7776: the window's last interval, still open when the window ends and so collected after it, is a grid row, as it is a bar.
    /// </summary>
    [Fact]
    public async Task Grid_KeepsAnIntervalThatStartedInsideTheWindow_ThoughItsClosingFetchLandedAfterIt()
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var startedInsideWindow = HourFloor(now.AddHours(-2));
        var collectedAfterWindow = now.AddHours(2);

        await SeedAsync(collectedAfterWindow, queryId: 93, planId: 993, FirstExecB,
            executionCount: 6, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 6, queryHash: "0xEDGE4",
            intervalId: 9004, intervalStart: startedInsideWindow);

        var rows = await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(ServerId, hoursBack: 24);

        var row = Assert.Single(rows);
        Assert.Equal(93, row.QueryId);
        Assert.Equal(6, row.TotalExecutions);
    }

    /// <summary>
    /// #7776: Lite's <c>get_query_store_top</c> MCP tool goes through the same <c>GetQueryStoreTopQueriesAsync</c> (it passes
    /// <c>hours_back</c> and <c>as_of</c> straight in), so it places its window by interval start too. At <c>hours_back=4</c> an
    /// interval that started five hours ago and was collected three and a half hours ago is outside the window, and a neighbouring
    /// interval that started three hours ago is inside it. Darling's MCP tool still windows on collection_time (#7814).
    /// </summary>
    [Fact]
    public async Task McpTopTool_PlacesTheWindowByIntervalStart_AtTheEdge()
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);

        await SeedAsync(now.AddHours(-3.5), queryId: 94, planId: 994, FirstExecA,
            executionCount: 4, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 6, queryHash: "0xEDGE5",
            intervalId: 9005, intervalStart: HourFloor(now.AddHours(-5)));
        await SeedAsync(now.AddHours(-2), queryId: 95, planId: 995, FirstExecB,
            executionCount: 6, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 6, queryHash: "0xEDGE6",
            intervalId: 9006, intervalStart: HourFloor(now.AddHours(-3)));

        var rows = await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(ServerId, hoursBack: 4, asOfUtc: now);

        var row = Assert.Single(rows);
        Assert.Equal(95, row.QueryId);
    }

    /// <summary>
    /// WATCHED (mutation): the duration trend carries the identical mismatch, and fixing only the slicer
    /// leaves the two charts on the same screen disagreeing about which interval is in the window.
    /// </summary>
    [Fact]
    public async Task DurationTrend_DropsAnIntervalThatStartedBeforeTheWindow_LikeTheSlicerDoes()
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var startedBeforeWindow = HourFloor(now.AddHours(-26));

        await SeedAsync(now.AddHours(-22), queryId: 92, planId: 992, FirstExecA,
            executionCount: 4, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 6, queryHash: "0xEDGE3",
            intervalId: 9003, intervalStart: startedBeforeWindow);

        var points = await new LocalDataService(_duckDb).GetQueryStoreDurationTrendAsync(ServerId, hoursBack: 24);

        Assert.DoesNotContain(points, p => p.CollectionTime == startedBeforeWindow);
        Assert.Empty(points);
    }

    [Fact]
    public async Task DedupKeysOnTheRealIntervalId_WhenFirstExecutionTimeCannotTellIntervalsApart()
    {
        /* What the real identity buys over the tier-1 proxy. first_execution_time is NULL here — Query
           Store leaves it unset on rows the engine never attributed a first execution to — so under
           tier 1's key these two DISTINCT intervals collapsed into one and the read UNDER-counted, which
           is the failure mode dedup is supposed to prevent, not cause. Keyed on runtime_stats_interval_id
           they stay two intervals: 6 + 5 = 11 executions. */
        await SeedAsync(BucketStart.AddMinutes(5), queryId: 3, planId: 33, firstExecutionTime: null,
            executionCount: 4, avgCpuUs: 1_000, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xNULLFE",
            intervalId: 7301, intervalStart: BucketStart);
        await SeedAsync(BucketStart.AddMinutes(10), queryId: 3, planId: 33, firstExecutionTime: null,
            executionCount: 6, avgCpuUs: 1_000, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xNULLFE",
            intervalId: 7301, intervalStart: BucketStart);
        await SeedAsync(BucketStart.AddMinutes(15), queryId: 3, planId: 33, firstExecutionTime: null,
            executionCount: 5, avgCpuUs: 1_000, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xNULLFE",
            intervalId: 7302, intervalStart: BucketStart);

        var rows = await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(ServerId, hoursBack: 24);

        var row = Assert.Single(rows);
        Assert.Equal(11L, row.TotalExecutions);
    }

    [Fact]
    public async Task DedupIsScopedPerInterval_SoASecondIntervalOfTheSameQueryStillCounts()
    {
        /* The dedup key is (database, query_id, plan_id, first_execution_time). A NEW interval of the same
           query and plan is a distinct unit of work and must survive — a dedup keyed only on the query
           would silently drop it and under-count instead. */
        await SeedAsync(BucketStart.AddMinutes(5), queryId: 3, planId: 33, FirstExecA,
            executionCount: 4, avgCpuUs: 1_000, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xHASH_C");
        await SeedAsync(BucketStart.AddMinutes(10), queryId: 3, planId: 33, FirstExecA,
            executionCount: 6, avgCpuUs: 1_000, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xHASH_C");
        await SeedAsync(BucketStart.AddMinutes(15), queryId: 3, planId: 33, FirstExecB,
            executionCount: 5, avgCpuUs: 1_000, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xHASH_C");

        var rows = await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(ServerId, hoursBack: 24);

        /* Interval one closed at 6, interval two at 5 — 11 executions, not 15 (un-deduped) and not 6
           (over-deduped to one row per query/plan). */
        var row = Assert.Single(rows);
        Assert.Equal(11L, row.TotalExecutions);
    }

    /// <summary>
    /// #7169: the average over several intervals is weighted by each interval's executions, and the grid ranks on
    /// total duration. Plan 5 has one 10 s execution in one interval and 10,000 executions of 1 ms in another: about
    /// 2 ms on average and 20 s in total. The old read averaged the two interval averages (about 5 s) and ranked on
    /// SUM(execution_count) * AVG(avg), about 50,000 s, which put it above plan 6 that really ran 30 s.
    /// </summary>
    [Fact]
    public async Task TopQueries_AverageIsWeightedByExecutions_AndTheRankIsTotalDuration()
    {
        await SeedAsync(BucketStart.AddMinutes(5), queryId: 5, planId: 55, FirstExecA,
            executionCount: 1, avgCpuUs: 10_000_000, avgDurationUs: 10_000_000, avgReads: 100, queryHash: "0xHASH_W5");
        await SeedAsync(BucketStart.AddMinutes(15), queryId: 5, planId: 55, FirstExecB,
            executionCount: 10_000, avgCpuUs: 1_000, avgDurationUs: 1_000, avgReads: 1, queryHash: "0xHASH_W5");
        await SeedAsync(BucketStart.AddMinutes(5), queryId: 6, planId: 66, FirstExecA,
            executionCount: 10_000, avgCpuUs: 3_000, avgDurationUs: 3_000, avgReads: 1, queryHash: "0xHASH_W6");

        var rows = await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(ServerId, hoursBack: 24);

        Assert.Equal(new long[] { 6, 5 }, rows.Select(r => r.QueryId).ToArray());
        var skew = Assert.Single(rows, r => r.QueryId == 5);
        Assert.Equal(10_001L, skew.TotalExecutions);
        Assert.Equal((10_000_000.0 + 10_000.0 * 1_000.0) / 10_001.0 / 1000.0, skew.AvgDurationMs, precision: 6);
        Assert.Equal(skew.AvgDurationMs, skew.AvgCpuTimeMs, precision: 6);
        Assert.Equal((100.0 + 10_000.0) / 10_001.0, skew.AvgLogicalReads, precision: 6);
    }

    /// <summary>
    /// #1921 (Erik's option 1): the slicer OVERLAY places its points at the hour the work RAN, matching the
    /// bars it is drawn over, not at the hour the collector observed it.
    ///
    /// <para>The seed makes the two clocks disagree on purpose — the interval STARTED in hour 0 and every one
    /// of its collections landed in hour 1 — because that disagreement is the only thing that can show the
    /// move. Before #1921 the overlay plotted at collection_time while #1841 had already moved the bars to
    /// the interval start, so a point sat up to one Query Store interval to the RIGHT of the bar describing
    /// the very same work, and the file's own stated invariant (the overlay agrees with the bars) had
    /// silently stopped holding on its placement half.</para>
    ///
    /// <para>The assertion pins BOTH halves against the bar computed from the same rows: same x, same value.
    /// The dedup half matters as much as the placement half here — the overlay used to plot every history row,
    /// so this interval drew a rising staircase of restatements (3 then 5 executions) rather than one point at
    /// its final 5.</para>
    /// </summary>
    [Fact]
    public async Task Overlay_PlacesPointsWhereTheWorkRan_AgreeingWithTheBarsItIsDrawnOver()
    {
        var h0 = BucketStart;
        var h1 = BucketStart.AddHours(1);

        await SeedAsync(h1.AddMinutes(5), queryId: 1, planId: 11, FirstExecA,
            executionCount: 3, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 6, queryHash: "0xOVL",
            intervalId: 7301, intervalStart: h0);
        await SeedAsync(h1.AddMinutes(10), queryId: 1, planId: 11, FirstExecA,
            executionCount: 5, avgCpuUs: 1_000, avgDurationUs: 2_000, avgReads: 6, queryHash: "0xOVL",
            intervalId: 7301, intervalStart: h0);

        var service = new LocalDataService(_duckDb);
        var timeline = await service.GetQueryStoreItemTimelineAsync(ServerId, Db, queryId: 1, planId: 11, hoursBack: 24);

        var point = Assert.Single(timeline);
        Assert.Equal(h0, point.PointTime);
        Assert.NotEqual(h1.AddMinutes(10), point.PointTime);

        /* The interval's FINAL snapshot, not a staircase: 5 x 1,000us CPU = 5 ms, 5 x 2,000us = 10 ms. */
        Assert.Equal(5.0, point.CpuMs, precision: 6);
        Assert.Equal(10.0, point.ElapsedMs, precision: 6);
        Assert.Equal(30.0, point.Reads, precision: 6);

        /* And it agrees with the bar drawn from the same rows — which is the invariant, stated as an
           assertion rather than a comment. */
        var bucket = Assert.Single(await service.GetQueryStoreSlicerDataAsync(ServerId, hoursBack: 24));
        Assert.Equal(bucket.BucketTime, point.PointTime);
        Assert.Equal(bucket.TotalCpu, point.CpuMs, precision: 6);
    }

    /// <summary>
    /// #5306: the history window's read keeps listing EVERY snapshot (the "show me every snapshot" surface that
    /// #1841 left raw on purpose), and the window's Total Executions counts each interval once, at its latest
    /// snapshot, from the identity the read carries.
    ///
    /// <para>The seed is this class's cumulative shape plus a second interval: interval one collected three times
    /// (10, 25, 40) and interval two collected once (5). The grid's four rows add up to 80, which is what the window
    /// showed; the interval-aware total is 45.</para>
    /// </summary>
    [Fact]
    public async Task HistoryRead_ListsEverySnapshot_WhileTheSummaryTotalCountsEachIntervalOnce()
    {
        const long QueryId = 7;
        const long PlanId = 77;

        foreach (var (minute, execs) in new[] { (5, 10L), (10, 25L), (15, 40L) })
        {
            await SeedAsync(BucketStart.AddMinutes(minute), QueryId, PlanId, FirstExecA,
                executionCount: execs, avgCpuUs: 100, avgDurationUs: 100, avgReads: 1, queryHash: "0xHASH_H",
                intervalId: 9301, intervalStart: BucketStart);
        }
        await SeedAsync(BucketStart.AddMinutes(20), QueryId, PlanId, FirstExecB,
            executionCount: 5, avgCpuUs: 100, avgDurationUs: 100, avgReads: 1, queryHash: "0xHASH_H",
            intervalId: 9302, intervalStart: BucketStart.AddMinutes(15));

        var rows = await new LocalDataService(_duckDb).GetQueryStoreHistoryAsync(ServerId, Db, QueryId, hoursBack: 24);

        /* The grid is unchanged: every snapshot, oldest first. */
        Assert.Equal(4, rows.Count);
        Assert.Equal(new long[] { 10, 25, 40, 5 }, rows.Select(r => r.ExecutionCount).ToArray());
        Assert.Equal(80, rows.Sum(r => r.ExecutionCount));

        /* The read carries the interval identity the total keys on. */
        Assert.Equal(new long?[] { 9301, 9301, 9301, 9302 }, rows.Select(r => r.RuntimeStatsIntervalId).ToArray());
        Assert.All(rows, r => Assert.Null(r.ReplicaRole));

        Assert.Equal(45, QueryStoreHistoryRow.TotalExecutions(rows));

        /* The helper's key lives in C# and the aggregate reads' PARTITION BY lives in SQL, so nothing but a
           comparison on one seed fails when only one of them changes. The grid's top read, over the same rows,
           reports the same count for the query as the window's Total Executions does. */
        var top = Assert.Single(
            await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(ServerId, hoursBack: 24),
            r => r.QueryId == QueryId);
        Assert.Equal(QueryStoreHistoryRow.TotalExecutions(rows), top.TotalExecutions);
    }

    /// <summary>
    /// #13341: the history of a past range holds the grid's intervals, for an end on an interval border and one in the middle of an interval. The first
    /// interval starts before the range and is collected in it. The last is collected in part before the end and whole after it.
    /// </summary>
    [Fact]
    public async Task HistoryRead_CountsTheIntervalsItsGridCounts()
    {
        const long QueryId = 9;
        var border = BucketStart.AddHours(-1);
        async Task IntervalAsync(long id, DateTime starts, DateTime collected, long executions, long durationUs) =>
            await SeedAsync(collected, QueryId, planId: 99, starts, executions, avgCpuUs: 100, avgDurationUs: durationUs, avgReads: 1, queryHash: "0xHASH_W",
                intervalId: id, intervalStart: starts);
        await IntervalAsync(9321, border.AddHours(-5), border.AddHours(-4).AddMinutes(4), 1000, 900_000);
        await IntervalAsync(9322, border.AddHours(-3), border.AddHours(-3).AddMinutes(50), 40, 100_000);
        await IntervalAsync(9323, border.AddHours(-1), border.AddMinutes(-35), 5, 200_000);
        await IntervalAsync(9323, border.AddHours(-1), border.AddMinutes(5), 60, 300_000);

        var service = new LocalDataService(_duckDb);
        foreach (var end in new[] { border, border.AddMinutes(-30) })
        {
            var rows = await service.GetQueryStoreHistoryAsync(ServerId, Db, QueryId, fromDate: end.AddHours(-4), toDate: end);
            var grid = Assert.Single(await service.GetQueryStoreTopQueriesAsync(ServerId, fromDate: end.AddHours(-4), toDate: end), r => r.QueryId == QueryId);

            Assert.Equal(new long[] { 40, 5, 60 }, rows.Select(r => r.ExecutionCount).ToArray());
            Assert.Equal(grid.TotalExecutions, QueryStoreHistoryRow.TotalExecutions(rows));
            var latest = rows.GroupBy(r => r.RuntimeStatsIntervalId).Select(g => g.Last()).ToList();
            Assert.Equal(grid.AvgDurationMs, latest.Sum(r => r.TotalDurationMs) / latest.Sum(r => r.ExecutionCount), precision: 6);
        }
    }

    [Fact]
    public async Task HistoryRead_CarriesTheReplicaRole_SoTheTotalCountsEachReplicasWork()
    {
        const long QueryId = 8;
        const long PlanId = 88;

        /* One interval, stored for the primary (6 then 9) and a readable secondary (2): the primary's latest and
           the secondary's only snapshot both count, and the primary's first one does not. */
        await SeedAsync(BucketStart.AddMinutes(5), QueryId, PlanId, FirstExecA,
            executionCount: 6, avgCpuUs: 100, avgDurationUs: 100, avgReads: 1, queryHash: "0xHASH_R",
            intervalId: 9311, intervalStart: BucketStart, replicaRole: "PRIMARY");
        await SeedAsync(BucketStart.AddMinutes(10), QueryId, PlanId, FirstExecA,
            executionCount: 9, avgCpuUs: 100, avgDurationUs: 100, avgReads: 1, queryHash: "0xHASH_R",
            intervalId: 9311, intervalStart: BucketStart, replicaRole: "PRIMARY");
        await SeedAsync(BucketStart.AddMinutes(10), QueryId, PlanId, FirstExecA,
            executionCount: 2, avgCpuUs: 100, avgDurationUs: 100, avgReads: 1, queryHash: "0xHASH_R",
            intervalId: 9311, intervalStart: BucketStart, replicaRole: "SECONDARY");

        var rows = await new LocalDataService(_duckDb).GetQueryStoreHistoryAsync(ServerId, Db, QueryId, hoursBack: 24);

        Assert.Equal(3, rows.Count);
        Assert.Equal(2, rows.Count(r => r.ReplicaRole == "PRIMARY"));
        Assert.Equal(1, rows.Count(r => r.ReplicaRole == "SECONDARY"));
        Assert.Equal(17, rows.Sum(r => r.ExecutionCount));
        Assert.Equal(9 + 2, QueryStoreHistoryRow.TotalExecutions(rows));

        /* The grid's top read splits the query into one row per replica role (PRIMARY 9, SECONDARY 2), so the
           window's total is those two rows added up, which is the comparison that pins the helper's replica_role
           key to the SQL's. */
        var top = (await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(ServerId, hoursBack: 24))
            .Where(r => r.QueryId == QueryId)
            .ToList();
        Assert.Equal(2, top.Count);
        Assert.Equal(QueryStoreHistoryRow.TotalExecutions(rows), top.Sum(r => r.TotalExecutions));
    }

    [Fact]
    public async Task DedupKeepsTheLatestRow_EvenWhenTheCumulativeCountDoesNotGrow()
    {
        /* Guards the ORDER BY: "latest" must be decided by collection_time, not by execution_count.
           Interval A's execution_count never moves, so a MAX(execution_count) style dedup would be
           satisfied by the FIRST row and would silently keep the stalest averages. */
        await SeedAsync(BucketStart.AddMinutes(5), queryId: 4, planId: 44, FirstExecA,
            executionCount: 2, avgCpuUs: 1_000, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xHASH_D");
        await SeedAsync(BucketStart.AddMinutes(10), queryId: 4, planId: 44, FirstExecA,
            executionCount: 2, avgCpuUs: 9_000, avgDurationUs: 9_000, avgReads: 0, queryHash: "0xHASH_D");

        var rows = await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(ServerId, hoursBack: 24);

        var row = Assert.Single(rows);
        Assert.Equal(2L, row.TotalExecutions);
        Assert.Equal(9.0, row.AvgDurationMs, precision: 6);
    }

    /// <summary>
    /// #1907: two rows that tie on the ENTIRE dedup key AND collection_time — the flushed and the
    /// still-in-memory slice of one Query Store interval, as every pre-#1907 build stored them — must
    /// resolve to the same row every time, and to the FLUSHED one.
    ///
    /// <para>The collector now combines the slices before storing, so this shape cannot be collected any
    /// more; it is pinned because the rows already in the store still carry it and cannot be rewritten.
    /// Neither survivor is the interval's truth (125 here) — the truth is the SUM, which no read-side rule
    /// can express (#1912) — so the contract this pins is DETERMINISM plus closest-available, not
    /// correctness.</para>
    ///
    /// <para>Both insertion orders are seeded, as two independent queries, precisely so the test cannot
    /// pass by accident. Without the tie-break the survivor is whatever the engine happens to emit first,
    /// which for a heap scan tracks insertion order — so one of the two arms returns the sliver and the
    /// test goes red. Asserting only one order would let an engine that happens to favour the earlier row
    /// keep this green with the fix reverted.</para>
    /// </summary>
    [Fact]
    public async Task TiedSlicesOfOneInterval_ResolveDeterministicallyToTheFlushedSlice()
    {
        var tied = BucketStart.AddMinutes(30);
        const long IntervalIdTied = 9107;

        /* Query 5: the SLIVER is inserted first, the flushed slice second. */
        await SeedAsync(tied, queryId: 5, planId: 55, FirstExecA,
            executionCount: 25, avgCpuUs: 200, avgDurationUs: 2_000, avgReads: 1, queryHash: "0xHASH_E",
            intervalId: IntervalIdTied, intervalStart: BucketStart);
        await SeedAsync(tied, queryId: 5, planId: 55, FirstExecA,
            executionCount: 100, avgCpuUs: 800, avgDurationUs: 8_000, avgReads: 4, queryHash: "0xHASH_E",
            intervalId: IntervalIdTied, intervalStart: BucketStart);

        /* Query 6: the same pair, inserted the other way round. */
        await SeedAsync(tied, queryId: 6, planId: 66, FirstExecA,
            executionCount: 100, avgCpuUs: 800, avgDurationUs: 8_000, avgReads: 4, queryHash: "0xHASH_F",
            intervalId: IntervalIdTied, intervalStart: BucketStart);
        await SeedAsync(tied, queryId: 6, planId: 66, FirstExecA,
            executionCount: 25, avgCpuUs: 200, avgDurationUs: 2_000, avgReads: 1, queryHash: "0xHASH_F",
            intervalId: IntervalIdTied, intervalStart: BucketStart);

        var rows = await new LocalDataService(_duckDb).GetQueryStoreTopQueriesAsync(ServerId, hoursBack: 24);

        Assert.Equal(2, rows.Count);
        foreach (var r in rows)
        {
            /* The flushed slice's numbers, both times, whichever order they were stored in. */
            Assert.Equal(100L, r.TotalExecutions);
            Assert.Equal(8.0, r.AvgDurationMs, precision: 6);
        }
    }

    /// <summary>
    /// #8575: the Query Store interval still open is rated over the time it has covered, not over its whole length. Two closed
    /// hourly intervals keep their whole hour, the open one last captured 23.5 minutes in reads as its executions over 1,410 seconds
    /// and is marked partial, and the same interval captured 30 seconds in is unrated.
    /// </summary>
    [Fact]
    public async Task QueryStoreDurationTrend_RatesTheOpenIntervalOverTheTimeItHasCovered()
    {
        var openStart = new DateTime(DateTime.UtcNow.AddMinutes(-40).Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond, DateTimeKind.Unspecified);
        var closedA = openStart.AddHours(-2);
        var closedB = openStart.AddHours(-1);

        await SeedAsync(closedA.AddHours(1).AddMinutes(5), queryId: 1, planId: 11, FirstExecA,
            executionCount: 4_412_812, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xO1",
            intervalId: 8101, intervalStart: closedA, intervalEnd: closedA.AddHours(1));
        await SeedAsync(closedB.AddHours(1).AddMinutes(5), queryId: 1, planId: 11, FirstExecA,
            executionCount: 4_955_449, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xO1",
            intervalId: 8102, intervalStart: closedB, intervalEnd: closedB.AddHours(1));
        await SeedAsync(openStart.AddSeconds(1410), queryId: 1, planId: 11, FirstExecA,
            executionCount: 2_020_046, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xO1",
            intervalId: 8103, intervalStart: openStart, intervalEnd: openStart.AddHours(1));

        var points = await new LocalDataService(_duckDb).GetQueryStoreDurationTrendAsync(ServerId, hoursBack: 24);

        Assert.Equal(3, points.Count);
        Assert.Equal(4_412_812d / 3600d, points[0].ExecutionsPerSecond!.Value, 9);
        Assert.Equal(4_955_449d / 3600d, points[1].ExecutionsPerSecond!.Value, 9);
        Assert.Null(points[0].PartialCoveredSeconds);
        Assert.Null(points[1].PartialCoveredSeconds);
        Assert.Equal(2_020_046d / 1410d, points[2].ExecutionsPerSecond!.Value, 6);
        Assert.Equal(1410d, points[2].PartialCoveredSeconds!.Value, 6);

        /* The same interval last captured 30 seconds in: under a minute, so the point is unrated, with its count kept. */
        using (var readLock = _duckDb.AcquireReadLock())
        {
            var connection = await SeedConnectionAsync();
            using var delete = connection.CreateCommand();
            delete.CommandText = "DELETE FROM query_store_stats WHERE runtime_stats_interval_id = 8103";
            await delete.ExecuteNonQueryAsync();
        }

        await SeedAsync(openStart.AddSeconds(30), queryId: 1, planId: 11, FirstExecA,
            executionCount: 4_000, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xO1",
            intervalId: 8103, intervalStart: openStart, intervalEnd: openStart.AddHours(1));

        var brief = await new LocalDataService(_duckDb).GetQueryStoreDurationTrendAsync(ServerId, hoursBack: 24);

        Assert.Equal(3, brief.Count);
        Assert.False(brief[2].HasRate);
        Assert.Null(brief[2].ExecutionsPerSecond);
        Assert.Equal(4_000L, brief[2].ExecutionCount);
        Assert.Equal(30d, brief[2].PartialCoveredSeconds!.Value, 6);
        Assert.Equal(4_412_812d / 3600d, brief[0].ExecutionsPerSecond!.Value, 9);
    }

    /// <summary>
    /// #13895: an interval that has ended is rated over the 3,064 seconds its last capture covers until a good run began after its end and read its
    /// database. That run closes it, also when it stored no row and lies outside the range.
    /// </summary>
    [Fact]
    public async Task QueryStoreDurationTrend_KeepsAnEndedIntervalOpen_UntilAGoodRunHasReadItsDatabaseAfterItsEnd()
    {
        var newest = new DateTime(2026, 3, 10, 11, 0, 0);
        await SeedAsync(newest.AddMinutes(5), queryId: 1, planId: 11, FirstExecA,
            executionCount: 27_048, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xE1",
            intervalId: 8201, intervalStart: newest.AddHours(-1), intervalEnd: newest);
        await SeedAsync(newest.AddSeconds(3064), queryId: 1, planId: 11, FirstExecA,
            executionCount: 22_549, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xE1",
            intervalId: 8202, intervalStart: newest, intervalEnd: newest.AddHours(1));
        string database;
        using (_duckDb.AcquireReadLock())
        {
            using var name = (await SeedConnectionAsync()).CreateCommand();
            name.CommandText = "SELECT MAX(database_name) FROM query_store_stats";
            database = (string)(await name.ExecuteScalarAsync())!;
        }

        async Task AssertNewestAsync(double seconds)
        {
            var points = await new LocalDataService(_duckDb).GetQueryStoreDurationTrendAsync(ServerId, fromDate: newest.AddHours(-1), toDate: newest.AddMinutes(61));
            Assert.Equal(2, points.Count);
            Assert.Equal(27_048 / 3600d, points[0].ExecutionsPerSecond!.Value, 6);
            Assert.Null(points[0].PartialCoveredSeconds);
            Assert.Equal(22_549 / seconds, points[1].ExecutionsPerSecond!.Value, 6);
            Assert.Equal(seconds < 3600 ? seconds : null, points[1].PartialCoveredSeconds);
        }

        /* No run in the log: the newest stored collection is the last read that is known. */
        await AssertNewestAsync(3064);

        await LogQueryStoreRunAsync(newest.AddSeconds(3064), "SUCCESS");
        await LogQueryStoreRunAsync(newest.AddMinutes(62), "ERROR");
        await AssertNewestAsync(3064);

        await LogQueryStoreRunAsync(newest.AddMinutes(65), "SUCCESS",
            string.Format(System.Globalization.CultureInfo.InvariantCulture, PerformanceMonitor.Common.PartialDatabaseFailureNote.Format, 1, 2, database, "refused"));
        await AssertNewestAsync(3064);

        await LogQueryStoreRunAsync(newest.AddMinutes(70), "SUCCESS");
        await AssertNewestAsync(3600);
    }

    /// <summary>
    /// #13895: the newest run failed on one of three databases. That one is rated over its own covered time, the others over their own whole intervals,
    /// and the point is the sum. Where the failed one covers 30 seconds the point has no rate, so its work is not left out without a word.
    /// </summary>
    [Fact]
    public async Task QueryStoreDurationTrend_ADatabaseTheNewestRunFailedToRead_IsRatedOverItsOwnCoveredTime_BesideDatabasesReadToTheEnd()
    {
        var newest = new DateTime(2026, 3, 10, 11, 0, 0);
        var next = newest.AddHours(1);
        await SeedTrendAsync(newest.AddMinutes(51), 8301, newest, 2 * 3060, Db);
        await SeedTrendAsync(next.AddMinutes(1), 8302, newest, 3 * 3600, "Other");
        await SeedTrendAsync(next.AddMinutes(61), 8303, newest, 7200, "TwoHours", hours: 2);
        await SeedTrendAsync(next.AddSeconds(30), 8304, next, 50, Db);
        await SeedTrendAsync(next.AddMinutes(61), 8305, next, 3600, "Other");
        await LogQueryStoreRunAsync(next.AddSeconds(-26), "SUCCESS");
        await LogQueryStoreRunAsync(next.AddMinutes(65), "SUCCESS",
            string.Format(System.Globalization.CultureInfo.InvariantCulture, PerformanceMonitor.Common.PartialDatabaseFailureNote.Format, 1, 3, Db, "refused"));

        const long firstTotal = 2 * 3060 + 3 * 3600 + 7200;
        await AssertTrendAsync(newest, next.AddHours(1), (2 + 3 + 1, 3060, firstTotal), (null, 30, 3650));

        await LogQueryStoreRunAsync(next.AddMinutes(70), "SUCCESS");
        await AssertTrendAsync(newest, next.AddHours(1), (2 * 3060 / 3600d + 3 + 1, null, firstTotal), (3650 / 3600d, null, 3650));
    }

    /// <summary>
    /// #13895: a database with nothing new stores no row, though the runs read it. Without a stamp its covered time goes on to 30 minutes before the last run
    /// began, the longest a run leaves the running interval out, and with one to the stamp. A busy database beside it is covered to its newest row.
    /// </summary>
    [Fact]
    public async Task QueryStoreDurationTrend_AQuietDatabasesCoveredTime_GoesOnWithTheRunsThatFoundNothingNew()
    {
        var newest = new DateTime(2026, 3, 10, 11, 0, 0);
        await SeedTrendAsync(newest.AddMinutes(5), 8401, newest, 100, Db);
        await SeedTrendAsync(newest.AddMinutes(51), 8402, newest, 10 * 3060, "Other");
        await LogQueryStoreRunAsync(newest.AddMinutes(55), "SUCCESS");
        await AssertTrendAsync(newest, newest.AddHours(1), (10 + 100 / 1500d, 1500, 30_700));

        await StampAsync(Db, StampOf(newest.AddMinutes(51)));
        await AssertTrendAsync(newest, newest.AddHours(1), (10 + 100 / 3060d, 3060, 30_700));
    }

    /// <summary>
    /// #13895: a database that worked in the first minute of the hour and is quiet since is rated up to the last run that read the running interval, which its
    /// stamp names, as the busy database beside it is. A stamp that is no time, or of an hour before, leaves the 30 minute rule. One after the interval's end closes it.
    /// </summary>
    [Fact]
    public async Task QueryStoreDurationTrend_AQuietDatabase_IsRatedUpToTheRunThatReadTheRunningIntervalAgain()
    {
        var newest = new DateTime(2026, 3, 10, 11, 0, 0);
        var reread = newest.AddSeconds(1870);
        await SeedTrendAsync(newest.AddSeconds(70), 8501, newest, 6000, Db);
        await SeedTrendAsync(reread, 8502, newest, 10 * 1870, "Other");
        await LogQueryStoreRunAsync(reread, "SUCCESS");

        foreach (var stamp in new[] { null, "900000:1786449600", "9999999999999999999999", "9000000000000000000", StampOf(newest.AddMinutes(-20)) })
        {
            await StampAsync(Db, stamp);
            await AssertTrendAsync(newest, newest.AddHours(1), (10 + 6000 / 70d, 70, 24_700));
        }

        await StampAsync(Db, StampOf(reread));
        await AssertTrendAsync(newest, newest.AddHours(1), (10 + 6000 / 1870d, 1870, 24_700));

        /* The run itself is not in the log yet. */
        await StampAsync(Db, StampOf(newest.AddMinutes(61)));
        await StampAsync("Other", StampOf(newest.AddMinutes(61)));
        await AssertTrendAsync(newest, newest.AddHours(1), (24_700 / 3600d, null, 24_700));
    }

    /// <summary>
    /// #13927: collection stopped at 11:10 and began again at 14:00, one hour back. The 11:00 hour is partial while a hole of the database holds its end, whatever
    /// the later runs and the stamp say, and whole once the hole is cut below its end. The hours before and after the hole, and a database without one, are whole.
    /// An hour that holds only a part of the hole that is before its end is partial over its whole length.
    /// </summary>
    [Fact]
    public async Task QueryStoreDurationTrend_AnIntervalThatEndedInARecordedHole_IsPartial_UntilTheHoleIsCutBelowItsEnd()
    {
        var newest = new DateTime(2026, 3, 10, 11, 0, 0);
        var stopped = newest.AddMinutes(10);
        var end = newest.AddHours(1);
        var resumed = newest.AddHours(3);
        await SeedTrendAsync(newest.AddMinutes(5), 8601, newest.AddHours(-1), 3600, Db);
        await SeedTrendAsync(stopped, 8602, newest, 600, Db);
        await SeedTrendAsync(end.AddMinutes(1), 8603, newest, 7200, "Other");
        await SeedTrendAsync(resumed.AddSeconds(30), 8604, resumed.AddHours(-1), 3600, Db);
        await LogQueryStoreRunAsync(resumed.AddMinutes(4), "SUCCESS");
        await StampAsync(Db, StampOf(resumed.AddMinutes(4)));

        async Task AssertHourAsync(string hole, bool partial, bool lastPartial = false, double? wholeCovered = null)
        {
            await StateAsync(QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.HoleKeyPrefix + Db, hole);
            await AssertTrendAsync(newest.AddHours(-1), resumed,
                (1, null, 3600), (partial ? 1 + 2 : 7800 / 3600d, partial ? 600 : wholeCovered, 7800), (1, lastPartial ? 3600 : null, 3600));
        }

        var to = resumed.AddHours(-1);
        var hole = QueryStoreBackfillState.EncodeHole(stopped, to);
        await AssertHourAsync(hole, partial: true);
        await AssertHourAsync(QueryStoreBackfillState.EncodeHole(DateTime.SpecifyKind(stopped, DateTimeKind.Utc), DateTime.SpecifyKind(to, DateTimeKind.Utc)), partial: true);
        await AssertHourAsync(QueryStoreBackfillState.EncodeHole(resumed.AddHours(2), resumed.AddHours(3)) + "," + hole, partial: true);
        await AssertHourAsync(QueryStoreBackfillState.EncodeHole(stopped, end), partial: true);
        await AssertHourAsync(QueryStoreBackfillState.EncodeHole(stopped, to.AddMinutes(55)), partial: true, lastPartial: true);
        await AssertHourAsync(QueryStoreBackfillState.EncodeHole(to, to.AddMinutes(55)), partial: false, lastPartial: true);
        await AssertHourAsync(QueryStoreBackfillState.EncodeHole(to.AddMinutes(1), to.AddMinutes(55)), partial: false, lastPartial: true);
        await AssertHourAsync(QueryStoreBackfillState.EncodeHole(stopped, end.AddSeconds(-1)), partial: false, wholeCovered: 3600);
        await AssertHourAsync(QueryStoreBackfillState.EncodeHole(end, to), partial: false);
        await AssertHourAsync(hole + ",x", partial: false);

        /* #13932: a range the backfill gave up, beside a hole value that counts as none. */
        await StateAsync(QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.LostKeyPrefix + Db, hole);
        await AssertHourAsync(hole + ",x", partial: true);
    }

    /// <summary>
    /// #13927: a database whose last work was at 11:10 was still read by the runs until collection stopped, so the 11:00 hour is covered to half an hour before the
    /// last of them, and whole when that one began after 12:00. A failed run, also one whose note leaves names out, shrinks how far the next good one reads back: 40
    /// minutes after the last work it no longer reaches it, and counts only when another good run came before it.
    /// A run that began more than an hour after the last work does not count either.
    /// </summary>
    [Theory]
    [InlineData(Db)]
    [InlineData("A, B, C, and 2 more")]
    public async Task QueryStoreDurationTrend_AnIntervalThatEndedInAHole_IsCoveredByTheLastRunBeforeThePause(string failed)
    {
        var newest = new DateTime(2026, 3, 10, 11, 0, 0);
        var stopped = newest.AddMinutes(10);
        var end = newest.AddHours(1);
        await SeedTrendAsync(stopped, 8801, newest, 600, Db);
        await SeedTrendAsync(end.AddMinutes(1), 8802, newest, 7200, "Other");
        await LogQueryStoreRunAsync(newest.AddHours(3), "SUCCESS");
        await StateAsync(QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.HoleKeyPrefix + Db, QueryStoreBackfillState.EncodeHole(stopped, end.AddHours(1)));

        Task AssertHourAsync(double perSecond, double? covered) => AssertTrendAsync(newest, end, (perSecond, covered, 7800));

        await AssertHourAsync(1 + 2, 600);
        await LogQueryStoreRunAsync(stopped.AddHours(1).AddMilliseconds(1), "SUCCESS");
        await AssertHourAsync(1 + 2, 600);
        await LogFailedAsync(newest.AddMinutes(15));
        await LogQueryStoreRunAsync(newest.AddMinutes(50), "SUCCESS");
        await AssertHourAsync(1 + 2, 600);
        await LogQueryStoreRunAsync(newest.AddMinutes(20), "SUCCESS");
        await AssertHourAsync(0.5 + 2, 1200);
        await LogQueryStoreRunAsync(end.AddMinutes(5), "SUCCESS");
        await AssertHourAsync(7800 / 3600d, null);
        await LogFailedAsync(newest.AddMinutes(55));
        await AssertHourAsync(0.5 + 2, 1200);

        Task LogFailedAsync(DateTime beganAt) => LogQueryStoreRunAsync(beganAt, "SUCCESS",
            string.Format(System.Globalization.CultureInfo.InvariantCulture, PerformanceMonitor.Common.PartialDatabaseFailureNote.Format, 1, 2, failed, "refused"));
    }

    /// <summary>
    /// #13927: a run that failed as a whole, as with the server down, does not make the next one read less far back. Its row does not say whether it tried the
    /// database, so the hour that the next run read is rated whole and stays partial. A row that counts the databases it read does say it.
    /// </summary>
    [Theory]
    [InlineData(false, 600 / 3600d, 3600d)]
    [InlineData(true, 1d, 600d)]
    public async Task QueryStoreDurationTrend_ARunThatFailedAsAWhole_LeavesTheHourAtItsWholeRate_AndPartial(bool counted, double perSecond, double covered)
    {
        var newest = new DateTime(2026, 3, 10, 11, 0, 0);
        var stopped = newest.AddMinutes(10);
        var end = newest.AddHours(1);
        await SeedTrendAsync(stopped, 9001, newest, 600, Db);
        await LogQueryStoreRunAsync(newest.AddHours(3), "SUCCESS");
        await StateAsync(QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.HoleKeyPrefix + Db, QueryStoreBackfillState.EncodeHole(stopped, end.AddHours(1)));
        await LogQueryStoreRunAsync(newest.AddMinutes(15), "ERROR", databasesRead: counted ? 1 : null);
        await LogQueryStoreRunAsync(end.AddMinutes(5), "SUCCESS");
        await AssertTrendAsync(newest, end, (perSecond, covered, 600));

        /* The first good run after the failure skipped five minutes. The run after that one did not read them either. */
        await StateAsync(QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.HoleKeyPrefix + Db, QueryStoreBackfillState.EncodeHole(stopped, stopped.AddMinutes(5)));
        await LogQueryStoreRunAsync(newest.AddMinutes(45), "SUCCESS");
        await LogQueryStoreRunAsync(newest.AddMinutes(50), "SUCCESS");
        await AssertTrendAsync(newest, end, (600 / 3600d, 3600, 600));
    }

    /// <summary>
    /// #13997: runs an hour apart, and a database idle since just after 11:00. The next run began within an hour of its last work and read the 11:00 hour, also when
    /// it ended later, so a range recorded up to less than two minutes after its start leaves the hour whole. A longer one still marks what lies after that start,
    /// and a failed run before it leaves the hour partial.
    /// </summary>
    [Theory]
    [InlineData(500, 3600, 0, null)]
    [InlineData(120_000, 3540, 90, 1740d)]
    public async Task QueryStoreDurationTrend_ARunThatBeganInReach_ReadTheHour_WheneverItEnded(int lastWorkMs, int beganSecond, int shortGap, double? longGapCovered)
    {
        var newest = new DateTime(2026, 3, 10, 11, 0, 0);
        var began = newest.AddSeconds(beganSecond);
        await SeedTrendAsync(newest.AddMinutes(3), 9201, newest, 3600, Db);
        await LogQueryStoreRunAsync(began, "SUCCESS");
        await LogQueryStoreRunAsync(newest.AddHours(2), "SUCCESS");

        async Task AssertHourAsync(int gapSeconds, double perSecond, double? covered)
        {
            await StateAsync(QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.HoleKeyPrefix + Db,
                QueryStoreBackfillState.EncodeHole(newest.AddMilliseconds(lastWorkMs), began.AddSeconds(gapSeconds)));
            await AssertTrendAsync(newest, newest.AddHours(1), (perSecond, covered, 3600));
        }

        await AssertHourAsync(shortGap, 1, null);
        await AssertHourAsync(121, 3600 / (longGapCovered ?? 3600), longGapCovered);

        await LogQueryStoreRunAsync(newest.AddMinutes(20), "ERROR");
        await AssertHourAsync(shortGap, 1, 3600);
        await LogQueryStoreRunAsync(newest.AddMinutes(21), "ERROR", databasesRead: 1);
        await AssertHourAsync(shortGap, 20, 180);
    }

    /// <summary>
    /// #13927: a database with a skipped range over 11:00 to 12:00 has no row in that hour. The total of the hour is partial over its whole length while the range is
    /// there, at an unchanged rate, and another database read alone is whole. The small range of a database that went idle marks nothing, because a run read it later.
    /// </summary>
    [Fact]
    public async Task QueryStoreDurationTrend_ASkippedRangeOfADatabaseWithNoRowInTheHour_MarksTheTotal_AndNoOtherDatabaseReadAlone()
    {
        var newest = new DateTime(2026, 3, 10, 11, 0, 0);
        var last = newest.AddMinutes(2);
        await SeedTrendAsync(newest.AddMinutes(5), 8901, newest.AddHours(-1), 3600, Db);
        await SeedTrendAsync(newest.AddMinutes(61), 8902, newest, 7200, "Other");
        await LogQueryStoreRunAsync(newest.AddMinutes(10), "SUCCESS");
        await LogQueryStoreRunAsync(newest.AddMinutes(185), "SUCCESS");

        Task HoleAsync(DateTime to) =>
            StateAsync(QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.HoleKeyPrefix + Db, QueryStoreBackfillState.EncodeHole(last, to));
        Task AssertAsync(string[]? databases, params (double? Rate, double? Covered, long Executions)[] expected) =>
            AssertTrendAsync(newest.AddHours(-1), newest.AddHours(1), databases, expected);

        await AssertAsync(null, (1, null, 3600), (2, null, 7200));
        await HoleAsync(newest.AddHours(2));
        await AssertAsync(null, (1, null, 3600), (2, 3600, 7200));
        await AssertAsync(["Other"], (2, null, 7200));
        await AssertAsync([Db, "Other"], (1, null, 3600), (2, 3600, 7200));
        await HoleAsync(last.AddMinutes(2));
        await AssertAsync(null, (1, null, 3600), (2, null, 7200));
    }

    /// <summary>
    /// #13950: the chart's note counts an hour that no run read after its end, then none once a run did, then the hours that a pause left partial,
    /// one of them without a rate.
    /// </summary>
    [Fact]
    public async Task QueryStoreDurationTrend_TheChartNote_CountsTheHoursThatWereReadOnlyInPart()
    {
        var newest = new DateTime(2026, 3, 10, 11, 0, 0);
        await SeedTrendAsync(newest.AddMinutes(5), 9101, newest.AddHours(-1), 3600, Db);
        await SeedTrendAsync(newest.AddSeconds(30), 9102, newest, 60, Db);
        await SeedTrendAsync(newest.AddMinutes(125), 9103, newest.AddHours(1), 3600, Db);
        await SeedTrendAsync(newest.AddMinutes(150), 9104, newest.AddHours(2), 1800, Db);
        await LogQueryStoreRunAsync(newest.AddMinutes(150), "SUCCESS");

        async Task<int> CountAsync()
        {
            var points = await new LocalDataService(_duckDb).GetQueryStoreDurationTrendAsync(ServerId, fromDate: newest.AddHours(-1), toDate: newest.AddHours(3));
            return LocalDataService.QueryStorePartialCount(points, PerformanceMonitor.Common.QueryStorePartialPoints.EndedBy());
        }

        Assert.Equal(1, await CountAsync());
        await LogQueryStoreRunAsync(newest.AddMinutes(185), "SUCCESS");
        Assert.Equal(0, await CountAsync());
        await StateAsync(QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.HoleKeyPrefix + Db, QueryStoreBackfillState.EncodeHole(newest.AddSeconds(30), newest.AddMinutes(90)));
        Assert.Equal(2, await CountAsync());
    }

    /// <summary>#13927: a stamp later than now is no read, as for the collector, so it does not close the interval that the last run left open.</summary>
    [Fact]
    public async Task QueryStoreDurationTrend_AStampInTheFuture_DoesNotCloseAnOpenInterval()
    {
        var newest = new DateTime(2026, 3, 10, 11, 0, 0);
        await SeedTrendAsync(newest.AddMinutes(10), 8701, newest, 600, Db);
        await LogQueryStoreRunAsync(newest.AddMinutes(10), "SUCCESS");
        await StampAsync(Db, StampOf(new DateTime(2200, 1, 1)));
        await AssertTrendAsync(newest, newest.AddHours(1), (1, 600, 600));
    }

    private static string StampOf(DateTime utc) => PerformanceMonitor.Collectors.QueryStoreOpenIntervalState.Format(utc);

    /// <summary>Stores a database's stamp of the last read of its running interval. Nothing for null.</summary>
    private Task StampAsync(string database, string? value) => value is null
        ? Task.CompletedTask
        : StateAsync(PerformanceMonitor.Collectors.QueryStoreOpenIntervalState.StateCollectorName, PerformanceMonitor.Collectors.QueryStoreOpenIntervalState.KeyFor(database), value);

    private async Task StateAsync(string owner, string key, string value)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var command = (await SeedConnectionAsync()).CreateCommand();
        command.CommandText = "INSERT OR REPLACE INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, $2, $3, $4, $5)";
        foreach (var parameter in new object[]
        {
            ServerId, owner, key, value, new DateTime(2026, 3, 10, 11, 0, 0),
        })
        {
            command.Parameters.Add(new DuckDBParameter { Value = parameter });
        }

        await command.ExecuteNonQueryAsync();
    }

    private Task SeedTrendAsync(DateTime collected, long intervalId, DateTime start, long executions, string database, int hours = 1) =>
        SeedAsync(collected, queryId: 1, planId: 11, FirstExecA, executionCount: executions, avgCpuUs: 100, avgDurationUs: 1_000, avgReads: 0, queryHash: "0xE1",
            intervalId: intervalId, intervalStart: start, intervalEnd: start.AddHours(hours), databaseName: database);

    private Task AssertTrendAsync(DateTime start, DateTime end, params (double? Rate, double? Covered, long Executions)[] expected) =>
        AssertTrendAsync(start, end, null, expected);

    private async Task AssertTrendAsync(DateTime start, DateTime end, string[]? databases, params (double? Rate, double? Covered, long Executions)[] expected)
    {
        static double? Rounded(double? rate) => rate is { } value ? Math.Round(value, 6) : null;
        var points = await new LocalDataService(_duckDb).GetQueryStoreDurationTrendAsync(ServerId, fromDate: start, toDate: end, databaseNames: databases);
        Assert.Equal(expected.Select(e => (Rounded(e.Rate), e.Covered, (long?)e.Executions)),
            points.Select(p => (Rounded(p.ExecutionsPerSecond), p.PartialCoveredSeconds, (long?)p.ExecutionCount)));
    }

    private async Task LogQueryStoreRunAsync(DateTime beganAt, string status, string? note = null, int? databasesRead = null)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var command = (await SeedConnectionAsync()).CreateCommand();
        command.CommandText = "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, fanout_item_count) VALUES ($1, $2, 'S', 'query_store', $3, 1000, $4, $5, $6)";
        foreach (var value in new object?[] { _nextId++, ServerId, beganAt, status, note, databasesRead })
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        await command.ExecuteNonQueryAsync();
    }

    /// <summary>
    /// #13342: a query that runs equally often in every interval shows no change, though the range ends inside an interval that has half its runs,
    /// and though the last collection of an interval came just before its end today and just after it a day and a week ago.
    /// A database with one-day intervals beside it (<paramref name="dayLong"/>) is left out.
    /// </summary>
    [Theory]
    [InlineData(60, false)]
    [InlineData(15, false)]
    [InlineData(60, true)]
    public async Task Comparison_OfASteadyQuery_ShowsNoChange_WhateverTheMinute(int intervalMinutes, bool dayLong)
    {
        var open = new DateTime(2026, 9, 20, 16, 0, 0);
        var pickedEnd = open.AddMinutes(intervalMinutes * 0.9);
        int[] ranges = intervalMinutes == 60 ? [1, 4, 24] : [1, 4];
        foreach (var daysBack in new[] { 7, 1, 0 })
        {
            var last = open.AddDays(-daysBack).AddHours(daysBack == 0 ? 0 : 2);
            for (var start = open.AddDays(-daysBack).AddHours(-ranges[^1] - 2); start <= last; start = start.AddMinutes(intervalMinutes))
            {
                var end = start.AddMinutes(intervalMinutes);
                await SeedAsync(start.AddMinutes(intervalMinutes * 0.4), 501, 5001, start.AddMinutes(1), 44, 100, 300, 5, "0xSTEADY", start.Ticks, start, end);
                if (daysBack > 0 || start < open)
                {
                    await SeedAsync(end.AddMinutes(daysBack == 0 ? -2 : 3), 501, 5001, start.AddMinutes(1), 88, 100, 300, 5, "0xSTEADY", start.Ticks, start, end);
                }
            }
        }

        foreach (var daysBack in dayLong ? new[] { 8, 7, 2, 1, 0 } : [])
        {
            var day = open.Date.AddDays(-daysBack);
            var collected = daysBack == 0 ? open.AddMinutes(intervalMinutes * 0.4) : day.AddDays(1).AddMinutes(3);
            /* #13437: as many queries as each period ranks, all of them run more often than the first database's. */
            for (var query = 0; query < 100; query++)
            {
                await SeedAsync(collected, 502 + query, 5002 + query, day.AddMinutes(1), daysBack == 0 ? 88_000 : 176_000, 100, 300, 5, "0xDAY" + query, day.Ticks, day, day.AddDays(1), databaseName: "DayDb");
            }
        }

        var service = new LocalDataService(_duckDb);
        foreach (var pick in new[] { 1, 2 })
        {
            foreach (var hours in ranges)
            {
                var window = await service.ResolveFinishedQueryStoreWindowAsync(ServerId, pickedEnd.AddHours(-hours), pickedEnd);
                var baseline = PerformanceMonitorLite.Controls.ServerTab.ShiftComparisonRange(pick, window.Start, window.End)!.Value;
                var row = Assert.Single(await service.GetFinishedQueryStoreComparisonAsync(
                    ServerId, window, (s, e) => PerformanceMonitorLite.Controls.ServerTab.ShiftComparisonRange(pick, s, e)!.Value));
                Assert.Equal(dayLong ? ["DayDb"] : [], window.LeftOut);
                var expected = 88L * hours * 60 / intervalMinutes;
                Assert.Equal((expected, expected), (row.ExecutionCount, row.BaselineExecutionCount));
                Assert.Equal(open, window.End);
                Assert.Contains("2026-09-20 16:00:00", PerformanceMonitorLite.Controls.ServerTab.FinishedBannerText(window, baseline, TimeZoneInfo.Utc), StringComparison.Ordinal);
            }
        }

        var none = await service.ResolveFinishedQueryStoreWindowAsync(ServerId, pickedEnd.AddMinutes(-intervalMinutes / 2), pickedEnd);
        Assert.False(none.HasInterval);

        async Task<PerformanceMonitor.Common.QueryStoreFinishedIntervals.Window> AfterRunAsync(DateTime start, DateTime end, DateTime? ranAt, string status = "SUCCESS")
        {
            if (ranAt is { } at)
            {
                using var readLock = _duckDb.AcquireReadLock();
                using var command = (await SeedConnectionAsync()).CreateCommand();
                command.CommandText = "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status) VALUES ($1, $2, 'S', 'query_store', $3, 1000, $4)";
                command.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
                command.Parameters.Add(new DuckDBParameter { Value = ServerId });
                command.Parameters.Add(new DuckDBParameter { Value = at });
                command.Parameters.Add(new DuckDBParameter { Value = status });
                await command.ExecuteNonQueryAsync();
            }

            return await service.ResolveFinishedQueryStoreWindowAsync(ServerId, start, end);
        }

        /* The newest rows are of a run that is not in the log: it is still going, and has not read every database. */
        Assert.Equal(open.AddMinutes(-intervalMinutes), (await AfterRunAsync(pickedEnd.AddHours(-1), pickedEnd, open.AddMinutes(-10))).End);

        /* Ten hours later with no new row: a stopped collector has no window. A good run shows what had finished when it began. */
        var later = open.AddHours(10);
        Task<PerformanceMonitor.Common.QueryStoreFinishedIntervals.Window> LaterAsync(DateTime? ranAt = null, string status = "SUCCESS") =>
            AfterRunAsync(later.AddMinutes(-6), later.AddMinutes(54), ranAt, status);

        Assert.False((await LaterAsync()).HasInterval);
        Assert.False((await LaterAsync(later.AddMinutes(1), "ERROR")).HasInterval);
        var running = await LaterAsync(later.AddMinutes(-1));
        Assert.Equal((later.AddMinutes(-intervalMinutes), true), (running.End, running.HasInterval));
        Assert.Equal(later, (await LaterAsync(later.AddMinutes(1))).End);
    }

    /// <summary>
    /// #13931: the compared window names a database with a skipped range in either period, also one without a row, and stays the same window. A range between
    /// the periods, or one the backfill has read, names none.
    /// </summary>
    [Fact]
    public async Task ComparedWindow_NamesTheDatabasesWithASkippedRange_InEitherPeriod()
    {
        var hour = new DateTime(2026, 9, 20, 16, 0, 0);
        var pickedEnd = hour.AddMinutes(54);
        foreach (var daysBack in new[] { 1, 0 })
        {
            for (var start = hour.AddDays(-daysBack).AddHours(-6); start < hour.AddDays(-daysBack); start = start.AddHours(1))
            {
                await SeedAsync(start.AddMinutes(63), 501, 5001, start.AddMinutes(1), 88, 100, 300, 5, "0xSTEADY", start.Ticks, start, start.AddHours(1));
            }
        }

        var service = new LocalDataService(_duckDb);
        Task<PerformanceMonitor.Common.QueryStoreFinishedIntervals.Window> WindowAsync(string[]? databases = null) =>
            service.ResolveFinishedQueryStoreWindowAsync(ServerId, pickedEnd.AddHours(-4), pickedEnd, databases, shiftDays: 1);

        var whole = await WindowAsync();
        Assert.True(whole.HasInterval);
        Assert.Empty(whole.Skipped);
        Assert.Equal("", whole.SkippedNote);

        async Task AssertSkippedAsync(string[] expected, string database, DateTime from, DateTime to, string[]? databases = null)
        {
            await StateAsync(QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.HoleKeyPrefix + database, QueryStoreBackfillState.EncodeHole(from, to));
            var window = await WindowAsync(databases);
            Assert.Equal(expected, window.Skipped);
            Assert.Equal(expected.Length > 0, window.SkippedNote.Length > 0);
            if (databases is null)
            {
                Assert.Equal((whole.Start, whole.End), (window.Start, window.End));
            }

            using (_duckDb.AcquireReadLock())
            {
                using var command = (await SeedConnectionAsync()).CreateCommand();
                command.CommandText = "DELETE FROM collector_state WHERE server_id = $1";
                command.Parameters.Add(new DuckDBParameter { Value = ServerId });
                await command.ExecuteNonQueryAsync();
            }

            Assert.Empty((await WindowAsync(databases)).Skipped);
        }

        var (inPicked, inBaseline) = (whole.Start.AddMinutes(70), whole.Start.AddDays(-1).AddMinutes(70));
        await AssertSkippedAsync([Db], Db, inPicked, inPicked.AddMinutes(50));
        await AssertSkippedAsync([], Db, inPicked, inPicked.AddMinutes(50), ["Other"]);
        await AssertSkippedAsync([Db], Db, inBaseline, inBaseline.AddMinutes(50));
        await AssertSkippedAsync([], Db, whole.End.AddDays(-1), whole.Start);
        await AssertSkippedAsync(["NoRow"], "NoRow", inPicked, inPicked.AddMinutes(50));
    }

    /// <summary>
    /// #13437: the compared window of a steady query when the interval length changed after the range or between the periods, when the newest run failed to
    /// read its database, and when collection began inside the baseline.
    /// </summary>
    [Theory]
    [InlineData("changed after the range", 16)]
    [InlineData("changed between the periods", 16)]
    [InlineData("failed read", 16)]
    [InlineData("failed ever since", 16)]
    [InlineData("began in the baseline", 16)]
    [InlineData("quiet start", 16)]
    public async Task Comparison_OfASteadyQuery_ShowsNoChange_WhenTheIntervalLengthOrTheReadsChanged(string change, int expectedEndHour)
    {
        var minutes = change == "changed between the periods" ? 15 : 60;
        var hour = new DateTime(2026, 9, 20, 16, 0, 0);
        var pickedEnd = hour.AddMinutes(54);
        var quiet = change == "quiet start";
        var began = quiet || change == "began in the baseline";
        foreach (var daysBack in new[] { 1, 0 })
        {
            /* The first run, at 14:03 the day before, stores the interval that began at 13:00. */
            for (var start = hour.AddDays(-daysBack).AddHours(began && daysBack == 1 ? -3 : -6); start < hour.AddDays(-daysBack).AddHours(daysBack); start = start.AddMinutes(minutes))
            {
                var half = change == "failed read" && start == hour.AddHours(-1);
                await SeedAsync(half ? start.AddMinutes(24) : start.AddMinutes(minutes + 3), 501, 5001, start.AddMinutes(1), half ? 44 : 88, 100, 300, 5, "0xSTEADY", start.Ticks, start, start.AddMinutes(minutes));
            }
        }

        async Task ExecAsync(string sql, params object[] values)
        {
            using var readLock = _duckDb.AcquireReadLock();
            using var command = (await SeedConnectionAsync()).CreateCommand();
            command.CommandText = sql;
            foreach (var value in values)
            {
                command.Parameters.Add(new DuckDBParameter { Value = value });
            }

            await command.ExecuteNonQueryAsync();
        }

        Task RanAsync(DateTime at, string? note) => ExecAsync(
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message) VALUES ($1, $2, 'S', 'query_store', $3, 1000, 'SUCCESS', $4)",
            _nextId++, ServerId, at, (object?)note ?? DBNull.Value);
        Task HealthAsync(DateTime at, long length, string database = Db) => ExecAsync(
            "INSERT INTO query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, interval_length_minutes) VALUES ($1, $2, $3, 'S', $4, 'READ_WRITE', $5)",
            _nextId++, at, ServerId, database, length);

        await HealthAsync(hour.AddDays(-1).AddHours(-6), 60);
        await HealthAsync(hour.AddHours(-6), minutes);
        if (change == "changed after the range")
        {
            await HealthAsync(pickedEnd.AddHours(1), 1440);
        }

        var failed = change == "failed read";
        await RanAsync(hour.AddMinutes(-36), null);
        await RanAsync(hour.AddMinutes(50), failed ? PerformanceMonitor.Collectors.EnumeratedCollectorDriver.BuildPartialFailureNote(1, 2, [Db], "timeout") : null);

        if (change == "failed ever since")
        {
            /* The run at 16:58 is the last that read it, more than two days of runs ago. */
            await RanAsync(pickedEnd.AddMinutes(4), null);
            await ExecAsync(
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message) SELECT $1 + i, $2, 'S', 'query_store', $3 + to_minutes(5 * i), 1000, 'SUCCESS', $4 FROM range(800) AS runs(i)",
                1_000_000L, ServerId, pickedEnd.AddMinutes(9), PerformanceMonitor.Collectors.EnumeratedCollectorDriver.BuildPartialFailureNote(1, 2, [Db], "timeout")!);
        }

        if (quiet)
        {
            /* A run before the baseline: the server was watched. */
            await RanAsync(hour.AddDays(-1).AddHours(-4).AddMinutes(-5), null);
        }
        else if (began)
        {
            /* The first run stored the open interval of a database with one-day intervals too. */
            var day = hour.AddDays(-1).Date;
            await SeedAsync(hour.AddDays(-1).AddMinutes(-117), 502, 5002, day.AddMinutes(1), 1000, 100, 300, 5, "0xDAY", day.Ticks, day, day.AddDays(1), databaseName: "DayDb");
            await HealthAsync(hour.AddDays(-1).AddHours(-6), 1440, "DayDb");
            await HealthAsync(hour.AddHours(-6), 1440, "DayDb");
        }

        var hours = began ? 4 : 1;
        var service = new LocalDataService(_duckDb);
        foreach (var databases in new string[]?[] { null, [Db] })
        {
            var window = await service.ResolveFinishedQueryStoreWindowAsync(ServerId, pickedEnd.AddHours(-hours), pickedEnd, databases, shiftDays: 1);
            Assert.Equal(failed && databases is not null ? expectedEndHour - 1 : expectedEndHour, window.End.TimeOfDay.TotalHours);
            var row = Assert.Single(await service.GetFinishedQueryStoreComparisonAsync(ServerId, window, (s, e) => (s.AddDays(-1), e.AddDays(-1)), databases));
            var expected = 88L * hours * 60 / minutes;
            Assert.Equal((expected, began ? expected * 3 / 4 : expected), (row.ExecutionCount, row.BaselineExecutionCount));

            var baselineStart = window.Start.AddDays(-1);
            var countedFrom = await service.GetQueryStoreCountedFromAsync(ServerId, began ? hour.AddDays(-1).AddMinutes(-117) : null, baselineStart, window, databases);
            Assert.Equal(quiet ? baselineStart.AddMinutes(123) : began ? baselineStart.AddHours(1) : null, countedFrom);
        }
    }
}
