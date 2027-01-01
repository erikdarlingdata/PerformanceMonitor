/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// The forced-plan-failures read (#2157, #14436) over a real DuckDB store. Every capture is written through the collector's own
/// batch write, and none writes a <c>query_store_stats</c> row: a force that always fails never runs.
/// </summary>
public sealed class ForcePlanFailuresReadTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = 3579;
    private const string Db = "ForcedDb";

    private readonly DuckDbInitializer _duckDb;
    private DuckDBConnection? _seedConn;

    public ForcePlanFailuresReadTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    public void Dispose() => _seedConn?.Dispose();

    /* Whole seconds by construction: DuckDB TIMESTAMP is microsecond-resolution, so raw DateTime ticks
       would not survive the round trip and the tick-equality below would be testing the wrong thing.
       Kind Unspecified, the store's naive-UTC convention. Inside the read's two-hour window. */
    private static readonly DateTime Base = MinuteFloor(DateTime.UtcNow.AddMinutes(-70));

    private static DateTime MinuteFloor(DateTime t) =>
        DateTime.SpecifyKind(new DateTime(t.Ticks - (t.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified);

    private async Task<DuckDBConnection> SeedConnectionAsync()
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }
        return _seedConn;
    }

    private static QueryStoreForcedPlansCollector.Row Marker(string database = Db) => new() { DbName = database };

    private static QueryStoreForcedPlansCollector.Row Plan(long failures, long planId = 22, string? reason = "NO_PLAN", string database = Db) => new()
    {
        DbName = database,
        PlanId = planId,
        QueryId = 11,
        QueryPlanHash = "0xPLAN22",
        PlanForcingType = "MANUAL",
        ForceFailureCount = failures,
        LastForceFailureReason = reason,
    };

    /// <summary>One capture, through the collector's real batch write: the marker row of each database, then its forced plans.</summary>
    private void Capture(DateTime collectionTime, params QueryStoreForcedPlansCollector.Row[] rows)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        RemoteCollectorService.WriteBatch(connection, QueryStoreForcedPlansCollector.Instance, [.. rows], ServerId, "ForcedSrv", collectionTime,
            new CollectorContext { ServerId = ServerId, ServerName = "ForcedSrv", CollectionTime = collectionTime, Deltas = new DeltaCalculator() });
    }

    private Task<List<ForcePlanFailureInfo>> ReadAsync() =>
        new LocalDataService(_duckDb).GetForcePlanFailuresAsync(ServerId, TestContext.Current.CancellationToken);

    [Fact]
    public async Task APlanThatNeverRuns_IsReported_WithItsNewestRise()
    {
        Capture(Base, Marker(), Plan(110));
        Assert.Empty(await ReadAsync());

        Capture(Base.AddMinutes(5), Marker(), Plan(259, reason: "GENERAL_FAILURE"));
        Capture(Base.AddMinutes(10), Marker(), Plan(408));

        var row = Assert.Single(await ReadAsync());
        Assert.Equal((Db, 11L, 22L), (row.DatabaseName, row.QueryId, row.PlanId));
        Assert.Equal(("MANUAL", "NO_PLAN"), (row.ForcingType, row.FailureReason));
        Assert.Equal((149L, 408L), (row.FailureDelta, row.TotalFailures));
        Assert.Equal((DateTime?)Base.AddMinutes(10), row.ObservedAtUtc);
        Assert.Equal(DateTimeKind.Utc, row.ObservedAtUtc!.Value.Kind);
    }

    /// <summary>An equal count, and a reset to a lower one, leave the older rise as the answer. Another database's newer capture changes nothing.</summary>
    [Theory]
    [InlineData(5)]
    [InlineData(0)]
    public async Task ARiseFollowedByNoRise_KeepsItsOwnTime(long nextCount)
    {
        Capture(Base, Marker(), Plan(2));
        Capture(Base.AddMinutes(5), Marker(), Plan(5));
        Capture(Base.AddMinutes(10), Marker(), Plan(nextCount));
        Capture(Base.AddMinutes(15), Marker("OtherDb"));

        var row = Assert.Single(await ReadAsync());
        Assert.Equal((3L, 5L), (row.FailureDelta, row.TotalFailures));
        Assert.Equal((DateTime?)Base.AddMinutes(5), row.ObservedAtUtc);
    }

    /// <summary>The newest capture lists plan 23 only, or no plan at all: plan 22 is no longer forced.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task APlanMissingFromTheNewestCapture_IsNotReported(bool anotherPlanIsForced)
    {
        Capture(Base, Marker(), Plan(2));
        Capture(Base.AddMinutes(5), Marker(), Plan(5));
        Assert.Single(await ReadAsync());

        Capture(Base.AddMinutes(10), anotherPlanIsForced ? [Marker(), Plan(9, planId: 23)] : [Marker()]);

        Assert.Empty(await ReadAsync());
    }

    /// <summary>A plan that was unforced and forced again does not bring back the rise of the force that ended.</summary>
    [Fact]
    public async Task APlanForcedAgain_DoesNotReportItsOldRise()
    {
        Capture(Base, Marker(), Plan(2));
        Capture(Base.AddMinutes(5), Marker(), Plan(5));
        Capture(Base.AddMinutes(10), Marker());
        Capture(Base.AddMinutes(15), Marker(), Plan(0));
        Assert.Empty(await ReadAsync());

        Capture(Base.AddMinutes(20), Marker(), Plan(1));
        var row = Assert.Single(await ReadAsync());
        Assert.Equal((1L, 1L), (row.FailureDelta, row.TotalFailures));
    }

    /// <summary>The count before a rise can be older than the 2 hours in which the rise is reported.</summary>
    [Fact]
    public async Task ARise_IsMeasuredFromTheCaptureBeforeIt_AlsoOutsideTheWindow()
    {
        Capture(Base.AddMinutes(-90), Marker(), Plan(2));
        Capture(Base, Marker(), Plan(5));

        var row = Assert.Single(await ReadAsync());
        Assert.Equal((3L, (DateTime?)Base), (row.FailureDelta, row.ObservedAtUtc));
    }

    [Fact]
    public async Task TheCollectorsRows_RoundTripThroughTheStore()
    {
        var plan = Plan(7);
        plan.LastExecutionTimeUtc = Base.AddDays(-3);
        plan.LastCompileStartTimeUtc = Base.AddMinutes(-1);
        plan.PlanGuideName = "guide";
        plan.PlanGuideEnabled = true;
        plan.PlanGuideScope = "OBJECT";
        Capture(Base, Marker(), plan);

        using var readLock = _duckDb.AcquireReadLock();
        using var cmd = (await SeedConnectionAsync()).CreateCommand();
        cmd.CommandText = @"
SELECT database_name, plan_id, query_id, query_plan_hash, plan_forcing_type, force_failure_count, last_force_failure_reason,
       last_execution_time, last_compile_start_time, variant_plan_ids, plan_guide_name, plan_guide_enabled, plan_guide_scope
FROM v_query_store_forced_plans
ORDER BY plan_id NULLS FIRST";
        using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        var rows = new List<object?[]>();
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            rows.Add(Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? null : reader.GetValue(i)).ToArray());
        }

        Assert.Equal(2, rows.Count);
        Assert.Equal(new object?[] { Db, null, null, null, null, null, null, null, null, null, null, null, null }, rows[0]);
        Assert.Equal(new object?[] { Db, 22L, 11L, "0xPLAN22", "MANUAL", 7L, "NO_PLAN", Base.AddDays(-3), Base.AddMinutes(-1), null, "guide", true, "OBJECT" }, rows[1]);
    }

    /// <summary>Moves every hot row into one archive file, as an archive pass does.</summary>
    private async Task ArchiveHotRowsAsync(string path)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        foreach (var sql in new[]
        {
            $"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_forced_plans")}) TO '{DuckDbInitializer.EscapeSqlPath(path)}' ({ParquetCompaction.ArchiveCopyOptions})",
            "DELETE FROM query_store_forced_plans"
        })
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            await cmd.ExecuteNonQueryAsync();
        }
    }

    /// <summary>#14192: a rise with one or both sightings in the archive is found, and the file from long before the window is not
    /// opened: it is unreadable by the time of the read, so a read that opens it throws.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARiseInTheArchive_IsFound_WithoutOpeningAFileFromBeforeTheWindow(bool newerSightingIsHot)
    {
        var token = TestContext.Current.CancellationToken;
        Directory.CreateDirectory(_duckDb.ArchivePath);
        var oldFile = Path.Combine(_duckDb.ArchivePath, "20200101_0000_query_store_forced_plans.parquet").Replace('\\', '/');
        var windowFile = Path.Combine(_duckDb.ArchivePath,
            DateTime.UtcNow.ToString("yyyyMMdd_HHmm", CultureInfo.InvariantCulture) + "_query_store_forced_plans.parquet").Replace('\\', '/');
        var rise = Base.AddMinutes(15);
        try
        {
            Capture(new DateTime(2020, 1, 1), Marker(), Plan(0));
            await ArchiveHotRowsAsync(oldFile);

            Capture(Base, Marker(), Plan(2));
            if (newerSightingIsHot)
            {
                await ArchiveHotRowsAsync(windowFile);
                Capture(rise, Marker(), Plan(5));
            }
            else
            {
                Capture(rise, Marker(), Plan(5));
                await ArchiveHotRowsAsync(windowFile);
            }

            await _duckDb.CreateArchiveViewsAsync();
            var service = new LocalDataService(_duckDb);
            /* The span is read once per archive generation from every file, so it is taken while the old file is still good. */
            Assert.NotNull(await service.GetArchiveSpanAsync("query_store_forced_plans", "collection_time", token));
            await File.WriteAllTextAsync(oldFile, "not a parquet file", token);

            var row = Assert.Single(await service.GetForcePlanFailuresAsync(ServerId, token));
            Assert.Equal(3L, row.FailureDelta);
            Assert.Equal(5L, row.TotalFailures);
            Assert.Equal((DateTime?)rise, row.ObservedAtUtc);
        }
        finally
        {
            File.Delete(oldFile);
            File.Delete(windowFile);
            await _duckDb.CreateArchiveViewsAsync();
        }
    }

    /// <summary>#14192: with an unreadable file of the window's own day, the view reads the other files, and so does this read.</summary>
    [Fact]
    public async Task ARiseIsFound_BesideAnUnreadableFileOfTheSameDay()
    {
        Directory.CreateDirectory(_duckDb.ArchivePath);
        var day = DateTime.UtcNow.ToString("yyyyMMdd", CultureInfo.InvariantCulture);
        var good = Path.Combine(_duckDb.ArchivePath, day + "_0001_query_store_forced_plans.parquet").Replace('\\', '/');
        var damaged = Path.Combine(_duckDb.ArchivePath, day + "_0002_query_store_forced_plans.parquet");
        try
        {
            Capture(Base, Marker(), Plan(2));
            await ArchiveHotRowsAsync(good);
            Capture(Base.AddMinutes(15), Marker(), Plan(5));
            await File.WriteAllTextAsync(damaged, "not a parquet file", TestContext.Current.CancellationToken);
            await _duckDb.CreateArchiveViewsAsync();

            var row = Assert.Single(await new LocalDataService(_duckDb).GetForcePlanFailuresAsync(ServerId, TestContext.Current.CancellationToken));
            Assert.Equal(3L, row.FailureDelta);
        }
        finally
        {
            File.Delete(good);
            File.Delete(damaged);
            await _duckDb.CreateArchiveViewsAsync();
        }
    }
}
