/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #11406: raw query stats are kept for fewer days than wait stats. Seven days of wait stats and three days of query stats over a 168 hour
/// window must say the query families cover about 72 hours, and QUERY_SPILLS must divide its pages by those hours, not by the wait coverage.
/// </summary>
public sealed class RawRetentionClipTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = 11406;
    private const string ServerName = "SynthRetentionSrv";

    private static readonly DateTime WindowEnd = DateTime.SpecifyKind(
        new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond),
        DateTimeKind.Unspecified);

    private readonly DuckDbInitializer _duckDb;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public RawRetentionClipTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    public void Dispose() => _seedConn?.Dispose();

    [Fact]
    public async Task ThreeDaysOfQueryStats_OverAWeekWindow_NamesTheFamiliesAndDividesSpillsBySeventyTwoHours()
    {
        for (var minutes = 168 * 60; minutes >= 0; minutes -= 15)
            await SeedWaitAsync(minutes);

        /* One spilling snapshot per hour for the last 72 hours, the oldest exactly 72 hours back. */
        const long perSnapshot = 100;
        var snapshots = 0;
        for (var hours = 72; hours >= 1; hours--)
        {
            await SeedQueryStatsAsync(hours * 60, perSnapshot, $"0xCLIP{hours:D2}");
            snapshots++;
        }

        var context = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = ServerName,
            TimeRangeStart = WindowEnd.AddHours(-168),
            TimeRangeEnd = WindowEnd,
        };
        var facts = await new DuckDbFactCollector(_duckDb).CollectFactsAsync(context);

        var clips = RawDataClips.For(context);
        var clip = Assert.Single(clips, c => c.Table == "query_stats");
        Assert.Equal(["query_stats", "bad_actor", "parameter_sensitivity", "plan_advisory"], clip.Families);
        Assert.InRange(clip.HoursCovered, 71.9, 72.1);
        Assert.Equal(168.0, clip.WindowHours, precision: 3);
        Assert.Contains("72 h of the 168 h window", RawDataClips.Describe(clips));

        var spills = Assert.Single(facts, f => f.Key == "QUERY_SPILLS");
        Assert.Equal(snapshots * perSnapshot, spills.Value);
        var observedHours = spills.Metadata["period_duration_ms"] * spills.Metadata["coverage_fraction"] / 3_600_000.0;
        Assert.InRange(observedHours, 71.9, 72.1);
        Assert.InRange(spills.Value / observedHours, snapshots * perSnapshot / 72.1, snapshots * perSnapshot / 71.9);
    }

    private async Task<DuckDBConnection> SeedConnectionAsync()
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }
        return _seedConn;
    }

    private async Task SeedWaitAsync(int minutesBeforeEnd)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type,
     waiting_tasks_count, wait_time_ms, signal_wait_time_ms,
     delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
VALUES ($1, $2, $3, $4, 'PAGEIOLATCH_SH', 50, 1000000, 0, 4, 1000, 0)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = WindowEnd.AddMinutes(-minutesBeforeEnd) });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task SeedQueryStatsAsync(int minutesBeforeEnd, long spills, string queryHash)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash,
     max_dop, min_dop, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_spills, query_text)
VALUES ($1, $2, $3, $4, 'SynthRetentionDb', $5, $6, 1, 1, 10, 100000, 200000, $7, 'SELECT 1')";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = WindowEnd.AddMinutes(-minutesBeforeEnd) });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryHash });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryHash + "PLAN" });
        cmd.Parameters.Add(new DuckDBParameter { Value = spills });
        await cmd.ExecuteNonQueryAsync();
    }
}
