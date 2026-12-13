/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11246: the object stats anomaly's growth and contention reads go to the hot table alone when the archive holds no row at the
/// pair's earlier time, and keep <c>v_index_object_stats</c> when it may (a pair that straddles the stores, a pair wholly archived,
/// a snapshot split between them). Each test archives older snapshots with the real archive service, then runs the detector.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class ObjectStatsAnomalyArchiveTests : IDisposable
{
    private const int ServerId = -112_462;
    private const string ServerName = "object-stats-archive";

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly DateTime _now = new(DateTime.UtcNow.Ticks - DateTime.UtcNow.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);
    private long _nextId = -5_000_000_000;

    public ObjectStatsAnomalyArchiveTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        BaselineProvider.CacheTtl = TimeSpan.FromMilliseconds(1);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private async Task ExecAsync(string sql)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static string Stamp(DateTime at) => at.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    /// <summary>One row per index of the table: Big (object 100, one index, <paramref name="bigMb"/>) and Hot (object 300, one index,
    /// <paramref name="lockWaitMs"/> of row lock wait).</summary>
    private Task SeedSnapshotAsync(DateTime at, decimal bigMb, long lockWaitMs, bool bigOnly = false)
    {
        string Row(int objectId, string table, decimal mb, long wait) =>
            $@"({_nextId--}, TIMESTAMP '{Stamp(at)}', {ServerId}, '{ServerName}', TIMESTAMP '{Stamp(at.AddDays(-40))}', 'AppDb', 7, 'dbo', {objectId}, '{table}', 1,
    'PK_{table}', 'CLUSTERED', {mb.ToString(CultureInfo.InvariantCulture)}, {mb.ToString(CultureInfo.InvariantCulture)}, 1000, 1, 1, 1, 1, {wait}, 0)";
        var rows = bigOnly ? Row(100, "BigTable", bigMb, 0) : Row(100, "BigTable", bigMb, 0) + ",\n" + Row(300, "HotTable", 80m, lockWaitMs);
        return ExecAsync($@"INSERT INTO index_object_stats (collection_id, collection_time, server_id, server_name, sqlserver_start_time, database_name,
    database_id, schema_name, object_id, table_name, index_id, index_name, index_type_desc, reserved_mb, used_mb, total_rows, user_seeks, user_scans,
    user_lookups, user_updates, row_lock_wait_in_ms, index_lock_promotion_count) VALUES {rows}");
    }

    private Task SeedCpuAsync() => ExecAsync($@"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time,
    sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT -6000000000 - h, TIMESTAMP '{Stamp(_now)}' - to_hours(h), {ServerId}, '{ServerName}', TIMESTAMP '{Stamp(_now)}' - to_hours(h), 20, 2
FROM range(0, 48) AS hh(h)");

    /// <summary>Moves every hot row older than seven days into the archive, as the daily archive pass does.</summary>
    private async Task ArchiveOldAsync()
    {
        var archiver = new ArchiveService(_duckDb, _archiveDir);
        Assert.True(await archiver.ArchiveOldDataAsync(hotDataDays: 7), "the archive pass did not run");
        Assert.NotEmpty(_duckDb.ArchiveParquetFiles("index_object_stats"));
    }

    private async Task<System.Collections.Generic.List<Fact>> DetectAsync(DateTime windowEnd)
    {
        var detector = new AnomalyDetector(_duckDb, new BaselineProvider(_duckDb));
        return await detector.DetectAnomaliesAsync(new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = ServerName,
            TimeRangeStart = windowEnd.AddHours(-4),
            TimeRangeEnd = windowEnd,
            CancellationToken = TestContext.Current.CancellationToken
        });
    }

    private static void AssertBothFacts(System.Collections.Generic.List<Fact> facts, double growthMb, double lockWaitDelta)
    {
        var growth = Assert.Single(facts, f => f.Key == "ANOMALY_OBJECT_GROWTH");
        Assert.Equal("dbo.BigTable", growth.ObjectName);
        Assert.Equal(growthMb, growth.Metadata["growth_mb"], 3);
        var contention = Assert.Single(facts, f => f.Key == "ANOMALY_OBJECT_CONTENTION");
        Assert.Equal(lockWaitDelta, contention.Metadata["lock_wait_ms_delta"], 3);
    }

    /// <summary>The pair is in the hot table and the archive's newest time is older than both: the reads never open an archive file.
    /// The archive file is replaced with bytes DuckDB cannot read after the span is cached, so a read through the view fails.</summary>
    [Fact]
    public async Task PairInTheHotTable_NeverOpensTheArchiveFiles()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedSnapshotAsync(_now.AddDays(-9), 50m, 0);
        await SeedSnapshotAsync(_now.AddDays(-8), 60m, 0);
        await ArchiveOldAsync();
        await SeedSnapshotAsync(_now.AddDays(-2), 200m, 1_000);
        await SeedSnapshotAsync(_now.AddHours(-2), 600m, 100_000);
        await SeedCpuAsync();

        Assert.NotNull(await _duckDb.GetArchiveSpanAsync("index_object_stats", "collection_time", TestContext.Current.CancellationToken));
        foreach (var file in _duckDb.ArchiveParquetFiles("index_object_stats"))
            File.WriteAllText(file.Path, "not a parquet file");

        AssertBothFacts(await DetectAsync(_now), growthMb: 400, lockWaitDelta: 99_000);
    }

    /// <summary>The earlier snapshot is archived and the later one is hot: the hot table holds one time, so the pair is read through the view.</summary>
    [Fact]
    public async Task PairThatStraddlesTheStores_IsReadThroughTheView()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedSnapshotAsync(_now.AddDays(-9), 200m, 1_000);
        await ArchiveOldAsync();
        await SeedSnapshotAsync(_now.AddHours(-2), 600m, 100_000);
        await SeedCpuAsync();

        AssertBothFacts(await DetectAsync(_now), growthMb: 400, lockWaitDelta: 99_000);
    }

    /// <summary>An as_of window that ends inside the archive compares the two archived snapshots before it, not the newer hot ones.</summary>
    [Fact]
    public async Task PairWhollyInTheArchive_IsReadThroughTheView()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedSnapshotAsync(_now.AddDays(-10), 50m, 0);
        await SeedSnapshotAsync(_now.AddDays(-9), 150m, 70_000);
        await SeedSnapshotAsync(_now.AddDays(-8), 160m, 70_000);
        await ArchiveOldAsync();
        await SeedSnapshotAsync(_now.AddDays(-2), 900m, 1_000_000);
        await SeedSnapshotAsync(_now.AddHours(-2), 905m, 1_000_001);
        await SeedCpuAsync();

        var asOf = _now.AddDays(-8).AddHours(-12);
        AssertBothFacts(await DetectAsync(asOf), growthMb: 100, lockWaitDelta: 70_000);
    }

    /// <summary>A snapshot's rows are split between the stores (the earlier time has an archived row and a hot row): the archive's newest
    /// time equals the pair's earlier time, so the read keeps the view and counts both rows. A hot-only read would lose the archived one.</summary>
    [Fact]
    public async Task SnapshotSplitBetweenTheStores_CountsBothHalves()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var prior = _now.AddDays(-9);
        await SeedSnapshotAsync(prior, 200m, 1_000, bigOnly: true);
        await ArchiveOldAsync();
        /* The hot half of the same snapshot: the other table, at the same time. */
        await ExecAsync($@"INSERT INTO index_object_stats (collection_id, collection_time, server_id, server_name, sqlserver_start_time, database_name,
    database_id, schema_name, object_id, table_name, index_id, index_name, index_type_desc, reserved_mb, used_mb, total_rows, user_seeks, user_scans,
    user_lookups, user_updates, row_lock_wait_in_ms, index_lock_promotion_count)
VALUES ({_nextId--}, TIMESTAMP '{Stamp(prior)}', {ServerId}, '{ServerName}', TIMESTAMP '{Stamp(prior.AddDays(-40))}', 'AppDb', 7, 'dbo', 300, 'HotTable', 1,
    'PK_HotTable', 'CLUSTERED', 80, 80, 1000, 1, 1, 1, 1, 1000, 0)");
        await SeedSnapshotAsync(_now.AddHours(-2), 600m, 100_000);
        await SeedCpuAsync();

        AssertBothFacts(await DetectAsync(_now), growthMb: 400, lockWaitDelta: 99_000);
    }
}
