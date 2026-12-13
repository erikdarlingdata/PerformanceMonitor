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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11246: guards the facts of a pair read through <c>v_index_object_stats</c> (the staged and single-statement reads measured in
/// <see cref="ObjectStatsAnomalyTimingTests"/> were not faster, so none is built). Each test seeds several databases, tables and indexes (rolled-up growth, an empty schema, a NULL index name, a NULL lock
/// wait), archives with the real archive service, runs the detector, and compares its two facts with the statements as dev ran them
/// (copied below) over the relation the detector reads: the hot table for a hot-only pair, the view for every other pair.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class ObjectStatsAnomalyViewPairTests : IDisposable
{
    private const int ServerId = -112_463;
    private const string ServerName = "object-stats-view-pair";

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly DateTime _now = WholeSecondNow();
    private static DateTime WholeSecondNow()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);
    }

    private long _nextId = -7_000_000_000;

    public ObjectStatsAnomalyViewPairTests()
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

    private static string Stamp(DateTime at) => at.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    private async Task ExecAsync(string sql)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>Two databases (ids 1 and 2), four tables, three indexes each. <paramref name="step"/> scales every table's growth and
    /// lock wait, so two snapshots with different steps differ in every table. Table 3 has an empty schema, table 4's first index no name,
    /// and one index of table 3 has no lock wait. <paramref name="databases"/> seeds a subset (a snapshot split between the stores).</summary>
    private Task SeedSnapshotAsync(DateTime at, int step, int firstDb = 1, int lastDb = 2)
    {
        var baseId = _nextId;
        _nextId -= 1000;
        return ExecAsync($@"INSERT INTO index_object_stats (collection_id, collection_time, server_id, server_name, sqlserver_start_time, database_name,
    database_id, schema_name, object_id, table_name, index_id, index_name, index_type_desc, reserved_mb, used_mb, total_rows, user_seeks, user_scans,
    user_lookups, user_updates, row_lock_wait_in_ms, index_lock_promotion_count)
SELECT {baseId} - (dd * 100 + oo * 10 + ii), TIMESTAMP '{Stamp(at)}', {ServerId}, '{ServerName}', TIMESTAMP '{Stamp(at.AddDays(-40))}',
       'Db' || dd, dd + 6, CASE WHEN oo = 3 THEN '' ELSE 'dbo' END, 100 * oo, 'Table' || oo, ii,
       CASE WHEN oo = 4 AND ii = 0 THEN NULL ELSE 'IX' || ii END, 'NONCLUSTERED',
       100 + 10 * oo + 5 * ii + 20 * dd * oo * {step}, 100, 1000, 1, 1, 1, 1,
       CASE WHEN oo = 3 AND ii = 1 THEN NULL ELSE 30000 * {step} * dd * oo * (ii + 1) END, {step} * dd + ii
FROM range({firstDb}, {lastDb + 1}) AS d(dd) CROSS JOIN range(1, 5) AS o(oo) CROSS JOIN range(0, 3) AS i(ii)");
    }

    private Task SeedCpuAsync() => ExecAsync($@"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time,
    sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT -8000000000 - h, TIMESTAMP '{Stamp(_now)}' - to_hours(h), {ServerId}, '{ServerName}', TIMESTAMP '{Stamp(_now)}' - to_hours(h), 20, 2
FROM range(0, 48) AS hh(h)");

    private async Task ArchiveOldAsync()
    {
        var archiver = new ArchiveService(_duckDb, _archiveDir);
        Assert.True(await archiver.ArchiveOldDataAsync(hotDataDays: 7), "the archive pass did not run");
        Assert.NotEmpty(_duckDb.ArchiveParquetFiles("index_object_stats"));
    }

    private async Task<List<Fact>> DetectAsync(DateTime windowEnd)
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

    private static string F(double value) => value.ToString("F3", CultureInfo.InvariantCulture);

    private static string DetectorFingerprint(List<Fact> facts)
    {
        var growth = Assert.Single(facts, f => f.Key == "ANOMALY_OBJECT_GROWTH");
        var contention = Assert.Single(facts, f => f.Key == "ANOMALY_OBJECT_CONTENTION");
        return $"growth {growth.DatabaseName}|{growth.ObjectName}|{F(growth.Metadata["prior_mb"])}|{F(growth.Metadata["current_mb"])}|{F(growth.Metadata["growth_mb"])}|{F(growth.Metadata["growth_pct"])}"
            + $" contention {contention.DatabaseName}|{contention.ObjectName}|{F(contention.Metadata["lock_wait_ms_delta"])}|{F(contention.Metadata["escalation_delta"])}";
    }

    /// <summary>The growth and contention statements exactly as dev ran them , over
    /// <paramref name="relation"/>.</summary>
    private async Task<string> ReferenceFingerprintAsync(string relation, DateTime latest, DateTime prior)
    {
        /* The detector binds the times it read back from the store, which carry no kind. */
        latest = DateTime.SpecifyKind(latest, DateTimeKind.Unspecified);
        prior = DateTime.SpecifyKind(prior, DateTimeKind.Unspecified);
        var ct = TestContext.Current.CancellationToken;
        using var readLock = _duckDb.AcquireReadLock(ct);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(ct);

        string growth;
        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = @"
WITH cur AS (SELECT database_name, object_id, MAX(schema_name) schema_name, MAX(table_name) table_name, SUM(reserved_mb) mb
        FROM /*SRC*/ WHERE server_id = $1 AND collection_time = $4 GROUP BY database_name, object_id),
prv AS (SELECT database_name, object_id, SUM(reserved_mb) mb
        FROM /*SRC*/ WHERE server_id = $1 AND collection_time = $5 GROUP BY database_name, object_id)
SELECT cur.database_name, cur.schema_name, cur.table_name, prv.mb AS prior_mb, cur.mb AS current_mb,
       cur.mb - prv.mb AS growth_mb,
       (cur.mb - prv.mb) * 100.0 / NULLIF(prv.mb, 0) AS growth_pct
FROM cur JOIN prv ON cur.database_name = prv.database_name AND cur.object_id = prv.object_id
WHERE cur.mb - prv.mb >= $2
AND   (prv.mb <= 0 OR (cur.mb - prv.mb) * 100.0 / NULLIF(prv.mb, 0) >= $3)
ORDER BY growth_mb DESC LIMIT 1".Replace("/*SRC*/", relation, StringComparison.Ordinal);
            cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = AnomalyThresholds.ObjectGrowthMbThreshold });
            cmd.Parameters.Add(new DuckDBParameter { Value = AnomalyThresholds.ObjectGrowthPctThreshold });
            cmd.Parameters.Add(new DuckDBParameter { Value = latest });
            cmd.Parameters.Add(new DuckDBParameter { Value = prior });
            using var reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct), "the reference growth statement returned no row");
            var table = reader.IsDBNull(2) ? null : reader.GetString(2);
            var schema = reader.IsDBNull(1) ? null : reader.GetString(1);
            var name = string.IsNullOrEmpty(schema) ? table : $"{schema}.{table}";
            growth = $"growth {reader.GetString(0)}|{name}|{F(Convert.ToDouble(reader.GetValue(3)))}|{F(Convert.ToDouble(reader.GetValue(4)))}|{F(Convert.ToDouble(reader.GetValue(5)))}|{F(Convert.ToDouble(reader.GetValue(6)))}";
        }

        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = @"
WITH cur AS (SELECT database_name, object_id, index_id, schema_name, table_name, index_name,
               COALESCE(row_lock_wait_in_ms,0) ms, COALESCE(index_lock_promotion_count,0) esc
        FROM /*SRC*/ WHERE server_id = $1 AND collection_time = $3),
prv AS (SELECT database_name, object_id, index_id, COALESCE(row_lock_wait_in_ms,0) ms, COALESCE(index_lock_promotion_count,0) esc
        FROM /*SRC*/ WHERE server_id = $1 AND collection_time = $4)
SELECT cur.database_name, cur.schema_name, cur.table_name, cur.index_name,
       cur.ms - prv.ms AS ms_delta, cur.esc - prv.esc AS esc_delta
FROM cur JOIN prv ON cur.database_name = prv.database_name AND cur.object_id = prv.object_id AND cur.index_id = prv.index_id
WHERE cur.ms >= prv.ms
AND   cur.ms - prv.ms >= $2
ORDER BY ms_delta DESC LIMIT 1".Replace("/*SRC*/", relation, StringComparison.Ordinal);
            cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = AnomalyThresholds.ObjectLockWaitMsDeltaThreshold });
            cmd.Parameters.Add(new DuckDBParameter { Value = latest });
            cmd.Parameters.Add(new DuckDBParameter { Value = prior });
            using var reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct), "the reference contention statement returned no row");
            var schema = reader.IsDBNull(1) ? null : reader.GetString(1);
            var table = reader.IsDBNull(2) ? null : reader.GetString(2);
            var index = reader.IsDBNull(3) ? null : reader.GetString(3);
            string? contended = null;
            if (!string.IsNullOrEmpty(table))
            {
                contended = string.IsNullOrEmpty(schema) ? table : $"{schema}.{table}";
                if (!string.IsNullOrEmpty(index)) contended += $", index {index}";
            }
            return growth + $" contention {reader.GetString(0)}|{contended}|{F(Convert.ToDouble(reader.GetValue(4)))}|{F(Convert.ToDouble(reader.GetValue(5)))}";
        }
    }

    /// <summary>A pair wholly in the hot table (the archive holds only older snapshots): dev's hot-table read, unchanged.</summary>
    [Fact]
    public async Task HotOnlyPair_ReturnsTheFactsOfDevsStatements()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedSnapshotAsync(_now.AddDays(-9), 1);
        await SeedSnapshotAsync(_now.AddDays(-8), 2);
        await ArchiveOldAsync();
        var prior = _now.AddDays(-2);
        var latest = _now.AddHours(-2);
        await SeedSnapshotAsync(prior, 3);
        await SeedSnapshotAsync(latest, 5);
        await SeedCpuAsync();

        var facts = DetectorFingerprint(await DetectAsync(_now));
        Assert.Equal(await ReferenceFingerprintAsync("index_object_stats", latest, prior), facts);
    }

    /// <summary>The earlier snapshot is archived and the later one hot: the view is read.</summary>
    [Fact]
    public async Task StraddlingPair_ReturnsTheFactsOfDevsStatements()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var prior = _now.AddDays(-9);
        var latest = _now.AddHours(-2);
        await SeedSnapshotAsync(prior, 2);
        await ArchiveOldAsync();
        await SeedSnapshotAsync(latest, 6);
        await SeedCpuAsync();

        var facts = DetectorFingerprint(await DetectAsync(_now));
        Assert.Equal(await ReferenceFingerprintAsync("v_index_object_stats", latest, prior), facts);
    }

    /// <summary>An as_of window inside the archive: both snapshots are archived and newer hot ones exist.</summary>
    [Fact]
    public async Task ArchivedPair_ReturnsTheFactsOfDevsStatements()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedSnapshotAsync(_now.AddDays(-10), 1);
        var prior = _now.AddDays(-9);
        var latest = _now.AddDays(-8);
        await SeedSnapshotAsync(prior, 3);
        await SeedSnapshotAsync(latest, 4);
        await ArchiveOldAsync();
        await SeedSnapshotAsync(_now.AddDays(-2), 20);
        await SeedSnapshotAsync(_now.AddHours(-2), 40);
        await SeedCpuAsync();

        var facts = DetectorFingerprint(await DetectAsync(_now.AddDays(-8).AddHours(12)));
        Assert.Equal(await ReferenceFingerprintAsync("v_index_object_stats", latest, prior), facts);
    }

    /// <summary>The earlier snapshot has one database's rows archived and the other's hot: the view counts both halves.</summary>
    [Fact]
    public async Task SplitSnapshotPair_ReturnsTheFactsOfDevsStatements()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var prior = _now.AddDays(-9);
        var latest = _now.AddHours(-2);
        await SeedSnapshotAsync(prior, 2, firstDb: 1, lastDb: 1);
        await ArchiveOldAsync();
        await SeedSnapshotAsync(prior, 2, firstDb: 2, lastDb: 2);
        await SeedSnapshotAsync(latest, 6);
        await SeedCpuAsync();

        var facts = DetectorFingerprint(await DetectAsync(_now));
        Assert.Equal(await ReferenceFingerprintAsync("v_index_object_stats", latest, prior), facts);
    }

    /// <summary>#11246: a file whose name shows it was written before the pair's snapshots cannot hold them, so no statement opens it. The
    /// decoys are not Parquet files: a read of the view, or of any list that names one, fails, and the detector then returns no facts.</summary>
    [Fact]
    public async Task ArchiveFilesNamedBeforeThePair_AreNeverOpened()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var prior = _now.AddDays(-9);
        var latest = _now.AddHours(-2);
        await SeedSnapshotAsync(prior, 2);
        await ArchiveOldAsync();
        await SeedSnapshotAsync(latest, 6);
        await SeedCpuAsync();
        var reference = await ReferenceFingerprintAsync("v_index_object_stats", latest, prior);

        /* The span is read once per archive generation, before the decoys exist, as it is in the product between archive passes. */
        Assert.NotNull(await _duckDb.GetArchiveSpanAsync("index_object_stats", "collection_time", TestContext.Current.CancellationToken));
        foreach (var name in new[] { "202001_index_object_stats.parquet", "20200115_index_object_stats_pt001.parquet", "20200201_0300_index_object_stats.parquet" })
        {
            File.WriteAllText(Path.Combine(_archiveDir, name), "not a parquet file");
        }

        Assert.Equal(reference, DetectorFingerprint(await DetectAsync(_now)));
    }

    /// <summary>#11246: a name bounds a file's newest row, never its oldest, and a name that says nothing keeps the file.</summary>
    [Fact]
    public void ArchiveFilesThatCanHoldAfter_KeepsFilesNamedAfterTheTime_AndFilesWhoseNameSaysNothing()
    {
        static ArchiveFileStamp Listed(string name) => new(name, "/archive/" + name, 1, 1);
        var files = new[]
        {
            Listed("202401_index_object_stats.parquet"),
            Listed("202405_index_object_stats_pt002.parquet"),
            Listed("20240531_index_object_stats.parquet"),
            Listed("20240601_0100_index_object_stats.parquet"),
            Listed("202407_index_object_stats.parquet"),
            Listed("imported_202301_index_object_stats.parquet"),
        };

        var kept = DuckDbInitializer.ArchiveFilesThatCanHoldAfter(files, "index_object_stats", new DateTime(2024, 6, 3, 12, 0, 0));

        /* 202405 ends 06-01 and keeps a day of margin, so it cannot hold 06-03 12:00. The 20240601 cycle file ends 06-03 with the margin: also out. */
        Assert.Equal(
            new[] { "202407_index_object_stats.parquet", "imported_202301_index_object_stats.parquet" }.Order(),
            kept.Select(f => f.Name).Order());
    }
}
