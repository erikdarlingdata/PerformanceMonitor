/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #1812: the anomalous-jobs read only trusts a FRESH latest running_jobs snapshot. A stopped
/// collector, missed cycles, or the 512 MB reset (parquet still serving the newest rows) left a stale
/// "latest" that read as NOW — and because the engine's per-run cooldown key expires each pass, the
/// same historical run re-alerted every cooldown, forever. These drive the real adapter against a real
/// DuckDB store: a stale snapshot returns the no-evidence result with the row read skipped; a fresh one
/// returns the rows; and the effective-cadence hook genuinely widens the bound (a slow-profile install
/// must not read its own normal cadence as staleness).
/// </summary>
public sealed class LiteAnomalousJobsFreshnessTests : IDisposable
{
    private readonly List<DuckDbInitializer> _initializers = [];

    private const int ServerId = 7;
    private readonly string _tempDir;
    private readonly string _dbPath;

    public LiteAnomalousJobsFreshnessTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
    }

    public void Dispose()
    {
        foreach (var initializer in _initializers)
        {
            initializer.Dispose();
        }

        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private async Task<LocalDataService> SeedAsync(TimeSpan snapshotAge)
    {
        var initializer = new DuckDbInitializer(_dbPath);
        _initializers.Add(initializer);
        await initializer.InitializeFromTemplateAsync();

        using (var connection = new DuckDBConnection($"Data Source={_dbPath}"))
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var insert = connection.CreateCommand();
            insert.CommandText = @"
INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, job_enabled, start_time, current_duration_seconds, avg_duration_seconds, p95_duration_seconds, successful_run_count, is_running_long, percent_of_average)
VALUES ($1, $2, 'S1', 'Nightly ETL', 'job-1', true, $3, 3600, 900, 1200, 42, true, 400.0)";
            var snapshotTime = DateTime.UtcNow - snapshotAge;
            insert.Parameters.Add(new DuckDBParameter { Value = snapshotTime });
            insert.Parameters.Add(new DuckDBParameter { Value = ServerId });
            insert.Parameters.Add(new DuckDBParameter { Value = snapshotTime.AddMinutes(-60) });
            await insert.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);

            /* #3421: the server's own UTC offset, which the anomalous-jobs read projects beside
               start_time so the alert body can state that server-local instant in UTC. Non-zero on
               purpose: at 0 the assertion below would pass whether or not the offset was read.

               edition / product_version / product_level / engine_edition are NOT NULL on Lite's
               server_properties (DuckDbSchemaGenerator's own overlay, which the engine-neutral
               CollectorColumn does not encode) where Darling's twin leaves them nullable — so the two
               stores' seeds are NOT interchangeable, and the Darling shape fails here at runtime. */
            using var props = connection.CreateCommand();
            props.CommandText = @"
INSERT INTO server_properties
    (collection_id, collection_time, server_id, server_name,
     edition, product_version, product_level, engine_edition, utc_offset_minutes)
VALUES (1, $1, $2, 'S1', 'Developer Edition', '16.0.4150.1', 'RTM', 3, -240)";
            props.Parameters.Add(new DuckDBParameter { Value = snapshotTime });
            props.Parameters.Add(new DuckDBParameter { Value = ServerId });
            await props.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        await initializer.CreateArchiveViewsAsync();
        return new LocalDataService(initializer);
    }

    [Fact]
    public async Task StaleSnapshot_IsNoEvidence_AndSkipsTheRowRead()
    {
        /* Two hours old against the default 2-minute cadence (bound = 10 minutes): stale. */
        var adapter = new LiteAlertReadAdapter(await SeedAsync(TimeSpan.FromHours(2)));

        var result = await adapter.GetAnomalousJobsAsync(ServerId.ToString(), multiplier: 3);

        Assert.False(result.SnapshotIsFresh);
        Assert.Empty(result.Jobs);
    }

    [Fact]
    public async Task FreshSnapshot_ReturnsTheAnomalousRows()
    {
        var adapter = new LiteAlertReadAdapter(await SeedAsync(TimeSpan.FromMinutes(1)));

        var result = await adapter.GetAnomalousJobsAsync(ServerId.ToString(), multiplier: 3);

        Assert.True(result.SnapshotIsFresh);
        var job = Assert.Single(result.Jobs);
        Assert.Equal("Nightly ETL", job.JobName);

        /* #3421: the collected offset rides with the row, and the row states the server-local
           start_time in UTC from it. Asserted as the INSTANT rather than as rendered text - a pinned
           string passes under a sign error as readily as under the right sign. This is also the only
           place the offset subquery in the DuckDB read is exercised against a real store. */
        Assert.Equal(-240, job.UtcOffsetMinutes);
        Assert.Equal(job.StartTime.AddMinutes(240), job.StartTimeUtc);
    }

    [Fact]
    public async Task EffectiveCadence_WidensTheBound_SoASlowProfileIsNotReadAsStale()
    {
        /* The same two-hour-old snapshot, but the server's effective running_jobs cadence is 60
           minutes (the relaxed profile ships 30): bound = 180 minutes, so this snapshot is CURRENT
           for that install. A fixed bound would either blind the fast profile or gag the slow one —
           which is why the bound derives from the cadence. */
        var adapter = new LiteAlertReadAdapter(await SeedAsync(TimeSpan.FromHours(2)), _ => 60);

        var result = await adapter.GetAnomalousJobsAsync(ServerId.ToString(), multiplier: 3);

        Assert.True(result.SnapshotIsFresh);
        Assert.Single(result.Jobs);
    }

    /// <summary>A good run that found no job, later than the newest snapshot and recent, is fresh and empty. Any other run changes nothing.</summary>
    [Theory]
    [InlineData(5, "SUCCESS", 0, 1, true, 0)]
    [InlineData(5, "ERROR", 0, 1, true, 1)]
    [InlineData(5, "SUCCESS", 0, 6, true, 1)]
    [InlineData(120, "SUCCESS", 0, 1, true, 0)]
    [InlineData(120, "PERMISSIONS", 0, 1, false, 0)]
    [InlineData(120, "SUCCESS", 0, 60, false, 0)]
    public async Task ARunThatFoundNoJob_EndsTheLastSnapshot(
        int snapshotMinutes, string status, int rows, int runMinutes, bool fresh, int jobs)
    {
        var data = await SeedAsync(TimeSpan.FromMinutes(snapshotMinutes));
        using (var connection = new DuckDBConnection($"Data Source={_dbPath}"))
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var run = connection.CreateCommand();
            run.CommandText = @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES (1, $1, 'S1', 'running_jobs', $2, 5, $3, $4)";
            run.Parameters.Add(new DuckDBParameter { Value = ServerId });
            run.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddMinutes(-runMinutes) });
            run.Parameters.Add(new DuckDBParameter { Value = status });
            run.Parameters.Add(new DuckDBParameter { Value = rows });
            await run.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        var result = await new LiteAlertReadAdapter(data).GetAnomalousJobsAsync(ServerId.ToString(), multiplier: 3);

        Assert.Equal(fresh, result.SnapshotIsFresh);
        Assert.Equal(jobs, result.Jobs.Count);
    }

    [Fact]
    public async Task EmptyStore_IsNoEvidence()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        await initializer.CreateArchiveViewsAsync();
        var adapter = new LiteAlertReadAdapter(new LocalDataService(initializer));

        var result = await adapter.GetAnomalousJobsAsync(ServerId.ToString(), multiplier: 3);

        Assert.False(result.SnapshotIsFresh);
        Assert.Empty(result.Jobs);
    }
}
