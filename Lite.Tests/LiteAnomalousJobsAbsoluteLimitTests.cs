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
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10165: the Long-Running Job read with the absolute limit, on a real DuckDB store. A running job whose current run is at least the limit is
/// read when it has at least one successful run in its history (a successful run count above zero), and a job with no history, such as a polling loop that
/// never ends, is not. A job whose runs average under a second has an average of 0 and a NULL percent, and it is read on its run count (#11170). A limit of 0 reads the multiple's jobs alone, as before. Darling's twin is <c>AnomalousJobsAbsoluteLimitLiveTests</c>.
/// </summary>
public sealed class LiteAnomalousJobsAbsoluteLimitTests : IDisposable
{
    private const int ServerId = 7;
    private readonly string _tempDir;
    private readonly string _dbPath;
    private DuckDbInitializer? _initializer;

    public LiteAnomalousJobsAbsoluteLimitTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
    }

    public void Dispose()
    {
        _initializer?.Dispose();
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

    [Fact]
    public async Task TheLimitReadsAJobWithHistoryOverIt_NotAJobWithNone_AndZeroReadsTheMultiplesJobsAlone()
    {
        _initializer = new DuckDbInitializer(_dbPath);
        await _initializer.InitializeFromTemplateAsync();
        var snapshot = DateTime.UtcNow.AddMinutes(-1);

        using (var connection = new DuckDBConnection($"Data Source={_dbPath}"))
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            /* current seconds, average seconds, percent of average (NULL where the collector has no average to divide by) */
            await SeedAsync(connection, snapshot, "Never Ends", "job-1", 20_000, 0, "NULL");        /* 333 minutes, no successful run */
            await SeedAsync(connection, snapshot, "Sub Second", "job-5", 8_000, 0, "NULL", 42);     /* 133 minutes, runs average under a second */
            await SeedAsync(connection, snapshot, "Always Long", "job-2", 8_400, 6_000, "140.0");   /* 140 minutes, 140% of its average */
            await SeedAsync(connection, snapshot, "Nightly ETL", "job-3", 3_600, 900, "400.0");     /* 60 minutes, 400% of its average */
            await SeedAsync(connection, snapshot, "Normal Run", "job-4", 3_000, 2_800, "107.0");    /* 50 minutes, 107% of its average */
        }

        await _initializer.CreateArchiveViewsAsync();
        var adapter = new LiteAlertReadAdapter(new LocalDataService(_initializer));
        var serverKey = ServerId.ToString();

        var off = await adapter.GetAnomalousJobsAsync(serverKey, multiplier: 3, maxMinutes: 0);
        Assert.True(off.SnapshotIsFresh);
        Assert.Equal(new[] { "Nightly ETL" }, off.Jobs.Select(j => j.JobName).ToArray());

        /* The jobs with history over the limit join, ranked by percent of average with the NULL percent last (#11170). The job with no
           successful run is over the limit and is not read, and the job under the limit and under the multiple is not read. */
        var limited = await adapter.GetAnomalousJobsAsync(serverKey, multiplier: 3, maxMinutes: 120);
        Assert.Equal(new[] { "Nightly ETL", "Always Long", "Sub Second" }, limited.Jobs.Select(j => j.JobName).ToArray());
        Assert.Null(limited.Jobs.Single(j => j.JobName == "Sub Second").PercentOfAverage);

        var high = await adapter.GetAnomalousJobsAsync(serverKey, multiplier: 3, maxMinutes: 1000);
        Assert.Equal(new[] { "Nightly ETL" }, high.Jobs.Select(j => j.JobName).ToArray());

        /* Every slow job is read, because the alert states how many there are. */
        using (var connection = new DuckDBConnection($"Data Source={_dbPath}"))
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            for (var i = 0; i < 7; i++)
            {
                await SeedAsync(connection, snapshot, $"Slow {i}", $"slow-{i}", 3_600, 900, "400.0");
            }
        }
        Assert.Equal(8, (await adapter.GetAnomalousJobsAsync(serverKey, multiplier: 3, maxMinutes: 0)).Jobs.Count);
    }

    private static async Task SeedAsync(
        DuckDBConnection connection, DateTime snapshot, string name, string id, int current, int average, string percentLiteral, int successfulRuns = -1)
    {
        using var insert = connection.CreateCommand();
        insert.CommandText = $@"
INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, job_enabled, start_time, current_duration_seconds, avg_duration_seconds, p95_duration_seconds, successful_run_count, is_running_long, percent_of_average)
VALUES ($1, $2, 'S1', $3, $4, true, $5, {current}, {average}, {average}, {(successfulRuns >= 0 ? successfulRuns : (average > 0 ? 42 : 0))}, false, {percentLiteral})";
        insert.Parameters.Add(new DuckDBParameter { Value = snapshot });
        insert.Parameters.Add(new DuckDBParameter { Value = ServerId });
        insert.Parameters.Add(new DuckDBParameter { Value = name });
        insert.Parameters.Add(new DuckDBParameter { Value = id });
        insert.Parameters.Add(new DuckDBParameter { Value = snapshot.AddMinutes(-60) });
        await insert.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
