/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so it is not [Collection("live-postgres")]. */

/// <summary>
/// #10165: the Long-Running Job read with the absolute limit. A running job whose current run is at least the limit is read when it has
/// at least one successful run in its history (a successful run count above zero), and a job with no history, such as a polling loop that never ends,
/// is not. A job whose runs average under a second has an average of 0 and a NULL percent, and it is read on its run count (#11170).
/// A limit of 0 reads the multiple's jobs alone, as before.
/// </summary>
public sealed class AnomalousJobsAbsoluteLimitLiveTests
{
    private const int TestServerId = -101652;

    [Fact]
    public async Task TheLimitReadsAJobWithHistoryOverIt_NotAJobWithNone_AndZeroReadsTheMultiplesJobsAlone()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the absolute-limit read test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            var snapshot = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-1), DateTimeKind.Unspecified);
            var started = snapshot.AddHours(-3);

            /* current seconds, average seconds, percent of average (NULL where the collector has no average to divide by), successful runs */
            await SeedAsync(connection, ct, snapshot, started, "Never Ends", "job-1", 20_000L, 0L, null, 0L);        /* 333 minutes, no successful run */
            await SeedAsync(connection, ct, snapshot, started, "Always Long", "job-2", 8_400L, 6_000L, 140.0m, 42L);  /* 140 minutes, 140% of its average */
            await SeedAsync(connection, ct, snapshot, started, "Nightly ETL", "job-3", 3_600L, 900L, 400.0m, 42L);    /* 60 minutes, 400% of its average */
            await SeedAsync(connection, ct, snapshot, started, "Normal Run", "job-4", 3_000L, 2_800L, 107.0m, 42L);   /* 50 minutes, 107% of its average */
            await SeedAsync(connection, ct, snapshot, started, "Sub Second", "job-5", 8_000L, 0L, null, 42L);         /* 133 minutes, runs average under a second */

            var adapter = new DarlingAlertReadAdapter(postgres);
            var serverKey = TestServerId.ToString(CultureInfo.InvariantCulture);

            /* Limit off: the multiple's jobs alone, as before the limit existed. */
            var off = await adapter.GetAnomalousJobsAsync(serverKey, multiplier: 3, maxMinutes: 0, cancellationToken: ct);
            Assert.True(off.SnapshotIsFresh);
            Assert.Equal(new[] { "Nightly ETL" }, off.Jobs.Select(j => j.JobName).ToArray());

            /* Limit 120 minutes: the jobs with history over it join, ranked by percent of average with the NULL percent last (#11170). The job
               with no successful run is over the limit and is not read, and the job under the limit and under the multiple is not read. */
            var limited = await adapter.GetAnomalousJobsAsync(serverKey, multiplier: 3, maxMinutes: 120, cancellationToken: ct);
            Assert.Equal(new[] { "Nightly ETL", "Always Long", "Sub Second" }, limited.Jobs.Select(j => j.JobName).ToArray());
            Assert.Null(limited.Jobs.Single(j => j.JobName == "Sub Second").PercentOfAverage);

            /* A limit above every job's run reads the multiple's jobs alone. */
            var high = await adapter.GetAnomalousJobsAsync(serverKey, multiplier: 3, maxMinutes: 1000, cancellationToken: ct);
            Assert.Equal(new[] { "Nightly ETL" }, high.Jobs.Select(j => j.JobName).ToArray());

            /* Every slow job is read, because the alert states how many there are. */
            for (var i = 0; i < 7; i++)
            {
                await SeedAsync(connection, ct, snapshot, started, $"Slow {i}", $"slow-{i}", 3_600L, 900L, 400.0m, 42L);
            }
            Assert.Equal(8, (await adapter.GetAnomalousJobsAsync(serverKey, multiplier: 3, maxMinutes: 0, cancellationToken: ct)).Jobs.Count);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task SeedAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime snapshot, DateTime started, string name, string id, long current, long average, decimal? percent, long successfulRuns)
    {
        await using var command = new NpgsqlCommand(
            @"INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, start_time, current_duration_seconds, avg_duration_seconds, p95_duration_seconds, percent_of_average, successful_run_count)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)", connection);
        command.Parameters.AddWithValue(snapshot);
        command.Parameters.AddWithValue(TestServerId);
        command.Parameters.AddWithValue("absolute-limit-test");
        command.Parameters.AddWithValue(name);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue(started);
        command.Parameters.AddWithValue(current);
        command.Parameters.AddWithValue(average);
        command.Parameters.AddWithValue(average);
        command.Parameters.AddWithValue(percent.HasValue ? percent.Value : DBNull.Value);
        command.Parameters.AddWithValue(successfulRuns);
        await command.ExecuteNonQueryAsync(ct);
    }
}
