/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fixture seeds its own scratch database, so nothing here shares rows with another test. */
/// <summary>#10527: the PerfCast maintenance window read on seeded <c>job_history</c> and <c>database_size_stats</c> rows.
/// One server five hours behind UTC with a tagged job that runs daily at 01:00 local and grows with data, a failed run,
/// a step row, a row stored twice, a run before the lookback, an untagged job, and size rows that must not count
/// (tempdb, a log file, a collection with a failed used-space probe). A second server runs an Agent backup job. The
/// as-of instant is fixed, so nothing reads the clock.</summary>
public sealed class DarlingPerfCastMaintenanceReaderLiveTests
{
    private const string ServerName = "darling-perfcast-maint-a";
    private const string OtherServerName = "darling-perfcast-maint-b";
    private const string IndexJob = "Nightly index work";
    private const string UntaggedJob = "Hourly cleanup";
    private const int OffsetMinutes = -300;
    private const long IdBase = 105270000;
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly int OtherServerId = ServerIdHelper.GetDeterministicHashCode(OtherServerName);
    private static readonly DateTime AsOf = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);
    private static long _nextId;

    [Fact]
    public async Task TaggedRuns_CarryTheServerTotalAtTheirUtcStart_AndProjectAcrossTheWindow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PerfCast maintenance read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await SeedAsync(connection, ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var read = await DarlingPerfCastMaintenanceReader.ReadAsync(dataSource, ServerId, ["NIGHTLY INDEX WORK"], AsOf, 14, 30, ct);

        Assert.Equal(OffsetMinutes, read.UtcOffsetMinutes);
        Assert.False(read.HasAgentBackupJob);
        /* Only the tagged job. Its runs are the outcome rows of local days -13 to 0 (the as-of instant is 07:00 local),
           plus the failed run, oldest first. The step row, the second copy, the run 20 days back and the other server's
           rows are not read. */
        var job = Assert.Single(read.Jobs);
        Assert.Equal(IndexJob, job.JobName);
        Assert.Equal(15, job.Runs.Count);
        Assert.Single(job.Runs, r => r.Outcome == MaintenanceRunOutcome.Failed);
        var succeeded = job.Runs.Where(r => r.Outcome == MaintenanceRunOutcome.Succeeded).ToList();
        Assert.Equal(14, succeeded.Count);
        Assert.Equal(LocalDay(-13).AddHours(1), succeeded[0].StartLocal);
        Assert.Equal(LocalDay(0).AddHours(1), succeeded[^1].StartLocal);
        /* 01:00 local is 06:00 UTC, so each run pairs with that UTC day's 03:00 total, 1000 MB + 10 MB a day. Read as
           UTC, 01:00 would pair with the day before. Day -3's 05:00 collection has a failed probe and is not a total, so
           day -3's run keeps 03:00's 970 MB. tempdb and the log are not in any total. */
        Assert.Equal(Enumerable.Range(-13, 14).Select(d => 1000m + 10m * d).ToArray(), succeeded.Select(r => r.DataSizeMb!.Value).ToArray());

        var other = await DarlingPerfCastMaintenanceReader.ReadAsync(dataSource, OtherServerId, [IndexJob], AsOf, 14, 30, ct);
        Assert.True(other.HasAgentBackupJob);
        Assert.Equal(0, other.UtcOffsetMinutes);

        var result = await DarlingPerfCastMaintenanceReader.ProjectAsync(
            dataSource, ServerId, [new MaintenanceJobTag(IndexJob, MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0))], AsOf, 14, 1m, 30, ct);
        var p = Assert.Single(result.Jobs);
        /* Duration 6000 s plus 4 s per MB, 10000 s at today's 1000 MB, inside 01:00 to 06:00 until 3x data. */
        Assert.Equal(MaintenanceProjectionStatus.CrossesWindow, p.Status);
        Assert.Equal(3.00m, p.CrossingGrowth);
        Assert.Equal(1, p.FailedRunsLeftOut);
        Assert.Contains(MaintenanceWindowProjection.BackupsOutsideAgentAssumption, result.Assumptions);
        Assert.True(result.Untested);
    }

    private static DateTime LocalDay(int day) => DateTime.SpecifyKind(AsOf.Date.AddDays(day), DateTimeKind.Unspecified);

    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, OtherServerId, OtherServerName, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes) VALUES ($1, $2, $3, $4, $5)",
            CollectionIdGenerator.Next(), LocalDay(-30), ServerId, ServerName, OffsetMinutes);

        /* Size totals at 03:00 UTC each day, two data files of 500 MB + 5 MB a day each. */
        for (var d = -21; d <= 0; d++)
        {
            var at = LocalDay(d).AddHours(3);
            var each = 500m + 5m * d;
            await SeedFile(c, ct, ServerId, ServerName, at, "SalesDb", 1, "ROWS", each);
            await SeedFile(c, ct, ServerId, ServerName, at, "SalesDb", 3, "ROWS", each);
            await SeedFile(c, ct, ServerId, ServerName, at, "SalesDb", 2, "LOG", 777m);
            await SeedFile(c, ct, ServerId, ServerName, at, "tempdb", 1, "ROWS", 50000m);
        }
        /* Day -3 at 05:00 UTC: file 3's used-space probe failed, so this collection is not a total. */
        await SeedFile(c, ct, ServerId, ServerName, LocalDay(-3).AddHours(5), "SalesDb", 1, "ROWS", 9000m);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, total_size_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
            CollectionIdGenerator.Next(), LocalDay(-3).AddHours(5), ServerId, ServerName, "SalesDb", 3, "file3", "ROWS", 9000m);

        /* The tagged job at 01:00 local each day, 6000 s plus 4 s per MB of that day's total. Day -20 is before the
           14-day lookback. */
        foreach (var d in Enumerable.Range(-13, 14).Append(-20))
        {
            var seconds = 6000L + 4L * (long)(1000m + 10m * d);
            await SeedRun(c, ct, ServerId, ServerName, IndexJob, 0, LocalDay(d).AddHours(1), 1, seconds);
        }
        /* A second copy of day -2's outcome row, the same instance id, stored by a later collection. */
        await SeedRun(c, ct, ServerId, ServerName, IndexJob, 0, LocalDay(-2).AddHours(1), 1, 6000L + 4L * 980L, instanceId: InstanceOf(LocalDay(-2).AddHours(1)));
        /* A failed run, and a step row of a successful one. */
        await SeedRun(c, ct, ServerId, ServerName, IndexJob, 0, LocalDay(-5).AddHours(3), 0, 50L);
        await SeedRun(c, ct, ServerId, ServerName, IndexJob, 1, LocalDay(-4).AddHours(1), 1, 99999L);
        await SeedRun(c, ct, ServerId, ServerName, UntaggedJob, 0, LocalDay(-1).AddHours(4), 1, 30L);
        /* The other server runs the same job name and an Agent backup job. */
        await SeedRun(c, ct, OtherServerId, OtherServerName, IndexJob, 0, LocalDay(-1).AddHours(1), 1, 10L);
        await SeedRun(c, ct, OtherServerId, OtherServerName, "Nightly full backup", 0, LocalDay(-1).AddHours(2), 1, 10L);
    }

    private static long InstanceOf(DateTime at) => (long)(at - LocalDay(-30)).TotalHours;

    private static Task SeedRun(NpgsqlConnection c, CancellationToken ct, int serverId, string serverName, string job, int stepId,
        DateTime startLocal, int status, long seconds, long? instanceId = null) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id,
                                       job_id, job_name, job_enabled, category_name, step_id, step_name, run_status,
                                       run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
              VALUES ($1, $2, $3, $4, $5, $6, $7, true, 'Database Maintenance', $8, $9, $10, $11, $12, $13, 0, NULL)",
            IdBase + Interlocked.Increment(ref _nextId), DateTime.SpecifyKind(AsOf, DateTimeKind.Unspecified), serverId, serverName,
            (instanceId ?? InstanceOf(startLocal)) * 10 + stepId, "job-" + job, job, stepId,
            stepId == 0 ? "(Job outcome)" : "step one", status, status == 0 ? "Failed" : "Succeeded", startLocal, seconds);

    private static Task SeedFile(NpgsqlConnection c, CancellationToken ct, int serverId, string serverName, DateTime at, string database,
        int fileId, string type, decimal used) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            CollectionIdGenerator.Next(), at, serverId, serverName, database, fileId, "file" + fileId, type, used, used);
}
