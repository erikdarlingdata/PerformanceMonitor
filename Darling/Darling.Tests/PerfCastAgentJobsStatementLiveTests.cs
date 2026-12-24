/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every test seeds its own scratch database. */
/// <summary>#11777: the Agent backup jobs statement of the PerfCast maintenance read, run on seeded <c>job_history</c> rows.
/// Each test compares the statement's rows, in order, with a reference read: the window's raw rows read back with plain
/// SELECTs and grouped here for the jobs the seed marks as backup jobs. The seed covers names that match and do not match
/// each test (the step text, the job, step and category names, and the words that rule a name out), one job with many
/// history rows, a NULL in every key column the statement reads, runs and collections inside and outside the window, and
/// an empty history.</summary>
public sealed class PerfCastAgentJobsStatementLiveTests
{
    private const string ServerName = "darling-agent-jobs-a";
    private const string OtherServerName = "darling-agent-jobs-b";
    private const string NullJobKey = "<no job id>";
    private const long IdBase = 117770000;
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly int OtherServerId = ServerIdHelper.GetDeterministicHashCode(OtherServerName);
    private static readonly DateTime PadStart = new(2026, 11, 16, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime InnerStart = PadStart.AddHours(2);
    private static readonly DateTime AsOf = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime PadEnd = AsOf.AddHours(2);
    private static readonly DateTime InnerEnd = PadEnd.AddHours(-2);
    private static readonly DateTime Floor = PadStart.AddDays(-1);
    private static readonly DateTime EdgeEarly = PadStart.AddMinutes(30);
    private static readonly DateTime EdgeLate = InnerEnd.AddMinutes(30);
    private static readonly DateTime Mid = new(2026, 11, 22, 3, 0, 0, DateTimeKind.Unspecified);
    private static long _nextId;

    private const string Ok = "Executed as user: X. The step succeeded.";
    private const string BackupText =
        "Processed 100 pages for database, file 1 on file 1. BACKUP DATABASE successfully processed 100 pages in 0.1 seconds.";
    private const string BackupLogText = "Processed 12 pages for database, file 2 on file 1. backup log successfully processed 12 pages.";

    private readonly record struct Step(int? Id, string? Name, string? Message);

    [Fact]
    public async Task NamesThatMatchAndDoNotMatch_UseEveryTestArm_AndGiveTheReferenceRows()
    {
        var rows = await CompareAsync(async s =>
        {
            /* Found by the step text, whatever the names. */
            await s.JobAsync("id-text", true, "Nightly safety copy", "Database Maintenance", [new(1, "step one", BackupText)], [Mid]);
            await s.JobAsync("id-log", true, "Shipping job", "Database Maintenance", [new(1, "step one", BackupLogText)], [Mid, EdgeEarly]);
            /* Found by a name, with no backup text. */
            await s.JobAsync("id-name", true, "Nightly backups", "Database Maintenance", [new(1, "Full copies", Ok)], [Mid]);
            await s.JobAsync("id-wrapper", true, "DatabaseBackup - OrderHistory - FULL", "Database Maintenance",
                [new(1, "DatabaseBackup - OrderHistory - FULL", Ok)], [Mid]);
            await s.JobAsync("id-joined", true, "Backup and verify", "Database Maintenance", [new(1, "Backup and verify", Ok)], [Mid]);
            await s.JobAsync("id-category", true, "Nightly check", "Backups", [new(1, "Full copies", Ok)], [Mid]);
            await s.JobAsync("id-stepname", true, "Nightly maintenance", "Database Maintenance",
                [new(1, "Back up databases", Ok), new(2, "Delete expired backup files", Ok)], [Mid]);
            /* Ruled out by the words, or by no match at all. */
            await s.JobAsync("id-purge", false, "Purge backup history", "Database Maintenance", [new(1, "Purge backup history", Ok)], [Mid]);
            await s.JobAsync("id-restore", false, "Restore backup to QA", "Database Maintenance", [new(1, "Download latest backup", Ok)], [Mid]);
            await s.JobAsync("id-verify", false, "Nightly check", "Backups", [new(1, "Verify backup files", Ok)], [Mid]);
            await s.JobAsync("id-history", false, "Backup - HistoryCleanup - Weekly", "Database Maintenance",
                [new(1, "Backup - HistoryCleanup - Weekly", Ok)], [Mid]);
            await s.JobAsync("id-index", false, "Index maintenance", "Database Maintenance", [new(1, "Rebuild indexes", Ok)], [Mid, EdgeLate]);
        });

        Assert.Equal(7, rows.Count);
    }

    [Fact]
    public async Task AJobWithManyHistoryRows_IsOneRow_WithItsDistinctEdgeRuns()
    {
        var runs = Enumerable.Range(0, 40).Select(i => InnerStart.AddHours(7 * i + 1)).Concat(new[] { EdgeEarly, EdgeEarly, EdgeLate }).ToArray();
        var rows = await CompareAsync(async s =>
        {
            await s.JobAsync("id-many", true, "Nightly backups", "Database Maintenance",
                [new(1, "Full copies", Ok), new(2, "Copy to share", Ok), new(3, "Full copies", BackupText)], runs);
            await s.JobAsync("id-many-other", false, "Index maintenance", "Database Maintenance",
                [new(1, "Rebuild indexes", Ok), new(2, "Update statistics", Ok)], runs);
        });

        var row = Assert.Single(rows);
        Assert.Equal($"True|{Format(EdgeEarly)},{Format(EdgeLate)}", row);
    }

    [Fact]
    public async Task ANullInAnyKeyColumn_GivesTheReferenceRows()
    {
        var rows = await CompareAsync(async s =>
        {
            /* Rows with no job id are one job: it is kept once, whatever its other columns. */
            await s.JobAsync(null, true, "Nightly safety copy", "Database Maintenance",
                [new(1, "step one", BackupText), new(2, "step two", Ok)], [Mid, EdgeEarly]);
            await s.JobAsync("id-null-name", true, null, "Backups", [new(1, "Full copies", Ok)], [Mid]);
            await s.JobAsync("id-null-category", true, "Nightly backups", null, [new(1, "Full copies", Ok)], [Mid]);
            await s.JobAsync("id-null-step-name", true, "Nightly job", "Database Maintenance", [new(1, null, BackupText)], [Mid]);
            await s.JobAsync("id-null-message", true, "Nightly backups", "Database Maintenance", [new(1, "Full copies", null)], [Mid]);
            /* The step flag is NULL, so the backup text does not count. */
            await s.JobAsync("id-null-step-id", false, "Nightly job", "Database Maintenance", [new(null, "Full copies", BackupText)], [Mid]);
            await s.JobAsync("id-null-step-name-ok", false, "Nightly job", null, [new(1, null, Ok)], [Mid]);
            await s.JobAsync("id-null-all", false, null, null, [new(null, null, null)], [Mid]);
        });

        Assert.Equal(5, rows.Count);
    }

    [Fact]
    public async Task RunsAndCollectionsInsideAndOutsideTheWindow_GiveTheReferenceRows()
    {
        var rows = await CompareAsync(async s =>
        {
            const string job = "Nightly backups";
            const string category = "Database Maintenance";
            var steps = new Step[] { new(1, "Full copies", Ok) };
            await s.JobAsync("id-before", true, job, category, steps, [PadStart.AddHours(-1)]);
            await s.JobAsync("id-after", true, job, category, steps, [PadEnd.AddHours(1)]);
            /* The start of the window is exclusive and its end inclusive. */
            await s.JobAsync("id-at-start", true, job, category, steps, [PadStart]);
            await s.JobAsync("id-at-end", true, job, category, steps, [PadEnd]);
            await s.JobAsync("id-straddle", true, job, category, steps, [PadStart.AddHours(-1), EdgeEarly, Mid, EdgeLate, PadEnd.AddHours(1)]);
            await s.JobAsync("id-edge-only", true, job, category, steps, [EdgeEarly]);
            await s.JobAsync("id-inside-only", true, job, category, steps, [Mid, Mid.AddDays(1)]);
            /* Collected after the as-of instant or before the floor. */
            await s.JobAsync("id-collected-late", true, job, category, steps, [Mid], collectedAt: AsOf.AddHours(1));
            await s.JobAsync("id-collected-early", true, job, category, steps, [Mid], collectedAt: Floor.AddHours(-1));
            await s.JobAsync("id-not-backup", false, "Index maintenance", category, [new(1, "Rebuild indexes", Ok)], [Mid]);
        });

        var expected = new List<string>
        {
            "False|" + Format(EdgeEarly),
            "False|" + Format(PadEnd),
            "True|",
            "True|" + Format(EdgeEarly) + "," + Format(EdgeLate),
        };
        Assert.Equal(expected, rows);
    }

    [Fact]
    public async Task AnEmptyHistory_GivesNoRows_AndSoDoesAnotherServersHistory()
    {
        var empty = await CompareAsync(_ => Task.CompletedTask);
        Assert.Empty(empty);

        var other = await CompareAsync(async s =>
        {
            await s.JobAsync("id-other", true, "Nightly backups", "Database Maintenance", [new(1, "Full copies", Ok)], [Mid], serverId: OtherServerId);
        });
        Assert.Empty(other);
    }

    private static string Format(DateTime t) => t.ToString("yyyy-MM-ddTHH:mm:ss", System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>Seeds a scratch store, runs the statement and the reference read, and asserts their ordered rows are equal.
    /// Returns the statement's rows.</summary>
    private static async Task<List<string>> CompareAsync(Func<Seeder, Task> seed)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live Agent jobs statement test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        HashSet<string> kept;
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, OtherServerId, OtherServerName, ct);
            var seeder = new Seeder(connection, ct);
            await seed(seeder);
            kept = seeder.Kept;
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var actual = await StatementRowsAsync(dataSource, ct);
        var expected = await ReferenceRowsAsync(dataSource, kept, ct);
        Assert.Equal(expected, actual);
        return actual;
    }

    /// <summary>The statement's rows as <c>inside|edge runs</c>, in string order.</summary>
    private static async Task<List<string>> StatementRowsAsync(NpgsqlDataSource dataSource, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(DarlingPerfCastMaintenanceReader.AgentJobsSql);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = PadStart });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = PadEnd });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = Floor });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = InnerStart });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = InnerEnd });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = AsOf });
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var inside = !reader.IsDBNull(0) && reader.GetBoolean(0);
            var edge = reader.IsDBNull(1) ? [] : reader.GetFieldValue<DateTime[]>(1);
            rows.Add(Row(inside, edge));
        }
        return rows.OrderBy(r => r, StringComparer.Ordinal).ToList();
    }

    /// <summary>The same rows from the window's raw job history, for the jobs <paramref name="kept"/> names.</summary>
    private static async Task<List<string>> ReferenceRowsAsync(NpgsqlDataSource dataSource, HashSet<string> kept, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(
            @"SELECT job_id, run_datetime FROM job_history
              WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3 AND run_datetime > $4 AND run_datetime <= $5");
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = Floor });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = AsOf });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = PadStart });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = PadEnd });
        var runsByJob = new Dictionary<string, List<DateTime>>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var key = reader.IsDBNull(0) ? NullJobKey : reader.GetString(0);
            if (!kept.Contains(key)) continue;
            if (!runsByJob.TryGetValue(key, out var runs)) runsByJob[key] = runs = [];
            runs.Add(reader.GetDateTime(1));
        }

        return runsByJob.Values
            .Select(runs => Row(
                runs.Any(t => t > InnerStart && t <= InnerEnd),
                runs.Where(t => t <= InnerStart || t > InnerEnd).Distinct().Order().ToArray()))
            .OrderBy(r => r, StringComparer.Ordinal)
            .ToList();
    }

    private static string Row(bool inside, DateTime[] edge) =>
        inside + "|" + string.Join(",", edge.Order().Select(Format));

    private sealed class Seeder
    {
        private readonly NpgsqlConnection _connection;
        private readonly CancellationToken _ct;

        public Seeder(NpgsqlConnection connection, CancellationToken ct)
        {
            _connection = connection;
            _ct = ct;
        }

        /// <summary>The job ids the seed marks as backup jobs. Rows with no job id stand for <see cref="NullJobKey"/>.</summary>
        public HashSet<string> Kept { get; } = [];

        /// <summary>One job: at each run time its outcome row and one row per step.</summary>
        public async Task JobAsync(string? jobId, bool backupJob, string? jobName, string? category, Step[] steps, DateTime[] runs,
            DateTime? collectedAt = null, int? serverId = null)
        {
            if (backupJob && serverId is null) Kept.Add(jobId ?? NullJobKey);
            foreach (var run in runs)
            {
                await RowAsync(serverId ?? ServerId, jobId, jobName, category, new Step(0, "(Job outcome)", "The job succeeded."), run, collectedAt);
                foreach (var step in steps)
                {
                    await RowAsync(serverId ?? ServerId, jobId, jobName, category, step, run, collectedAt);
                }
            }
        }

        private Task RowAsync(int serverId, string? jobId, string? jobName, string? category, Step step, DateTime run, DateTime? collectedAt)
        {
            var id = IdBase + Interlocked.Increment(ref _nextId);
            return DarlingMcpTestData.ExecAsync(_connection, _ct,
                @"INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id,
                                           job_id, job_name, job_enabled, category_name, step_id, step_name, run_status,
                                           run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
                  VALUES ($1, $2, $3, $4, $5, $6, $7, true, $8, $9, $10, 1, 'Succeeded', $11, 60, 0, $12)",
                id, collectedAt ?? AsOf, serverId, serverId == ServerId ? ServerName : OtherServerName, id,
                jobId, jobName, category, step.Id, step.Name, run, step.Message);
        }
    }
}
