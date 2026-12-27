/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8982: <c>pg_plan_capture</c> on Aurora and RDS reads the newest <c>library_loaded</c> readiness row before it downloads the
/// RDS log. FALSE stands the run down under the extension collectors' named skip, with the readiness remedy, and never reaches
/// the plan ingestor. No row, a TRUE row, a NULL row (unknown, not false), a FALSE row older than the lookback and a failed
/// readiness read all run as before. The target connection string points at a closed local port, so no run here reaches a server or the AWS API: the
/// ingestor is entered (its resume load counts it) and then finds a host it does not treat as RDS.
/// </summary>
[Collection("live-postgres")]
public sealed class PgPlanCaptureReadinessStandDownLiveTests
{
    /* #1776 own-store: every row is keyed by this distinctive fake server id and removed in the cleanup. */
    private const int ServerId = -898201;
    private const string ServerName = "plan-capture-standdown";
    private const string Collector = "pg_plan_capture";
    private const string SeededDetail = "Seeded remedy 8982: add auto_explain to the cluster parameter group, then reboot the writer.";
    private const string SeededObserved = "pg_stat_statements,pg_hint_plan";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed record Seed(int MinutesAgo, bool? Satisfied, string Facet = "library_loaded");

    public static TheoryData<string> RunsAsBeforeCases => new()
    {
        "no row",
        "newest true",
        "newest null",
        "false past the lookback",
        "plan_attribution unmet",
    };

    private static Seed[] SeedsFor(string name) => name switch
    {
        "no row" => [],
        "newest true" => [new(120, false), new(30, true)],
        /* NULL-safe: the newest row is unknown, so the older FALSE behind it must not decide the run. */
        "newest null" => [new(120, false), new(30, null)],
        "false past the lookback" => [new((int)TimeSpan.FromDays(3).TotalMinutes, false)],
        /* #12048: an unmet plan_attribution (an Aurora target whose csvlog step is not taken yet) is not read by the stand-down, so the run
           still downloads the log and takes the csvlog route once log_destination lists it. */
        "plan_attribution unmet" => [new(30, false, "plan_attribution")],
        _ => throw new ArgumentOutOfRangeException(nameof(name)),
    };

    [Theory]
    [MemberData(nameof(RunsAsBeforeCases))]
    public async Task ReadinessThatIsNotANewestFalse_RunsTheIngestAsBefore(string name)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live plan-capture stand-down test.");

        await WithStoreAsync(cs!, SeedsFor(name), async (postgres, connection, ct) =>
        {
            var (runner, entered) = BuildRunner(postgres);

            var result = await runner.IngestRdsPlansAsync(Runtime(), ct);

            Assert.NotNull(result);
            Assert.Equal(1, entered.Count);
        });
    }

    [Fact]
    public async Task ANewestFalse_StandsDown_WithTheReadinessRemedy_AndNoIngest()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live plan-capture stand-down test.");

        await WithStoreAsync(cs!, [new(120, true), new(30, false)], async (postgres, connection, ct) =>
        {
            var (runner, entered) = BuildRunner(postgres);

            var stood = await Assert.ThrowsAsync<PgPlanCapturePreconditionException>(() => runner.IngestRdsPlansAsync(Runtime(), ct));

            Assert.Contains(SeededDetail, stood.Message, StringComparison.Ordinal);
            Assert.Contains(SeededObserved, stood.Message, StringComparison.Ordinal);
            Assert.Equal(0, entered.Count);
        });
    }

    /// <summary>
    /// The whole run through the worker: the stand-down lands in <c>collection_log</c> as the extension collectors' named skip,
    /// with the readiness remedy as its message, and <c>get_pg_plans</c> still answers with the readiness facets rather than the
    /// generic missing-extension text.
    /// </summary>
    [Fact]
    public async Task TheWorkerRecordsTheStandDownAsANamedSkip_AndGetPgPlansNamesTheReadinessFacets()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live plan-capture stand-down test.");

        await WithStoreAsync(cs!, [new(30, false)], async (postgres, connection, ct) =>
        {
            var (runner, entered) = BuildRunner(postgres);
            var runtime = Runtime();
            var server = new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime };

            var worker = NewWorker(postgres);

            /* The worker's own dispatch picks the RDS route by target facts; the override sends this run down it directly. */
            worker.DispatchOverrideForTests = (_, overrideRuntime, overrideToken) => runner.IngestRdsPlansAsync(overrideRuntime, overrideToken);

            var effective = StoreConfigProvider.ResolveSchedule(Collector, ServerId, worker.ScheduleOverridesForTest);
            /* A stand-down is not a SUCCESS, so the run reports itself as not succeeded; the collection_log row below is the record. */
            await worker.RunOnLoadAsync(server, runner, Collector, ServerId, effective, ct);

            var (status, message) = await ReadRunAsync(connection, ct);
            Assert.Equal(CollectorRuntimePrecondition.ExtensionMissingStatus, status);
            Assert.True(CollectorRuntimePrecondition.IsNamedSkip(status));
            Assert.Contains(SeededDetail, message, StringComparison.Ordinal);
            Assert.Equal(0, entered.Count);

            var plans = JsonDocument.Parse(await DarlingMcpPgPlanTools.GetPgPlans(postgres, ServerName, 24, 10, cancellationToken: ct)).RootElement;
            Assert.Equal(CollectorRuntimePrecondition.StatusWord, plans.GetProperty("status").GetString());
            Assert.Equal("plan_capture_not_ready", plans.GetProperty("hints").GetProperty("reason").GetString());
        });
    }

    /// <summary>
    /// A stand-down that readiness has since moved past: auto_explain was loaded after the run stood down, the newest readiness row
    /// says so, and the next capture run has not happened yet. <c>get_pg_plans</c> answers as it does for a target whose capture
    /// is set up, not with the generic missing-extension text that the stale stand-down run would give.
    /// </summary>
    [Fact]
    public async Task AStandDownThatReadinessHasMovedPast_GetPgPlansAnswersAsASetUpTarget()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live plan-capture stand-down test.");

        await WithStoreAsync(cs!, [new(30, false)], async (postgres, connection, ct) =>
        {
            var (runner, _) = BuildRunner(postgres);
            var runtime = Runtime();
            var server = new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime };
            var worker = NewWorker(postgres);
            worker.DispatchOverrideForTests = (_, overrideRuntime, overrideToken) => runner.IngestRdsPlansAsync(overrideRuntime, overrideToken);

            var effective = StoreConfigProvider.ResolveSchedule(Collector, ServerId, worker.ScheduleOverridesForTest);
            await worker.RunOnLoadAsync(server, runner, Collector, ServerId, effective, ct);
            var (status, _) = await ReadRunAsync(connection, ct);
            Assert.Equal(CollectorRuntimePrecondition.ExtensionMissingStatus, status);

            /* Readiness runs again after the stand-down and now sees auto_explain loaded. Another collector's SUCCESS run keeps the
               server online, so the empty answer is not turned into the offline one. */
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await SeedReadinessAsync(connection, now, true, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status)
VALUES ($1, $2, $3, 'pg_stat_statements', $4, 'SUCCESS')",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(now));

            var plans = JsonDocument.Parse(await DarlingMcpPgPlanTools.GetPgPlans(postgres, ServerName, 24, 10, cancellationToken: ct)).RootElement;
            /* #12948: the one capture run stood down, so nothing was watched. The text is still the one for a target whose capture is set up. */
            Assert.Equal("unavailable", plans.GetProperty("status").GetString());
            Assert.Contains("Capture is configured on this server", plans.GetProperty("message").GetString(), StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// #13641: the range is (7 h ago, 6 h ago]. The newest reading up to its end decides, and a later one does not.
    /// Each seed is minutes ago and whether <c>library_loaded</c> was met. No reason means the empty answer for a set up target.
    /// </summary>
    [Theory]
    [InlineData("off then, on today", new[] { 480 }, new[] { false }, new[] { 30 }, "precondition", "plan_capture_not_ready")]
    [InlineData("on then, off today", new[] { 480 }, new[] { true }, new[] { 30 }, "empty", null)]
    [InlineData("switched on inside the range", new[] { 480, 390 }, new[] { false, true }, new[] { 30 }, "empty", null)]
    [InlineData("switched off inside the range", new[] { 480, 390 }, new[] { true, false }, new[] { 30 }, "precondition", "plan_capture_not_ready")]
    [InlineData("no reading up to the end", new int[0], new bool[0], new[] { 30 }, "unavailable", "plan_capture_not_known")]
    [InlineData("only a reading 10 days before the end", new[] { 14760 }, new[] { false }, new[] { 30 }, "unavailable", "plan_capture_not_known")]
    public async Task APastRange_IsJudgedByTheReadingsStoredUpToItsEnd(
        string name, int[] minutesAgo, bool[] met, int[] laterMinutesAgo, string status, string? reason)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live plan-capture stand-down test.");

        /* The later reading says the opposite of the expected answer, so a read with no bound on time gives the wrong one. */
        var seeds = new List<Seed>();
        for (var i = 0; i < minutesAgo.Length; i++)
        {
            seeds.Add(new Seed(minutesAgo[i], met[i]));
        }

        foreach (var later in laterMinutesAgo)
        {
            seeds.Add(new Seed(later, reason is not null));
        }

        await WithStoreAsync(cs!, seeds, async (postgres, connection, ct) =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            /* The range was watched and the store holds plans from before it, so the window notice leaves the answer as it is. */
            await SeedWatchedRangeAsync(connection, now, ct);
            var answer = await DarlingMcpPgPlanTools.GetPgPlans(
                postgres, ServerName, 1, 10, as_of: now.AddHours(-6).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), cancellationToken: ct);
            var root = JsonDocument.Parse(answer).RootElement;

            /* The hints come first: a long answer is cut in a test log. */
            var told = name + ": " + root.GetProperty("status").GetString() + " " + (root.TryGetProperty("hints", out var shownHints) ? shownHints.GetRawText() : "no hints");
            Assert.True(root.GetProperty("status").GetString() == status, told);
            if (reason is not null)
            {
                Assert.True(root.GetProperty("hints").TryGetProperty("reason", out var given) && given.GetString() == reason, told);
                Assert.True(root.GetProperty("hints").GetProperty("past_range").GetBoolean());
            }
        });
    }

    /// <summary>#13662: every run of the range failed and no readiness reading is stored. The failed runs lead, and the answer takes no reason, so the web page points at the collectors.</summary>
    [Fact]
    public async Task APastRangeInWhichEveryRunFailed_SaysThatFirst()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live plan-capture stand-down test.");

        await WithStoreAsync(cs!, [new(30, true)], async (postgres, connection, ct) =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await SeedWatchedRangeAsync(connection, now, ct);
            /* Another collector still reads the server, so the server is not offline. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected) VALUES ($1, $2, $3, 'pg_database_stats', $4, 'SUCCESS', 1)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(now.AddMinutes(-361)));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE collection_log SET status = 'ERROR', error_message = 'the log could not be read' WHERE server_id = $1 AND collector_name = $2", ServerId, Collector);

            var asOf = now.AddHours(-6).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
            var answer = await DarlingMcpPgPlanTools.GetPgPlans(postgres, ServerName, 1, 10, as_of: asOf, cancellationToken: ct);
            var root = JsonDocument.Parse(answer).RootElement;

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            Assert.Equal("every_run_failed", root.GetProperty("hints").GetProperty("window_state").GetString());
            Assert.False(root.GetProperty("hints").TryGetProperty("reason", out _), answer);
            Assert.False(root.GetProperty("message").GetString()!.StartsWith("It is not known", StringComparison.Ordinal), answer);
            Assert.False(root.GetProperty("message").GetString()!.StartsWith(' '), answer);
        });
    }

    /// <summary>
    /// #13641: the server was added after the range, so the web page's sentence about that wins over "not known".
    /// </summary>
    [Fact]
    public async Task ARangeBeforeTheServerWasAdded_KeepsThatSentence_OnTheWebPage()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live plan-capture stand-down test.");

        await WithStoreAsync(cs!, [new(30, true)], async (postgres, connection, ct) =>
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var asOf = now.AddHours(-6).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
            var reply = await DarlingMcpPgPlanTools.GetPgPlans(postgres, ServerName, 1, 10, as_of: asOf, cancellationToken: ct);

            var shown = await WebDataStartNote.AddAsync(postgres, "get_pg_plans", ServerName, 1, asOf, reply, null, ct, now.AddHours(-5));
            var hints = JsonDocument.Parse(shown).RootElement.GetProperty("hints");

            Assert.True(hints.TryGetProperty("range_line", out _), shown);
            Assert.False(hints.TryGetProperty("reason", out _), shown);
        });
    }

    /// <summary>A collector run every five minutes over (7 h ago, 6 h ago], and one plan stored before it.</summary>
    private static async Task SeedWatchedRangeAsync(NpgsqlConnection connection, DateTime now, CancellationToken ct)
    {
        /* The server is older than the range: a server added after it has a sentence of its own. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1",
            ServerId, DarlingMcpTestData.Naive(now.AddDays(-30)));

        for (var minutes = 425; minutes >= 355; minutes -= 5)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected)
VALUES ($1, $2, $3, $4, $5, 'SUCCESS', 0)",
                CollectionIdGenerator.Next(), ServerId, ServerName, Collector, DarlingMcpTestData.Naive(now.AddMinutes(-minutes)));
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_plan_capture (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms, node_count, top_node_type, plan_json)
VALUES ($1, $2, $3, $4, 1, 'SEEDED', 10, 1, 'Seeded', '{}')",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddMinutes(-900)), ServerId, ServerName);
    }

    /// <summary>
    /// The readiness read fails (here the store has no readiness relation at all), so the run fails open: it downloads as it did
    /// before this check existed and reaches the plan ingestor.
    /// </summary>
    [Fact]
    public async Task AFailedReadinessRead_RunsTheIngestAsBefore()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live plan-capture stand-down test.");

        await WithStoreAsync(cs!, [new(30, false)], async (postgres, connection, ct) =>
        {
            /* #1776 own-store: an unmigrated scratch database of this test's own, so the runner's readiness read fails on a missing
               relation without changing the shared store. The newest FALSE row seeded in the shared store would stand the run down
               if the runner could read it. */
            await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct, plainPostgres: true, emptyStore: true);
            await using var unreadable = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (runner, entered) = BuildRunner(postgres, runnerStore: unreadable);

            var result = await runner.IngestRdsPlansAsync(Runtime(), ct);

            Assert.NotNull(result);
            Assert.Equal(1, entered.Count);
        });
    }

    private static DarlingWorker NewWorker(NpgsqlDataSource postgres) => new(
        NullLogger<DarlingWorker>.Instance,
        NullLoggerFactory.Instance,
        new McpRuntimeState(),
        new WebRuntimeState(),
        new MonitoredServerRegistryState(),
        new CollectorRuntimeState(),
        new WebTlsCertificateState(),
        new BaselineCache(),
        new ReadLatencyAccumulator())
    {
        StoreForTests = postgres,
    };

    private static ServerRuntime Runtime()
    {
        var config = new MonitoredServer { Name = ServerName, Host = "127.0.0.1" };
        return new ServerRuntime
        {
            Config = config,
            /* A closed local port: the log_destination read fails at once and falls back, and the host is not an RDS one. */
            ConnectionString = "Host=127.0.0.1;Port=1;Username=none;Password=none;Database=none;Timeout=3",
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql },
            StorageName = ServerName,
            ServerId = ServerId,
        };
    }

    private sealed class Counter
    {
        public int Count;
    }

    private static (DarlingCollectorRunner Runner, Counter Entered) BuildRunner(NpgsqlDataSource postgres, NpgsqlDataSource? runnerStore = null)
    {
        var runner = new DarlingCollectorRunner(
            runnerStore ?? postgres,
            new CollectorDeltaCalculator(),
            databaseScope: (_, _) => new List<string>(),
            separatelyMonitoredDatabases: _ => new List<string>(),
            installId: () => "0a1b2c3d");

        var entered = new Counter();
        var resume = new RdsResumeStore(
            Collector,
            (_, _, _) =>
            {
                Interlocked.Increment(ref entered.Count);
                return Task.FromResult(new Dictionary<string, string>());
            },
            (_, _, _, _) => Task.CompletedTask);

        var logs = new RdsLogSource(_ => throw new InvalidOperationException("this test never reaches the AWS log API"));
        runner.UseRdsPlanIngestorForTests(new RdsPlanIngestor(postgres, logs, resume: resume));
        return (runner, entered);
    }

    private static async Task WithStoreAsync(
        string cs, IReadOnlyList<Seed> seeds, Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            foreach (var seed in seeds)
            {
                await SeedReadinessAsync(connection, now.AddMinutes(-seed.MinutesAgo), seed.Satisfied, ct, seed.Facet);
            }

            await body(postgres, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs, bodySucceeded, DeleteRowsAsync);
        }
    }

    private static Task SeedReadinessAsync(
        NpgsqlConnection connection, DateTime collectionTimeUtc, bool? satisfied, CancellationToken ct, string facet = "library_loaded")
        => DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_plan_capture_readiness (collection_id, collection_time, server_id, server_name, facet, is_satisfied, observed, detail)
VALUES ($1, $2, $3, $4, $5, $6::boolean, $7, $8)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), ServerId, ServerName,
            facet, satisfied, SeededObserved, SeededDetail);

    private static async Task<(string Status, string Message)> ReadRunAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT status, error_message FROM collection_log WHERE server_id = $1 AND collector_name = $2", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(Collector);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), "the run wrote no collection_log row");
        var run = (reader.GetString(0), reader.IsDBNull(1) ? string.Empty : reader.GetString(1));
        Assert.False(await reader.ReadAsync(ct), "the run wrote more than one collection_log row");
        return run;
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_plan_capture_readiness WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_plan_capture WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collector_state WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }
}
