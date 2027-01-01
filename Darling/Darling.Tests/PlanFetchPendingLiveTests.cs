/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11334 part B: the Query Store plan fetch's pending set reaches the run's collection_log row and get_collection_health reads it back. Also the quiet return of a
/// run whose only missing plans are unranked and do not qualify, which must keep the completed-pass bookkeeping and run no fetch.
/// </summary>
[Collection("live-postgres")]
public sealed class PlanFetchPendingLiveTests
{
    private const string ServerName = "plan-fetch-pending-e2e";
    private const string Database = "pending_db";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task CleanAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
    }

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live plan fetch pending tests.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await CleanAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await using var postgres = NpgsqlDataSource.Create(cs!);
            using (var register = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 15, $3, $3)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE, sql_major_version = 15;", connection))
            {
                register.Parameters.AddWithValue(ServerId);
                register.Parameters.AddWithValue(ServerName);
                register.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
                await register.ExecuteNonQueryAsync(ct);
            }

            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, CleanAsync);
        }
    }

    private static ServerRuntime Server() => new()
    {
        Config = new MonitoredServer { Name = ServerName, Host = "pending-host" },
        ConnectionString = "Server=tcp:pending-host,1433;Initial Catalog=master;Encrypt=True",
        Target = new CollectorTargetInfo(),
        StorageName = "pending-host",
        ServerId = ServerId,
    };

    private static CollectorContext NewContext(int? textByteBudgetOverride = null) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        CollectionTime = DateTime.UtcNow,
        Deltas = new CollectorDeltaCalculator(),
        TextByteBudgetOverride = textByteBudgetOverride,
    };

    /// <summary>Plan intervals as the tracker counts them over earlier runs: one start time per hour back.</summary>
    private static void SeedIntervals(QueryStorePersistentPlans tracker, long planId, int intervals)
    {
        for (var i = 1; i <= intervals; i++)
        {
            tracker.Observe(new[]
            {
                new QueryStoreCollector.Row
                {
                    DatabaseName = Database, PlanId = planId, QueryId = planId + 1000, RuntimeStatsIntervalId = -i,
                    IntervalStartTimeUtc = DateTime.UtcNow.AddHours(-i),
                },
            }, DateTime.UtcNow);
        }

        /* #11334: a plan that qualifies counts as pending only once the probe has reported it missing. */
        tracker.MarkProbedMissing(planId);
    }

    private static void Stamp(DarlingCollectorRunner runner, CollectorContext context, QueryStorePersistentPlans tracker, params long[] debt)
    {
        var method = typeof(DarlingCollectorRunner).GetMethod("StampPlanFetchPending", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var key = DarlingCollectorRunner.FetchStateKey(ServerId, Database, "query_store");
        method.Invoke(runner, new object[] { context, key, tracker, new SortedSet<long>(debt) });
    }

    private static async Task WriteRunAsync(NpgsqlDataSource postgres, CollectorContext context, CancellationToken ct)
    {
        var accumulator = new FetchPhaseCostAccumulator();
        accumulator.Observe(context);
        await DarlingObservability.LogCollectionAsync(
            postgres, Server(), "query_store", "SUCCESS", 5, 100, 20, null, null, null, null, accumulator.Result, null, null, ct);
    }

    private static JsonElement QueryStoreRow(string json) =>
        JsonDocument.Parse(json).RootElement.GetProperty("collectors").EnumerateArray()
            .Single(r => r.GetProperty("collector").GetString() == "query_store").Clone();

    private static async Task<JsonElement> HealthRowAsync(NpgsqlDataSource postgres, CancellationToken ct) =>
        QueryStoreRow(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, full_detail: true, cancellationToken: ct));

    /// <summary>A run with carried ranked debt and a persistent queue writes the counts on its row, and the health read shows them on the Query Store row.</summary>
    [Fact]
    public Task ARunWithCarriedDebtAndAPersistentQueue_WritesTheCounts_AndHealthReadsThemBack() => RunAsync(async (connection, postgres, ct) =>
    {
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var tracker = runner.PersistentPlansFor(ServerId, Database);
        SeedIntervals(tracker, 201, QueryStoreFetchSelection.PersistentMinIntervals);
        SeedIntervals(tracker, 202, QueryStoreFetchSelection.PersistentMinIntervals);
        SeedIntervals(tracker, 203, 2);

        var context = NewContext();
        Stamp(runner, context, tracker, 11, 12, 13);
        await WriteRunAsync(postgres, context, ct);

        var row = await HealthRowAsync(postgres, ct);
        Assert.Equal(5, row.GetProperty("plan_fetch_pending").GetInt32());
        Assert.Equal(1, row.GetProperty("plan_fetch_left_out").GetInt32());

        /* #11365: the seeded intervals start 1 to 6 hours back, so the sixth, the one that made the plan qualify, started one hour back. The first sighting (six hours back) is not the age. */
        var age = row.GetProperty("plan_fetch_pending_oldest_s").GetInt32();
        Assert.InRange(age, 3600 - 60, 3600 + 300);
    });

    /// <summary>A run written before the columns existed has NULL in all three, and the health read says null for each, never 0.</summary>
    [Fact]
    public Task ARowWithNullColumns_ReadsAsNull_NotZero() => RunAsync(async (connection, postgres, ct) =>
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected)
VALUES ($1, $2, $3, $4, 'query_store', 'SUCCESS', 100, 5)",
            CollectionIdGenerator.Next(), DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-5), DateTimeKind.Unspecified), ServerId, ServerName);

        var row = await HealthRowAsync(postgres, ct);
        Assert.Equal(JsonValueKind.Null, row.GetProperty("plan_fetch_pending").ValueKind);
        Assert.Equal(JsonValueKind.Null, row.GetProperty("plan_fetch_pending_oldest_s").ValueKind);
        Assert.Equal(JsonValueKind.Null, row.GetProperty("plan_fetch_left_out").ValueKind);
    });

    /// <summary>Once every qualifying plan is fetched (the tracker forgets each as it lands) and no debt remains, the newest run reads 0 pending and 0 for its age.</summary>
    [Fact]
    public Task AfterEveryQualifyingPlanIsFetched_PendingReadsZero() => RunAsync(async (connection, postgres, ct) =>
    {
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var tracker = runner.PersistentPlansFor(ServerId, Database);
        SeedIntervals(tracker, 201, QueryStoreFetchSelection.PersistentMinIntervals);
        SeedIntervals(tracker, 202, QueryStoreFetchSelection.PersistentMinIntervals);

        var before = NewContext();
        Stamp(runner, before, tracker, 11);
        Assert.Equal(3, before.PerItemPlanFetchPending);

        tracker.Forget(201);
        tracker.Forget(202);
        var after = NewContext();
        Stamp(runner, after, tracker);
        await WriteRunAsync(postgres, after, ct);

        var row = await HealthRowAsync(postgres, ct);
        Assert.Equal(0, row.GetProperty("plan_fetch_pending").GetInt32());
        Assert.Equal(0, row.GetProperty("plan_fetch_pending_oldest_s").GetInt32());
        Assert.Equal(0, row.GetProperty("plan_fetch_left_out").GetInt32());
    });

    private sealed class CapturingLogger : ILogger
    {
        public List<string> Messages { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Messages.Add(formatter(state, exception));
    }

    /// <summary>
    /// The probe reports an unranked plan missing, and the plan has been seen in one interval, so it does not qualify. The run owes nothing, so it takes the quiet
    /// completed-pass return: the backoff clears, no cap is computed (a zero byte budget makes the cap clamp, which logs when it is reached), no target statement
    /// runs (the target is null, so one would throw and raise the backoff), and the plan is counted as left out.
    /// </summary>
    [Fact]
    public Task ARunWhoseOnlyMissingPlansAreUnrankedAndDoNotQualify_TakesTheQuietReturn() => RunAsync(async (connection, postgres, ct) =>
    {
        var logger = new CapturingLogger();
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator(), logger);
        var tracker = runner.PersistentPlansFor(ServerId, Database);
        SeedIntervals(tracker, 77, 1);

        var key = DarlingCollectorRunner.FetchStateKey(ServerId, Database, "query_store");
        var observed = (ConcurrentDictionary<(int ServerId, string Database, string Collector), QueryStorePlanXmlState.PlanSizeEstimate>)
            typeof(DarlingCollectorRunner).GetField("_observedPlanSize", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(runner)!;
        observed[key] = QueryStorePlanXmlState.RecordFetchFailure(QueryStorePlanXmlState.RecordFetchFailure(default));
        Assert.Equal(2, observed[key].ConsecutiveFetchFailures);

        var selection = new QueryStoreFetchSelection.Selection(
            new HashSet<long>(), new HashSet<long>(), RankedPlans: 0, ConsideredPlans: 1,
            PersistentPlanIds: new List<long>(), PersistentQueryIds: new Dictionary<long, long>());
        var context = NewContext(textByteBudgetOverride: 0);
        var references = new List<(long PlanId, string? PlanHash)> { (77, "h") };

        await using var store = await postgres.OpenConnectionAsync(ct);
        var method = typeof(DarlingCollectorRunner).GetMethod("FetchAndStorePlansAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;
        await (Task)method.Invoke(runner, new object?[] { null, null, store, Server(), Database, "query_store", context, 30, references, selection, ct, ct })!;

        Assert.Equal(0, observed[key].ConsecutiveFetchFailures);
        Assert.DoesNotContain(logger.Messages, m => m.Contains("candidate cap clamped", StringComparison.Ordinal));
        Assert.Equal(0, context.PerItemPlanChunks);
        Assert.Equal(0, context.PerItemPlanIdsAttempted);
        Assert.Equal(0, context.PerItemPlanFetchPending);
        Assert.Equal(1, context.PerItemPlanFetchLeftOut);
    });
}
