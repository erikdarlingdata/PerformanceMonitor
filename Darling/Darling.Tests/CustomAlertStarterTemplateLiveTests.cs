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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12632 gated live test (DARLING_TEST_PG): the starter templates replayed over seeded captures, one evaluation per due time, with the
/// evaluator's own metric read, cadence and persistence gate.
/// </summary>
[Collection("live-postgres")]
public sealed class CustomAlertStarterTemplateLiveTests
{
    /// <summary>One "stays high" template's source: its table, the collector's default interval, and a normal and a high row.</summary>
    private sealed record Source(string TemplateKey, string Table, int CadenceMinutes, string Columns, string Normal, string High);

    private static readonly Source[] StaysHigh =
    {
        new("pg-autovacuum-dead-tuples", "pg_autovacuum_stats", 60, "dead_tuples", "1000", "2000000"),
        new("pg-replication-lag", "pg_replication_stats", 1, "replay_lag_ms", "100", "600000"),
        new("pg-connection-saturation", "pg_database_stats", 1, "database_name, numbackends", "'db_one', 10", "'db_one', 250"),
        new("pg-table-bloat", "pg_table_bloat_stats", 60, "bloat_pct_estimate", "5", "60"),
        new("pg-replication-slot-wal", "pg_replication_slot_stats", 1, "retained_wal_bytes", "1048576", "20000000000"),
        new("sqlserver-signal-wait-pct", "wait_stats", 1,
            "wait_type, delta_signal_wait_time_ms, delta_wait_time_ms, sample_interval_seconds",
            "'SOS_SCHEDULER_YIELD', 1, 100, 60", "'SOS_SCHEDULER_YIELD', 600000, 1000000, 60"),
        new("sqlserver-tempdb-pressure", "tempdb_stats", 1, "total_reserved_mb", "1000", "60000"),
    };

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (owner/superuser) to run the starter template live test.");
        return connectionString!;
    }

    [Fact]
    public async Task AStaysHighTemplate_IgnoresOneHighCapture_AndPagesOnALastingProblem()
    {
        var baseConnectionString = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var start = Start();
        var wrong = new List<string>();
        var serverId = 990300;
        foreach (var source in StaysHigh)
        {
            var captures = source.CadenceMinutes == 60 ? 10 : 90;
            var onset = captures / 2;
            var end = start.AddMinutes(captures * source.CadenceMinutes);

            foreach (var lasting in new[] { false, true })
            {
                var storageName = "tpl_" + (++serverId).ToString(CultureInfo.InvariantCulture);
                await RegisterAsync(dataSource, serverId, storageName, ct);
                for (var i = 0; i < captures; i++)
                {
                    var high = lasting ? i >= onset : i == onset;
                    await InsertAsync(dataSource, source.Table, serverId, storageName, start.AddMinutes(i * source.CadenceMinutes),
                        source.Columns, high ? source.High : source.Normal, ct);
                }

                var paged = await PagesAsync(dataSource, source.TemplateKey, storageName, start.AddMinutes(1), end, ct);
                if (paged != lasting)
                {
                    wrong.Add(source.TemplateKey + (lasting ? ": a lasting problem did not page" : ": one high capture paged"));
                }
            }
        }

        Assert.True(wrong.Count == 0, string.Join("; ", wrong));
    }

    [Fact]
    public async Task TheLongRunningQueryTemplate_PagesOnOneSlowQueryAmongManyFastOnes()
    {
        var baseConnectionString = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        const int serverId = 990390;
        const string storageName = "tpl_long_query";
        await RegisterAsync(dataSource, serverId, storageName, ct);

        var start = Start();
        for (var i = 0; i < 12; i++)
        {
            var at = start.AddMinutes(i * 5);
            /* 100,000 executions at 5 ms and one that takes 5 minutes, in both query sources. */
            foreach (var (queryId, executions, elapsed, maxDuration) in new[] { (1, 100000L, 500000000L, 20000L), (2, 1L, 300000000L, 300000000L) })
            {
                await InsertAsync(dataSource, "query_stats", serverId, storageName, at,
                    "database_name, delta_execution_count, delta_elapsed_time, sample_interval_seconds",
                    string.Create(CultureInfo.InvariantCulture, $"'db_one', {executions}, {elapsed}, 300"), ct);
                await InsertAsync(dataSource, "query_store_stats", serverId, storageName, at,
                    "database_name, query_id, plan_id, execution_count, max_duration_us",
                    string.Create(CultureInfo.InvariantCulture, $"'db_one', {queryId}, {queryId}, {executions}, {maxDuration}"), ct);
            }
        }

        Assert.True(await PagesAsync(dataSource, "sqlserver-long-running-query", storageName, start.AddMinutes(1), start.AddMinutes(60), ct),
            "a query that takes 5 minutes did not page");
    }

    private static DateTime Start()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Utc).AddHours(-12);
    }

    private static async Task RegisterAsync(NpgsqlDataSource dataSource, int serverId, string storageName, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand("INSERT INTO servers (server_id, server_name, display_name) VALUES ($1, $2, $2)");
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = storageName });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static long s_collectionId = 9903000000L;

    private static async Task InsertAsync(
        NpgsqlDataSource dataSource, string table, int serverId, string storageName, DateTime at, string columns, string values, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(
            $"INSERT INTO {table} (collection_id, collection_time, server_id, server_name, {columns}) VALUES ($1, $2, $3, $4, {values})");
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = Interlocked.Increment(ref s_collectionId) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(at, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = storageName });
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Whether the shipped template fires between <paramref name="from"/> and <paramref name="to"/>, swept once a minute.</summary>
    private static async Task<bool> PagesAsync(
        NpgsqlDataSource dataSource, string templateKey, string storageName, DateTime from, DateTime to, CancellationToken ct)
    {
        var (definition, error) = CustomAlertRuleDefinition.TryParse(CustomAlertTemplates.All.Single(t => t.Key == templateKey).DefinitionJson);
        Assert.True(definition is not null, error);
        var interval = TimeSpan.FromSeconds(definition!.EvaluationIntervalSeconds ?? 60);
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(dataSource, ct);

        var state = PersistenceState.Initial;
        DateTime? due = null;
        for (var now = from; now <= to; now = now.AddMinutes(1))
        {
            if (CustomAlertEvaluator.CadenceIsWaiting(due, now, interval))
            {
                continue;
            }

            due = now + interval;
            var value = await CustomAlertEvaluator.EvaluateScalarNowAsync(
                dataSource, definition, storageName, now, rollups, coverage, McpCommandDeadlines.ReadSeconds, logger: null, ct);
            if (value is not double observed)
            {
                continue;
            }

            var evaluation = AlertPersistenceGate.Evaluate(state, definition.IsBreaching(observed), definition.BreachSamples, definition.ClearSamples);
            state = evaluation.State;
            if (evaluation.Outcome == PersistenceOutcome.Fire)
            {
                return true;
            }
        }

        return false;
    }
}
