/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact mints its own scratch database through ScratchPostgres, so the class is deliberately NOT
   [Collection("live-postgres")]. */
/// <summary>#13879: a composed CPU panel puts each sample in the hour it was measured in, once.</summary>
public sealed class ComposeCpuSampleTimeLiveTests
{
    private const string Server = "compose-cpu-time";
    private const int ServerId = 13879;
    private static readonly DateTime Hour = new(2026, 6, 10, 12, 0, 0, DateTimeKind.Unspecified);

    [Theory]
    [InlineData("cpu_utilization_stats", "sqlserver_cpu_utilization", "sqlserver")]
    [InlineData("pg_cpu_utilization", "pg_cpu_pct", "postgres")]
    public async Task ACpuPanel_PutsAReadBackSampleInItsOwnHour_AndCountsAStoredCopyOnce(string source, string measure, string engine)
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnection = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnection), "Set DARLING_TEST_PG to a Postgres connection string to run the composed CPU panel live tests.");

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnection!, ct);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString;
        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, created_date, modified_date) VALUES ($1, $2, $2, TRUE, $3, $4, $4)",
                ServerId, Server, engine, Hour.AddDays(-30));

            /* The first collection after an outage, at 12:50, reads back 11:51 to 12:50: 11:51 to 11:55 at 90, 11:56 to 11:59 at 45, then 10. */
            for (var minute = -9; minute <= 50; minute++)
            {
                await SeedAsync(connection, source, Hour.AddMinutes(50), Hour.AddMinutes(minute), minute < -4 ? 90 : minute < 0 ? 45 : 10, ct);
            }

            /* The next collection stores the five samples at 90 again. SQL Server's stamps are recomputed on each read, so they come a second later. */
            for (var minute = -9; minute < -4; minute++)
            {
                await SeedAsync(connection, source, Hour.AddMinutes(51), Hour.AddMinutes(minute).AddSeconds(engine == "postgres" ? 0 : 1), 90, ct);
            }

            await SeedAsync(connection, source, Hour.AddMinutes(51), Hour.AddMinutes(51), 10, ct);
        }

        await using var data = NpgsqlDataSource.Create(connectionString);
        string? notice = null;
        async Task<(string Bucket, double Value)[]> RunAsync(string aggregate, DateTime windowEnd, int hours = 3)
        {
            var body = new JsonObject
            {
                ["panel"] = new JsonObject { ["source"] = source, ["measure"] = measure, ["aggregate"] = aggregate, ["timeBucket"] = "hour", ["viz"] = "line" },
                ["hours"] = hours,
                ["server"] = new JsonArray(JsonValue.Create(Server)),
            };
            var outcome = await ComposePanelRunner.RunComposedPanelCoreAsync(
                DarlingWebEndpoints.ComposeHost, data, body, ComposePanelRunner.ComposeClientDeadlineHeadroomSeconds,
                remapClientTimeout: true, includeDataStartFields: false, ct, nowUtc: windowEnd);
            Assert.NotNull(outcome.Payload);
            notice = outcome.Payload!["notice"]?.GetValue<string>();
            return ((JsonArray)outcome.Payload!["rows"]!)
                .Select(r => (r!["bucket"]!.ToString()[..13].Replace('T', ' '), r["value"]!.GetValue<double>()))
                .ToArray();
        }

        /* (5 x 90 + 4 x 45) / 9 = 70. With the copies counted it is 77.1. */
        Assert.Equal([("2026-06-10 11", 70d), ("2026-06-10 12", 10d)], await RunAsync("avg", Hour.AddHours(1)));
        Assert.Equal([("2026-06-10 11", 90d), ("2026-06-10 12", 10d)], await RunAsync("max", Hour.AddHours(1)));

        /* A window that ends before the collection still holds the samples measured inside it. */
        Assert.Equal([("2026-06-10 11", 70d)], await RunAsync("avg", Hour.AddSeconds(-30)));

        /* Up to seven days the samples stand in the hour they were measured in. Over a longer range SQL Server's stand in the hour they were
           stored in, and the panel says so. */
        Assert.Equal([("2026-06-10 11", 90d), ("2026-06-10 12", 10d)], await RunAsync("max", Hour.AddHours(1), hours: 168));
        Assert.DoesNotContain(ComposePanelRunner.StoredTimeNotice, notice ?? "", StringComparison.Ordinal);
        var longRange = await RunAsync("max", Hour.AddHours(1), hours: 169);
        Assert.Equal(engine == "postgres" ? [("2026-06-10 11", 90d), ("2026-06-10 12", 10d)] : [("2026-06-10 12", 90d)], longRange);
        Assert.Equal(engine != "postgres", (notice ?? "").Contains(ComposePanelRunner.StoredTimeNotice, StringComparison.Ordinal));
    }

    /// <summary>A sample is stored minutes after it was measured, so a short alert window by measured time would hold none.</summary>
    [Fact]
    public async Task AnAlertRule_ReadsASampleStoredInItsWindow_MeasuredBeforeIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnection = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnection), "Set DARLING_TEST_PG to a Postgres connection string to run the composed CPU panel live tests.");

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnection!, ct);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString;
        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, created_date, modified_date) VALUES ($1, $2, $2, TRUE, $3, $4, $4)",
                ServerId, Server, "postgres", Hour.AddDays(-30));
            await SeedAsync(connection, "pg_cpu_utilization", Hour.AddSeconds(-30), Hour.AddMinutes(-4), 95, ct);
        }

        var (rule, error) = CustomAlertRuleDefinition.TryParse(
            "{\"metric\":{\"source\":\"pg_cpu_utilization\",\"measure\":\"pg_cpu_pct\",\"aggregate\":\"max\",\"hours\":0.05},"
            + "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":90},\"hysteresis\":{\"breachSamples\":1,\"clearSamples\":1},\"scope\":{\"mode\":\"all\"}}");
        Assert.True(rule is not null, error);

        await using var data = NpgsqlDataSource.Create(connectionString);
        Assert.Equal(95d, await CustomAlertEvaluator.EvaluateScalarNowAsync(
            data, rule!, Server, Hour, RollupAvailability.None, RollupCoverage.Unknown, 30, null, ct));
    }

    private static Task SeedAsync(NpgsqlConnection connection, string source, DateTime collected, DateTime sampled, int cpu, CancellationToken ct) =>
        source == "cpu_utilization_stats"
            ? DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time_utc) "
                + "VALUES (1, $1, $2, $3, $4, $5, 0, $6)",
                collected, ServerId, Server, sampled.AddHours(-5), cpu, sampled)
            : DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent) VALUES (1, $1, $2, $3, $4, $5)",
                collected, ServerId, Server, sampled, (double)cpu);
}
