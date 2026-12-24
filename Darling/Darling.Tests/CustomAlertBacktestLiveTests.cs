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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5911 gated live load test (DARLING_TEST_PG) for <c>backtest_custom_alert_rule</c>: ten registered servers, seven days
/// of CPU samples each every five minutes, and a replay at the caps (ten servers, the 168-hour span, so 288 steps per
/// server and 2,880 panel queries). It asserts the query and time caps hold, and that the default span is 24 hours. The
/// measured time and query count are written to the test output (#5794 is the store-load context).
/// </summary>
[Collection("live-postgres")]
public sealed class CustomAlertBacktestLiveTests
{
    private const int FirstServerId = 991911;
    private const int ServerCount = 10;

    private readonly ITestOutputHelper _output;

    public CustomAlertBacktestLiveTests(ITestOutputHelper output) => _output = output;

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (owner/superuser) to run the backtest live test.");
        return connectionString!;
    }

    /// <summary>#12706: one 90% sample 17 minutes before the end. A 5-minute window over 48 hours must read it, and a rule evaluated
    /// hourly that needs 3 breaching samples in a row must not count it 3 times.</summary>
    [Fact]
    public async Task TheBacktest_ReadsAShortWindowsGaps_AndCountsNoMoreOftenThanTheRulesInterval()
    {
        var connectionString = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;

        await using (var migrate = new NpgsqlConnection(connectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        var dataSourceConnectionString = new NpgsqlConnectionStringBuilder(connectionString)
        {
            SearchPath = "collect,config,public",
        }.ConnectionString;
        await using var dataSource = NpgsqlDataSource.Create(dataSourceConnectionString);

        const int serverId = FirstServerId + ServerCount;
        var name = "bt_" + Guid.NewGuid().ToString("N")[..12] + "_gap";
        var end = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-1), DateTimeKind.Utc);
        var asOf = end.ToString("yyyy-MM-ddTHH:mm:ss", System.Globalization.CultureInfo.InvariantCulture);
        end = DateTime.SpecifyKind(DateTime.ParseExact(asOf, "yyyy-MM-ddTHH:mm:ss", System.Globalization.CultureInfo.InvariantCulture), DateTimeKind.Utc);

        static string Rule(string hours, int breachSamples, string extra) =>
            "{\"metric\":{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"max\",\"hours\":" + hours + "}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":90}," +
            "\"hysteresis\":{\"breachSamples\":" + breachSamples + ",\"clearSamples\":1}," + extra +
            "\"scope\":{\"mode\":\"all\"}}";

        var bodySucceeded = false;
        try
        {
            await using (var insert = dataSource.CreateCommand("INSERT INTO servers (server_id, server_name, display_name) VALUES ($1, $2, $2)"))
            {
                insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
                insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = name });
                await insert.ExecuteNonQueryAsync(ct);
            }

            await using (var seed = dataSource.CreateCommand(
                "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, "
                + "sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time_utc) "
                + "SELECT g, t, $1, $2, t, CASE WHEN g = 17 THEN 95 ELSE 10 END, 0, t "
                + "FROM generate_series(0, 2880) AS g, LATERAL (SELECT $3::timestamp - make_interval(mins => g) AS t) AS s"))
            {
                seed.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
                seed.Parameters.Add(new NpgsqlParameter<string> { TypedValue = name });
                seed.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
                await seed.ExecuteNonQueryAsync(ct);
            }

            var shortWindow = (JsonObject)JsonNode.Parse(await DarlingMcpCustomAlertTools.BacktestCustomAlertRule(
                dataSource, definition: Rule("0.08333333333333333", 1, ""), servers: name, hours: 48, as_of: asOf, cancellationToken: ct))!;
            Assert.Equal("ok", (string?)shortWindow["status"]);
            Assert.Equal(1, (int)shortWindow["servers"]![0]!["fire_count"]!);

            var hourly = (JsonObject)JsonNode.Parse(await DarlingMcpCustomAlertTools.BacktestCustomAlertRule(
                dataSource, definition: Rule("1", 3, "\"evaluationIntervalSeconds\":3600,"), servers: name, as_of: asOf, cancellationToken: ct))!;
            Assert.Equal("ok", (string?)hourly["status"]);
            Assert.Equal(3600, (long)hourly["servers"]![0]!["step_seconds"]!);
            Assert.Equal(0, (int)hourly["servers"]![0]!["fire_count"]!);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString, bodySucceeded, async (cleanup, token) =>
            {
                foreach (var statement in new[]
                {
                    "SET search_path TO collect, config, public",
                    "DELETE FROM cpu_utilization_stats WHERE server_id = 991921",
                    "DELETE FROM servers WHERE server_id = 991921",
                })
                {
                    await using var delete = new NpgsqlCommand(statement, cleanup);
                    await delete.ExecuteNonQueryAsync(token);
                }
            });
        }
    }

    [Fact]
    public async Task TheBacktest_AtItsCaps_HoldsTheQueryAndTimeCaps()
    {
        var connectionString = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;

        await using (var migrate = new NpgsqlConnection(connectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        var dataSourceConnectionString = new NpgsqlConnectionStringBuilder(connectionString)
        {
            SearchPath = "collect,config,public",
        }.ConnectionString;
        await using var dataSource = NpgsqlDataSource.Create(dataSourceConnectionString);

        var prefix = "bt_" + Guid.NewGuid().ToString("N")[..12] + "_";
        var names = Enumerable.Range(0, ServerCount).Select(i => prefix + i.ToString("00", System.Globalization.CultureInfo.InvariantCulture)).ToArray();
        var end = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-1), DateTimeKind.Utc);

        // Warning at >= 25; the seeded CPU sits at 40 for the first 20 minutes of every hour and at 10 otherwise.
        var definition =
            "{\"metric\":{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"hours\":0.25}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":25}," +
            "\"hysteresis\":{\"breachSamples\":1,\"clearSamples\":1}," +
            "\"scope\":{\"mode\":\"all\"}}";

        var bodySucceeded = false;
        try
        {
            for (var i = 0; i < ServerCount; i++)
            {
                await using (var insert = dataSource.CreateCommand("INSERT INTO servers (server_id, server_name, display_name) VALUES ($1, $2, $2)"))
                {
                    insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = FirstServerId + i });
                    insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = names[i] });
                    await insert.ExecuteNonQueryAsync(ct);
                }

                await using var seed = dataSource.CreateCommand(
                    "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, "
                    + "sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time_utc) "
                    + "SELECT g, t, $1, $2, t, CASE WHEN extract(minute FROM t) < 20 THEN 40 ELSE 10 END, 0, t "
                    + "FROM generate_series(1, 2016) AS g, LATERAL (SELECT $3::timestamp - make_interval(mins => 5 * (g - 1)) AS t) AS s");
                seed.Parameters.Add(new NpgsqlParameter<int> { TypedValue = FirstServerId + i });
                seed.Parameters.Add(new NpgsqlParameter<string> { TypedValue = names[i] });
                seed.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
                await seed.ExecuteNonQueryAsync(ct);
            }

            var asOf = end.ToString("yyyy-MM-ddTHH:mm:ss", System.Globalization.CultureInfo.InvariantCulture);

            // At the caps: ten servers, 168 hours.
            var json = await DarlingMcpCustomAlertTools.BacktestCustomAlertRule(
                dataSource, definition: definition, servers: string.Join(",", names), hours: 168, as_of: asOf, cancellationToken: ct);
            var answer = (JsonObject)JsonNode.Parse(json)!;
            var queries = (int)answer["queries_run"]!;
            var elapsed = (long)answer["elapsed_ms"]!;
            _output.WriteLine($"backtest at the caps: status={answer["status"]}, queries_run={queries}, elapsed_ms={elapsed}");

            // The 15-minute window makes the step 15 minutes, 672 steps per server, so a cap stops the replay.
            Assert.Equal("partial", (string?)answer["status"]);
            Assert.InRange(queries, 1, CustomAlertBacktest.MaxQueries);
            Assert.InRange(elapsed, 0, (long)CustomAlertBacktest.MaxElapsed.TotalMilliseconds + 5_000); // one in-flight query past the cap at most
            var servers = (JsonArray)answer["servers"]!;
            Assert.Equal(ServerCount, servers.Count);
            Assert.All(servers, s => Assert.Equal(672, (int)s!["steps"]!));
            var cap = (string?)answer["stopped_at"]!["cap"];
            Assert.True(cap is "queries" or "time", cap);
            if (cap == "queries")
            {
                Assert.Equal(CustomAlertBacktest.MaxQueries, queries);
                Assert.All(servers, s => Assert.True((int)s!["fire_count"]! > 0, "the seeded hourly spikes fire"));
            }

            // The default span is 24 hours.
            var single = (JsonObject)JsonNode.Parse(await DarlingMcpCustomAlertTools.BacktestCustomAlertRule(
                dataSource, definition: definition, servers: names[0], as_of: asOf, cancellationToken: ct))!;
            Assert.Equal(24.0, (double)single["span_hours"]!);
            Assert.Equal("ok", (string?)single["status"]);
            Assert.Equal(300, (long)single["servers"]![0]!["step_seconds"]!);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                using (var setPath = new NpgsqlCommand("SET search_path TO collect, config, public", cleanup))
                {
                    await setPath.ExecuteNonQueryAsync(cleanupCt);
                }

                using (var samples = new NpgsqlCommand("DELETE FROM cpu_utilization_stats WHERE server_id BETWEEN $1 AND $2", cleanup))
                {
                    samples.Parameters.AddWithValue(FirstServerId);
                    samples.Parameters.AddWithValue(FirstServerId + ServerCount - 1);
                    await samples.ExecuteNonQueryAsync(cleanupCt);
                }

                using var server = new NpgsqlCommand("DELETE FROM servers WHERE server_id BETWEEN $1 AND $2", cleanup);
                server.Parameters.AddWithValue(FirstServerId);
                server.Parameters.AddWithValue(FirstServerId + ServerCount - 1);
                await server.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }
}
