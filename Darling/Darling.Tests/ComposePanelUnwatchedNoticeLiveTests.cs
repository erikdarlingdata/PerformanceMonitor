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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact mints its own scratch database through ScratchPostgres, so the class is deliberately NOT
   [Collection("live-postgres")]. */
/// <summary>#13018: a composed panel over a range its collector did not watch carries a notice, and a watched quiet range carries none.</summary>
public sealed class ComposePanelUnwatchedNoticeLiveTests
{
    private const string Held = "compose-watch-held";
    private const string Stopped = "compose-watch-stopped";
    private const string Postgres = "compose-watch-postgres";

    private const string Count = "{\"source\":\"deadlocks\",\"measure\":\"deadlock_count\",\"aggregate\":\"count\",\"viz\":\"stat\"}";
    private const string Series = "{\"source\":\"deadlocks\",\"measure\":\"deadlock_count\",\"aggregate\":\"count\",\"timeBucket\":\"hour\",\"viz\":\"line\"}";

    [Fact]
    public async Task APanelOverAnUnwatchedRange_SaysSo_AndAWatchedOneDoesNot()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnection = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnection), "Set DARLING_TEST_PG to a Postgres connection string to run the composed panel watch live tests.");

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnection!, ct);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString;
        var end = WindowFloorLiveHarness.AnchorNow();
        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await WindowFloorLiveHarness.SeedWatchStateAsync(connection, Held, "deadlocks", "held", end, [], ct);
            await WindowFloorLiveHarness.SeedWatchStateAsync(connection, Stopped, "deadlocks", "stopped", end, [], ct);

            /* The engine does not run the collector, so this server is never counted. */
            await WindowFloorLiveHarness.SeedServerAsync(connection, Postgres, end.AddDays(-30), "pg_database_stats", end.AddHours(-24), 10, end, [], ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_name = $1", Postgres);
        }

        await using var source = NpgsqlDataSource.Create(connectionString);
        async Task<(JsonArray Rows, string? Notice)> RunAsync(string panel, params string[] servers)
        {
            var body = new JsonObject { ["panel"] = JsonNode.Parse(panel), ["hours"] = 23 };
            if (servers.Length > 0)
            {
                body["server"] = new JsonArray(servers.Select(s => (JsonNode?)JsonValue.Create(s)).ToArray());
            }

            var outcome = await ComposePanelRunner.RunComposedPanelCoreAsync(
                DarlingWebEndpoints.ComposeHost, source, body, ComposePanelRunner.ComposeClientDeadlineHeadroomSeconds,
                remapClientTimeout: true, includeDataStartFields: false, ct, nowUtc: end);
            Assert.NotNull(outcome.Payload);
            return ((JsonArray)outcome.Payload!["rows"]!, outcome.Payload["notice"]?.GetValue<string>());
        }

        /* A count over nothing is one row of 0. */
        var count = await RunAsync(Count, Stopped);
        Assert.Contains("0", Assert.Single(count.Rows)!.ToJsonString(), StringComparison.Ordinal);
        Assert.NotNull(count.Notice);
        Assert.Contains("was watched", count.Notice, StringComparison.Ordinal);
        Assert.DoesNotContain("nothing was found", count.Notice, StringComparison.Ordinal);

        var series = await RunAsync(Series, Stopped);
        Assert.Empty(series.Rows);
        Assert.Equal(count.Notice, series.Notice);

        Assert.Null((await RunAsync(Count, Held)).Notice);
        Assert.Null((await RunAsync(Series, Held)).Notice);
        Assert.Null((await RunAsync(Count, Postgres)).Notice);

        var both = await RunAsync(Count, Held, Stopped);
        Assert.Equal($"1 of 2 servers was not watched over the whole range. {Stopped}: {count.Notice}", both.Notice);
        Assert.Equal(both.Notice, (await RunAsync(Count)).Notice);
    }
}
