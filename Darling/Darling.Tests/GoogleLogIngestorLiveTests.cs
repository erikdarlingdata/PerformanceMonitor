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
using System.Net.Http;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Google.Apis.Auth.OAuth2;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Fakes = Darling.Tests.GoogleCloudClientTests;

namespace Darling.Tests;

/// <summary>Deadlocks, log events and plans of a Google server through the runner, over a fake Cloud Logging and a live store (#13228).</summary>
// #1776 own-store: each test mints its store through ScratchPostgres. It sets the project allow list (#5602).
[Collection("timing")]
public sealed class GoogleLogIngestorLiveTests : IDisposable
{
    private const int ServerId = 913228;
    private const string ServerName = "g-logs";
    private const string OtherName = "projects/orders-project/instances/other-db";

    private readonly GoogleProjectAllowlist _saved = GoogleProjectAllowlist.Current;
    private readonly DateTime _now = DateTime.UtcNow;

    /// <summary>The zone of the log's times, and how far it is from UTC.</summary>
    private (string Abbreviation, int Hours) _logZone = ("UTC", 0);

    public GoogleLogIngestorLiveTests() => Fakes.Allow();

    public void Dispose() => GoogleProjectAllowlist.Current = _saved;

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the Google log test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.CloudSqlPostgres, 17, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled) VALUES ($1, 'g-logs', 'g-logs', TRUE)", ServerId);
        }

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(store, ct);
    }

    /// <summary>One log entry as Cloud SQL sends it: each part of a record is an entry of its own.</summary>
    private string Entry(int line, string text)
    {
        var at = _now.AddMinutes(-5);
        return JsonSerializer.Serialize(new
        {
            insertId = "i" + line.ToString(CultureInfo.InvariantCulture),
            timestamp = at.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture),
            textPayload = $"{at.AddHours(_logZone.Hours).ToString("yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture)} {_logZone.Abbreviation} [4242]: [{line}-1] db=orders,user=app,host=10.0.0.1 {text}",
        });
    }

    private string Log(string collector) => "{\"entries\":[" + string.Join(",", collector == "pg_plan_capture"
        ? [Entry(1, "LOG:  duration: 12.500 ms  plan:\n{\n  \"Query Text\": \"SELECT 1\",\n  \"Plan\": {\n    \"Node Type\": \"Result\",\n    \"Startup Cost\": 0.00,\n    \"Total Cost\": 0.01,\n    \"Plan Rows\": 1,\n    \"Plan Width\": 4\n  }\n}")]
        : new[]
        {
            Entry(1, "ERROR:  deadlock detected"),
            Entry(2, "DETAIL:  Process 4242 waits for ShareLock on transaction 101; blocked by process 4243.\n\tProcess 4243 waits for ShareLock on transaction 100; blocked by process 4242.\n\tProcess 4242: UPDATE a SET x = 1\n\tProcess 4243: UPDATE b SET x = 1"),
            Entry(3, "HINT:  See server log for query details."),
            Entry(4, "STATEMENT:  UPDATE a SET x = 1"),
        }) + "]}";

    private DarlingCollectorRunner Runner(NpgsqlDataSource store, HttpMessageHandler handler)
    {
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(), logHashKey: TestLogHashKeys.Fixed,
            databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d")
        {
            TargetLogSettingsForTests = (true, false),
        };
        runner.UseGoogleLogIngestorForTests(new GoogleLogIngestor(
            store, new HttpClient(handler), () => Task.FromResult<ITokenAccess>(new Fakes.FakeToken()),
            runner.GetCollectorStateAsync, runner.SaveCollectorStateAsync) { UtcNow = () => _now });
        return runner;
    }

    private static Task<CollectorRunResult> RunAsync(DarlingCollectorRunner runner, string collector, CancellationToken ct, string name = Fakes.CloudSql)
        => DarlingWorker.DispatchForTests(collector, runner, new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = "g-logs", GoogleResourceName = name },
            ConnectionString = "Host=g-logs;Port=1;Username=monitor;Password=none;Database=none;Timeout=3",
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 17, IsCloudSqlPostgres = true, GoogleResourceName = name,
            },
            StorageName = ServerName,
            ServerId = ServerId,
        }, ct);

    private static async Task<T> ScalarAsync<T>(NpgsqlDataSource store, string sql, CancellationToken ct)
    {
        await using var command = store.CreateCommand(sql);
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }

    private static Task<long> CountAsync(NpgsqlDataSource store, string collector, CancellationToken ct)
        => ScalarAsync<long>(store, $"SELECT count(*) FROM collect.{collector} WHERE server_id = {ServerId}", ct);

    private static Task<string> PositionsAsync(NpgsqlDataSource store, CancellationToken ct)
        => ScalarAsync<string>(store, $"SELECT coalesce(string_agg(state_value, ','), '') FROM collect.collector_state WHERE server_id = {ServerId} AND state_key = '{GoogleLogIngestor.PositionKey}'", ct);

    [Theory]
    [InlineData("pg_deadlocks")]
    [InlineData("pg_log_events")]
    [InlineData("pg_plan_capture")]
    public async Task EachCollector_StoresItsRowOnce_AndASecondProcessStartsAtTheSavedPosition(string collector)
    {
        await WithStoreAsync(async (store, ct) =>
        {
            var handler = new Fakes.FakeHandler(_ => Fakes.Json(Log(collector)));
            Assert.Equal(1, (await RunAsync(Runner(store, handler), collector, ct)).Rows);
            Assert.StartsWith("gcl|1|" + Fakes.CloudSql + "|", await PositionsAsync(store, ct), StringComparison.Ordinal);

            Assert.Equal(0, (await RunAsync(Runner(store, handler), collector, ct)).Rows);
            Assert.Equal(1, await CountAsync(store, collector, ct));

            /* Another resource name takes no position from this one. */
            Assert.Equal(1, (await RunAsync(Runner(store, handler), collector, ct, OtherName)).Rows);
            Assert.StartsWith("gcl|1|" + OtherName + "|", await PositionsAsync(store, ct), StringComparison.Ordinal);
        });
    }

    /// <summary>#13383: the server proves the UTC time of a line in a named zone, as on the self-hosted and RDS routes.</summary>
    [Theory]
    [InlineData("pg_deadlocks")]
    [InlineData("pg_log_events")]
    [InlineData("pg_plan_capture")]
    public async Task ANamedLogTimeZone_StoresTheRow(string collector)
    {
        _logZone = ("EST", -5);
        await WithStoreAsync(async (store, ct) =>
        {
            var runner = Runner(store, new Fakes.FakeHandler(_ => Fakes.Json(Log(collector))));
            runner.TargetLogSettingsForTests = (false, false);
            runner.LogZoneCheckForTests = new PgLogZoneCheck("America/New_York", (_, pairs, _) => Task.FromResult<PgLogZoneMap?>(
                PgLogZoneMap.FromMatches(pairs.Select(pair => (pair.Stamp, pair.Zone, 1, DateTime.Parse(pair.Stamp, CultureInfo.InvariantCulture).AddHours(5))))));

            Assert.Equal(1, (await RunAsync(runner, collector, ct)).Rows);
            Assert.Equal(1, await CountAsync(store, collector, ct));
            if (collector == "pg_log_events")
            {
                var stored = await ScalarAsync<DateTime>(store, $"SELECT occurred_at FROM collect.pg_log_events WHERE server_id = {ServerId}", ct);
                Assert.True((stored - _now.AddMinutes(-5)).Duration() < TimeSpan.FromSeconds(1));
            }
        });
    }

    [Fact]
    public async Task AFailedStoreWrite_LeavesThePosition_SoTheNextRunStoresThePlan()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            var runner = Runner(store, new Fakes.FakeHandler(_ => Fakes.Json(Log("pg_plan_capture"))));
            await using (var hide = store.CreateCommand("ALTER TABLE collect.pg_plan_capture RENAME TO pg_plan_capture_hidden"))
            {
                await hide.ExecuteNonQueryAsync(ct);
            }

            await Assert.ThrowsAnyAsync<Exception>(() => RunAsync(runner, "pg_plan_capture", ct));
            Assert.Equal(string.Empty, await PositionsAsync(store, ct));

            await using (var show = store.CreateCommand("ALTER TABLE collect.pg_plan_capture_hidden RENAME TO pg_plan_capture"))
            {
                await show.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(1, (await RunAsync(runner, "pg_plan_capture", ct)).Rows);
        });
    }

    [Fact]
    public async Task AReadThatGetsNoLine_HasAnotherNoteThanAReadWithNothingNew()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            var silent = await RunAsync(Runner(store, new Fakes.FakeHandler(_ => Fakes.Json("{}"))), "pg_deadlocks", ct, OtherName);
            var quiet = await RunAsync(Runner(store, new Fakes.FakeHandler(_ => Fakes.Json("{\"entries\":[" + Entry(1, "LOG:  checkpoint starting: time") + "]}"))), "pg_deadlocks", ct);
            Assert.Equal(0, silent.Rows);
            Assert.Equal(0, quiet.Rows);
            Assert.NotNull(quiet.HostNote);
            Assert.NotNull(silent.HostNote);
            Assert.NotEqual(quiet.HostNote, silent.HostNote);
        });
    }

    [Fact]
    public async Task WithNoResourceName_TheThreeReadsNameTheSetting()
    {
        await WithStoreAsync(async (store, ct) =>
        {
            foreach (var answer in new[]
            {
                await DarlingMcpPgDeadlockTools.GetPgDeadlocks(store, ServerName, cancellationToken: ct),
                await DarlingMcpPgLogEventTools.GetPgLogEvents(store, ServerName, cancellationToken: ct),
                await DarlingMcpPgPlanTools.GetPgPlans(store, ServerName, cancellationToken: ct),
            })
            {
                using var doc = JsonDocument.Parse(answer);
                Assert.Equal("precondition", doc.RootElement.GetProperty("status").GetString());
                Assert.Contains("google_resource_name", doc.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
            }
        });
    }
}
