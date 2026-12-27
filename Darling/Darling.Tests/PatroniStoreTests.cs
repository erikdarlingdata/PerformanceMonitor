/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>A fake Patroni over a scratch store (#12875).</summary>
internal sealed class FakePatroni : HttpMessageHandler
{
    public const string Identifier = "7412345678901234567";

    public const string History = """[[1,100,"no recovery target specified","2026-01-01T10:00:00+00:00","pg2"]]""";

    public Func<string, string, (int Status, string Body)> Answer { get; set; } = (_, path) => Healthy(path, History);

    public static (int, string) Healthy(string path, string history, string identifier = Identifier) => path switch
    {
        "/patroni" => (200, "{\"state\":\"running\",\"database_system_identifier\":\"" + identifier + "\",\"patroni\":{\"version\":\"4.1.0\",\"scope\":\"orders\"}}"),
        "/history" => (200, history),
        _ => (200, """{"members":[{"name":"pg1","role":"leader","state":"running","timeline":3},{"name":"pg2","role":"replica","state":"streaming","timeline":3,"lag":"unknown"}],"scope":"orders"}"""),
    };

    public PatroniIngestor Ingestor(NpgsqlDataSource postgres) => new(postgres, new PatroniClient(new HttpClient(this), new HttpClient(this)));

    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var (status, body) = Answer(request.RequestUri!.Host, request.RequestUri.AbsolutePath);
        return Task.FromResult(new HttpResponseMessage((HttpStatusCode)status) { Content = new StringContent(body) });
    }

    public static PatroniOptions Options(params string[] addresses) => new(addresses.Select(a => new Uri(a)).ToList(), false);
}

[Collection("live-postgres")]
public sealed class PatroniIngestorTests
{
    private const int ServerId = -128751;
    private const string Name = "patroni-ingest";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task<long> CountAsync(NpgsqlDataSource postgres, string sql)
    {
        await using var command = postgres.CreateCommand(sql);
        return Convert.ToInt64(await command.ExecuteScalarAsync(TestContext.Current.CancellationToken));
    }

    [Theory]
    [InlineData("http://pg1:8008", 1)]
    [InlineData("https://pg1, http://pg2:8008", 2)]
    [InlineData("pg1:8008", null)]
    [InlineData("ftp://pg1", null)]
    [InlineData("http://pg1:8008/patroni", null)]
    [InlineData("http://user@pg1:8008", null)]
    [InlineData("http://pg1:8008?a=1", null)]
    [InlineData("", null)]
    [InlineData("http://a,http://b,http://c,http://d,http://e,http://f", null)]
    public void OnlyOneToFiveBaseAddressesParse(string text, int? count) => Assert.Equal(count, PatroniUrlsSetting.Parse(text)?.Count);

    [Fact]
    public async Task SnapshotsAndHistoryAreStoredOnceAndAnUnknownLagIsNull()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "DARLING_TEST_PG is not set");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var fake = new FakePatroni();
        var ingestor = fake.Ingestor(postgres);
        var options = FakePatroni.Options("http://pg1:8008");

        var cluster = await ingestor.IngestClusterAsync(ServerId, Name, options, FakePatroni.Identifier, ct);

        Assert.Equal(3, cluster.Rows);
        Assert.Equal(1, await CountAsync(postgres, "SELECT COUNT(DISTINCT collection_time) FROM collect.pg_patroni_cluster"));
        Assert.Equal(1, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_patroni_cluster WHERE member_name = 'pg2' AND lag_bytes IS NULL"));

        Assert.Equal(1, (await ingestor.IngestHistoryAsync(ServerId, Name, options, FakePatroni.Identifier, ct)).Rows);
        var again = await ingestor.IngestHistoryAsync(ServerId, Name, options, FakePatroni.Identifier, ct);
        Assert.Equal((0, PatroniIngestor.NothingNewNote), (again.Rows, again.Note));

        fake.Answer = (_, path) => FakePatroni.Healthy(
            path, """[[1,100,"no recovery target specified","2026-01-01T10:00:00+00:00","pg2"],[2,200,"manual","2026-01-02T10:00:00+00:00","pg1"]]""");

        Assert.Equal(1, (await ingestor.IngestHistoryAsync(ServerId, Name, options, FakePatroni.Identifier, ct)).Rows);
        Assert.Equal(2, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_patroni_history"));
    }

    [Fact]
    public async Task AnotherClusterStoresNothingAndItsTextNamesNoHost()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "DARLING_TEST_PG is not set");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var fake = new FakePatroni
        {
            Answer = (host, path) => host == "pg1" ? (503, "") : FakePatroni.Healthy(path, FakePatroni.History, "1111111111111111111"),
        };

        /* The first address is the start of the second. */
        var thrown = await Assert.ThrowsAsync<PatroniSetupException>(() => fake.Ingestor(postgres).IngestClusterAsync(
            ServerId, Name, FakePatroni.Options("http://pg1", "http://pg10:8008"), FakePatroni.Identifier, ct));

        Assert.Equal("address 2 belongs to a different cluster than this server.", thrown.Message);
        Assert.Equal(0, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_patroni_cluster"));
    }

    [Fact]
    public async Task WithNoIdentifierTheSnapshotIsStoredAndNoHistory()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "DARLING_TEST_PG is not set");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var fake = new FakePatroni
        {
            Answer = (_, path) => path == "/patroni"
                ? (200, """{"state":"running","patroni":{"version":"2.1.0","scope":"orders"}}""")
                : FakePatroni.Healthy(path, FakePatroni.History),
        };
        var ingestor = fake.Ingestor(postgres);
        var options = FakePatroni.Options("http://pg1:8008");

        Assert.Equal(3, (await ingestor.IngestClusterAsync(ServerId, Name, options, null, ct)).Rows);
        var history = await ingestor.IngestHistoryAsync(ServerId, Name, options, null, ct);

        Assert.Equal((0, PatroniIngestor.NoIdentifierNote), (history.Rows, history.Note));
        Assert.Equal(0, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_patroni_history"));
    }
}

[Collection("live-postgres")]
public sealed class DarlingMcpPgPatroniToolsLiveTests
{
    private const int ServerId = -128752;
    private const string ServerName = "patroni-read";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, NpgsqlConnection, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "DARLING_TEST_PG is not set");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", ServerId);
        await body(postgres, connection);
    }

    private static Task RunAsync(NpgsqlConnection connection, string status, string? error, string collector = "pg_patroni_cluster") =>
        DarlingMcpTestData.ExecAsync(
            connection, TestContext.Current.CancellationToken,
            @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, error_message)
              VALUES ($1, $2, $3, $7, $4, $5, $6)",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow), status, error, collector);

    private static async Task<JsonElement> ReadAsync(NpgsqlDataSource postgres)
    {
        var json = await DarlingMcpPgPatroniTools.GetPgPatroni(postgres, ServerName, cancellationToken: TestContext.Current.CancellationToken);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    private static async Task SetAddressAsync(NpgsqlDataSource postgres, string urls)
    {
        await using var set = postgres.CreateCommand(
            "INSERT INTO config_monitored_servers (server_id, name, host, patroni_urls) VALUES ($1, 'patroni', 'patroni.example.test', $2)");
        set.Parameters.AddWithValue(ServerId);
        set.Parameters.AddWithValue(urls);
        await set.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static async Task StoreSnapshotAsync(NpgsqlDataSource postgres)
    {
        var ct = TestContext.Current.CancellationToken;
        var ingestor = new FakePatroni().Ingestor(postgres);
        var options = FakePatroni.Options("http://pg1:8008");
        await SetAddressAsync(postgres, "https://pg1:8008");
        await ingestor.IngestClusterAsync(ServerId, ServerName, options, FakePatroni.Identifier, ct);
        await ingestor.IngestHistoryAsync(ServerId, ServerName, options, FakePatroni.Identifier, ct);
    }

    [Fact]
    public Task TheWebReadAnswersTheStoredCluster() => WithStoreAsync(async (postgres, connection) =>
    {
        await StoreSnapshotAsync(postgres);
        await RunAsync(connection, "SUCCESS", null);
        var context = new Microsoft.AspNetCore.Http.DefaultHttpContext { RequestAborted = TestContext.Current.CancellationToken };
        context.Request.QueryString = Microsoft.AspNetCore.Http.QueryString.Create("server_name", ServerName);

        var json = await PerformanceMonitor.Darling.Service.DarlingWebEndpoints.BuildReadDispatch()["get_pg_patroni"](context, postgres, null!);

        Assert.Equal("pg1", JsonDocument.Parse(json).RootElement.GetProperty("leader").GetString());
        Assert.Empty(AlertNotebookTableCatalogTests.TableKeysNotOn("get_pg_patroni", JsonDocument.Parse(json).RootElement.GetProperty("members")[0]));
    });

    [Fact]
    public Task APastTimeAnswersTheClusterOfThatTime() => WithStoreAsync(async (postgres, connection) =>
    {
        var ct = TestContext.Current.CancellationToken;
        await StoreSnapshotAsync(postgres);
        await RunAsync(connection, "ERROR", "Patroni did not answer. address 1: HTTP 503.");
        var past = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddHours(-2));
        foreach (var (kind, member) in new[] { ("cluster", null), ("member", "pg9") })
        {
            await DarlingMcpTestData.ExecAsync(
                connection, ct,
                @"INSERT INTO collect.pg_patroni_cluster (collection_id, collection_time, server_id, server_name, scope, system_identifier, row_kind, paused, member_name, role, state)
                  VALUES ($1, $2, $3, $4, 'orders', $5, $6, FALSE, $7, $8, 'running')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(past), ServerId, ServerName, FakePatroni.Identifier, kind,
                (object?)member ?? DBNull.Value, member is null ? DBNull.Value : "replica");
        }

        /* Timeline 2 has no event time and is stored in time, 3 happened in time, 4 happened after, 5 has no event time and is stored after. */
        foreach (var (timeline, stored, happened) in new (long, DateTime, DateTime?)[]
        {
            (2, past, null), (3, past.AddMinutes(10), past), (4, past, past.AddMinutes(10)), (5, past.AddMinutes(10), null),
        })
        {
            await DarlingMcpTestData.ExecAsync(
                connection, ct,
                @"INSERT INTO collect.pg_patroni_history (collection_id, collection_time, server_id, server_name, system_identifier, timeline, lsn, event_time)
                  VALUES ($1, $2, $3, $4, $5, $6, $6 * 100, $7)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(stored), ServerId, ServerName, FakePatroni.Identifier, timeline,
                happened is { } time ? DarlingMcpTestData.Naive(time) : DBNull.Value);
        }

        async Task<JsonElement> AtAsync(DateTime? at)
        {
            var context = new Microsoft.AspNetCore.Http.DefaultHttpContext { RequestAborted = ct };
            var query = Microsoft.AspNetCore.Http.QueryString.Create("server_name", ServerName);
            context.Request.QueryString = at is { } time ? query.Add("as_of", time.ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture)) : query;
            var json = await PerformanceMonitor.Darling.Service.DarlingWebEndpoints.BuildReadDispatch()["get_pg_patroni"](context, postgres, null!);
            return JsonDocument.Parse(json).RootElement.Clone();
        }

        var old = await AtAsync(past.AddMinutes(1));
        Assert.Equal("pg9", Assert.Single(old.GetProperty("members").EnumerateArray()).GetProperty("name").GetString());
        Assert.Equal(JsonValueKind.Null, old.GetProperty("leader").ValueKind);
        Assert.Equal([3L, 2L, 1L], old.GetProperty("promotions").EnumerateArray().Select(p => p.GetProperty("timeline").GetInt64()));
        Assert.False(old.GetProperty("stale").GetBoolean());
        Assert.False(old.TryGetProperty("last_error", out var error) && error.ValueKind != JsonValueKind.Null);

        Assert.True((await AtAsync(past.AddMinutes(30))).GetProperty("stale").GetBoolean());
        Assert.Equal("unavailable", (await AtAsync(past.AddMinutes(-1))).GetProperty("status").GetString());
        Assert.Equal("pg1", (await AtAsync(null)).GetProperty("leader").GetString());
    });

    [Fact]
    public Task AStoredSnapshotAnswersAndTurnsStale() => WithStoreAsync(async (postgres, connection) =>
    {
        await StoreSnapshotAsync(postgres);
        await RunAsync(connection, "SUCCESS", null);

        var fresh = await ReadAsync(postgres);

        Assert.Equal("orders", fresh.GetProperty("scope").GetString());
        Assert.Equal("pg1", fresh.GetProperty("leader").GetString());
        Assert.Equal(2, fresh.GetProperty("members").GetArrayLength());
        Assert.Equal("pg2", fresh.GetProperty("promotions")[0].GetProperty("new_leader").GetString());
        Assert.False(fresh.GetProperty("stale").GetBoolean());

        await DarlingMcpTestData.ExecAsync(
            connection, TestContext.Current.CancellationToken,
            "UPDATE collect.pg_patroni_cluster SET collection_time = collection_time - INTERVAL '6 minutes' WHERE server_id = $1", ServerId);
        await RunAsync(connection, "ERROR", "Patroni did not answer. address 1: HTTP 503.");

        var old = await ReadAsync(postgres);

        Assert.True(old.GetProperty("stale").GetBoolean());
        Assert.Equal("Patroni did not answer. address 1: HTTP 503.", old.GetProperty("last_error").GetString());
        Assert.Equal(2, old.GetProperty("members").GetArrayLength());
    });

    [Fact]
    public Task ARemovedAddressHidesTheStoredCluster() => WithStoreAsync(async (postgres, connection) =>
    {
        await StoreSnapshotAsync(postgres);
        await RunAsync(connection, "SUCCESS", null);
        await DarlingMcpTestData.ExecAsync(
            connection, TestContext.Current.CancellationToken,
            "UPDATE config_monitored_servers SET patroni_urls = NULL WHERE server_id = $1", ServerId);

        var answer = await ReadAsync(postgres);

        Assert.Equal("not_collected", answer.GetProperty("status").GetString());
        Assert.False(answer.TryGetProperty("members", out _));
    });

    [Fact]
    public Task ARebuiltClusterShowsNoPromotionOfTheOldOne() => WithStoreAsync(async (postgres, _) =>
    {
        await StoreSnapshotAsync(postgres);
        const string rebuilt = "7999999999999999999";
        var fake = new FakePatroni { Answer = (_, path) => FakePatroni.Healthy(path, "[]", rebuilt) };
        await Task.Delay(50, TestContext.Current.CancellationToken);
        await fake.Ingestor(postgres).IngestClusterAsync(
            ServerId, ServerName, FakePatroni.Options("http://pg1:8008"), rebuilt, TestContext.Current.CancellationToken);

        Assert.Equal(0, (await ReadAsync(postgres)).GetProperty("promotions").GetArrayLength());
    });

    /// <summary>Replaces the server's stored timelines with 1 to <paramref name="count"/>.</summary>
    internal static async Task StoreTimelinesAsync(NpgsqlConnection connection, int serverId, int count)
    {
        var ct = TestContext.Current.CancellationToken;
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_patroni_history WHERE server_id = $1", serverId);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.pg_patroni_history (collection_id, collection_time, server_id, server_name, system_identifier, timeline, lsn)
              SELECT 700 + n, now() AT TIME ZONE 'UTC', $1, 'patroni', $2, n, n * 100 FROM generate_series(1, $3) AS n",
            serverId, FakePatroni.Identifier, count);
    }

    [Fact]
    public Task APromotionPastTheLimitIsSaid() => WithStoreAsync(async (postgres, connection) =>
    {
        await StoreSnapshotAsync(postgres);
        foreach (var (stored, truncated) in new[] { (4, true), (3, false) })
        {
            await StoreTimelinesAsync(connection, ServerId, stored);
            using var answer = JsonDocument.Parse(await DarlingMcpPgPatroniTools.GetPgPatroni(postgres, ServerName, 3, cancellationToken: TestContext.Current.CancellationToken));

            Assert.Equal(3, answer.RootElement.GetProperty("promotions").GetArrayLength());
            Assert.Equal(stored, answer.RootElement.GetProperty("promotions")[0].GetProperty("timeline").GetInt64());
            Assert.Equal(truncated, answer.RootElement.GetProperty("promotions_truncated").GetBoolean());
        }
    });

    /// <summary>#13660: a run only explains the snapshot, so an unreadable log keeps the members, and with no snapshot the reason is not known.</summary>
    [Fact]
    public Task AnUnreadableRunLog_KeepsTheMembers_AndWithNoSnapshotClaimsNoReason() => WithStoreAsync(async (postgres, connection) =>
    {
        var ct = TestContext.Current.CancellationToken;
        await SetAddressAsync(postgres, "https://pg1:8008");
        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE collection_log RENAME COLUMN error_message TO error_gone");

        var none = await ReadAsync(postgres);
        Assert.Equal("unavailable", none.GetProperty("status").GetString());
        Assert.DoesNotContain("nothing is collected", none.GetProperty("message").GetString()!, StringComparison.Ordinal);

        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
        await StoreSnapshotAsync(postgres);
        var answer = await ReadAsync(postgres);
        Assert.NotEqual(0, answer.GetProperty("members").GetArrayLength());
        Assert.True(answer.GetProperty("last_error_read_failed").GetBoolean());
        Assert.True(answer.GetProperty("history_error_read_failed").GetBoolean());
        Assert.False(answer.GetProperty("promotions_read_failed").GetBoolean());

        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE pg_patroni_history RENAME COLUMN reason TO reason_gone");
        var noHistory = await ReadAsync(postgres);
        Assert.NotEqual(0, noHistory.GetProperty("members").GetArrayLength());
        Assert.True(noHistory.GetProperty("promotions_read_failed").GetBoolean());
    });

    [Fact]
    public Task AFailedHistoryReadIsReportedBesideAHealthyCluster() => WithStoreAsync(async (postgres, connection) =>
    {
        await StoreSnapshotAsync(postgres);
        await RunAsync(connection, "SUCCESS", null);
        await RunAsync(connection, "ERROR", "address 1: HTTP 500.", "pg_patroni_history");

        var answer = await ReadAsync(postgres);

        Assert.Equal(JsonValueKind.Null, answer.GetProperty("last_error").ValueKind);
        Assert.Contains("HTTP 500", answer.GetProperty("history_error").GetString()!, StringComparison.Ordinal);
    });

    [Theory]
    [InlineData(null, null, "not_collected", "set patroni_urls")]
    [InlineData(null, null, "unavailable", "are set and nothing is collected yet", "https://pg1:8008")]
    [InlineData("PERMISSIONS", "address 1 is not a Patroni address. The default port is 8008.", "precondition", "is not a Patroni address")]
    [InlineData("ERROR", "Patroni did not answer. address 1: refused.", "unavailable", "address 1: refused")]
    public Task WithNoSnapshotTheAnswerSaysWhy(string? run, string? error, string status, string text, string? urls = null) => WithStoreAsync(async (postgres, connection) =>
    {
        /* A run row implies the address the collector read. */
        if (urls is not null || run is not null)
        {
            await SetAddressAsync(postgres, urls ?? "https://pg1:8008");
        }

        if (run is not null)
        {
            await RunAsync(connection, run, error);
        }

        var answer = await ReadAsync(postgres);

        Assert.Equal(status, answer.GetProperty("status").GetString());
        Assert.Contains(text, answer.GetProperty("message").GetString()!, StringComparison.Ordinal);
    });
}
