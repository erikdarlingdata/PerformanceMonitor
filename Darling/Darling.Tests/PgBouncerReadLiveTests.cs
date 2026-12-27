/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary><c>get_pg_bouncer</c> over seeded PgBouncer rows (#12844).</summary>
[Collection("live-postgres")]
public sealed class DarlingMcpPgBouncerToolsLiveTests
{
    private const int ServerId = -128441;
    private const string ServerName = "pgbouncer-read";
    private const string A = "a:6432";
    private const string B = "b:6432";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task WithStoreAsync(string? addresses, Func<NpgsqlDataSource, NpgsqlConnection, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "DARLING_TEST_PG is not set");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(
            connection, ct, "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", ServerId, ServerName);
        if (addresses is not null)
        {
            await DarlingMcpTestData.ExecAsync(
                connection, ct, "UPDATE config.config_monitored_servers SET pgbouncer_addresses = $2 WHERE server_id = $1", ServerId, addresses);
        }

        await body(postgres, connection);
    }

    private static Task TotalAsync(NpgsqlConnection c, DateTime at, string address, string status = "ok", string? message = null) =>
        DarlingMcpTestData.ExecAsync(
            c, TestContext.Current.CancellationToken,
            @"INSERT INTO collect.pg_pgbouncer_pools (collection_id, collection_time, server_id, server_name, pgbouncer_address, is_total, console_status, console_message)
              VALUES ($1, $2, $3, $4, $5, TRUE, $6, $7)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, address, status, (object?)message ?? DBNull.Value);

    private static Task PoolAsync(NpgsqlConnection c, DateTime at, string address, string database, long active, long waiting) =>
        DarlingMcpTestData.ExecAsync(
            c, TestContext.Current.CancellationToken,
            @"INSERT INTO collect.pg_pgbouncer_pools (collection_id, collection_time, server_id, server_name, pgbouncer_address, is_total, database_name, username, clients_active, clients_waiting, max_wait_us, backend_host, backend_port)
              VALUES ($1, $2, $3, $4, $5, FALSE, $6, 'app', $7, $8, $8 * 1500, 'db', 5432)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, address, database, active, waiting);

    /* Queries are the number given; the other totals follow from it, so a rate or an average is easy to check. */
    private static Task StatsAsync(NpgsqlConnection c, DateTime at, string address, string database, long queries) =>
        DarlingMcpTestData.ExecAsync(
            c, TestContext.Current.CancellationToken,
            @"INSERT INTO collect.pg_pgbouncer_stats (collection_id, collection_time, server_id, server_name, pgbouncer_address, database_name, transactions, queries, server_assignments, received_bytes, sent_bytes, transaction_time_us, query_time_us, wait_time_us, client_logins)
              VALUES ($1, $2, $3, $4, $5, $6, $7 / 10, $7, 0, $7 * 2, $7 * 3, $7 * 1000, $7 * 2000, $7 * 100, $7 / 100)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, address, database, queries);

    private static Task ClientAsync(NpgsqlConnection c, DateTime at, string application, long clients) =>
        DarlingMcpTestData.ExecAsync(
            c, TestContext.Current.CancellationToken,
            @"INSERT INTO collect.pg_pgbouncer_clients (collection_id, collection_time, server_id, server_name, pgbouncer_address, is_other, application_name, clients, groups_total)
              VALUES ($1, $2, $3, $4, $5, FALSE, $6, $7, 3)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, A, application, clients);

    private static async Task<JsonElement> ReadAsync(NpgsqlDataSource postgres, int limit = 25, string? asOf = null)
    {
        var json = await DarlingMcpPgBouncerTools.GetPgBouncer(
            postgres, ServerName, hours_back: 1, limit: limit, as_of: asOf, cancellationToken: TestContext.Current.CancellationToken);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    private static string[] Each(JsonElement answer, string list, string field) =>
        answer.GetProperty(list).EnumerateArray().Select(e => e.GetProperty(field).ToString()).ToArray();

    /// <summary>#13660: the newest run only names the last error, so its failure leaves the pools.</summary>
    [Fact]
    public Task AnUnreadableRunLog_KeepsThePools_AndSaysTheLastErrorIsNotKnown() => WithStoreAsync(A, async (postgres, c) =>
    {
        var at = DateTime.UtcNow.AddMinutes(-2);
        await TotalAsync(c, at, A);
        await PoolAsync(c, at, A, "one", 1, 2);
        Assert.False((await ReadAsync(postgres)).GetProperty("last_error_read_failed").GetBoolean());

        await DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken, "ALTER TABLE collection_log RENAME COLUMN error_message TO error_gone");
        var answer = await ReadAsync(postgres);

        Assert.Equal(new[] { "one" }, Each(answer, "pools", "database"));
        Assert.True(answer.GetProperty("last_error_read_failed").GetBoolean());
        Assert.Equal(JsonValueKind.Null, answer.GetProperty("last_error").ValueKind);
    });

    [Fact]
    public Task TheWebReadAnswersTheStoredPools() => WithStoreAsync(A, async (postgres, c) =>
    {
        var at = DateTime.UtcNow.AddMinutes(-2);
        await TotalAsync(c, at, A);
        await PoolAsync(c, at, A, "one", 1, 2);
        await PoolAsync(c, at, A, "two", 5, 0);
        var context = new Microsoft.AspNetCore.Http.DefaultHttpContext { RequestAborted = TestContext.Current.CancellationToken };
        context.Request.QueryString = Microsoft.AspNetCore.Http.QueryString.Create("server_name", ServerName);

        var json = await PerformanceMonitor.Darling.Service.DarlingWebEndpoints.BuildReadDispatch()["get_pg_bouncer"](context, postgres, null!);

        Assert.Equal(new[] { "one", "two" }, Each(JsonDocument.Parse(json).RootElement, "pools", "database"));
        Assert.Equal(new[] { "app", "app" }, Each(JsonDocument.Parse(json).RootElement, "pools", "user_name"));

        var masked = PerformanceMonitor.Common.McpDataDetailMasker.ForAnswer(PerformanceMonitor.Common.McpDataDetail.MetadataOnly).Answer(json);
        Assert.DoesNotContain("app", Each(JsonDocument.Parse(masked).RootElement, "pools", "user_name"));

        /* Last, because it skips the test on a machine without Node. */
        Assert.Empty(AlertNotebookTableCatalogTests.TableKeysNotOn("get_pg_bouncer", JsonDocument.Parse(json).RootElement.GetProperty("pools")[0]));
    });

    /// <summary>#13399: the row that sums the rest comes last although it is the largest, and a row limit still keeps it.</summary>
    [Fact]
    public Task TheRowOfAllOtherClientGroupsComesLast() => WithStoreAsync(A, async (postgres, c) =>
    {
        var at = DateTime.UtcNow.AddMinutes(-2);
        await TotalAsync(c, at, A);
        await ClientAsync(c, at, "small", 1);
        await ClientAsync(c, at, "large", 5);
        await ClientAsync(c, at, "rest", 50);
        await DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken,
            "UPDATE collect.pg_pgbouncer_clients SET is_other = TRUE WHERE server_id = $1 AND application_name = 'rest'", ServerId);

        async Task<long[]> CountsAsync(int limit) =>
            (await DarlingPgBouncerReader.GetClientsAsync(
                postgres, ServerId, at.AddMinutes(-30), at.AddMinutes(1), limit, TestContext.Current.CancellationToken)).Rows.Select(r => r.Clients).ToArray();

        Assert.Equal(new long[] { 5, 1, 50 }, await CountsAsync(25));
        Assert.Equal(new long[] { 5, 50 }, await CountsAsync(2));
    });

    [Fact]
    public Task TheAnswerHoldsConsolesWaitingPoolsTrafficAndClientsInOrderAndCut() => WithStoreAsync(A, async (postgres, c) =>
    {
        var second = DateTime.UtcNow.AddMinutes(-2);
        var first = second.AddMinutes(-1);
        foreach (var at in new[] { first, second })
        {
            await TotalAsync(c, at, A);
            await TotalAsync(c, at, B);
        }

        await PoolAsync(c, first, A, "one", 1, 7);
        await PoolAsync(c, second, A, "three", 1, 0);
        await PoolAsync(c, second, A, "two", 5, 0);
        await PoolAsync(c, second, A, "one", 1, 2);
        await PoolAsync(c, second, B, "one", 0, 1);
        await StatsAsync(c, first, A, "one", 100);
        await StatsAsync(c, second, A, "one", 700);
        await StatsAsync(c, first, A, "two", 0);
        await StatsAsync(c, second, A, "two", 60);
        await StatsAsync(c, first, B, "one", 0);
        await StatsAsync(c, second, B, "one", 300);
        await ClientAsync(c, first, "old", 99);
        await ClientAsync(c, second, "small", 1);
        await ClientAsync(c, second, "big", 9);
        await ClientAsync(c, second, "mid", 4);

        var answer = await ReadAsync(postgres, limit: 2);

        Assert.False(answer.GetProperty("stale").GetBoolean());
        Assert.Equal(new[] { "9", "1" }, Each(answer, "consoles", "clients"));
        Assert.Equal(new[] { "7", "3" }, Each(answer, "waiting", "clients_waiting"));
        Assert.Equal(new[] { A, B }, Each(answer, "pools", "address"));
        Assert.Equal(new[] { "2", "1" }, Each(answer, "pools", "clients_waiting"));
        Assert.Equal(4, answer.GetProperty("pools_total").GetInt32());
        Assert.Equal("db:5432", answer.GetProperty("pools")[0].GetProperty("backend").GetString());
        Assert.Equal(3.0, answer.GetProperty("pools")[0].GetProperty("max_wait_ms").GetDouble());

        var traffic = answer.GetProperty("traffic");
        Assert.Equal(2, traffic.GetArrayLength());
        Assert.Equal(3, answer.GetProperty("traffic_total").GetInt64());
        Assert.Equal(3, answer.GetProperty("clients_total").GetInt64());
        Assert.Equal(new[] { A, B }, Each(answer, "traffic", "address"));
        var busiest = traffic[0];
        Assert.Equal(10.0, busiest.GetProperty("queries_per_second").GetDouble());
        Assert.Equal(1.0, busiest.GetProperty("transactions_per_second").GetDouble());
        Assert.Equal(2.0, busiest.GetProperty("avg_query_ms").GetDouble());
        Assert.Equal(10.0, busiest.GetProperty("avg_transaction_ms").GetDouble());
        Assert.Equal(1.0, busiest.GetProperty("avg_wait_ms").GetDouble());
        Assert.Equal(1200, busiest.GetProperty("received_bytes").GetInt64());

        Assert.Equal(3, answer.GetProperty("groups_total").GetInt64());
        Assert.Equal(new[] { "big", "mid" }, Each(answer, "clients", "application"));
    });

    [Fact]
    public Task ATotalThatWentDownIsARestartAndCountsAsNothing() => WithStoreAsync(A, async (postgres, c) =>
    {
        var last = DateTime.UtcNow.AddMinutes(-1);
        await TotalAsync(c, last, A);
        await StatsAsync(c, last.AddMinutes(-2), A, "one", 1000);
        await StatsAsync(c, last.AddMinutes(-1), A, "one", 1600);
        await StatsAsync(c, last, A, "one", 50);
        await StatsAsync(c, last, A, "single", 500);

        var traffic = (await ReadAsync(postgres)).GetProperty("traffic");

        Assert.Equal(10.0, traffic[0].GetProperty("queries_per_second").GetDouble());
        Assert.Equal(1200, traffic[0].GetProperty("received_bytes").GetInt64());
        Assert.Equal("single", traffic[1].GetProperty("database").GetString());
        Assert.Equal(JsonValueKind.Null, traffic[1].GetProperty("queries_per_second").ValueKind);
    });

    [Fact]
    public Task AWindowThatEndsInThePastAnswersFromThatWindow() => WithStoreAsync(A, async (postgres, c) =>
    {
        var now = DateTime.UtcNow;
        var then = now.AddHours(-3).AddMinutes(-1);
        await TotalAsync(c, then, A);
        await PoolAsync(c, then, A, "one", 0, 1);
        await TotalAsync(c, now.AddMinutes(-1), A);
        await PoolAsync(c, now.AddMinutes(-1), A, "one", 0, 9);

        var answer = await ReadAsync(postgres, asOf: now.AddHours(-3).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture));

        Assert.False(answer.GetProperty("stale").GetBoolean());
        Assert.Equal(new[] { "1" }, Each(answer, "pools", "clients_waiting"));
        Assert.Equal(new[] { "1" }, Each(answer, "waiting", "clients_waiting"));
    });

    [Theory]
    [InlineData("refused_login", "precondition")]
    [InlineData("unreachable", "unavailable")]
    public Task AFailedNewestRunKeepsTheWindowsDataAndSaysWhy(string failed, string status) => WithStoreAsync(A, async (postgres, c) =>
    {
        var now = DateTime.UtcNow;
        await TotalAsync(c, now.AddMinutes(-3), A);
        await PoolAsync(c, now.AddMinutes(-3), A, "one", 1, 4);
        await StatsAsync(c, now.AddMinutes(-4), A, "one", 0);
        await StatsAsync(c, now.AddMinutes(-3), A, "one", 600);
        await TotalAsync(c, now.AddMinutes(-1), A, failed, "said so");

        var answer = await ReadAsync(postgres);

        Assert.Equal(status, answer.GetProperty("newest_failure").GetProperty("status").GetString());
        Assert.Contains("said so", answer.GetProperty("newest_failure").GetProperty("message").GetString()!, StringComparison.Ordinal);
        Assert.Equal(new[] { "4" }, Each(answer, "pools", "clients_waiting"));
        Assert.Equal(new[] { "4" }, Each(answer, "waiting", "clients_waiting"));
        Assert.Equal(new[] { "one" }, Each(answer, "traffic", "database"));
        Assert.Equal(new[] { failed }, Each(answer, "consoles", "status"));
    });

    [Fact]
    public Task AClientsRunWithNoClientReplacesTheOlderList() => WithStoreAsync(A, async (postgres, c) =>
    {
        var now = DateTime.UtcNow;
        await TotalAsync(c, now.AddMinutes(-1), A);
        await ClientAsync(c, now.AddMinutes(-20), "gone", 9);

        var before = await ReadAsync(postgres);
        await ClientAsync(c, now.AddMinutes(-10), "", 0);
        var after = await ReadAsync(postgres);

        Assert.Equal(new[] { "gone" }, Each(before, "clients", "application"));
        Assert.Empty(Each(after, "clients", "application"));
        var times = new[] { before, after }.Select(a => a.GetProperty("clients_collected_at").GetDateTimeOffset().UtcDateTime).ToArray();
        Assert.Equal(10, (times[1] - times[0]).TotalMinutes, 0.1);
        Assert.False(after.GetProperty("clients_truncated").GetBoolean());

        await DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken, "UPDATE collect.pg_pgbouncer_clients SET rows_cut = TRUE WHERE clients = $1", 0L);

        Assert.True((await ReadAsync(postgres)).GetProperty("clients_truncated").GetBoolean());
    });

    [Fact]
    public Task AnAddressWhoseProcessesShareAPortHasNoTraffic() => WithStoreAsync(A, async (postgres, c) =>
    {
        var last = DateTime.UtcNow.AddMinutes(-1);
        foreach (var address in new[] { A, B })
        {
            await TotalAsync(c, last, address);
            await StatsAsync(c, last.AddMinutes(-1), address, "one", 0);
            await StatsAsync(c, last, address, "one", 600);
        }

        await DarlingMcpTestData.ExecAsync(
            c, TestContext.Current.CancellationToken, "UPDATE collect.pg_pgbouncer_pools SET so_reuseport = TRUE WHERE pgbouncer_address = $1", A);

        var answer = await ReadAsync(postgres);

        Assert.Equal(new[] { B }, Each(answer, "traffic", "address"));
        Assert.Equal(new[] { A }, answer.GetProperty("traffic_omitted").GetProperty("addresses").EnumerateArray().Select(e => e.GetString()));
        Assert.Contains("so_reuseport", answer.GetProperty("traffic_omitted").GetProperty("message").GetString()!, StringComparison.Ordinal);
        Assert.Equal(new[] { A }, answer.GetProperty("one_process_only").GetProperty("addresses").EnumerateArray().Select(e => e.GetString()));
    });

    [Fact]
    public Task AnAddressNoLongerSetIsNotListedAndSharesNoPort() => WithStoreAsync(A, async (postgres, c) =>
    {
        var last = DateTime.UtcNow.AddMinutes(-1);
        await TotalAsync(c, last.AddMinutes(-10), A);
        await TotalAsync(c, last.AddMinutes(-10), B);
        await TotalAsync(c, last, A, "unreachable");
        await DarlingMcpTestData.ExecAsync(
            c, TestContext.Current.CancellationToken, "UPDATE collect.pg_pgbouncer_pools SET so_reuseport = TRUE WHERE pgbouncer_address = $1", B);

        var consoles = await DarlingPgBouncerReader.GetConsolesAsync(
            postgres, ServerId, last.AddHours(-1), last.AddMinutes(1), TestContext.Current.CancellationToken);

        Assert.Equal((A, "unreachable"), Assert.Single(consoles.Select(r => (r.Address, r.Status))));
        Assert.Null(DarlingPgBouncerReader.SharedPorts(consoles));
    });

    [Theory]
    [InlineData(null, null, null, "not_collected", "Set pgBouncer in")]
    [InlineData(A, null, null, "unavailable", "address 1: said so")]
    [InlineData(A, "refused_login", "refused_login", "precondition", "stats_users")]
    [InlineData(A, "no_console", "no_console", "precondition", "not PgBouncer's admin console")]
    [InlineData(A, "unreachable", "unreachable", "unavailable", "did not answer")]
    [InlineData(A, "ok", "refused_login", null, null)]
    public Task TheStatusWordSaysWhyThereIsNoData(string? addresses, string? first, string? second, string? status, string? text) =>
        WithStoreAsync(addresses, async (postgres, c) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-1);
            if (first is not null)
            {
                await TotalAsync(c, at, A, first);
                await TotalAsync(c, at, B, second!);
            }
            else if (addresses is not null)
            {
                await DarlingMcpTestData.ExecAsync(
                    c, TestContext.Current.CancellationToken,
                    @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, error_message)
                      VALUES ($1, $2, $3, 'pg_pgbouncer_pools', $4, 'ERROR', 'address 1: said so')",
                    CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(at));
            }

            var answer = await ReadAsync(postgres);

            if (status is null)
            {
                Assert.Equal(2, answer.GetProperty("consoles").GetArrayLength());
                return;
            }

            Assert.Equal(status, answer.GetProperty("status").GetString());
            Assert.Contains(text!, answer.GetProperty("message").GetString()!, StringComparison.Ordinal);
        });
}
