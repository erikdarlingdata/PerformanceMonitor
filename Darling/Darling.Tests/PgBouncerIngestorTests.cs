/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>The PgBouncer collectors' store writes, from a fake console over a scratch store (#12844).</summary>
[Collection("live-postgres")]
public sealed class PgBouncerIngestorTests
{
    private const int ServerId = -128441;
    private const string Name = "pgbouncer-ingest";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>A console with the columns of PgBouncer 1.12, which has no server-assignment or client-login totals.</summary>
    private static FakePgBouncer Console(params string?[][] clients)
    {
        var server = new FakePgBouncer();
        server.Replies["SHOW CONFIG"] = FakePgBouncer.Table(
            ["key", "value"], ["default_pool_size", "20"], ["max_client_conn", "100"], ["query_wait_timeout", "120"]);
        server.Replies["SHOW DATABASES"] = FakePgBouncer.Table(
            ["name", "host", "port", "pool_size", "paused"], ["app", "db-backend", "5432", "20", "0"]);
        server.Replies["SHOW POOLS"] = FakePgBouncer.Table(
            ["database", "user", "cl_active", "cl_waiting", "sv_active", "maxwait", "maxwait_us", "pool_mode"],
            ["app", "web", "4", "2", "3", "12", "345678", "transaction"],
            ["pgbouncer", "pgbouncer", "1", "0", "0", "0", "0", "statement"]);
        server.Replies["SHOW STATS"] = FakePgBouncer.Table(
            ["database", "total_xact_count", "total_query_count", "total_wait_time"],
            ["app", "1000", "5000", "77"],
            ["pgbouncer", "9", "9", "9"]);
        server.Replies["SHOW CLIENTS"] = FakePgBouncer.Table(
            ["type", "user", "database", "state", "addr", "application_name", "wait", "wait_us"], clients);
        return server.Start();
    }

    private static FakePgBouncer Refusing() =>
        new FakePgBouncer { StartupError = ("28P01", "password authentication failed") }.Start();

    private static async Task<long> CountAsync(NpgsqlDataSource postgres, string sql)
    {
        await using var command = postgres.CreateCommand(sql);
        return Convert.ToInt64(await command.ExecuteScalarAsync(Ct));
    }

    private static async Task<(ScratchPostgres Scratch, NpgsqlDataSource Postgres)> StoreAsync()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "DARLING_TEST_PG is not set");
        var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, Ct);
        return (scratch, NpgsqlDataSource.Create(scratch.ConnectionString));
    }

    [Fact]
    public async Task TwoAddressesShareOneTimeAndTheWaitIsTheSumOfItsTwoParts()
    {
        var (scratch, postgres) = await StoreAsync();
        await using var _ = scratch;
        await using var __ = postgres;
        using var first = Console();
        using var second = Console();
        /* PgBouncer gives no host for a database it reaches over a Unix socket. */
        second.Replies["SHOW DATABASES"] = FakePgBouncer.Table(
            ["name", "host", "port", "pool_size", "paused"], ["app", null, "5432", "20", "0"]);

        var outcome = await new PgBouncerIngestor(postgres).IngestPoolsAsync(
            ServerId, Name, [PgBouncerConsoleTests.Options(first), PgBouncerConsoleTests.Options(second)], Ct);

        Assert.Equal((4, (string?)null), (outcome.Rows, outcome.Note));
        Assert.Equal(1, await CountAsync(postgres, "SELECT COUNT(DISTINCT collection_time) FROM collect.pg_pgbouncer_pools"));
        Assert.Equal(2, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_pools WHERE max_wait_us = 12345678 AND pool_size = 20 AND servers_idle IS NULL"));
        Assert.Equal(1, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_pools WHERE backend_host = 'db-backend'"));
        Assert.Equal(1, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_pools WHERE NOT is_total AND backend_host IS NULL AND backend_port = 5432"));
        Assert.Equal(2, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_pools WHERE is_total AND console_status = 'ok' AND default_pool_size = 20"));
        Assert.Equal(0, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_pools WHERE database_name = 'pgbouncer'"));
    }

    [Fact]
    public async Task StatsAreRawTotalsEveryRunAndAMissingColumnIsNull()
    {
        var (scratch, postgres) = await StoreAsync();
        await using var _ = scratch;
        await using var __ = postgres;
        using var server = Console();
        var ingestor = new PgBouncerIngestor(postgres);

        await ingestor.IngestStatsAsync(ServerId, Name, [PgBouncerConsoleTests.Options(server)], Ct);
        await ingestor.IngestStatsAsync(ServerId, Name, [PgBouncerConsoleTests.Options(server)], Ct);

        Assert.Equal(2, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_stats"));
        Assert.Equal(2, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_stats WHERE transactions = 1000 AND wait_time_us = 77 AND server_assignments IS NULL AND client_logins IS NULL"));
    }

    [Fact]
    public async Task ARefusedAddressKeepsTheOthersRowsAndAllRefusedIsAPermissionsFault()
    {
        var (scratch, postgres) = await StoreAsync();
        await using var _ = scratch;
        await using var __ = postgres;
        using var working = Console();
        using var refusing = Refusing();
        var ingestor = new PgBouncerIngestor(postgres);
        var bad = PgBouncerConsoleTests.Options(refusing);

        var outcome = await ingestor.IngestPoolsAsync(ServerId, Name, [PgBouncerConsoleTests.Options(working), bad], Ct);

        Assert.Equal(3, outcome.Rows);
        Assert.StartsWith("1 of 2 PgBouncer addresses failed. address 2: ", outcome.Note, StringComparison.Ordinal);

        var thrown = await Assert.ThrowsAsync<PgBouncerLoginException>(() => ingestor.IngestPoolsAsync(ServerId, Name, [bad], Ct));

        Assert.Equal(2, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_pools WHERE is_total AND console_status = 'refused_login' AND default_pool_size IS NULL"));
        await using var command = postgres.CreateCommand("SELECT string_agg(console_message, ' ') FROM collect.pg_pgbouncer_pools");
        var stored = (string)(await command.ExecuteScalarAsync(Ct))!;
        foreach (var text in new[] { stored, thrown.Message, outcome.Note! })
        {
            Assert.DoesNotContain("127.0.0.1", text, StringComparison.Ordinal);
            Assert.DoesNotContain("s3cret", text, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task TheClientCapKeepsEveryClientInTheSum()
    {
        var (scratch, postgres) = await StoreAsync();
        await using var _ = scratch;
        await using var __ = postgres;
        using var server = Console(Enumerable.Range(0, 60)
            .Select(i => new string?[] { "C", "web", "app", "active", "10.0.0.1", "app-" + i, "0", "5" })
            .Append(["C", "stats", "pgbouncer", "active", "10.0.0.9", "psql", "0", "0"])
            .ToArray());

        await new PgBouncerIngestor(postgres).IngestClientsAsync(ServerId, Name, [PgBouncerConsoleTests.Options(server)], Ct);

        Assert.Equal(51, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_clients"));
        Assert.Equal(60, await CountAsync(postgres, "SELECT SUM(clients) FROM collect.pg_pgbouncer_clients"));
        Assert.Equal(1, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_clients WHERE is_other AND clients = 10 AND groups_total = 60 AND max_wait_us IS NULL"));
    }

    [Fact]
    public async Task OnlyAClientThatWaitsForAServerHasAWait()
    {
        var (scratch, postgres) = await StoreAsync();
        await using var _ = scratch;
        await using var __ = postgres;
        using var server = Console(
            Enumerable.Range(0, 50).SelectMany(i => Enumerable.Repeat(new string?[] { "C", "web", "app", "active", "10.0.0.1", "app-" + i, "20", "0" }, 3))
                .Append(["C", "web", "app", "waiting", "10.0.0.1", "queued", "2", "5"])
                .Append(["C", "web", "app", "waiting", "10.0.0.1", "queued", "1", "0"])
                .Append(["C", "web", "app", "waiting", "10.0.0.1", "queued", "1", "0"])
                .Append(["C", "web", "app", "waiting", "10.0.0.1", "queued", "1", "0"])
                .Append(["C", "web", "app", "waiting_cancel_req", "10.0.0.1", "cancel", "3", "0"])
                .Append(["C", "web", "app", "active_cancel_req", "10.0.0.1", "cancel", "30", "0"])
                .ToArray());

        await new PgBouncerIngestor(postgres).IngestClientsAsync(ServerId, Name, [PgBouncerConsoleTests.Options(server)], Ct);

        Assert.Equal(0, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_clients WHERE state = 'active' AND max_wait_us IS NOT NULL"));
        Assert.Equal(1, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_clients WHERE state = 'waiting' AND clients = 4 AND max_wait_us = 2000005"));
        /* The rest holds running clients and one waiting cancel request, and only that one waits. */
        Assert.Equal(1, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_clients WHERE is_other AND max_wait_us = 3000000"));
    }

    [Fact]
    public async Task AnAddressWithNoClientStoresThatItWasRead()
    {
        var (scratch, postgres) = await StoreAsync();
        await using var _ = scratch;
        await using var __ = postgres;
        using var server = Console(["C", "stats", "pgbouncer", "active", "10.0.0.9", "psql", "0", "0"]);

        await new PgBouncerIngestor(postgres).IngestClientsAsync(ServerId, Name, [PgBouncerConsoleTests.Options(server)], Ct);

        Assert.Equal(1, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_clients WHERE clients = 0 AND groups_total = 0 AND NOT rows_cut"));
    }

    [Fact]
    public async Task AClientListOverTheRowCapIsStoredAsCut()
    {
        var (scratch, postgres) = await StoreAsync();
        await using var _ = scratch;
        await using var __ = postgres;
        using var server = Console(Enumerable.Repeat(new string?[] { "C", "web", "app", "active", "10.0.0.1", "app", "0", "5" }, 50_001).ToArray());

        await new PgBouncerIngestor(postgres).IngestClientsAsync(ServerId, Name, [PgBouncerConsoleTests.Options(server)], Ct);

        Assert.Equal(1, await CountAsync(postgres, "SELECT COUNT(*) FROM collect.pg_pgbouncer_clients WHERE clients = 50000 AND rows_cut"));
    }

    [Theory]
    [InlineData("1", 1)]
    [InlineData("0", 0)]
    public async Task ThePortSharingSettingIsStored(string value, long shared)
    {
        var (scratch, postgres) = await StoreAsync();
        await using var _ = scratch;
        await using var __ = postgres;
        using var server = Console();
        server.Replies["SHOW CONFIG"] = FakePgBouncer.Table(["key", "value"], ["default_pool_size", "20"], ["so_reuseport", value]);

        await new PgBouncerIngestor(postgres).IngestPoolsAsync(ServerId, Name, [PgBouncerConsoleTests.Options(server)], Ct);

        Assert.Equal(shared, await CountAsync(postgres, "SELECT so_reuseport::int FROM collect.pg_pgbouncer_pools WHERE is_total"));
    }
}
