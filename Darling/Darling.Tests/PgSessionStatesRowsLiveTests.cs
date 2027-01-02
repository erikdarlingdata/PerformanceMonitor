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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Which stored sessions the session reads return.</summary>
/* #1776 own-store: the test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgSessionStatesRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private const int StoppedServerId = 14675;

    [Fact]
    public async Task TheRead_ReturnsTheClientStatementsOfTheServersLatestCapture()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live long-running session read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var now = new DateTime(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);
        var latest = now.AddMinutes(-2);

        Task Add(long id, int seconds, string? tag = "SELECT", string? backendType = "client backend", string? application = "app",
            bool idle = false, int server = ServerId, DateTime? at = null) =>
            StoreRowSeed.InsertAsync(connection, "pg_session_states", server, "pm14673-" + server, at ?? latest, ct,
                ("backend_id", id), ("pid", (int)id), ("database_name", "appdb"), ("username", "app_user"), ("application_name", application),
                ("command_tag", tag), ("backend_type", backendType), ("query_duration_ms", seconds * 1_000L), ("is_idle_in_transaction", idle));

        await Add(1, 990, at: now.AddMinutes(-10));          /* finished before the latest capture */
        await Add(2, 600);
        await Add(3, 299);                                   /* under the threshold */
        await Add(4, 980, idle: true);
        await Add(5, 970, backendType: "walsender");
        await Add(6, 500, backendType: null);                /* redacted: the login lacks pg_monitor */
        await Add(7, 960, tag: "VACUUM");
        await Add(8, 950, tag: "ANALYZE");
        await Add(9, 940, tag: "REINDEX");
        await Add(10, 930, tag: "CLUSTER");
        await Add(11, 450, tag: "CREATE");
        await Add(12, 400, tag: null);
        await Add(13, 350, application: "pg_dump");
        await Add(14, 300, application: null);
        await Add(20, 999, server: OtherServerId);
        await Add(21, 998, server: OtherServerId, at: now.AddMinutes(-1));
        await Add(30, 997, server: StoppedServerId, at: now.AddMinutes(-31));

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        Assert.Equal(new long[] { 2, 6, 11, 12, 14 }, await ReadAsync(postgres, ServerId, now, excludeBackups: true, limit: 50, ct));
        Assert.Equal(new long[] { 2, 6, 11, 12, 13, 14 }, await ReadAsync(postgres, ServerId, now, excludeBackups: false, limit: 50, ct));
        Assert.Equal(new long[] { 2, 6 }, await ReadAsync(postgres, ServerId, now, excludeBackups: true, limit: 2, ct));
        Assert.Empty(await ReadAsync(postgres, StoppedServerId, now, excludeBackups: true, limit: 50, ct));
    }

    [Fact]
    public async Task TheWindowRead_AndItsCaptureCounts_CoverOneServerAndOneWindow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live session states read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var start = new DateTime(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);
        var end = start.AddHours(1);
        foreach (var (server, minute, backend) in new[] { (ServerId, 60, 1L), (ServerId, 0, 2L), (ServerId, 61, 3L), (OtherServerId, 10, 4L) })
        {
            await StoreRowSeed.InsertAsync(connection, "pg_session_states", server, "pm14673-" + server, start.AddMinutes(minute), ct, ("backend_id", backend));
        }

        Task Log(int minute, int rows, string status = "SUCCESS", string collector = "pg_session_states", int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, "collection_log", server, "pm14673-" + server, start.AddMinutes(minute), ct,
                ("collector_name", collector), ("status", status), ("rows_collected", rows));
        await Log(10, 1);
        await Log(20, 0);
        await Log(60, 0);
        await Log(0, 1);
        await Log(61, 1);
        await Log(40, 1, status: "ERROR");
        await Log(40, 1, collector: "pg_blocking_edges");
        await Log(40, 1, server: OtherServerId);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var sessions = await DarlingPgSessionStatesReader.GetPgSessionStatesAsync(postgres, ServerId, start, end, 50, ct);
        Assert.Equal(new long[] { 1 }, sessions.Select(s => s.BackendId));

        /* Two captures found no reportable session, and they still count as captures. */
        var counts = await DarlingPgSessionStatesReader.GetPgSessionStatesCaptureCountsAsync(postgres, ServerId, start, end, ct);
        Assert.Equal((1L, 3L), (counts.CapturesWithSessions, counts.CapturesTotal));
    }

    private static async Task<long[]> ReadAsync(NpgsqlDataSource postgres, int serverId, DateTime now, bool excludeBackups, int limit, CancellationToken ct)
    {
        var read = await DarlingPgSessionStatesReader.GetCurrentLongRunningSessionsAsync(
            postgres, serverId, thresholdMs: 300_000, now, recencyMinutes: 30, limit, excludeBackups, "FALSE", "FALSE", "FALSE", [], ct);
        return read.Sessions.Select(s => s.BackendId).ToArray();
    }
}
