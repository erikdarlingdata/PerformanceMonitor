/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The edges the blocking collector returns (#14673). Objects of the same name ahead of pg_catalog on the search path stand
/// in for pg_stat_activity and pg_blocking_pids, so a blocker that has gone, a start time and a text length are exact.
/// </summary>
[Collection("live-postgres")]
public sealed class PgBlockingRowsLiveTests
{
    private const string StandIn = """
        CREATE SCHEMA stand_in;
        CREATE TABLE stand_in.pg_stat_activity AS SELECT * FROM pg_catalog.pg_stat_activity WHERE false;
        CREATE TABLE stand_in.blockers (pid int, blocked_by int[]);
        CREATE FUNCTION stand_in.pg_blocking_pids(int) RETURNS int[] LANGUAGE sql STABLE
            AS 'SELECT coalesce((SELECT b.blocked_by FROM stand_in.blockers AS b WHERE b.pid = $1), ARRAY[]::int[])';
        SET search_path = stand_in, pg_catalog;
        SET TimeZone = 'Asia/Tokyo';
        """;

    private static readonly DateTimeOffset s_started = new(2026, 3, 4, 5, 6, 7, TimeSpan.Zero);

    [Fact]
    public async Task EachBlockerOfAWaiter_IsARow_EvenWhenItHasGone_AndTheReadingBackendIsNone()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, StandIn, ct);

        /* 42 waits for 43 and for 44, which has gone. 45 waits for 43. The reading backend waits for 43 too. */
        await ExecuteAsync(connection, """
            INSERT INTO stand_in.pg_stat_activity (pid, backend_start, xact_start, query_start, wait_event_type, state, query)
            VALUES (42, '2026-03-04 05:06:07+00', clock_timestamp() - interval '90 minutes', clock_timestamp() - interval '30 minutes', 'Lock', 'active', 'a'),
                   (43, NULL, clock_timestamp() - interval '150 minutes', NULL, NULL, 'idle in transaction', 'b'),
                   (45, '2026-03-04 05:06:08+00', NULL, clock_timestamp() - interval '30 minutes', 'Lock', 'active', 'c'),
                   (pg_backend_pid(), '2026-03-04 05:06:09+00', NULL, NULL, 'Lock', 'active', 'd');
            INSERT INTO stand_in.blockers VALUES (42, '{43,44}'), (45, '{43}'), (pg_backend_pid(), '{43}');
            """, ct);

        var rows = await CollectAsync(connection, connection.PostgreSqlVersion.Major, ct);

        Assert.Equal([(42, 43, 2), (45, 43, 2), (42, 44, 1)], rows.Select(r => (r.BlockedPid, r.BlockingPid, r.BlockedPidCount)));

        await using var command = new NpgsqlCommand("SELECT extract(epoch FROM pg_postmaster_start_time())::bigint", connection);
        var serverStarted = (long)(await command.ExecuteScalarAsync(ct))!;
        Assert.Equal(BackendId(s_started.ToUnixTimeSeconds(), 42), rows[0].BlockedBackendId);
        Assert.Equal(BackendId(s_started.ToUnixTimeSeconds() + 1, 45), rows[1].BlockedBackendId);
        Assert.Equal(BackendId(serverStarted, 43), rows[0].BlockingBackendId);

        /* A duration, whatever time zone the session is in. */
        AssertMinutes(90, rows[0].BlockedXactDurationMs);
        AssertMinutes(30, rows[0].BlockedQueryDurationMs);
        AssertMinutes(150, rows[0].BlockingXactDurationMs);
        Assert.Equal((-1L, -1L), (rows[0].BlockingQueryDurationMs, rows[1].BlockedXactDurationMs));

        var gone = rows[2];
        Assert.Equal((0L, -1L, -1L), (gone.BlockingBackendId, gone.BlockingXactDurationMs, gone.BlockingQueryDurationMs));
        Assert.Null(gone.BlockingState);
        Assert.Null(gone.BlockingQuery);
    }

    [Fact]
    public async Task AText_IsMarkedCut_WhenItsBytesReachTheServersLimit_OnEitherSide()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, StandIn, ct);

        await using var setting = new NpgsqlCommand("SELECT setting::int FROM pg_catalog.pg_settings WHERE name = 'track_activity_query_size'", connection);
        var limit = (int)(await setting.ExecuteScalarAsync(ct))!;

        /* Three bytes a character, so a text near the limit is far below it in characters. */
        static string OfBytes(int bytes) => new string('\u3042', bytes / 3) + new string('x', bytes % 3);
        await AddEdgeAsync(connection, 50, await CutByTheServerAsync(connection, 'x', limit, ct), 51, "short", ct);
        await AddEdgeAsync(connection, 60, "short", 61, await CutByTheServerAsync(connection, '\u3042', limit, ct), ct);
        await AddEdgeAsync(connection, 70, OfBytes(limit - 4), 71, "short", ct);
        await AddEdgeAsync(connection, 80, OfBytes(limit - 5), 81, OfBytes(limit - 5), ct);

        var rows = await CollectAsync(connection, connection.PostgreSqlVersion.Major, ct);

        Assert.Equal([(50, true), (60, true), (70, true), (80, false)], rows.Select(r => (r.BlockedPid, r.QueryTextMayBeTruncated)));
    }

    /// <summary>A statement longer than the limit, as the server itself reports it.</summary>
    private static async Task<string> CutByTheServerAsync(NpgsqlConnection connection, char filler, int limit, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT query FROM pg_catalog.pg_stat_activity WHERE pid = pg_backend_pid() /* {new string(filler, limit)} */", connection);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    private static long BackendId(long startedSeconds, int pid) => (startedSeconds * 10_000_000) + pid;

    private static void AssertMinutes(int minutes, long milliseconds)
        => Assert.InRange(milliseconds, minutes * 60_000L, (minutes + 10) * 60_000L);

    private static async Task AddEdgeAsync(NpgsqlConnection connection, int waiter, string waiterText, int blocker, string blockerText, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("""
            WITH edge AS (INSERT INTO stand_in.blockers VALUES ($1, ARRAY[$3]))
            INSERT INTO stand_in.pg_stat_activity (pid, wait_event_type, query) VALUES ($1, 'Lock', $2), ($3, NULL, $4)
            """, connection);
        command.Parameters.AddWithValue(waiter);
        command.Parameters.AddWithValue(waiterText);
        command.Parameters.AddWithValue(blocker);
        command.Parameters.AddWithValue(blockerText);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<List<PgBlockingCollector.Row>> CollectAsync(NpgsqlConnection connection, int major, CancellationToken ct)
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major },
            ExcludedDatabases = Array.Empty<string>(),
            CurrentDatabaseName = connection.Database,
        };
        await using var command = new NpgsqlCommand(PgBlockingCollector.Instance.BuildQuery(context).Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgBlockingCollector.Instance.ReadAsync(reader, context, ct);
    }

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this test.");
        return connectionString!;
    }
}
