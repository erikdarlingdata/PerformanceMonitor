/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #12121 part 2: the hourly fingerprint build sums the stats rows per (queryid, database, user) before it joins the text table. The build
/// must return exactly what the old statement (join per row, then group) returned on the same data, so the old statement is kept here as the
/// reference and both are run over an hour built to hit every place the two could differ.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class PgStatementFingerprintBuildHourLiveTests
{
    private static readonly DateTime H = new(2026, 11, 18, 3, 0, 0, DateTimeKind.Unspecified);

    private const string Shared = "SELECT a FROM t WHERE id = $1";
    private const string Other = "SELECT b FROM u WHERE id = $1";
    private const string OwnText = "SELECT pg_sleep($1)";

    /// <summary>The statement as it was before #12121: the text join runs once per stats row.</summary>
    private const string PerRowJoinBuildSql = """
        WITH ins AS (
            INSERT INTO collect.pg_statement_fingerprint_hourly
                (server_id, hour_start, statement_fingerprint, database_id, database_name, calls, total_exec_time_ms, rows_returned)
            SELECT $1::integer, $2::timestamp, t.statement_fingerprint, s.database_id, max(s.database_name),
                   sum(s.delta_calls), coalesce(sum(s.delta_total_exec_time_ms), 0), coalesce(sum(s.delta_rows), 0)
            FROM collect.pg_statement_stats AS s
            LEFT JOIN collect.pg_statement_text AS t ON t.server_id = s.server_id AND t.queryid = s.queryid
            WHERE s.server_id = $1::integer
            AND   s.collection_time >= $2::timestamp AND s.collection_time < $2::timestamp + interval '1 hour'
            AND   s.delta_calls > 0
            AND   NOT coalesce(jsonb_contains(t.own_entries, jsonb_build_array(jsonb_build_object('u', s.user_id, 'd', s.database_id))), false)
            GROUP BY t.statement_fingerprint, s.database_id
            RETURNING 1)
        SELECT count(*) FROM ins;
        """;

    private const string SnapshotSql = """
        SELECT coalesce(string_agg(r::text, E'\n' ORDER BY r::text), '')
        FROM (SELECT server_id, hour_start, statement_fingerprint, database_id, database_name, calls, total_exec_time_ms, rows_returned
              FROM collect.pg_statement_fingerprint_hourly) AS r
        """;

    private static long _collectionId;

    private static string Sql(long? value) => value is { } v ? v.ToString(CultureInfo.InvariantCulture) : "NULL";

    private static Task StatAsync(NpgsqlConnection c, int serverId, long queryId, long databaseId, string databaseName, long? userId, DateTime at,
        long deltaCalls, long? deltaMs, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, rows_returned,
     delta_calls, delta_total_exec_time_ms, delta_rows, database_name)
VALUES ({Interlocked.Increment(ref _collectionId)}, '{at:yyyy-MM-dd HH:mm:ss}', {serverId}, 'pg-{serverId}', {queryId}, {databaseId}, {Sql(userId)}, TRUE,
        {deltaCalls}, {deltaMs ?? 0}, {deltaCalls}, {deltaCalls}, {Sql(deltaMs)}, {deltaCalls * 2}, '{databaseName}')"), ct);

    private static async Task<string> SnapshotAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(SnapshotSql, c);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task RunPerRowJoinAsync(NpgsqlConnection c, int serverId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(PerRowJoinBuildSql, c);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = H });
        await command.ExecuteScalarAsync(ct);
    }

    [Fact]
    public async Task SeveralStatsRowsPerQuery_AndTwoQueryIdsOnOneFingerprint_BuildTheSameRowsAsTheOldPerRowJoin()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        await ExecAsync(store, @"INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (1, 'pg-a', 'Alpha', TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC'),
       (2, 'pg-b', 'Beta',  TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC')", ct);

        /* 101 and 102 (and 106) are three query ids with one text, so one fingerprint. 105 is the service's own statement for user 10 on database 5. */
        await PgStatementText.WriteFetchAsync(postgres, 1, [101, 102, 103, 105, 106], [Shared, Shared, Other, OwnText, Shared],
            [null, null, null, "[{\"u\":10,\"d\":5}]", null], new string?[5], H, 120, ct);

        /* Several rows per query id, two users on 101, a renamed database (max of the names), a NULL user and a NULL delta time. */
        await StatAsync(store, 1, 101, 5, "tenant_a", 10, H.AddMinutes(1), 3, 30, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", 10, H.AddMinutes(11), 2, 20, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a_renamed", 11, H.AddMinutes(21), 4, 40, ct);
        await StatAsync(store, 1, 102, 5, "tenant_a", 10, H.AddMinutes(2), 5, 50, ct);
        await StatAsync(store, 1, 102, 5, "tenant_a", 10, H.AddMinutes(12), 1, 10, ct);
        await StatAsync(store, 1, 102, 6, "tenant_b", 10, H.AddMinutes(3), 2, 20, ct);
        await StatAsync(store, 1, 106, 5, "tenant_a", null, H.AddMinutes(4), 7, null, ct);

        /* 103: two rows count. A row with no calls, the last minute of the hour before and the first minute of the next hour do not. */
        await StatAsync(store, 1, 103, 5, "tenant_a", 12, H.AddMinutes(5), 3, 30, ct);
        await StatAsync(store, 1, 103, 5, "tenant_a", 12, H.AddMinutes(15), 2, 20, ct);
        await StatAsync(store, 1, 103, 5, "tenant_a", 12, H.AddMinutes(25), 0, 999, ct);
        await StatAsync(store, 1, 103, 5, "tenant_a", 12, H.AddMinutes(-1), 50, 500, ct);
        await StatAsync(store, 1, 103, 5, "tenant_a", 12, H.AddHours(1), 60, 600, ct);

        /* No text row (NULL fingerprint): one query id with times, one whose delta times are all NULL. */
        await StatAsync(store, 1, 104, 5, "tenant_a", 10, H.AddMinutes(6), 9, 90, ct);
        await StatAsync(store, 1, 107, 5, "tenant_a", 10, H.AddMinutes(7), 4, null, ct);

        /* 105: user 10 on database 5 is the service's own entry and is left out, user 11 and database 6 are kept. */
        await StatAsync(store, 1, 105, 5, "tenant_a", 10, H.AddMinutes(8), 8, 80, ct);
        await StatAsync(store, 1, 105, 5, "tenant_a", 11, H.AddMinutes(9), 6, 60, ct);
        await StatAsync(store, 1, 105, 6, "tenant_b", 10, H.AddMinutes(10), 1, 10, ct);

        /* Server 2 has no text rows: its 101 must not borrow server 1's text. */
        await StatAsync(store, 2, 101, 5, "tenant_a", 10, H.AddMinutes(1), 8, 80, ct);

        await RunPerRowJoinAsync(store, 1, ct);
        await RunPerRowJoinAsync(store, 2, ct);
        var expected = await SnapshotAsync(store, ct);
        await ExecAsync(store, "DELETE FROM collect.pg_statement_fingerprint_hourly", ct);
        Assert.Equal("", await SnapshotAsync(store, ct));

        await PgStatementFingerprintHourlyBuilder.BuildHoursAsync(store, 1, [H], H, H.AddHours(1), ct);
        await PgStatementFingerprintHourlyBuilder.BuildHoursAsync(store, 2, [H], H, H.AddHours(1), ct);
        var actual = await SnapshotAsync(store, ct);

        Assert.Equal(expected, actual);

        /* The comparison could pass on two wrong answers, so pin the shape and one group by hand: six groups on server 1, one on server 2. */
        Assert.Equal(7, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly", ct));
        Assert.Equal(1, await CountAsync(store, @"SELECT count(*) FROM collect.pg_statement_fingerprint_hourly
WHERE server_id = 1 AND database_id = 5 AND calls = 22 AND total_exec_time_ms = 150 AND rows_returned = 44 AND database_name = 'tenant_a_renamed'
AND statement_fingerprint = (SELECT statement_fingerprint FROM collect.pg_statement_text WHERE server_id = 1 AND queryid = 101)", ct));
        Assert.Equal(1, await CountAsync(store, @"SELECT count(*) FROM collect.pg_statement_fingerprint_hourly
WHERE server_id = 1 AND statement_fingerprint IS NULL AND database_id = 5 AND calls = 13 AND total_exec_time_ms = 90", ct));
        Assert.Equal(0, await CountAsync(store, @"SELECT count(*) FROM collect.pg_statement_fingerprint_hourly
WHERE server_id = 1 AND database_id = 5 AND statement_fingerprint = (SELECT statement_fingerprint FROM collect.pg_statement_text WHERE server_id = 1 AND queryid = 105)
AND calls <> 6", ct));
    }
}
