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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12769: what <c>pg_connection_stats</c> collects from real sessions, and what its reads make of stored captures.</summary>
[Collection("live-postgres")]
public sealed class PgConnectionStatsLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the connection stats tests.";
    private const int Server = -12769;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task IdleAndIdleInTransactionSessions_AreCountedInTheirOwnGroups_AndPastTheCapTheStateTotalsStillMatch()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var collector = await OpenAsync(scratch.ConnectionString, "pm12769_collector", ct);
        await using var idleOne = await OpenAsync(scratch.ConnectionString, "pm12769_idle", ct);
        await using var idleTwo = await OpenAsync(scratch.ConnectionString, "pm12769_idle", ct);
        await using var holder = await OpenAsync(scratch.ConnectionString, "pm12769_txn", ct);
        await ExecAsync(holder, "BEGIN; SELECT 1", ct);
        try
        {
            var rows = await CollectAsync(collector, PgConnectionStatsCollector.BuildQueryText(0), ct);

            var idle = Assert.Single(rows, r => r.ApplicationName == "pm12769_idle");
            Assert.Equal(("idle", 2L, 2L, 0L), (idle.State, idle.Connections!.Value, idle.NewConnections!.Value, idle.LongIdleConnections!.Value));
            var inTransaction = Assert.Single(rows, r => r.ApplicationName == "pm12769_txn");
            Assert.Equal(("idle in transaction", 1L), (inTransaction.State, inTransaction.Connections!.Value));
            /* The collecting session uses a slot, so it counts. */
            Assert.Equal(1, Assert.Single(rows, r => r.ApplicationName == "pm12769_collector").Connections);
            var total = Assert.Single(rows, r => r.IsTotal);
            Assert.Equal(rows.Where(r => !r.IsTotal).Sum(r => r.Connections), total.TotalConnections);
            Assert.False(total.StateIsRedacted);

            var capped = await CollectAsync(collector, PgConnectionStatsCollector.BuildQueryText(0, maxGroups: 1), ct);

            Assert.Single(capped, r => !r.IsTotal && !r.IsOther);
            var cappedTotal = Assert.Single(capped, r => r.IsTotal);
            Assert.True(cappedTotal.GroupsTotal >= 3);
            Assert.Equal(capped.Where(r => !r.IsTotal).Sum(r => r.Connections), cappedTotal.TotalConnections);
            Assert.All(capped.Where(r => r.IsOther), r => Assert.Null(r.DatabaseName ?? r.Username ?? r.ApplicationName ?? r.ClientAddr));
            Assert.Equal(capped.Count(r => r.IsOther), capped.Where(r => r.IsOther).Select(r => r.State).Distinct().Count());
        }
        finally
        {
            await ExecAsync(holder, "ROLLBACK", CancellationToken.None);
        }
    }

    [Fact]
    public async Task TheSessionCounter_IsReadFromVersion14AndWhenTheVersionIsNotKnown()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var source = await OpenAsync(ConnectionString!, "pm12769_versions", ct);
        await using var version = new NpgsqlCommand("SELECT current_setting('server_version_num')::int / 10000", source);
        Assert.SkipWhen((int)(await version.ExecuteScalarAsync(ct))! < 14, "pg_stat_database.sessions needs PostgreSQL 14.");

        foreach (var (major, counted) in new[] { (0, true), (13, false), (14, true) })
        {
            var rows = await CollectAsync(source, PgConnectionStatsCollector.BuildQueryText(major), ct);
            Assert.Equal(counted, Assert.Single(rows, r => r.IsTotal).SessionsEstablished is > 0);
        }
    }

    [Fact]
    public async Task ALoginWithoutReadAllStats_SeesOtherLoginsAsHidden_WithTheirUserCounted()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var role = "pm12769_" + Guid.NewGuid().ToString("N")[..12];
        await using var admin = await OpenAsync(ConnectionString!, "pm12769_owner", ct);
        await ExecAsync(admin, $"CREATE ROLE {role} LOGIN NOSUPERUSER PASSWORD '{role}'", ct);
        try
        {
            var builder = new NpgsqlConnectionStringBuilder(ConnectionString!) { Username = role, Password = role };
            await using var limited = await OpenAsync(builder.ConnectionString, "pm12769_limited", ct);
            var owner = new NpgsqlConnectionStringBuilder(ConnectionString!).Username;

            var rows = await CollectAsync(limited, PgConnectionStatsCollector.BuildQueryText(0), ct);

            var hidden = Assert.Single(rows, r => r.ApplicationName == "pm12769_owner");
            Assert.Equal((PgConnectionStatsCollector.HiddenState, owner, 1L), (hidden.State, hidden.Username, hidden.Connections!.Value));
            Assert.Null(hidden.ClientAddr);
            /* The login still sees its own session. */
            Assert.Equal("active", Assert.Single(rows, r => r.ApplicationName == "pm12769_limited").State);
            Assert.True(Assert.Single(rows, r => r.IsTotal).StateIsRedacted);
        }
        finally
        {
            await ExecAsync(admin, $"DROP ROLE IF EXISTS {role}", CancellationToken.None);
        }
    }

    [Fact]
    public async Task TheBreakdown_ReadsLatestAndPeak_AndKeepsALocalSocketApartFromAHiddenClient()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        var first = new DateTime(2031, 6, 10, 12, 0, 0, DateTimeKind.Utc);
        var second = first.AddMinutes(1);
        await GroupAsync(store, first, "idle", null, 7, ct);
        await TotalAsync(store, first, 7, null, ct);
        await GroupAsync(store, second, "idle", null, 2, ct);
        await GroupAsync(store, second, "(hidden)", null, 3, ct);
        await GroupAsync(store, second, "idle", "10.0.0.1", 1, ct);
        await GroupAsync(store, second, "idle", null, 4, ct, isOther: true);
        await TotalAsync(store, second, 10, null, ct);

        var totals = await DarlingPgConnectionStatsReader.GetTotalsAsync(store, Server, first.AddHours(-1), second, ct);
        var clients = await DarlingPgConnectionStatsReader.GetBreakdownAsync(store, Server, first.AddHours(-1), second, "client", 25, ct);

        Assert.Equal((10L, 10L, second), (totals!.LatestTotal, totals.PeakTotal, totals.PeakTimeUtc));
        Assert.Equal(
            new[] { ("(others)", 4L, 4L), ("(hidden)", 3L, 3L), ("(local socket)", 2L, 7L), ("10.0.0.1", 1L, 1L) },
            clients.Select(c => (c.Name, c.Connections, c.PeakConnections)).ToArray());
        Assert.Null(await DarlingPgConnectionStatsReader.GetCeilingAsync(store, Server, second, ct));
    }

    [Fact]
    public async Task TheTrend_GivesNoRateForAFallenCounterOrAGap()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        var start = new DateTime(2031, 6, 10, 12, 0, 0, DateTimeKind.Utc);
        /* Minute, counter: a rise of 30, a reset, a rise of 12, then a 10 minute gap with a large rise. */
        foreach (var (minute, counter) in new[] { (0, 1000L), (1, 1030L), (2, 5L), (3, 17L), (13, 900L) })
        {
            await GroupAsync(store, start.AddMinutes(minute), "active", null, 2, ct);
            await TotalAsync(store, start.AddMinutes(minute), 2, counter, ct);
        }

        var points = await DarlingPgConnectionStatsReader.GetTrendAsync(store, Server, start.AddHours(-1), start.AddHours(1), 1, ct);

        Assert.Equal(new double?[] { null, 30, null, 12, null }, points.Select(p => p.NewSessionsPerMinute).ToArray());
        Assert.All(points, p => Assert.Equal((2L, 2L), (p.Total, p.Active)));
    }

    /// <summary>A new store has no statistics on its tables, and a plan that joins the peaks back to them ran past the read's timeout.</summary>
    [Fact]
    public async Task TheTrend_AnswersOnTablesWithNoStatistics_WithTheStatesOfEachBucketsPeak()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        var start = new DateTime(2031, 6, 10, 0, 0, 0, DateTimeKind.Utc);
        await using (var seed = store.CreateCommand("""
            ALTER TABLE pg_connection_stats SET (autovacuum_enabled = false);
            ALTER TABLE pg_write_stats SET (autovacuum_enabled = false);
            INSERT INTO pg_connection_stats (collection_id, collection_time, server_id, server_name, is_total, is_other, total_connections, groups_total, sessions_established, state_is_redacted)
            SELECT m, TIMESTAMP '2031-06-10' + m * interval '1 minute', -12769, 'pm12769', TRUE, FALSE, 24 + 8 * (m % 5), 8, 1000 + m * 3, FALSE
            FROM generate_series(1, 1440) AS m;
            INSERT INTO pg_connection_stats (collection_id, collection_time, server_id, server_name, is_total, is_other, state, database_name, username, connections, new_connections, long_idle_connections, state_is_redacted)
            SELECT 10000 + m * 10 + g, TIMESTAMP '2031-06-10' + m * interval '1 minute', -12769, 'pm12769', FALSE, FALSE,
                   (ARRAY['active', 'idle', 'idle in transaction (aborted)', '(hidden)'])[1 + g % 4], 'db' || g, 'u', 3 + m % 5, 0, 0, FALSE
            FROM generate_series(1, 1440) AS m, generate_series(1, 8) AS g;
            INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, postmaster_start_time)
            SELECT m, TIMESTAMP '2031-06-10' + m * interval '1 minute', -12769, 'pm12769', TIMESTAMP '2031-01-01' FROM generate_series(1, 1440) AS m;
            """))
        {
            await seed.ExecuteNonQueryAsync(ct);
        }

        var points = await DarlingPgConnectionStatsReader.GetTrendAsync(store, Server, start, start.AddDays(1), 10, ct);

        /* 144 whole buckets and the one that holds only the window's last capture, whose total is the lowest. */
        Assert.Equal(145, points.Count);
        Assert.All(points.Take(144), p => Assert.Equal((56L, 14L, 14L, 14L, 14L), (p.Total, p.Active, p.Idle, p.IdleInTransaction, p.Hidden)));
        Assert.Equal((24L, 6L), (points[144].Total, points[144].Active));
        Assert.All(points, p => Assert.Equal(3, p.NewSessionsPerMinute));
    }

    [Fact]
    public async Task AnIntervalOverAServerChange_GetsNoRate_ThoughTheCounterRose()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        var start = new DateTime(2031, 6, 10, 12, 0, 0, DateTimeKind.Utc);
        /* The endpoint moves to a server whose counter is higher between minutes 1 and 2. The start time is sampled 5 seconds after the
           counter, so the change could also fall just after minute 2, and the interval to minute 3 gets no rate either. */
        foreach (var (minute, counter, startedDaysAgo) in new[] { (0, 1000L, 9), (1, 1030L, 9), (2, 90000L, 30), (3, 90012L, 30), (4, 90020L, 30) })
        {
            var at = start.AddMinutes(minute);
            await TotalAsync(store, at, 2, counter, ct);
            await using var command = store.CreateCommand(
                "INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, postmaster_start_time) VALUES (1, $1, $2, 'pm12769', $3)");
            command.Parameters.AddWithValue(DateTime.SpecifyKind(at.AddSeconds(5), DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(Server);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(start.AddDays(-startedDaysAgo), DateTimeKind.Unspecified));
            await command.ExecuteNonQueryAsync(ct);
        }

        var points = await DarlingPgConnectionStatsReader.GetTrendAsync(store, Server, start.AddHours(-1), start.AddHours(1), 1, ct);

        Assert.Equal(new double?[] { null, 30, null, null, 8 }, points.Select(p => p.NewSessionsPerMinute).ToArray());
    }

    [Fact]
    public async Task TheTools_UseTheCeilingOfTheirWindow_AndGiveNoneFromAnOldSnapshot()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await OpenAsync(scratch.ConnectionString, "pm12769_register", ct))
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, Server, "pm12769", ct);
        }

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var past = now.AddDays(-10);
        await GroupAsync(store, past.AddMinutes(-5), "idle", null, 40, ct);
        await TotalAsync(store, past.AddMinutes(-5), 40, null, ct);
        await GroupAsync(store, now.AddMinutes(-5), "idle", null, 40, ct);
        await TotalAsync(store, now.AddMinutes(-5), 40, null, ct);
        await SettingsAsync(store, past.AddHours(-1), 103, ct);
        await SettingsAsync(store, now.AddDays(-5), 203, ct);

        async Task<JsonElement> ReadAsync(DateTime? asOf, bool trend)
        {
            var end = asOf?.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
            var json = trend
                ? await DarlingMcpPgConnectionTools.GetPgConnectionTrend(store, "pm12769", 24, end, cancellationToken: ct)
                : await DarlingMcpPgConnectionTools.GetPgConnections(store, "pm12769", as_of: end, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            Assert.Equal("ok", doc.RootElement.GetProperty("status").GetString());
            return doc.RootElement.Clone();
        }

        static long? Number(JsonElement answer, string name) =>
            answer.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.Number ? value.GetInt64() : null;

        var then = await ReadAsync(past, trend: false);
        Assert.Equal(100, Number(then, "usable_ceiling"));
        Assert.Equal(40, Number(then, "percent_of_ceiling"));
        Assert.Equal(100, Number(await ReadAsync(past, trend: true), "usable_ceiling"));

        var current = await ReadAsync(null, trend: false);
        Assert.Null(Number(current, "usable_ceiling"));
        Assert.Null(Number(current, "percent_of_ceiling"));
        Assert.Contains("older than the end of the window", current.GetProperty("ceiling_note").GetString(), StringComparison.Ordinal);
        Assert.Null(Number(await ReadAsync(null, trend: true), "usable_ceiling"));

        using var refused = JsonDocument.Parse(await DarlingMcpPgConnectionTools.GetPgConnections(store, "pm12769", group_by: "host", cancellationToken: ct));
        Assert.Equal("invalid", refused.RootElement.GetProperty("status").GetString());
        Assert.Equal("group_by", refused.RootElement.GetProperty("hints").GetProperty("parameter").GetString());
    }

    [Fact]
    public async Task TheTool_CountsTheGroupsOfTheGroupByItWasAsked_OverTheWindow()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = await SeededGroupsAsync(scratch.ConnectionString, ct);

        foreach (var (groupBy, expected) in new[] { ("state", 2), ("database", 4), ("user", 3), ("application", 3), ("client", 4) })
        {
            using var doc = JsonDocument.Parse(
                await DarlingMcpPgConnectionTools.GetPgConnections(store, "pm12769", group_by: groupBy, limit: 100, cancellationToken: ct));
            var root = doc.RootElement;
            Assert.False(root.GetProperty("truncated").GetBoolean());
            Assert.Equal((groupBy, expected, expected),
                (groupBy, root.GetProperty("groups").GetArrayLength(), root.GetProperty("groups_total").GetInt32()));
        }
    }

    [Fact]
    public async Task TheTool_GivesTheFullGroupCount_WhenTheLimitCutsTheRows()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = await SeededGroupsAsync(scratch.ConnectionString, ct);

        using var doc = JsonDocument.Parse(
            await DarlingMcpPgConnectionTools.GetPgConnections(store, "pm12769", group_by: "database", limit: 1, cancellationToken: ct));

        Assert.True(doc.RootElement.GetProperty("truncated").GetBoolean());
        Assert.Equal(1, doc.RootElement.GetProperty("groups").GetArrayLength());
        Assert.Equal(4, doc.RootElement.GetProperty("groups_total").GetInt32());
    }

    /* Two states with several combinations each, a database seen only in the earlier capture, and a collector "others" row. */
    private static async Task<NpgsqlDataSource> SeededGroupsAsync(string connectionString, CancellationToken ct)
    {
        var store = NpgsqlDataSource.Create(connectionString);
        await using (var connection = await OpenAsync(connectionString, "pm12769_register", ct))
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, Server, "pm12769", ct);
        }

        var latest = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-5);
        var earlier = latest.AddMinutes(-1);
        await CombinationAsync(store, earlier, "idle", "db3", "u1", "app1", "10.0.0.1", ct);
        await TotalAsync(store, earlier, 1, null, ct);
        await CombinationAsync(store, latest, "idle", "db1", "u1", "app1", "10.0.0.1", ct);
        await CombinationAsync(store, latest, "idle", "db2", "u1", "app1", "10.0.0.1", ct);
        await CombinationAsync(store, latest, "active", "db1", "u2", "app1", "10.0.0.2", ct);
        await CombinationAsync(store, latest, "active", "db2", "u2", "app2", null, ct);
        await InsertAsync(store, latest, "false, true, 'idle', NULL, NULL, NULL, NULL, 2, 0, 0, 1, NULL, NULL, NULL, NULL", ct);
        await TotalAsync(store, latest, 6, null, ct);
        return store;
    }

    private static Task CombinationAsync(
        NpgsqlDataSource store, DateTime at, string state, string database, string user, string application, string? client,
        CancellationToken ct) =>
        InsertAsync(store, at, "false, false, $3, $4, $5, $6, $7, 1, 0, 0, 1, NULL, NULL, NULL, NULL", ct,
            state, database, user, application, (object?)client ?? DBNull.Value);

    private static async Task SettingsAsync(NpgsqlDataSource store, DateTime at, int maxConnections, CancellationToken ct)
    {
        foreach (var (name, value) in new[] { ("max_connections", maxConnections), ("superuser_reserved_connections", 3) })
        {
            await using var command = store.CreateCommand(
                "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting) VALUES (1, $1, $2, 'pm12769', $3, $4)");
            command.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(Server);
            command.Parameters.AddWithValue(name);
            command.Parameters.AddWithValue(value.ToString(CultureInfo.InvariantCulture));
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    private static Task GroupAsync(
        NpgsqlDataSource store, DateTime at, string state, string? client, long connections, CancellationToken ct, bool isOther = false) =>
        InsertAsync(store, at, "false, $5, $3, 'db', 'app_user', 'app', $4, $6, 0, 0, 1, NULL, NULL, NULL, NULL", ct,
            state, (object?)client ?? DBNull.Value, isOther, connections);

    private static Task TotalAsync(NpgsqlDataSource store, DateTime at, long total, long? sessions, CancellationToken ct) =>
        InsertAsync(store, at, "true, false, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, $3, 1, $4, false", ct,
            total, (object?)sessions ?? DBNull.Value);

    private static async Task InsertAsync(NpgsqlDataSource store, DateTime at, string payload, CancellationToken ct, params object[] values)
    {
        await using var command = store.CreateCommand(
            "INSERT INTO pg_connection_stats (collection_id, collection_time, server_id, server_name, is_total, is_other, state, database_name, "
            + "username, application_name, client_addr, connections, new_connections, long_idle_connections, max_state_seconds, "
            + "total_connections, groups_total, sessions_established, state_is_redacted) "
            + $"VALUES (1, $1, $2, 'pm12769', {payload})");
        command.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(Server);
        foreach (var value in values)
        {
            command.Parameters.AddWithValue(value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<List<PgConnectionStatsCollector.Row>> CollectAsync(NpgsqlConnection source, string sql, CancellationToken ct)
    {
        var context = new CollectorContext
        {
            ServerId = Server,
            ServerName = "pm12769",
            CollectionTime = new DateTime(2031, 6, 10, 12, 0, 0, DateTimeKind.Unspecified),
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql },
        };

        await using var command = new NpgsqlCommand(sql, source);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgConnectionStatsCollector.Instance.ReadAsync(reader, context, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(string connectionString, string applicationName, CancellationToken ct)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString) { ApplicationName = applicationName, Pooling = false };
        var connection = new NpgsqlConnection(builder.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
