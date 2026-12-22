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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12643: the collectors' own query texts, run over stand-in <c>pg_stat_activity</c>, progress and
/// <c>pg_attribute</c> rows, plus one running VACUUM on the server.
/// </summary>
[Collection("live-postgres")]
public sealed class PgVacuumSessionsAndBloatLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the vacuum session and bloat tests.";

    /// <summary>Both collectors store the address alone, with no /32 or /128 suffix.</summary>
    [Fact]
    public async Task ClientAddresses_AreStoredWithoutAMask()
    {
        var ct = TestContext.Current.CancellationToken;
        var direct = new NpgsqlConnectionStringBuilder(BaseConnectionString()) { Pooling = false }.ConnectionString;
        await using var observer = new NpgsqlConnection(direct);
        await using var holder = new NpgsqlConnection(direct);
        await using var waiter = new NpgsqlConnection(direct);
        await observer.OpenAsync(ct);
        await holder.OpenAsync(ct);
        await waiter.OpenAsync(ct);

        await using var own = new NpgsqlCommand("SELECT host(inet_client_addr())", observer);
        var address = await own.ExecuteScalarAsync(ct) as string;
        Assert.SkipWhen(address is null, "DARLING_TEST_PG connects over a local socket, which has no client address.");

        await CreateActivityAsync(observer, ct);
        await AddSessionAsync(observer, pid: 100, "select 1", xmin: null, leaderPid: null, ct);
        await AddSessionAsync(observer, pid: 101, "select 1", xmin: null, leaderPid: null, ct);
        await AddSessionAsync(observer, pid: 102, "select 1", xmin: null, leaderPid: null, ct);
        await ExecuteAsync(observer, "UPDATE fake_activity SET client_addr = CASE pid WHEN 100 THEN inet '10.0.0.5' WHEN 101 THEN inet '2001:db8::5' END", ct);

        var stored = new Dictionary<int, string?>();
        await using (var command = new NpgsqlCommand(StandIn(PgSessionStatesCollector.BuildQueryText(await MajorAsync(observer, ct))), observer))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                var column = reader.GetOrdinal("client_addr");
                stored[reader.GetInt32(reader.GetOrdinal("pid"))] = reader.IsDBNull(column) ? null : reader.GetString(column);
            }
        }

        Assert.Equal("10.0.0.5", stored[100]);
        Assert.Equal("2001:db8::5", stored[101]);
        Assert.Null(stored[102]);

        await ExecuteAsync(holder, "SELECT pg_advisory_lock(12643, 2)", ct);
        var waiting = ExecuteAsync(waiter, "SELECT pg_advisory_lock(12643, 2)", ct);
        var context = new CollectorContext
        {
            ServerId = -1,
            ServerName = "pm12643",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = await MajorAsync(observer, ct) },
            ExcludedDatabases = Array.Empty<string>(),
            CurrentDatabaseName = observer.Database,
        };
        PgBlockingCollector.Row? edge = null;
        var until = DateTime.UtcNow.AddSeconds(30);
        while (edge is null)
        {
            Assert.True(DateTime.UtcNow < until, $"backend {waiter.ProcessID} never showed a blocking edge");
            await Task.Delay(100, ct);
            await using var command = new NpgsqlCommand(PgBlockingCollector.Instance.BuildQuery(context).Text, observer);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var edges = await PgBlockingCollector.Instance.ReadAsync(reader, context, ct);
            edge = edges.Where(e => e.BlockedPid == waiter.ProcessID).Cast<PgBlockingCollector.Row?>().SingleOrDefault();
        }

        await ExecuteAsync(holder, "SELECT pg_advisory_unlock(12643, 2)", ct);
        await waiting;

        Assert.Equal(address, edge.Value.BlockedClientAddr);
        Assert.Equal(address, edge.Value.BlockingClientAddr);
    }

    [Fact]
    public async Task CommandTag_IsTheLeadingKeyword()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await OpenAsync(ct);
        var cases = new (string Query, string Tag)[]
        {
            ("VACUUM;", "VACUUM"),
            ("VACUUM(VERBOSE) t", "VACUUM"),
            ("REINDEX\nTABLE t", "REINDEX"),
            ("COMMIT;", "COMMIT"),
            ("\r\n\t select\n 1", "SELECT"),
            ("/* a * note / here */ VACUUM t", "VACUUM"),
            ("-- note\r\n  /* more **/\nanalyze t", "ANALYZE"),
            ("-- vacuum", "(other)"),
            ("-- vacuum\n(select 1)", "(other)"),
            ("/* vacuum", "(other)"),
            ("secretword 1", "(other)"),
        };

        await CreateActivityAsync(connection, ct);
        for (var i = 0; i < cases.Length; i++)
        {
            await AddSessionAsync(connection, pid: 100 + i, cases[i].Query, xmin: null, leaderPid: null, ct);
        }

        var tags = (await SessionsAsync(connection, ct)).ToDictionary(s => s.Pid, s => s.Tag);

        Assert.Equal(cases.Select(c => c.Tag), cases.Select((_, i) => tags[100 + i]));
    }

    [Fact]
    public async Task RunningPlainVacuum_IsNotTheHolder_TheNextSessionIs()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var connection = await OpenAsync(ct);
        await CreateActivityAsync(connection, ct);

        /* Smaller xid = older. 101 is the vacuum's leader and 102 its parallel worker. */
        await AddSessionAsync(connection, 101, "VACUUM big", xmin: "10", leaderPid: null, ct);
        await AddSessionAsync(connection, 102, "VACUUM big", xmin: "10", leaderPid: 101, ct);
        await ExecuteAsync(connection, "INSERT INTO fake_progress VALUES (101)", ct);

        Assert.DoesNotContain(await SessionsAsync(connection, ct), s => s.IsHolder);
        Assert.Null(await XminSessionHolderAsync(connection, ct));

        await AddSessionAsync(connection, 103, "SELECT 1", xmin: "30", leaderPid: null, ct);

        var sessions = await SessionsAsync(connection, ct);
        Assert.Equal(103, Assert.Single(sessions, s => s.IsHolder).Pid);
        Assert.Equal(-1, sessions.Single(s => s.Pid == 101).HorizonAge);
        Assert.Equal("103", await XminSessionHolderAsync(connection, ct));

        /* VACUUM FULL is not in pg_stat_progress_vacuum, so it holds cleanup back like any session. */
        await AddSessionAsync(connection, 104, "VACUUM FULL big", xmin: "20", leaderPid: null, ct);

        Assert.Equal(104, Assert.Single(await SessionsAsync(connection, ct), s => s.IsHolder).Pid);
        Assert.Equal("104", await XminSessionHolderAsync(connection, ct));
    }

    [Fact]
    public void ARunningVacuumsRow_IsNotSaidToHaveNoSnapshot()
    {
        var at = new DateTime(2031, 6, 10, 12, 0, 0, DateTimeKind.Unspecified);
        var vacuum = new DarlingPgSessionStatesReader.PgSessionStateRow(
            BackendId: 1, Pid: 1, DatabaseName: "appdb", Username: "u", ApplicationName: "psql", ClientAddr: null,
            BackendType: "client backend", LastState: "active", LastWaitEventType: null, LastWaitEvent: null,
            LastCommandTag: "VACUUM", LastQueryId: null, FirstSeenAt: at, LastSeenAt: at, SampleCount: 3,
            IdleInTransactionSamples: 0, HorizonHolderSamples: 0, PeakStateDurationMs: 60_000, PeakIdleInTransactionDurationMs: -1, PeakXactDurationMs: 60_000,
            PeakQueryDurationMs: 60_000, PeakBackendDurationMs: 61_000, PeakHorizonAge: -1, PeakXminAge: 500, PeakXidAge: -1,
            StateWasRedacted: false, TotalSessions: 5, ActiveSessions: 1, IdleInTransactionSessions: 0, ReportableSessions: 1,
            CaptureWasTruncated: false);

        var finding = DarlingMcpPgSessionStatesTools.HorizonFinding(vacuum);

        Assert.Contains("VACUUM", finding, StringComparison.Ordinal);
        Assert.DoesNotContain("no snapshot", finding, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARealRunningVacuum_IsNotNamedByEitherCollector()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = BaseConnectionString();
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString, ct, emptyStore: true);
        await using var source = new NpgsqlConnection(scratch.ConnectionString);
        await source.OpenAsync(ct);
        await ExecuteAsync(source,
            "CREATE TABLE big (id int, pad text) WITH (autovacuum_enabled = false); "
            + "INSERT INTO big SELECT g, repeat('x', 500) FROM generate_series(1, 4000) AS g; "
            + "DELETE FROM big WHERE id % 2 = 0", ct);

        await using var vacuum = new NpgsqlConnection(scratch.ConnectionString);
        await vacuum.OpenAsync(ct);
        /* The cost delay holds the vacuum open long enough to be read. */
        await ExecuteAsync(vacuum, "SET vacuum_cost_delay = 100", ct);
        await ExecuteAsync(vacuum, "SET vacuum_cost_limit = 1", ct);
        await using var run = new NpgsqlCommand("VACUUM big", vacuum) { CommandTimeout = 0 };
        var running = run.ExecuteNonQueryAsync(ct);
        try
        {
            var found = false;
            for (var i = 0; i < 100 && !found; i++)
            {
                await using var poll = new NpgsqlCommand(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_progress_vacuum AS v JOIN pg_stat_activity AS a ON a.pid = v.pid "
                    + "WHERE v.pid = $1 AND a.backend_xmin IS NOT NULL)", source);
                poll.Parameters.AddWithValue(vacuum.ProcessID);
                found = (bool)(await poll.ExecuteScalarAsync(ct))!;
                if (!found)
                {
                    await Task.Delay(100, ct);
                }
            }

            Assert.True(found, "the VACUUM never showed a snapshot in pg_stat_progress_vacuum");

            var major = await MajorAsync(source, ct);
            var sessions = await ReadSessionsAsync(source, PgSessionStatesCollector.BuildQueryText(major), ct);
            Assert.DoesNotContain(sessions, s => s.Pid == vacuum.ProcessID && s.IsHolder);
            Assert.NotEqual(
                vacuum.ProcessID.ToString(System.Globalization.CultureInfo.InvariantCulture),
                await ReadXminSessionHolderAsync(source, XminText(major), ct));
        }
        finally
        {
            run.Cancel();
            try
            {
                await running;
            }
            catch (Exception ex) when (ex is PostgresException or OperationCanceledException)
            {
            }
        }
    }

    [Fact]
    public async Task VirtualGeneratedColumn_DoesNotMakeTheBloatEstimateUnavailable()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = BaseConnectionString();
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        /* The column added after ANALYZE has no pg_stats row, as a virtual column never has. The stand-in
           pg_attribute marks it, so the arm runs on any major. */
        await ExecuteAsync(connection,
            "CREATE TABLE t (a int, b text) WITH (autovacuum_enabled = false); "
            + "INSERT INTO t SELECT g, repeat('x', 100) FROM generate_series(1, 2000) AS g; "
            + "ANALYZE t; "
            + "ALTER TABLE t ADD COLUMN v int; "
            + "CREATE TEMP TABLE fake_attribute AS SELECT attrelid, attname, attnum, attisdropped, atttypid, "
            + "''::\"char\" AS attgenerated FROM pg_catalog.pg_attribute WHERE attrelid = 't'::regclass", ct);

        var sql = PgTableBloatStatsCollector.BuildQueryText(" AND tbl.relname = 't'")
            .Replace("pg_catalog.pg_attribute AS att", "fake_attribute AS att", StringComparison.Ordinal)
            .Replace("s.heap_bytes >= " + PgTableBloatStatsCollector.MinimumHeapBytes, "s.heap_bytes >= 0", StringComparison.Ordinal);

        Assert.True(await EstimateUnavailableAsync(connection, sql, ct));

        await ExecuteAsync(connection, "UPDATE fake_attribute SET attgenerated = 'v' WHERE attname = 'v'", ct);

        Assert.False(await EstimateUnavailableAsync(connection, sql, ct));

        if (await MajorAsync(connection, ct) >= 18)
        {
            await ExecuteAsync(connection,
                "CREATE TABLE real_virtual (a int, v int GENERATED ALWAYS AS (a + 1) VIRTUAL) WITH (autovacuum_enabled = false); "
                + "INSERT INTO real_virtual SELECT g FROM generate_series(1, 2000) AS g; "
                + "ANALYZE real_virtual", ct);
            var real = PgTableBloatStatsCollector.BuildQueryText(" AND tbl.relname = 'real_virtual'")
                .Replace("s.heap_bytes >= " + PgTableBloatStatsCollector.MinimumHeapBytes, "s.heap_bytes >= 0", StringComparison.Ordinal);

            Assert.False(await EstimateUnavailableAsync(connection, real, ct));
        }
    }

    private readonly record struct Session(int Pid, string? Tag, long HorizonAge, bool IsHolder);

    private static string BaseConnectionString()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), SkipReason);
        return connectionString!;
    }

    private static async Task<NpgsqlConnection> OpenAsync(CancellationToken ct)
    {
        var connection = new NpgsqlConnection(BaseConnectionString());
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<int> MajorAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT current_setting('server_version_num')::int / 10000", connection);
        return (int)(await command.ExecuteScalarAsync(ct))!;
    }

    private static Task CreateActivityAsync(NpgsqlConnection connection, CancellationToken ct)
        => ExecuteAsync(connection,
            "CREATE TEMP TABLE fake_activity (pid int, datname text, usename text, application_name text, client_addr inet, "
            + "backend_type text, state text, wait_event_type text, wait_event text, query_id bigint, query text, "
            + "backend_start timestamptz, state_change timestamptz, xact_start timestamptz, query_start timestamptz, "
            + "backend_xmin xid, backend_xid xid, leader_pid int); "
            + "CREATE TEMP TABLE fake_progress (pid int)", ct);

    /* Every session is old enough in its transaction to be reported. */
    private static async Task AddSessionAsync(NpgsqlConnection connection, int pid, string query, string? xmin, int? leaderPid, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "INSERT INTO fake_activity (pid, backend_type, state, query, backend_start, state_change, xact_start, query_start, backend_xmin, leader_pid) "
            + "VALUES ($1, 'client backend', 'active', $2, now() - interval '1 hour', now() - interval '5 minutes', "
            + "now() - interval '5 minutes', now() - interval '5 minutes', $3::text::xid, $4)", connection);
        command.Parameters.AddWithValue(pid);
        command.Parameters.AddWithValue(query);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)xmin ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = (object?)leaderPid ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static string StandIn(string sql)
        => sql.Replace("pg_stat_activity AS a", "fake_activity AS a", StringComparison.Ordinal)
              .Replace("pg_stat_progress_vacuum AS v", "fake_progress AS v", StringComparison.Ordinal);

    private static string XminText(int major) => PgXminHorizonCollector.Instance.BuildQuery(new CollectorContext
    {
        ServerId = -1,
        ServerName = "pm12643",
        CollectionTime = new DateTime(2031, 6, 10, 12, 0, 0, DateTimeKind.Unspecified),
        Deltas = new CollectorDeltaCalculator(),
        Target = new CollectorTargetInfo
        {
            Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major, PostgresVersionNum = major * 10000,
        },
    }).Text;

    private static async Task<List<Session>> SessionsAsync(NpgsqlConnection connection, CancellationToken ct)
        => await ReadSessionsAsync(connection, StandIn(PgSessionStatesCollector.BuildQueryText(await MajorAsync(connection, ct))), ct);

    private static async Task<string?> XminSessionHolderAsync(NpgsqlConnection connection, CancellationToken ct)
        => await ReadXminSessionHolderAsync(connection, StandIn(XminText(await MajorAsync(connection, ct))), ct);

    private static async Task<List<Session>> ReadSessionsAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        var sessions = new List<Session>();
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var tag = reader.GetOrdinal("command_tag");
            sessions.Add(new Session(
                reader.GetInt32(reader.GetOrdinal("pid")),
                reader.IsDBNull(tag) ? null : reader.GetString(tag),
                reader.GetInt64(reader.GetOrdinal("horizon_age")),
                reader.GetBoolean(reader.GetOrdinal("is_horizon_holder"))));
        }

        return sessions;
    }

    private static async Task<string?> ReadXminSessionHolderAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (reader.GetString(0) == "session")
            {
                return reader.GetString(2);
            }
        }

        return null;
    }

    private static async Task<bool> EstimateUnavailableAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), "the table was not returned");
        return reader.GetBoolean(reader.GetOrdinal("estimate_unavailable"));
    }
}
