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
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>The rows the session states collector returns (#14673), from stand-in activity tables ahead of pg_catalog.</summary>
/* #1776 own-store: each test makes its own database through ScratchPostgres. */
[Collection("live-postgres")]
public sealed class PgSessionStatesCollectorRowsLiveTests
{
    private sealed record Session(int Pid)
    {
        public string? BackendType { get; init; } = "client backend";
        public string? State { get; init; } = "active";
        public string? Query { get; init; } = "SELECT 1";
        public int SecondsOpen { get; init; } = 300;
        public string? Xmin { get; init; }
        public string? Xid { get; init; }
        public int? LeaderPid { get; init; }
        public long? QueryId { get; init; }
    }

    [Fact]
    public async Task TheOldestHolder_IsReportedFirst_HoweverYoungItsTransaction_AndNobodyIsWhenNothingIsHeld()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenWithStandInsAsync(scratch, ct);

        await AddAsync(connection, [new(105) { SecondsOpen = 5 }], ct);
        Assert.Empty(await SessionsAsync(connection, ct));

        /* The xmin of 102 is from before the transaction counter wrapped, so it is the oldest although its number is the largest. */
        await AddAsync(connection,
        [
            new(101) { Xid = "40" },
            new(102) { Xmin = "4294967000", Xid = "50", SecondsOpen = 5 },
            new(103) { Xmin = "45", Xid = "30" },
            new(104) { State = "idle in transaction", SecondsOpen = 15 },
            new(106) { Xid = "35", SecondsOpen = 5 },
        ], ct);

        var rows = await SessionsAsync(connection, ct);

        Assert.Equal([102, 103, 101, 104], rows.Select(r => r.Pid));
        Assert.Equal([true, false, false, false], rows.Select(r => r.IsHorizonHolder));
        Assert.Equal(rows[0].XminAge, rows[0].HorizonAge);
        Assert.True(rows[0].XminAge > rows[0].XidAge);
        Assert.Equal(rows[1].XidAge, rows[1].HorizonAge);
        Assert.Equal(rows[1].XminAge + 15, rows[1].XidAge);
        Assert.Equal(-1, rows[2].XminAge);
        Assert.Equal(rows[2].XidAge, rows[2].HorizonAge);
        Assert.Equal(rows[1].HorizonAge - 10, rows[2].HorizonAge);
        Assert.Equal((-1L, -1L, -1L), (rows[3].XminAge, rows[3].XidAge, rows[3].HorizonAge));
    }

    [Fact]
    public async Task TheCollectorsOwnSessionAndParallelWorkers_AreNeitherReportedNorCounted()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenWithStandInsAsync(scratch, ct);
        /* 9000001 leads its parallel group and carries its own pid as leader_pid. */
        const int leader = 9000001;
        await AddAsync(connection,
        [
            new(connection.ProcessID) { Xid = "10" },
            new(leader) { LeaderPid = leader, Xid = "30" },
            new(leader + 1) { LeaderPid = leader, BackendType = "parallel worker", Xmin = "20" },
            new(leader + 2) { Xid = "40" },
        ], ct);

        var rows = await SessionsAsync(connection, ct);

        Assert.Equal([leader, leader + 2], rows.Select(r => r.Pid));
        Assert.True(rows[0].IsHorizonHolder);
        Assert.All(rows, r => Assert.Equal((2, 2, 2), (r.TotalSessions, r.ActiveSessions, r.ReportableSessions)));
    }

    [Fact]
    public async Task TheCommandTag_HoldsNoStatementText_AndOnlyAHiddenSessionIsRedacted()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenWithStandInsAsync(scratch, ct);
        await AddAsync(connection,
        [
            new(101) { Query = "UPDATE t SET c = 'private'" },
            new(102) { Query = "TABLE t" },
            new(103) { Query = "COMMIT" },
            new(104) { Query = "private 1" },
            new(105) { Query = "" },
            new(106) { BackendType = "walwriter", State = null, Query = null },
        ], ct);

        var rows = (await SessionsAsync(connection, ct)).OrderBy(r => r.Pid).ToList();

        Assert.Equal(["UPDATE", "TABLE", "COMMIT", "(other)", "(idle)", "(idle)"], rows.Select(r => r.CommandTag));
        Assert.All(rows, r => Assert.False(r.StateIsRedacted));

        /* The server's own view, read by a role that may not see other sessions. The holder's open xid gives at least one row. */
        await using var holder = await OpenAsync(scratch, ct);
        await ExecuteAsync(holder, "BEGIN; SELECT txid_current()", ct);
        await ExecuteAsync(connection, "RESET search_path; SET ROLE pg_signal_backend", ct);

        var hidden = await SessionsAsync(connection, ct);

        Assert.NotEmpty(hidden);
        Assert.All(hidden, r => Assert.Equal((true, "(redacted)", null), (r.StateIsRedacted, r.CommandTag, r.State)));
    }

    [Fact]
    public async Task TheCapture_KeepsTheHundredOldest_AndCountsEveryReportableSession()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenWithStandInsAsync(scratch, ct);
        await AddAsync(connection, Enumerable.Range(0, 101).Select(i => new Session(1000 + i) { Xid = (110 - i).ToString(System.Globalization.CultureInfo.InvariantCulture) }), ct);
        await AddAsync(connection, [new(2000) { SecondsOpen = 5 }], ct);

        var rows = await SessionsAsync(connection, ct);

        Assert.Equal(Enumerable.Range(1, 100).Select(i => 1000 + i).Reverse(), rows.Select(r => r.Pid));
        Assert.All(rows, r => Assert.Equal((101, 102), (r.ReportableSessions, r.TotalSessions)));
    }

    [Fact]
    public async Task TheQueryId_IsReadFromPostgres14_AndIsNullOnAViewWithoutTheColumn()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenWithStandInsAsync(scratch, ct);
        await AddAsync(connection, [new(101) { QueryId = 42 }], ct);

        foreach (var major in new[] { 14, 16, 18 })
        {
            Assert.Equal(42, Assert.Single(await CollectAsync(PgSessionStatesCollector.Instance, connection, major, ct)).QueryId);
        }

        await ExecuteAsync(connection, "ALTER TABLE stand_in.pg_stat_activity DROP COLUMN query_id", ct);
        Assert.Null(Assert.Single(await CollectAsync(PgSessionStatesCollector.Instance, connection, 13, ct)).QueryId);

        await ExecuteAsync(connection, "ALTER TABLE stand_in.pg_stat_activity DROP COLUMN leader_pid", ct);
        Assert.Null(Assert.Single(await CollectAsync(PgSessionStatesCollector.Instance, connection, 12, ct)).QueryId);
    }

    private static Task<List<PgSessionStatesCollector.Row>> SessionsAsync(NpgsqlConnection connection, CancellationToken ct)
        => CollectAsync(PgSessionStatesCollector.Instance, connection, connection.PostgreSqlVersion.Major, ct);

    private static async Task<NpgsqlConnection> OpenWithStandInsAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, """
            CREATE SCHEMA stand_in;
            CREATE TABLE stand_in.pg_stat_activity (LIKE pg_catalog.pg_stat_activity);
            CREATE TABLE stand_in.pg_stat_progress_vacuum (LIKE pg_catalog.pg_stat_progress_vacuum);
            SET search_path = stand_in, pg_catalog;
            """, ct);
        return connection;
    }

    private static async Task AddAsync(NpgsqlConnection connection, IEnumerable<Session> sessions, CancellationToken ct)
    {
        foreach (var session in sessions)
        {
            await using var command = new NpgsqlCommand("""
                INSERT INTO stand_in.pg_stat_activity
                    (pid, backend_type, state, query, backend_start, state_change, xact_start, query_start, backend_xmin, backend_xid, leader_pid, query_id)
                SELECT $1, $2, $3, $4, o.at, o.at, o.at, o.at, $6::xid, $7::xid, $8, $9
                FROM (SELECT clock_timestamp() - make_interval(secs => $5) AS at) AS o
                """, connection);
            Add(command, NpgsqlDbType.Integer, session.Pid);
            Add(command, NpgsqlDbType.Text, session.BackendType);
            Add(command, NpgsqlDbType.Text, session.State);
            Add(command, NpgsqlDbType.Text, session.Query);
            Add(command, NpgsqlDbType.Double, (double)session.SecondsOpen);
            Add(command, NpgsqlDbType.Text, session.Xmin);
            Add(command, NpgsqlDbType.Text, session.Xid);
            Add(command, NpgsqlDbType.Integer, session.LeaderPid);
            Add(command, NpgsqlDbType.Bigint, session.QueryId);
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    private static void Add(NpgsqlCommand command, NpgsqlDbType type, object? value)
        => command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = type, Value = value ?? DBNull.Value });
}
