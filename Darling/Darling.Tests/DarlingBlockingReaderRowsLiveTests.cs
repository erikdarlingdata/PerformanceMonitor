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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>The blocking and deadlock lists cover one server and one window, newest first, and hold as many rows as the caller asked for.</summary>
/* #1776 own-store: every test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class DarlingBlockingReaderRowsLiveTests
{
    private const int ServerId = 14684;
    private const int OtherServerId = 14685;
    private static readonly DateTime Start = new(2026, 7, 18, 10, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = Start.AddHours(1);

    [Fact]
    public async Task BlockingLists_CoverOneServerAndWindow_AndReadTheirOwnPlanFlags()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            Task Report(int server, int spid, int minute, string? xml, string? plan, long id) =>
                StoreRowSeed.InsertAsync(connection, "blocked_process_reports", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                    ("blocked_report_id", id), ("blocked_spid", spid), ("blocking_spid", spid + 500), ("database_name", "db" + spid),
                    ("contentious_object", "dbo.t" + spid), ("blocked_process_report_xml", xml), ("blocked_query_plan_xml", plan), ("blocking_query_plan_xml", plan));
            Task Snapshot(int server, int spid, int minute) =>
                StoreRowSeed.InsertAsync(connection, "dmv_blocking_snapshots", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                    ("blocked_spid", spid), ("blocking_spid", spid + 500), ("contentious_object", "dbo.t" + spid));

            await Report(ServerId, 101, 0, "<r/>", null, 1);    /* the window leaves out its start */
            await Report(ServerId, 102, 30, "<r/>", null, 2);
            await Report(ServerId, 103, 40, "", "<p/>", 3);
            await Report(ServerId, 104, 60, "<r/>", "", 4);    /* and includes its end */
            await Report(ServerId, 107, 45, null, null, 7);
            await Report(ServerId, 105, 61, "<r/>", null, 5);
            await Report(OtherServerId, 106, 30, "<r/>", "<p/>", 2); /* the same key on another server */
            await Snapshot(ServerId, 201, 0);
            await Snapshot(ServerId, 202, 35);
            await Snapshot(ServerId, 203, 60);
            await Snapshot(ServerId, 204, 61);
            await Snapshot(OtherServerId, 205, 35);

            var rows = await DarlingBlockingReader.GetRecentBlockedProcessReportsAsync(postgres, ServerId, Start, End, 50, ct);
            Assert.Equal(new[] { 102, 103, 104, 107, 202, 203 }, rows.Select(r => r.BlockedSpid).Order());
            Assert.All(rows, r => Assert.Equal("dbo.t" + r.BlockedSpid, r.ContentiousObject));

            var reports = rows.Where(r => r.Source != BlockedProcessAlertRow.DmvSnapshotSource).ToList();
            Assert.Equal(new[] { 104, 107, 103, 102 }, reports.Select(r => r.BlockedSpid));
            await DarlingBlockingReader.ReadBlockedPlanFlagsAsync(postgres, ServerId, reports, ct);
            Assert.Equal(new[] { false, false, true, false }, reports.Select(r => r.HasBlockedPlan));
            Assert.Equal(new[] { false, false, true, false }, reports.Select(r => r.HasBlockingPlan));

            var withXml = await DarlingBlockingReader.GetRecentBlockedProcessReportsWithXmlAsync(postgres, ServerId, Start, End, 50, ct);
            Assert.Equal(new[] { 104, 102 }, withXml.Select(r => r.BlockedSpid));

            /* A caller that asks for more rows than a page used to hold gets them. */
            await CopyAsync(connection, "blocked_process_reports", "event_time", "blocked_spid", 102, ct);
            await CopyAsync(connection, "dmv_blocking_snapshots", "event_time", "blocked_spid", 202, ct);
            var many = await DarlingBlockingReader.GetRecentBlockedProcessReportsAsync(postgres, ServerId, Start, End, 2_000, ct);
            Assert.Equal(304, many.Count(r => r.Source != BlockedProcessAlertRow.DmvSnapshotSource));
            Assert.Equal(302, many.Count(r => r.Source == BlockedProcessAlertRow.DmvSnapshotSource));
            Assert.Equal(302, (await DarlingBlockingReader.GetRecentBlockedProcessReportsWithXmlAsync(postgres, ServerId, Start, End, 2_000, ct)).Count);
        });
    }

    [Fact]
    public async Task DeadlockLists_CoverOneServerAndWindow_AndReadTheirOwnPlanFlags()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            Task Deadlock(int server, string victim, int minute, string? graph, string? plan, long id) =>
                StoreRowSeed.InsertAsync(connection, "deadlocks", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                    ("deadlock_id", id), ("victim_process_id", victim), ("database_name", "db" + victim), ("deadlock_graph_xml", graph), ("victim_query_plan_xml", plan));

            await Deadlock(ServerId, "start", 0, "<deadlock/>", null, 1);
            await Deadlock(ServerId, "a", 30, "<deadlock/>", null, 2);
            await Deadlock(ServerId, "b", 40, "", "<p/>", 3);
            await Deadlock(ServerId, "end", 60, "<deadlock/>", "", 4);
            await Deadlock(ServerId, "bare", 45, null, null, 7);
            await Deadlock(ServerId, "after", 61, "<deadlock/>", null, 5);
            await Deadlock(OtherServerId, "other", 30, "<deadlock/>", "<p/>", 2);

            var rows = await DarlingBlockingReader.GetRecentDeadlocksAsync(postgres, ServerId, Start, End, 50, cancellationToken: ct);
            Assert.Equal(new[] { ("end", "dbend"), ("bare", "dbbare"), ("b", "dbb"), ("a", "dba") }, rows.Select(r => (r.VictimProcessId!, r.DatabaseName!)));
            await DarlingBlockingReader.ReadVictimPlanFlagsAsync(postgres, ServerId, rows, ct);
            Assert.Equal(new[] { false, false, true, false }, rows.Select(r => r.HasVictimPlan));

            var newest = await DarlingBlockingReader.GetRecentDeadlocksAsync(postgres, ServerId, Start, End, 1, cancellationToken: ct);
            Assert.Equal(new[] { "end" }, newest.Select(r => r.VictimProcessId));
            var graphs = await DarlingBlockingReader.GetRecentDeadlocksAsync(postgres, ServerId, Start, End, 50, graphOnly: true, ct);
            Assert.Equal(new[] { "end", "a" }, graphs.Select(r => r.VictimProcessId));

            await CopyAsync(connection, "deadlocks", "deadlock_time", "deadlock_id", 2, ct);
            Assert.Equal(304, (await DarlingBlockingReader.GetRecentDeadlocksAsync(postgres, ServerId, Start, End, 2_000, cancellationToken: ct)).Count);
            Assert.Equal(302, (await DarlingBlockingReader.GetRecentDeadlocksAsync(postgres, ServerId, Start, End, 2_000, graphOnly: true, ct)).Count);
        });
    }

    /* The reader drops a row outside the page, so only the statement's own rows show that both keys bound the read. */
    [Fact]
    public async Task ThePlanFlagStatements_ReadOnlyThePagesKeys()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var found = new List<(string Table, DateTime Time, long Id)>();
            foreach (var (table, idColumn, sql) in new[]
            {
                ("blocked_process_reports", "blocked_report_id", DarlingBlockingReader.BlockedPlanFlagsSql),
                ("deadlocks", "deadlock_id", DarlingBlockingReader.DeadlockVictimPlanFlagsSql),
            })
            {
                foreach (var (server, minute, id) in new[]
                {
                    (ServerId, 30, 2L), (ServerId, 40, 3L),
                    (ServerId, 31, 2L),         /* the page's id at another time */
                    (ServerId, 30, 9L),         /* the page's time with another id */
                    (OtherServerId, 30, 2L),
                })
                {
                    await StoreRowSeed.InsertAsync(connection, table, server, "pm14673-" + server, Start.AddMinutes(minute), ct, (idColumn, id));
                }

                await using var command = postgres.CreateCommand(sql);
                command.Parameters.AddWithValue(ServerId);
                command.Parameters.AddWithValue(new[] { Start.AddMinutes(30), Start.AddMinutes(40) });
                command.Parameters.AddWithValue(new[] { 2L, 3L });
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    found.Add((table, reader.GetDateTime(0), reader.GetInt64(1)));
                }
            }

            Assert.Equal(
                new[]
                {
                    ("blocked_process_reports", Start.AddMinutes(30), 2L), ("blocked_process_reports", Start.AddMinutes(40), 3L),
                    ("deadlocks", Start.AddMinutes(30), 2L), ("deadlocks", Start.AddMinutes(40), 3L),
                },
                found.Order());
        });
    }

    /// <summary>Adds 300 copies of this server's row whose <paramref name="key"/> is <paramref name="value"/>, each with its own key and its own second.</summary>
    private static async Task CopyAsync(NpgsqlConnection connection, string table, string timeColumn, string key, int value, CancellationToken ct)
    {
        await using var copy = new NpgsqlCommand($"""
            INSERT INTO collect.{table}
            SELECT (jsonb_populate_record(t, jsonb_build_object('{key}', 1000 + n, '{timeColumn}', t.{timeColumn} + n * interval '1 second'))).*
            FROM collect.{table} AS t CROSS JOIN generate_series(1, 300) AS n
            WHERE t.server_id = {ServerId} AND t.{key} = {value}
            """, connection);
        Assert.Equal(300, await copy.ExecuteNonQueryAsync(ct));
    }

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run these live reads.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, postgres, ct);
    }
}
