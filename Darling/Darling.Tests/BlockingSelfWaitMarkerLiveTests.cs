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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10168: <c>get_blocking</c> listed a parallel query's threads waiting on their own session (the same non-zero spid on both
/// sides) as blocking events with nothing on the row, while the counting reads (#6663) left them out. The raw rows stay, each
/// carries <c>self_wait</c>, and the envelope counts them. The flag is <c>BlockingWaits.SelfWaitSql</c>, the text
/// <c>NotSelfWaitSql</c> negates, so the two are checked here against the same seeded rows.
/// </summary>
[Collection("live-postgres")]
public sealed class BlockingSelfWaitMarkerLiveTests
{
    private const string ServerName = "darling-blocking-selfwait-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private const string SkipReason =
        "Set DARLING_TEST_PG to a Postgres connection string to run the live blocking self-wait marker test (it mints its own scratch database).";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task BlockingReader_FlagsAParallelSelfWait_ForBothArms_AndLeavesARealWaitUnflagged()
    {
        await RunAsync(async (postgres, connection, now, ct) =>
        {
            var rows = await DarlingBlockingReader.GetRecentBlockedProcessReportsAsync(postgres, ServerId, now.AddHours(-1), now, 50, ct);

            Assert.Equal(5, rows.Count);
            /* The XE self-wait (93 on both sides) and the DMV self-wait (55 on both sides) are listed, flagged. */
            Assert.Equal(new[] { 55, 93 }, rows.Where(r => r.SelfWait).Select(r => r.BlockedSpid).OrderBy(s => s).ToArray());
            Assert.All(rows.Where(r => r.SelfWait), r => Assert.Equal(r.BlockedSpid, r.BlockingSpid));
            /* A real wait, a report that named no session (0, 0) and an ordinary DMV pair stay false. */
            Assert.Equal(3, rows.Count(r => !r.SelfWait));

            var withXml = await DarlingBlockingReader.GetRecentBlockedProcessReportsWithXmlAsync(postgres, ServerId, now.AddHours(-1), now, 50, ct);
            Assert.Equal(3, withXml.Count);
            Assert.Equal(new[] { 93 }, withXml.Where(r => r.SelfWait).Select(r => r.BlockedSpid).ToArray());
        });
    }

    [Fact]
    public async Task BlockingFlag_AndTheCountingReadsPredicate_AgreeOnTheSameStoredRows()
    {
        await RunAsync(async (postgres, connection, now, ct) =>
        {
            /* The store's own answer for the same rows: the rows NotSelfWaitSql keeps are exactly the rows the flag leaves false. */
            using var kept = new NpgsqlCommand(
                $"SELECT blocked_spid FROM blocked_process_reports WHERE server_id = {ServerId} AND {BlockingWaits.NotSelfWaitSql} ORDER BY blocked_spid", connection);
            var keptSpids = new List<int>();
            await using (var reader = await kept.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct)) keptSpids.Add(reader.GetInt32(0));
            }

            var rows = await DarlingBlockingReader.GetRecentBlockedProcessReportsWithXmlAsync(postgres, ServerId, now.AddHours(-1), now, 50, ct);
            Assert.Equal(keptSpids, rows.Where(r => !r.SelfWait).Select(r => r.BlockedSpid).OrderBy(s => s).ToList());

            /* And the trend, a counting read, counts the rows the flag leaves false (the XE arm: 101 and the (0, 0) report). */
            var trend = await DarlingBlockingTrendReader.GetBlockingTrendAsync(postgres, ServerId, now.AddHours(-1), now, DatabaseFilter.All, ct);
            Assert.Equal(rows.Count(r => !r.SelfWait), trend.Sum(p => p.Count));
        });
    }

    [Fact]
    public async Task GetBlocking_MarksEachRow_AndTheEnvelopeCountsTheMarkedRows()
    {
        await RunAsync(async (postgres, connection, now, ct) =>
        {
            var json = await DarlingMcpBlockingTools.GetBlocking(postgres, ServerName, 1, 50, null, false, null, 150, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            Assert.Equal(5, root.GetProperty("events_returned").GetInt32());
            Assert.Equal(2, root.GetProperty("self_wait_count").GetInt32());
            var events = root.GetProperty("events").EnumerateArray().ToList();
            Assert.Equal(5, events.Count);
            Assert.Equal(2, events.Count(e => e.GetProperty("self_wait").GetBoolean()));
            Assert.All(events.Where(e => e.GetProperty("self_wait").GetBoolean()),
                e => Assert.Equal(e.GetProperty("blocked_spid").GetInt32(), e.GetProperty("blocking_spid").GetInt32()));

            var xml = await DarlingMcpBlockingTools.GetBlockedProcessXml(postgres, ServerName, 1, 50, null, DatabaseFilter.All, cancellationToken: ct);
            using var xmlDoc = JsonDocument.Parse(xml);
            Assert.Equal(1, xmlDoc.RootElement.GetProperty("self_wait_count").GetInt32());
            Assert.Equal(1, xmlDoc.RootElement.GetProperty("reports").EnumerateArray().Count(r => r.GetProperty("self_wait").GetBoolean()));
        });
    }

    /// <summary>XE reports, newest first: a parallel self-wait (93 on both sides, ecid 2 waiting on ecid 1) at -5 min, a real wait
    /// (101 blocked by 901) at -6 and a report that named no session (0, 0) at -7. DMV snapshots, pairs no report covers: a self-wait
    /// (55 on both sides) at -20 and a real pair (301 by 60) at -21.</summary>
    private static async Task RunAsync(Func<NpgsqlDataSource, NpgsqlConnection, DateTime, CancellationToken, Task> body)
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;

        // #1776 own-store: a scratch database, so no other class's chunks shape the store under test (#4650).
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var cs = scratch.ConnectionString;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PrepareStoreAsync(cs, connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            var xe = new (int Minutes, int Blocked, int BlockedEcid, int Blocking, int BlockingEcid)[]
            {
                (5, 93, 2, 93, 1), (6, 101, 0, 901, 0), (7, 0, 0, 0, 0),
            };
            foreach (var (minutes, blocked, blockedEcid, blocking, blockingEcid) in xe)
            {
                var eventTime = DarlingMcpTestData.Naive(now.AddMinutes(-minutes));
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO blocked_process_reports
    (blocked_report_id, collection_time, server_id, server_name, event_time, database_name,
     blocked_spid, blocked_ecid, blocking_spid, blocking_ecid, wait_time_ms, lock_mode,
     blocked_sql_text, blocking_sql_text, blocked_process_report_xml)
VALUES ($1,$2,$3,$4,$5,'A',$6,$7,$8,$9,68000,'X','SELECT 1','UPDATE t SET c = 1','<blocked-process-report/>')",
                    CollectionIdGenerator.Next(), eventTime.AddSeconds(30), ServerId, ServerName, eventTime, blocked, blockedEcid, blocking, blockingEcid);
            }

            foreach (var (minutes, blocked, blocking) in new[] { (20, 55, 55), (21, 301, 60) })
            {
                var at = DarlingMcpTestData.Naive(now.AddMinutes(-minutes));
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO dmv_blocking_snapshots
    (collection_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms, blocking_status)
VALUES ($1,$2,$3,$4,$2,'A',$5,$6,12000,'suspended')",
                    CollectionIdGenerator.Next(), at, ServerId, ServerName, blocked, blocking);
            }

            /* Collector runs that looked at the last hour, so the reads are answers and not gaps (the newest run is inside the Offline threshold, #7167). */
            foreach (var collector in new[] { "blocked_process_report", "dmv_blocking_snapshot" })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, 100, 'SUCCESS', NULL, 0, 80, 20)",
                    CollectionIdGenerator.Next(), ServerId, ServerName, collector, DarlingMcpTestData.Naive(now.AddMinutes(-2)));
            }

            await body(postgres, connection, now, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task PrepareStoreAsync(string connectionString, NpgsqlConnection connection, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        if (await LiveTimescaleProbe.TryEnableAsync(connectionString, ct))
        {
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await using var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection);
            await stop.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM blocked_process_reports WHERE server_id = {ServerId}; DELETE FROM dmv_blocking_snapshots WHERE server_id = {ServerId}; DELETE FROM collection_log WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};",
            connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
