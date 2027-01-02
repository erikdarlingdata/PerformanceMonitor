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
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ViewerBlockingRowsLiveTests
{
    private const int XeServerId = 14681;
    private const int DmvServerId = 14682;
    private const int OtherServerId = 14683;
    private const int ColumnsServerId = 14688;
    private const string Skip = "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live viewer blocking reads.";

    private static readonly DateTime Start = new(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime End = Start.AddHours(1);

    private static Task AddBlockAsync(NpgsqlConnection connection, string table, int server, int minute, int blocked, CancellationToken ct, int blocking = 90, int? collectedMinute = null) =>
        StoreRowSeed.InsertAsync(connection, table, server, "viewer14673-" + server, Start.AddMinutes(collectedMinute ?? minute), ct,
            ("event_time", DateTime.SpecifyKind(Start.AddMinutes(minute), DateTimeKind.Unspecified)), ("database_name", "appdb"),
            ("blocked_spid", blocked), ("blocking_spid", blocking), ("wait_time_ms", 1_000L));

    private static Task AddDeadlockAsync(NpgsqlConnection connection, int server, int minute, string victim, CancellationToken ct, int? collectedMinute = null) =>
        StoreRowSeed.InsertAsync(connection, "deadlocks", server, "viewer14673-" + server, Start.AddMinutes(collectedMinute ?? minute), ct,
            ("deadlock_time", DateTime.SpecifyKind(Start.AddMinutes(minute), DateTimeKind.Unspecified)), ("victim_process_id", victim));

    /// <summary>Copies the table's one row <paramref name="count"/> times, each copy one second older than the one before.</summary>
    private static async Task AddOlderCopiesAsync(NpgsqlConnection connection, string table, string timeColumn, string idColumn, string idValue, int count, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"""
            INSERT INTO collect.{table}
            SELECT copy.*
            FROM collect.{table} AS r
            CROSS JOIN generate_series(1, $1) AS n
            CROSS JOIN LATERAL jsonb_populate_record(r, jsonb_build_object(
                '{timeColumn}', r.{timeColumn} - n * INTERVAL '1 second', '{idColumn}', {idValue})) AS copy
            """, connection);
        command.Parameters.AddWithValue(count);
        Assert.Equal(count, await command.ExecuteNonQueryAsync(ct));
    }

    [Fact]
    public async Task TheBlockingReads_ReturnOneServersEventsOfTheWindow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        foreach (var (table, server, tens) in new[] { ("blocked_process_reports", XeServerId, 50), ("dmv_blocking_snapshots", DmvServerId, 60) })
        {
            await AddBlockAsync(connection, table, server, 10, tens + 1, ct);
            await AddBlockAsync(connection, table, server, 60, tens + 2, ct);
            await AddBlockAsync(connection, table, server, 0, tens + 3, ct);
            await AddBlockAsync(connection, table, server, 61, tens + 4, ct);
            await AddBlockAsync(connection, table, OtherServerId, 30, tens + 9, ct);
        }

        /* Two columns of one type side by side, so a swapped pair shows. */
        await StoreRowSeed.InsertAsync(connection, "blocked_process_reports", ColumnsServerId, "viewer14673-columns", Start.AddMinutes(10), ct,
            ("blocked_spid", 71), ("blocking_spid", 72), ("blocked_ecid", 73), ("blocking_ecid", 74), ("blocked_priority", 75), ("blocking_priority", 76),
            ("blocked_log_used", 77L), ("monitor_loop", 78), ("blocked_transaction_name", "blocked tran"), ("blocking_transaction_name", "blocking tran"),
            ("blocked_isolation_level", "blocked level"), ("blocking_isolation_level", "blocking level"));

        await AddBlockAsync(connection, "blocked_process_reports", XeServerId, 20, 55, ct, blocking: 0);           /* the blocker is unknown */
        await AddBlockAsync(connection, "blocked_process_reports", XeServerId, 15, 57, ct, collectedMinute: 200);  /* collected late */
        await AddBlockAsync(connection, "blocked_process_reports", XeServerId, -5, 58, ct, collectedMinute: 5);

        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var xe = await viewer.GetRecentBlockedProcessReportsAsync(XeServerId, Start, End);
        Assert.Equal(new[] { 52, 55, 57, 51 }, xe.Select(r => r.BlockedSpid));
        var dmv = await viewer.GetRecentBlockedProcessReportsAsync(DmvServerId, Start, End);
        Assert.Equal(new[] { 62, 61 }, dmv.Select(r => r.BlockedSpid));

        var columns = Assert.Single(await viewer.GetRecentBlockedProcessReportsAsync(ColumnsServerId, Start, End));
        Assert.Equal((71, 72, 73, 74, 75, 76, 77L),
            (columns.BlockedSpid, columns.BlockingSpid, columns.BlockedEcid, columns.BlockingEcid, columns.BlockedPriority, columns.BlockingPriority, columns.BlockedLogUsed));
        Assert.Equal(("blocked tran", "blocking tran", "blocked level", "blocking level"),
            (columns.BlockedTransactionName, columns.BlockingTransactionName, columns.BlockedIsolationLevel, columns.BlockingIsolationLevel));

        var chained = Assert.Single(await viewer.GetBlockingPairRowsAsync(ColumnsServerId, Start, End, ct));
        Assert.Equal((71, 73, 72, 74, (int?)78), (chained.BlockedSpid, chained.BlockedEcid, chained.BlockingSpid, chained.BlockingEcid, chained.MonitorLoop));

        /* The chain read takes the window's first instant too, and no row without a blocker. */
        var pairs = await viewer.GetBlockingPairRowsAsync(XeServerId, Start, End, ct);
        Assert.Equal(new[] { 52, 57, 51, 53 }, pairs.Select(r => r.BlockedSpid));

        var xeBars = await viewer.GetBlockingSlicerDataAsync(XeServerId, Start, End, null, ct);
        Assert.Equal(new[] { (10, 1L, false), (15, 1L, false), (20, 1L, false), (60, 1L, false) }, xeBars.Select(b => (Minute(b.BucketTime), (long)b.SessionCount, b.FromSnapshots)));
        var dmvBars = await viewer.GetBlockingSlicerDataAsync(DmvServerId, Start, End, null, ct);
        Assert.Equal(new[] { (10, 1L, true), (60, 1L, true) }, dmvBars.Select(b => (Minute(b.BucketTime), (long)b.SessionCount, b.FromSnapshots)));
    }

    [Fact]
    public async Task TheDeadlockReads_ReturnOneServersDeadlocksOfTheWindow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        await AddDeadlockAsync(connection, XeServerId, 10, "inside", ct);
        await AddDeadlockAsync(connection, XeServerId, 60, "end", ct);
        await AddDeadlockAsync(connection, XeServerId, 0, "start", ct);
        await AddDeadlockAsync(connection, XeServerId, 61, "after", ct);
        await AddDeadlockAsync(connection, XeServerId, 15, "late", ct, collectedMinute: 200);
        await AddDeadlockAsync(connection, XeServerId, -5, "before", ct, collectedMinute: 5);
        await AddDeadlockAsync(connection, OtherServerId, 30, "other server", ct);

        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var rows = await viewer.GetRecentDeadlocksAsync(XeServerId, Start, End, ct);
        Assert.Equal(new[] { "end", "late", "inside" }, rows.Select(r => r.VictimProcessId));
        var bars = await viewer.GetDeadlockSlicerDataAsync(XeServerId, Start, End, ct);
        Assert.Equal(new[] { (10, 1L), (15, 1L), (60, 1L) }, bars.Select(b => (Minute(b.BucketTime), (long)b.SessionCount)));
    }

    [Fact]
    public async Task ABusyWindow_KeepsTheNewestRows()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        /* Each copy's number says how many seconds older than the newest row it is. */
        await AddBlockAsync(connection, "blocked_process_reports", XeServerId, 60, 0, ct, blocking: 9_999);
        await AddOlderCopiesAsync(connection, "blocked_process_reports", "event_time", "blocked_spid", "n", 5_000, ct);
        await AddBlockAsync(connection, "dmv_blocking_snapshots", DmvServerId, 60, 0, ct, blocking: 9_999);
        await AddOlderCopiesAsync(connection, "dmv_blocking_snapshots", "event_time", "blocked_spid", "n", 200, ct);
        await AddDeadlockAsync(connection, XeServerId, 60, "0", ct);
        await AddOlderCopiesAsync(connection, "deadlocks", "deadlock_time", "victim_process_id", "n::text", 50, ct);

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var from = Start.AddHours(-2);

        Assert.Equal(Enumerable.Range(0, 200), (await viewer.GetRecentBlockedProcessReportsAsync(XeServerId, from, End)).Select(r => r.BlockedSpid));
        Assert.Equal(Enumerable.Range(0, 200), (await viewer.GetRecentBlockedProcessReportsAsync(DmvServerId, from, End)).Select(r => r.BlockedSpid));
        Assert.Equal(Enumerable.Range(0, 5_000), (await viewer.GetBlockingPairRowsAsync(XeServerId, from, End, ct)).Select(r => r.BlockedSpid));
        Assert.Equal(Enumerable.Range(0, 50).Select(n => n.ToString(System.Globalization.CultureInfo.InvariantCulture)),
            (await viewer.GetRecentDeadlocksAsync(XeServerId, from, End, ct)).Select(r => r.VictimProcessId));
    }

    private static int Minute(DateTime time) => (int)(time - DateTime.SpecifyKind(Start, time.Kind)).TotalMinutes;
}
