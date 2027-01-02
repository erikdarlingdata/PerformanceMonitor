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
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>Which stored blocking rows the viewer grid lists, from the reports and from the snapshots.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ViewerBlockingReadsRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 11, 13, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = Start.AddHours(1);

    private const int SnapshotOnlyServerId = 14675;

    [Fact]
    public async Task TheGrid_ListsOneServersWindow_ReportsByEventTime_AndSnapshotsByCollectionTime()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        Task Add(string table, int spid, int eventMinute, int? collectedMinute = null, int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, table, server, "pm14673-" + server, Start.AddMinutes(collectedMinute ?? eventMinute), ct,
                ("event_time", Start.AddMinutes(eventMinute)), ("database_name", "appdb"), ("blocked_spid", spid), ("blocking_spid", 900));

        await Add("blocked_process_reports", 51, 0);
        await Add("blocked_process_reports", 52, 20);
        await Add("blocked_process_reports", 53, 60, collectedMinute: 65);   /* collected after the window it happened in */
        await Add("blocked_process_reports", 54, 61);
        await Add("blocked_process_reports", 55, 30, server: OtherServerId);
        await Add("dmv_blocking_snapshots", 61, 0, server: SnapshotOnlyServerId);
        await Add("dmv_blocking_snapshots", 62, 20, server: SnapshotOnlyServerId);
        await Add("dmv_blocking_snapshots", 63, 60, server: SnapshotOnlyServerId);
        await Add("dmv_blocking_snapshots", 64, 61, server: SnapshotOnlyServerId);
        await Add("dmv_blocking_snapshots", 65, 30, server: OtherServerId);

        async Task<IEnumerable<int>> Read(int server) =>
            (await viewer.GetRecentBlockedProcessReportsAsync(server, Start, End, null, ct)).Select(r => r.BlockedSpid).ToArray();

        Assert.Equal([53, 52], await Read(ServerId));
        Assert.Equal([63, 62], await Read(SnapshotOnlyServerId));

        foreach (var (table, server) in new[] { ("blocked_process_reports", ServerId), ("dmv_blocking_snapshots", SnapshotOnlyServerId) })
        {
            for (var i = 0; i < 201; i++)
            {
                await StoreRowSeed.InsertAsync(connection, table, server, "pm14673-" + server, Start.AddMinutes(30).AddSeconds(i), ct,
                    ("event_time", Start.AddMinutes(30).AddSeconds(i)), ("database_name", "appdb"), ("blocked_spid", 1000 + i), ("blocking_spid", 900));
            }
        }

        /* The newest 200: the last row of the window and all but the two oldest of the 201. */
        var newest = Enumerable.Range(1002, 199).Reverse().ToArray();
        Assert.Equal([53, .. newest], await Read(ServerId));
        Assert.Equal([63, .. newest], await Read(SnapshotOnlyServerId));
    }

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live viewer reads.");
        return await ScratchPostgres.CreateAsync(connectionString!, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }
}
