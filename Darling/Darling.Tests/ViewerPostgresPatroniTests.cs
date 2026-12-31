/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using global::Darling.Tests;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>#12875: the rows of the Viewer's Patroni grids.</summary>
/* #1776 own-store: the live fact mints its own scratch database through ScratchPostgres. */
[Collection("viewer-time-statics")]
public sealed class ViewerPostgresPatroniTests
{
    [Fact]
    public void MembersListTheLeaderFirstAndSayUnknownLag()
    {
        var rows = PgDisplay.PatroniMembers(
        [
            new("a", "replica", "start failed", null, null, null, null),
            new("b", "replica", "streaming", 4, 12582912, null, null),
            new("c", "leader", "running", 4, null, null, null),
            new("d", "replica", "in archive recovery", 4, null, null, null),
        ]);

        Assert.Equal(["c", "a", "b", "d"], rows.Select(r => r.Member));
        Assert.Equal("\u2014", rows[0].Lag);
        Assert.Equal("unknown", rows[1].Lag);
        Assert.Equal(PgDisplay.Bytes(12582912), rows[2].Lag);
        Assert.Equal([false, true, false, false], rows.Select(r => r.IsUnhealthy));
    }

    [Fact]
    public void PromotionsShowTheDisplayZoneAndADashForWhatIsMissing()
    {
        var at = new DateTime(2026, 11, 17, 19, 26, 57, DateTimeKind.Utc);
        var savedMode = ViewerTimeHelper.CurrentDisplayMode;
        var savedClock = ViewerTimeHelper.ActiveServerClock;
        try
        {
            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.ServerTime;
            ViewerTimeHelper.ActiveServerClock = ServerClock.FixedOffset(570);

            var rows = PgDisplay.PatroniPromotions([new(3, 1, null, at, "pg1"), new(2, 1, null, null, "")]);

            Assert.Equal("2026-11-18 04:56:57", rows[0].Time);
            Assert.Equal(("\u2014", "\u2014"), (rows[1].Time, rows[1].NewLeader));
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = savedMode;
            ViewerTimeHelper.ActiveServerClock = savedClock;
        }
    }

    /// <summary>The panel reads no stored cluster once the address is removed, and gets the history collector's error while it is set.</summary>
    [Fact]
    public async Task ThePanelReadFollowsTheAddressAndCarriesTheHistoryError()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "DARLING_TEST_PG is not set");
        const int serverId = -128753;
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config_monitored_servers (server_id, name, host, patroni_urls) VALUES ($1, 'patroni', 'patroni.example.test', 'https://pg1:8008')", serverId);
        await new FakePatroni().Ingestor(postgres).IngestClusterAsync(
            serverId, "patroni-viewer", FakePatroni.Options("http://pg1:8008"), FakePatroni.Identifier, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, error_message)
              VALUES (1, $1, 'patroni-viewer', 'pg_patroni_history', $2, 'ERROR', 'address 1: HTTP 500.')",
            serverId, DarlingMcpTestData.Naive(DateTime.UtcNow));
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var read = await viewer.GetPgPatroniAsync(serverId, DateTime.UtcNow, ct);

        Assert.Equal(2, read!.Snapshot!.Members.Count);
        Assert.Contains("HTTP 500", PgDisplay.PatroniHistoryNote(read.HistoryRun, read.HistoryTruncated).Detail!, StringComparison.Ordinal);
        Assert.False(read.HistoryTruncated);

        /* A range that ends before the snapshot shows none of it. */
        Assert.Null((await viewer.GetPgPatroniAsync(serverId, DateTime.UtcNow.AddHours(-1), ct))!.Snapshot);

        await DarlingMcpPgPatroniToolsLiveTests.StoreTimelinesAsync(connection, serverId, 21);
        var cut = await viewer.GetPgPatroniAsync(serverId, DateTime.UtcNow, ct);
        Assert.Equal((20, 21L, true), (cut!.History.Count, cut.History[0].Timeline, cut.HistoryTruncated));
        var older = PgDisplay.PatroniHistoryNote(null, true);
        Assert.NotEqual("", older.Text);
        Assert.Null(older.Detail);
        Assert.Contains(older.Text, PgDisplay.PatroniHistoryNote(cut.HistoryRun, true).Text, StringComparison.Ordinal);

        /* #13660: the runs only explain the snapshot. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE collect.collection_log RENAME COLUMN error_message TO error_gone");
        var unread = await viewer.GetPgPatroniAsync(serverId, DateTime.UtcNow, ct);
        Assert.Equal((2, false, false), (unread!.Snapshot!.Members.Count, unread.RunRead, unread.HistoryRunRead));
        Assert.Contains("not known", PgDisplay.PatroniNote(null, null, DateTime.UtcNow, unread.RunRead), StringComparison.Ordinal);
        Assert.False((await viewer.GetPgBouncerAsync(serverId, DateTime.UtcNow.AddHours(-1), DateTime.UtcNow, 10, ct)).RunRead);

        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE collect.pg_patroni_history RENAME COLUMN reason TO reason_gone");
        var noHistory = await viewer.GetPgPatroniAsync(serverId, DateTime.UtcNow, ct);
        Assert.Equal((2, 0, false), (noHistory!.Snapshot!.Members.Count, noHistory.History.Count, noHistory.HistoryRead));
        Assert.NotEqual("", PgDisplay.PatroniHistoryNote(null, false, historyRead: noHistory.HistoryRead).Text);

        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE config_monitored_servers SET patroni_urls = NULL WHERE server_id = $1", serverId);
        Assert.Null(await viewer.GetPgPatroniAsync(serverId, DateTime.UtcNow, ct));
    }

    [Fact]
    public void TheNoteSaysPausedStaleAndTheLastError()
    {
        var now = DateTime.UtcNow;
        var old = new DarlingPgPatroniReader.PgPatroniSnapshot(now.AddMinutes(-6), "s", "4", true, []);

        var note = PgDisplay.PatroniNote(old, new("ERROR", "address 1: HTTP 503."), now);

        Assert.Contains("paused", note, StringComparison.Ordinal);
        Assert.Contains(PgDisplay.SnapshotTime(old.CollectionTimeUtc), note, StringComparison.Ordinal);
        Assert.Contains("ago", note, StringComparison.Ordinal);
        Assert.Contains("address 1: HTTP 503.", note, StringComparison.Ordinal);
    }

    [Fact]
    public void TheNoteAlwaysShowsTheReadTime_AndCallsOnlyACurrentRangeOld()
    {
        var now = DateTime.UtcNow;
        var fresh = new DarlingPgPatroniReader.PgPatroniSnapshot(now, "s", "4", false, []);
        var past = now.AddDays(-2);
        var beforePast = fresh with { CollectionTimeUtc = past.AddMinutes(-20) };

        /* A range that ends later today is judged at the present time, and one that ended two days ago has no "ago". */
        foreach (var (snapshot, endUtc) in new[] { (fresh, now), (fresh, now.AddHours(8)), (beforePast, past) })
        {
            var note = PgDisplay.PatroniNote(snapshot, new("SUCCESS", null), endUtc);
            Assert.Contains(PgDisplay.SnapshotTime(snapshot.CollectionTimeUtc), note, StringComparison.Ordinal);
            Assert.DoesNotContain("ago", note, StringComparison.Ordinal);
        }
    }
}
