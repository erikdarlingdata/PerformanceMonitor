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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12099: the three triggers of the stalled verdict, each alone, and the healthy case.</summary>
public sealed class StandbyStalledDecideTests
{
    [Fact]
    public void EachTriggerAlone_IsAVerdictNamingOnlyThatCause_AndAHealthyStandbyIsNone()
    {
        var receiver = StandbyStalledFinding.Decide("stopping", "not paused", 0, 1);
        Assert.NotNull(receiver);
        Assert.Equal((true, false, false, 1), (receiver!.ReceiverNotStreaming, receiver.ReplayPaused, receiver.ReplayLagging, receiver.Reasons));

        var paused = StandbyStalledFinding.Decide("streaming", "paused", 0, 1);
        Assert.NotNull(paused);
        Assert.Equal((false, true, false, 1), (paused!.ReceiverNotStreaming, paused.ReplayPaused, paused.ReplayLagging, paused.Reasons));
        Assert.True(StandbyStalledFinding.Decide("streaming", "pause requested", 0, 1)!.ReplayPaused);

        var lagging = StandbyStalledFinding.Decide("streaming", "not paused", 4096, StandbyStalledFinding.ReplayLagSecondsThreshold + 1);
        Assert.NotNull(lagging);
        Assert.Equal((false, false, true, 1), (lagging!.ReceiverNotStreaming, lagging.ReplayPaused, lagging.ReplayLagging, lagging.Reasons));

        Assert.Null(StandbyStalledFinding.Decide("streaming", "not paused", 0, 1));
    }

    [Fact]
    public void ALargeReplayAgeWithNoWalBehind_IsAnIdlePrimary_AndNoReceiverIsNotAStop()
    {
        /* The seconds figure grows on a primary with no writes, so it counts only with bytes above zero. A null receiver is an archive standby. */
        Assert.Null(StandbyStalledFinding.Decide("streaming", "not paused", 0, 86_400));
        Assert.Null(StandbyStalledFinding.Decide("streaming", "not paused", null, 86_400));
        Assert.Null(StandbyStalledFinding.Decide(null, "not paused", null, null));
        Assert.Null(StandbyStalledFinding.Decide("streaming", "not paused", 4096, StandbyStalledFinding.ReplayLagSecondsThreshold));
    }
}

/// <summary>
/// #12099 on a live PostgreSQL. The store half (the cancel differencing, a primary's answer) needs only <c>DARLING_TEST_PG</c>. The collector half runs
/// against a real standby, <c>DARLING_TEST_PG_STANDBY</c> (a hot standby of the <c>DARLING_TEST_PG</c> cluster, built with <c>pg_basebackup -R</c>), and is
/// skipped without it, because no fixture here starts one.
/// </summary>
[Collection("live-postgres")]
public sealed class PgStandbyLiveTests
{
    private static string RequireStore()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the standby live tests.");
        return connectionString!;
    }

    private static string RequireStandby()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG_STANDBY");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG_STANDBY to a connection string for a hot standby of the DARLING_TEST_PG cluster (pg_basebackup -R) to run the collector against a real standby.");
        return connectionString!;
    }

    private static async Task<PgStandbyStatsCollector.Row> CollectAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var major = connection.PostgreSqlVersion.Major;
        await using var command = new NpgsqlCommand(PgStandbyStatsCollector.BuildQueryText(major), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = await PgStandbyStatsCollector.Instance.ReadAsync(reader, null!, ct);
        return Assert.Single(rows);
    }

    private static async Task StoreAsync(NpgsqlConnection store, int serverId, string serverName, PgStandbyStatsCollector.Row row, DateTime at, CancellationToken ct) =>
        await DarlingMcpTestData.ExecAsync(store, ct, @"
INSERT INTO pg_standby_stats
    (collection_id, collection_time, server_id, server_name, receiver_status, sender_host, slot_name, written_lsn, flushed_lsn, replay_lsn,
     last_msg_receipt_time, latest_end_time, last_replay_time, replay_pause_state, replay_lag_bytes, replay_lag_seconds,
     confl_tablespace, confl_lock, confl_snapshot, confl_bufferpin, confl_deadlock, confl_logicalslot)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverName, row.ReceiverStatus, row.SenderHost, row.SlotName,
            row.WrittenLsn, row.FlushedLsn, row.ReplayLsn, row.LastMsgReceiptTime, row.LatestEndTime, row.LastReplayTime, row.ReplayPauseState,
            row.ReplayLagBytes, row.ReplayLagSeconds, row.ConflTablespace, row.ConflLock, row.ConflSnapshot, row.ConflBufferpin, row.ConflDeadlock,
            row.ConflLogicalSlot);

    private static async Task<JsonDocument> ReadToolAsync(string storeConnectionString, string serverName, CancellationToken ct)
    {
        await using var dataSource = NpgsqlDataSource.Create(storeConnectionString);
        return JsonDocument.Parse(await DarlingMcpPgStandbyStatsTools.GetPgStandbyStats(dataSource, serverName, cancellationToken: ct));
    }

    [Fact]
    public async Task TheCollectorQuery_OnARealStandby_ReadsTheReceiver_AndTheRowIsStoredAndRead()
    {
        var ct = TestContext.Current.CancellationToken;
        var standbyConnectionString = RequireStandby();
        await using var standby = new NpgsqlConnection(standbyConnectionString);
        await standby.OpenAsync(ct);

        await using var check = new NpgsqlCommand("SELECT pg_catalog.pg_is_in_recovery()", standby);
        Assert.True((bool)(await check.ExecuteScalarAsync(ct))!, "DARLING_TEST_PG_STANDBY must name a server in recovery.");

        var row = await CollectAsync(standby, ct);
        Assert.Equal("streaming", row.ReceiverStatus);
        Assert.Equal("not paused", row.ReplayPauseState);
        Assert.NotNull(row.ReplayLsn);
        Assert.NotNull(row.FlushedLsn);
        Assert.True(row.ReplayLagBytes >= 0);
        /* A standby with no conflicts reads zero, not NULL: the six counters are real sums over pg_stat_database_conflicts. */
        Assert.NotNull(row.ConflLock);
        Assert.NotNull(row.ConflSnapshot);
        Assert.NotNull(row.ConflTablespace);
        Assert.NotNull(row.ConflBufferpin);
        Assert.NotNull(row.ConflDeadlock);
        Assert.Equal(standby.PostgreSqlVersion.Major >= 16, row.ConflLogicalSlot is not null);
        Assert.Equal(standby.PostgreSqlVersion.Major >= 13, row.WrittenLsn is not null);

        await using var scratch = await ScratchPostgres.CreateAsync(RequireStore(), ct);
        await using var store = new NpgsqlConnection(scratch.ConnectionString);
        await store.OpenAsync(ct);
        await PgMigrations.MigrateAsync(store, ct);
        await DarlingMcpTestData.RegisterServerAsync(store, 912099, "standby-srv", ct);
        await StoreAsync(store, 912099, "standby-srv", row, DateTime.UtcNow.AddMinutes(-1), ct);

        using var doc = await ReadToolAsync(scratch.ConnectionString, "standby-srv", ct);
        var root = doc.RootElement;
        var stored = root.GetProperty("standby");
        Assert.Equal("streaming", stored.GetProperty("receiver_status").GetString());
        Assert.True(stored.GetProperty("receiver_streaming").GetBoolean());
        Assert.Equal("not paused", stored.GetProperty("replay_pause_state").GetString());
        Assert.False(root.GetProperty("stalled").GetProperty("stalled").GetBoolean());
        Assert.Equal(1, root.GetProperty("window").GetProperty("samples").GetInt32());
    }

    [Fact]
    public async Task APausedReplay_ReadsPaused_LeavesTheReceiverStreaming_AndIsStalled_ThenResumes()
    {
        var ct = TestContext.Current.CancellationToken;
        var standbyConnectionString = RequireStandby();
        await using var standby = new NpgsqlConnection(standbyConnectionString);
        await standby.OpenAsync(ct);

        try
        {
            await DarlingMcpTestData.ExecAsync(standby, ct, "SELECT pg_catalog.pg_wal_replay_pause()");
            /* 14 and later report 'pause requested' until replay reaches a stopping point, then 'paused'. 13 reports paused at once. Both are a pause. */
            var paused = await CollectAsync(standby, ct);
            Assert.Contains(paused.ReplayPauseState, new[] { "paused", "pause requested" });
            /* The point of the collector: the receiver is still streaming, so the primary's view reads healthy while nothing is replayed. */
            Assert.Equal("streaming", paused.ReceiverStatus);
            Assert.True(StandbyStalledFinding.Decide(paused.ReceiverStatus, paused.ReplayPauseState, paused.ReplayLagBytes, paused.ReplayLagSeconds)!.ReplayPaused);

            await using var scratch = await ScratchPostgres.CreateAsync(RequireStore(), ct);
            await using var store = new NpgsqlConnection(scratch.ConnectionString);
            await store.OpenAsync(ct);
            await PgMigrations.MigrateAsync(store, ct);
            await DarlingMcpTestData.RegisterServerAsync(store, 912099, "standby-srv", ct);
            await StoreAsync(store, 912099, "standby-srv", paused, DateTime.UtcNow.AddMinutes(-1), ct);

            using var doc = await ReadToolAsync(scratch.ConnectionString, "standby-srv", ct);
            var verdict = doc.RootElement.GetProperty("stalled");
            Assert.True(verdict.GetProperty("stalled").GetBoolean());
            Assert.True(verdict.GetProperty("replay_paused").GetBoolean());
            Assert.False(verdict.GetProperty("receiver_not_streaming").GetBoolean());
            Assert.Equal(1, doc.RootElement.GetProperty("window").GetProperty("samples_replay_paused").GetInt32());
        }
        finally
        {
            await DarlingMcpTestData.ExecAsync(standby, ct, "SELECT pg_catalog.pg_wal_replay_resume()");
        }

        var resumed = await CollectAsync(standby, ct);
        Assert.Equal("not paused", resumed.ReplayPauseState);
        Assert.Null(StandbyStalledFinding.Decide(resumed.ReceiverStatus, resumed.ReplayPauseState, 0, resumed.ReplayLagSeconds));
    }

    [Fact]
    public async Task APgMonitorOnlyLogin_ReadsTheReceiverOnTheStandby()
    {
        var ct = TestContext.Current.CancellationToken;
        var standbyConnectionString = RequireStandby();
        var primaryConnectionString = RequireStore();
        var role = "stby_mon_" + Guid.NewGuid().ToString("N")[..10];

        await using var primary = new NpgsqlConnection(primaryConnectionString);
        await primary.OpenAsync(ct);
        try
        {
            /* Roles are cluster-wide and travel in the WAL, so the login is made on the primary and the standby sees it once it has replayed. */
            await DarlingMcpTestData.ExecAsync(primary, ct, $"CREATE ROLE {role} LOGIN");
            await DarlingMcpTestData.ExecAsync(primary, ct, $"GRANT pg_monitor TO {role}");

            var login = new NpgsqlConnectionStringBuilder(standbyConnectionString) { Username = role, Password = null }.ConnectionString;
            await using var monitor = new NpgsqlConnection(login);
            for (var attempt = 0; ; attempt++)
            {
                try
                {
                    await monitor.OpenAsync(ct);
                    break;
                }
                catch (PostgresException) when (attempt < 50)
                {
                    /* The role has not replayed yet. The wait ends at the first connection that succeeds, not at a fixed time. */
                    await Task.Delay(200, ct);
                }
            }

            await using var superCheck = new NpgsqlCommand("SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user", monitor);
            Assert.False((bool)(await superCheck.ExecuteScalarAsync(ct))!, "the login must not be a superuser, or the check proves nothing about least privilege");

            var row = await CollectAsync(monitor, ct);
            Assert.Equal("streaming", row.ReceiverStatus);
            Assert.NotNull(row.ReplayLsn);
            Assert.NotNull(row.ConflLock);
        }
        finally
        {
            await DarlingMcpTestData.ExecAsync(primary, ct, $"DROP ROLE IF EXISTS {role}");
        }
    }

    [Fact]
    public async Task TheRead_DifferencesTheCancelCounters_DropsAResetStep_AndCountsANullReceiverAsNotStreaming()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireStore(), ct);
        await using var store = new NpgsqlConnection(scratch.ConnectionString);
        await store.OpenAsync(ct);
        await PgMigrations.MigrateAsync(store, ct);
        await DarlingMcpTestData.RegisterServerAsync(store, 912099, "standby-srv", ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        static PgStandbyStatsCollector.Row Sample(string? receiver, long lockCancels, long snapshotCancels) =>
            new(receiver, null, null, null, null, "0/3000000", null, null, null, "not paused", 0, 1.0, 0, lockCancels, snapshotCancels, 0, 0, null);

        /* confl_lock: 5, 8, then 2 (a reset or a dropped database lowers the sum), then 6. Steps are +3, the dropped negative, +4: 7, never -3 and never 4 + 3 + 2. */
        await StoreAsync(store, 912099, "standby-srv", Sample("streaming", 5, 1), now.AddMinutes(-4), ct);
        await StoreAsync(store, 912099, "standby-srv", Sample("streaming", 8, 1), now.AddMinutes(-3), ct);
        await StoreAsync(store, 912099, "standby-srv", Sample("streaming", 2, 4), now.AddMinutes(-2), ct);
        await StoreAsync(store, 912099, "standby-srv", Sample(null, 6, 4), now.AddMinutes(-1), ct);

        using var doc = await ReadToolAsync(scratch.ConnectionString, "standby-srv", ct);
        var cancels = doc.RootElement.GetProperty("conflict_cancels");
        Assert.Equal(7, cancels.GetProperty("lock").GetInt64());
        Assert.Equal(3, cancels.GetProperty("snapshot").GetInt64());
        Assert.Equal(10, cancels.GetProperty("total").GetInt64());
        Assert.Equal(JsonValueKind.Null, cancels.GetProperty("logical_slot").ValueKind);

        var window = doc.RootElement.GetProperty("window");
        Assert.Equal(4, window.GetProperty("samples").GetInt32());
        /* The newest sample has no WAL receiver (an archive standby), which counts as not streaming but is not itself a stalled verdict. */
        Assert.Equal(1, window.GetProperty("samples_receiver_not_streaming").GetInt32());
        Assert.False(doc.RootElement.GetProperty("stalled").GetProperty("stalled").GetBoolean());
    }

    [Fact]
    public async Task AServerThatIsAPrimary_AnswersNotCollected_NamingItsRole()
    {
        var ct = TestContext.Current.CancellationToken;
        var primaryConnectionString = RequireStore();
        await using var primary = new NpgsqlConnection(primaryConnectionString);
        await primary.OpenAsync(ct);
        await using var check = new NpgsqlCommand("SELECT pg_catalog.pg_is_in_recovery(), current_setting('server_version_num')::int / 10000", primary);
        await using (var reader = await check.ExecuteReaderAsync(ct))
        {
            Assert.True(await reader.ReadAsync(ct));
            Assert.False(reader.GetBoolean(0), "DARLING_TEST_PG must be a primary for this check.");
        }

        await using var scratch = await ScratchPostgres.CreateAsync(primaryConnectionString, ct);
        await using var store = new NpgsqlConnection(scratch.ConnectionString);
        await store.OpenAsync(ct);
        await PgMigrations.MigrateAsync(store, ct);
        await DarlingMcpTestData.RegisterServerAsync(store, 912098, "primary-srv", ct);
        /* What the service stores after probing: the role from pg_is_in_recovery() and the major version, on an engine postgres target. */
        await DarlingMcpTestData.ExecAsync(store, ct,
            "UPDATE servers SET engine_kind = 'postgres', postgres_major_version = $1, is_in_recovery = FALSE WHERE server_id = 912098", primary.PostgreSqlVersion.Major);

        using var doc = await ReadToolAsync(scratch.ConnectionString, "primary-srv", ct);
        Assert.Equal("not_collected", doc.RootElement.GetProperty("status").GetString());
        Assert.Contains("this server is a primary", doc.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
    }
}
