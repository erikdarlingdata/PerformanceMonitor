/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12134: <c>PG_WAL_SENDER_HEADROOM</c> and <c>PG_REPLICATION_SLOT_HEADROOM</c>. The decision is the newest sample's rows against the limit, the grade is the connection
/// saturation ramp, and the advice names the error the server returns at the limit, the restart, and the parameter group on Aurora.
/// </summary>
public sealed class PgCapacityHeadroomFindingTests
{
    private static Fact? Senders(long used, long limit, bool aurora = false, bool pending = false) =>
        PgCapacityHeadroomFinding.ToFact(new(PgTargetFactKeys.WalSenderHeadroom, used, 30, limit, pending), 7, aurora);

    private static Fact? Slots(long used, long limit, bool aurora = false) =>
        PgCapacityHeadroomFinding.ToFact(new(PgTargetFactKeys.ReplicationSlotHeadroom, used, 30, limit, false), 7, aurora);

    private static Dictionary<string, Fact> Lookup(Fact fact) => new(StringComparer.Ordinal) { [fact.Key] = fact };

    [Fact]
    public void TheShareAtOrAboveTheWarningShare_Fires_AndBelowItDoesNot()
    {
        Assert.Null(Senders(7, 10));
        Assert.Null(Senders(0, 10));
        Assert.Null(Slots(3, 4));

        var atWarning = Senders(8, 10)!;
        Assert.Equal(0.8, atWarning.Value, 6);
        Assert.Equal(8, atWarning.Metadata[PgTargetAdvice.CapacityUsedKey]);
        Assert.Equal(10, atWarning.Metadata[PgTargetAdvice.CapacityLimitKey]);
        Assert.Equal(7, atWarning.ServerId);
        Assert.Equal(1.0, Slots(4, 4)!.Value, 6);
    }

    [Fact]
    public void ALimitOfZeroOrLess_IsTheFeatureOff_AndNeverFires()
    {
        Assert.Null(Senders(2, 0));
        Assert.Null(Slots(2, -1));
    }

    [Fact]
    public void TheGradeIsTheConnectionSaturationRamp_AndRootsACardPastTheOrdinaryLine()
    {
        Assert.Equal(0.5, PgTargetScorer.ScoreBase(Senders(8, 10)!), 6);
        Assert.Equal(0.75, PgTargetScorer.ScoreBase(Senders(17, 20)!), 6);
        Assert.Equal(1.0, PgTargetScorer.ScoreBase(Slots(9, 10)!), 6);
        Assert.False(PgTargetFactKeys.IsConfigAdvisoryRoot(PgTargetFactKeys.WalSenderHeadroom));
        Assert.Null(PgTargetFactKeys.ConfigPgSettingName(PgTargetFactKeys.ReplicationSlotHeadroom));
    }

    [Fact]
    public void TheAdvice_StatesTheErrorTheValueAndTheRestart_AndOnAuroraTheParameterGroup()
    {
        var senders = PgTargetAdvice.Compose(PgTargetFactKeys.WalSenderHeadroom, Lookup(Senders(9, 10, pending: true)!))!;
        Assert.Equal("9 of 10 max_wal_senders are in use (90 percent)", senders.Headline);
        Assert.Contains("number of requested standby connections exceeds max_wal_senders", senders.Investigation);
        Assert.Contains("already waiting for a restart", senders.Investigation);
        Assert.Contains("ALTER SYSTEM SET max_wal_senders = 20;", senders.Remediation);
        Assert.InRange(senders.Remediation.IndexOf("On a managed service", StringComparison.Ordinal), 0, senders.Remediation.IndexOf("ALTER SYSTEM SET max_wal_senders", StringComparison.Ordinal));
        Assert.Contains("restart", senders.Remediation);
        Assert.Contains("parameter group", senders.Remediation);

        var slots = PgTargetAdvice.Compose(PgTargetFactKeys.ReplicationSlotHeadroom, Lookup(Slots(10, 10)!))!;
        Assert.Contains("all replication slots are in use", slots.Investigation);
        Assert.Contains("ALTER SYSTEM SET max_replication_slots = 20;", slots.Remediation);

        var aurora = PgTargetAdvice.Compose(PgTargetFactKeys.ReplicationSlotHeadroom, Lookup(Slots(10, 10, aurora: true)!))!;
        Assert.Contains("parameter group", aurora.Remediation);
        Assert.DoesNotContain("ALTER SYSTEM", aurora.Remediation);

        Assert.NotNull(PgTargetAdvice.Static(PgTargetFactKeys.WalSenderHeadroom));
        Assert.Contains(PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.ReplicationSlotHeadroom)!, r => r.Tool == "get_pg_replication_slots");
    }
}

/// <summary>
/// #12134: the fact through the collector against a real store. The newest sample decides, not an older one, and a sample older than the freshness bound is not the
/// server's state.
/// </summary>
/* #1776 own-store: the test mints its own scratch database through ScratchPostgres. */
public sealed class PgCapacityHeadroomLiveTests
{
    [Fact]
    public async Task TheNewestSampleDecides_ANewerQuietOneClearsIt_AndAStaleOneIsNotCurrent()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the capacity headroom live test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            const string name = "darling-pg-capacity-headroom";
            var serverId = ServerIdHelper.GetDeterministicHashCode(name);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, name, MonitoredEngineKind.Postgres, 17, ct);

            var windowEnd = DateTime.UtcNow.AddMinutes(-1);
            windowEnd = new DateTime(windowEnd.Year, windowEnd.Month, windowEnd.Day, windowEnd.Hour, windowEnd.Minute, 0, DateTimeKind.Utc);
            var naiveEnd = DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified);

            async Task SettingAsync(string setting, string value, bool pending) =>
                await ExecAsync(connection, ct,
                    "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype, source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc) "
                    + "VALUES ($1, $2, $3, $4, $5, $6, NULL, 'Replication', 'postmaster', 'integer', 'configuration file', $6, $6, NULL, 0, $7, NULL)",
                    CollectionIdGenerator.Next(), naiveEnd.AddMinutes(-30), serverId, name, setting, value, pending);

            async Task StandbysAsync(DateTime at, int count)
            {
                for (var i = 0; i < count; i++)
                    await ExecAsync(connection, ct,
                        "INSERT INTO pg_replication_stats (collection_id, collection_time, server_id, server_name, application_name, client_addr, state, sync_state, sync_priority, sent_bytes_behind, write_bytes_behind, flush_bytes_behind, replay_bytes_behind, write_lag_ms, flush_lag_ms, replay_lag_ms, backend_start) VALUES ($1, $2, $3, $4, $5, '10.0.0.2', 'streaming', 'async', 0, 0, 0, 0, 0, 1.0, 1.0, 1.0, $2)",
                        CollectionIdGenerator.Next(), at, serverId, name, "replica" + i);
            }

            async Task SlotsAsync(DateTime at, int count)
            {
                for (var i = 0; i < count; i++)
                    await ExecAsync(connection, ct,
                        "INSERT INTO pg_replication_slot_stats (collection_id, collection_time, server_id, server_name, slot_name, slot_type, plugin, database_name, is_active, active_pid, is_temporary, two_phase, wal_status, safe_wal_size_bytes, retained_wal_bytes, xmin_age, catalog_xmin_age, inactive_since, invalidation_reason, conflicting) VALUES ($1, $2, $3, $4, $5, 'physical', NULL, NULL, FALSE, NULL, FALSE, FALSE, 'reserved', -1, 1000, NULL, NULL, NULL, NULL, FALSE)",
                        CollectionIdGenerator.Next(), at, serverId, name, "slot" + i);
            }

            await SettingAsync("max_wal_senders", "10", pending: true);
            await SettingAsync("max_replication_slots", "4", pending: false);
            /* An older sample, full to the limit, and the newest one beside it. The older one must not decide. */
            await StandbysAsync(naiveEnd.AddMinutes(-6), 10);
            await StandbysAsync(naiveEnd.AddMinutes(-3), 8);
            await SlotsAsync(naiveEnd.AddMinutes(-3), 4);

            var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using (postgres)
            {
                var collector = new PgTargetFactCollector(postgres);
                AnalysisContext Context(DateTime end) => new()
                {
                    ServerId = serverId, ServerName = name, TimeRangeStart = end.AddHours(-4), TimeRangeEnd = end, ServerUtcOffset = TimeSpan.Zero,
                };

                var facts = await collector.CollectFactsAsync(Context(windowEnd));
                var sender = Assert.Single(facts, f => f.Key == PgTargetFactKeys.WalSenderHeadroom);
                Assert.Equal(0.8, sender.Value, 6);
                Assert.Equal(8, sender.Metadata[PgTargetAdvice.CapacityUsedKey]);
                Assert.Equal(1, sender.Metadata[PgTargetAdvice.CapacityPendingRestartKey]);
                var slot = Assert.Single(facts, f => f.Key == PgTargetFactKeys.ReplicationSlotHeadroom);
                Assert.Equal(1.0, slot.Value, 6);
                Assert.Equal(0, slot.Metadata[PgTargetAdvice.CapacityPendingRestartKey]);

                /* A newer sample with two standbys: the old full one is history, and the share is now 0.2. */
                await StandbysAsync(naiveEnd.AddMinutes(-1), 2);
                Assert.DoesNotContain(await collector.CollectFactsAsync(Context(windowEnd)), f => f.Key == PgTargetFactKeys.WalSenderHeadroom);

                /* Half an hour on, the slot sample is stale: the last standby may have left with no row to say so. */
                var later = windowEnd.AddMinutes(30);
                Assert.DoesNotContain(await collector.CollectFactsAsync(Context(later)), f => f.Key == PgTargetFactKeys.ReplicationSlotHeadroom);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object[] args)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var arg in args) command.Parameters.AddWithValue(arg);
        await command.ExecuteNonQueryAsync(ct);
    }
}
