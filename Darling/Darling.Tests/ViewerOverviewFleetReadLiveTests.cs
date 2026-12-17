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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11968: the Overview's cards from one fleet-wide read carry the values the per-server summary read gives the same servers in the same window, the
/// edge servers included (never collected, offline, a NULL metric, no data in a table, a PostgreSQL counter). Gated on DARLING_TEST_PG.
/// </summary>
/* #1776 own-store: this fact mints its own scratch database through ScratchPostgres. */
[Collection("live-postgres")]
public sealed class ViewerOverviewFleetReadLiveTests
{
    private const int Busy = 9201;
    private const int DmvOnly = 9202;
    private const int NeverCollected = 9203;
    private const int Offline = 9204;
    private const int PgTarget = 9205;
    private const int NullMetrics = 9206;

    private static readonly int[] Ids = [Busy, DmvOnly, NeverCollected, Offline, PgTarget, NullMetrics];

    private static DateTime Ago(double minutes) => DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-minutes), DateTimeKind.Unspecified);

    [Fact]
    public async Task TheFleetReadsCards_EqualThePerServerSummaryReads_AndMakeNoPerServerRead()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Overview fleet read pin.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await SeedAsync(connection, ct);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var servers = Ids.Select(id => new DarlingServer(id, "s" + id, "s" + id, true, null)).ToList();
            var tiers = await viewer.GetDeadlockRateThresholdsAsync(ct);

            var perServerReads = new List<int>();
            viewer.SummaryReadHookForTests = perServerReads.Add;
            var now = DateTime.UtcNow;
            var fleet = await viewer.GetServerSummariesAsync(servers, now, tiers, ct);
            foreach (var card in fleet.Cards.Values)
            {
                await viewer.ReadSummaryExtrasAsync(card, now, ct);
            }

            /* The fleet read answers every server and calls the per-server summary read for none. */
            Assert.Empty(perServerReads);
            Assert.Equal(Ids.Order(), fleet.Cards.Keys.Order());

            /* The seeds reach the read: the figures below are not the empty card's. */
            Assert.Equal(3, fleet.Cards[Busy].BlockingCount);
            Assert.Equal(2, fleet.Cards[Busy].DeadlockCount);
            Assert.Equal(6, fleet.Cards[DmvOnly].BlockingCount > 0 ? 6 : 0);
            Assert.Equal(33.0, fleet.Cards[PgTarget].InstanceCpuPercent);
            Assert.True(fleet.Cards[PgTarget].PgDeadlockIntervals > 0);
            Assert.Null(fleet.Cards[NullMetrics].OtherProcessCpuPercent);
            Assert.Null(fleet.Cards[NeverCollected].LastCollectionTime);
            Assert.NotNull(fleet.Cards[Busy].TotalThreads);

            foreach (var server in servers)
            {
                var expected = await viewer.GetServerSummaryAsync(server.ServerId, server.DisplayName, tiers, ct);
                var actual = fleet.Cards[server.ServerId];
                expected.IsPostgres = actual.IsPostgres = server.ServerId == PgTarget;
                expected.ApplyFreshness(now);
                actual.ApplyFreshness(now);
                Assert.Equal(Describe(expected), Describe(actual));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    /// <summary>Every figure a card shows and every band its colours come from.</summary>
    private static string Describe(ServerSummaryItem c) => string.Join(
        "|",
        c.ServerId, c.CpuPercent, c.OtherProcessCpuPercent, c.InstanceCpuPercent, c.AcuUtilizationPercent, c.MaxConfiguredAcu, c.MemoryMb, c.BufferPoolMb,
        c.GrantedMemoryMb, c.MemoryWaiterCount, c.MemoryTimeoutCount, c.MemoryForcedCount, c.BlockingCount, c.PeakSnapshotWaitMs, c.MaxBlockingWaitMs,
        c.LastBlockingMinutesAgo, c.DeadlockCount, c.LastDeadlockMinutesAgo, c.PgDeadlockIntervals, c.PgBlockingCapturesTotal, c.PgBlockingCapturesWithBlocking,
        c.TotalThreads, c.CurrentWorkers, c.ThreadsWaitingForCpu, c.RequestsWaitingForThreads, c.HealthyCollectorCount, c.WarningCollectorCount,
        c.NotCollectedCollectorCount, c.NoPermissionCollectorCount, c.FailedCollectorCount, c.CollectorCount, c.DeadlockCollectorBand, c.PgDeadlockCollectorBand,
        c.LastCollectionTime?.Ticks, c.CardStatus, c.CpuSeverity, c.MemorySeverity, c.BlockingSeverity, c.DeadlockSeverity, c.ThreadsSeverity,
        c.CollectorSeverity, c.OverallMetricSeverity, c.IdentityCapacityDisplay, c.DatabaseStateDisplay, c.DatabaseProtectionChipValue,
        c.DatabaseProtectionOverdueCount, c.AgentAlertGaps.Count, c.AgReplicaReason);

    private static Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object?[] args) =>
        DarlingMcpTestData.ExecAsync(connection, ct, sql, args.Select(a => a ?? DBNull.Value).ToArray());

    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var id in Ids)
        {
            await ExecAsync(connection, ct,
                "INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_engine_edition, engine_kind) VALUES ($1, $2, $2, TRUE, 0, $3)",
                id, "s" + id, MonitoredEngineKind.SqlServer);
        }

        /* Collections: recent for every server but the never-collected one, and three days old for the offline one. */
        foreach (var (id, at) in new[] { (Busy, Ago(0.5)), (DmvOnly, Ago(1.5)), (PgTarget, Ago(0.5)), (NullMetrics, Ago(2.5)), (Offline, Ago(3 * 24 * 60.0)) })
        {
            await ExecAsync(connection, ct,
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status) VALUES ($1, $2, $3, 'wait_stats', $4, 'SUCCESS')",
                CollectionIdGenerator.Next(), id, "s" + id, at);
        }

        /* CPU: a fresh reading, a NULL other-process figure, and a reading from long ago that is no longer current. */
        await CpuAsync(connection, ct, Busy, Ago(1.5), 40, 10);
        await CpuAsync(connection, ct, DmvOnly, Ago(1.5), 12, 3);
        await CpuAsync(connection, ct, NullMetrics, Ago(1.5), 55, null);
        await CpuAsync(connection, ct, Offline, Ago(3 * 24 * 60.0), 90, 5);

        /* Memory: one with a NULL buffer pool, and the busy server's newest of two. */
        await MemoryAsync(connection, ct, Busy, Ago(10), 4000m, 2000m);
        await MemoryAsync(connection, ct, Busy, Ago(1.5), 5000m, 3000m);
        await MemoryAsync(connection, ct, NullMetrics, Ago(1.5), 6000m, null);

        /* Grants: two pools at the newest instant and the small-query semaphore, which the card leaves out. */
        foreach (var (at, semaphore, pool, waiters) in new[] { (Ago(9), (short)0, 1, 1), (Ago(1.5), (short)0, 1, 4), (Ago(1.5), (short)0, 2, 2), (Ago(1.5), (short)1, 3, 7) })
        {
            await ExecAsync(connection, ct,
                "INSERT INTO memory_grant_stats (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id, available_memory_mb, granted_memory_mb, waiter_count, timeout_error_count_delta, forced_grant_count_delta) VALUES ($1,$2,$3,'s',$4,$5,100,$6,$7,1,2)",
                CollectionIdGenerator.Next(), at, Busy, semaphore, pool, 50.5m, waiters);
        }

        await ExecAsync(connection, ct,
            "INSERT INTO cpu_scheduler_stats (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count, total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, total_active_request_count, total_queued_request_count, total_blocked_task_count, total_active_parallel_thread_count, runnable_percent, worker_thread_exhaustion_warning, runnable_tasks_warning, blocked_tasks_warning, queued_requests_warning, total_physical_memory_kb, available_physical_memory_kb, physical_memory_pressure_warning, total_node_count, nodes_online_count, offline_cpu_count, offline_cpu_warning) VALUES ($1,$2,$3,'s',512,8,8,60,5,100,7.5,40,12,2,20,12.5,false,true,false,true,65536000,32768000,false,1,1,0,false)",
            CollectionIdGenerator.Next(), Ago(1.5), Busy);

        /* Blocking: reports, each a wait of its own, on the busy server. Snapshots only, climbing, on the other. */
        for (var i = 0; i < 3; i++)
        {
            await ExecAsync(connection, ct,
                "INSERT INTO blocked_process_reports (blocked_report_id, collection_time, server_id, server_name, event_time, wait_time_ms, database_name, blocked_spid, blocking_spid) VALUES ($1,$2,$3,'s',$2,$4,'db',$5,50)",
                CollectionIdGenerator.Next(), Ago(5 + i), Busy, 5000L * (i + 1), 100 + i);
        }

        for (var i = 0; i < 6; i++)
        {
            await ExecAsync(connection, ct,
                "INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms, blocking_status) VALUES ($1,$2,$3,'s',$2,'db',60,61,$4,'suspended')",
                CollectionIdGenerator.Next(), Ago(8 - i), DmvOnly, 30000L + (i * 60000L));
        }

        /* Deadlocks: two in the window and one old, on the busy server. One old one only, on the other. */
        foreach (var (id, at) in new[] { (Busy, Ago(5.5)), (Busy, Ago(30.5)), (Busy, Ago(2 * 24 * 60.0)), (DmvOnly, Ago(2 * 24 * 60.0)) })
        {
            await ExecAsync(connection, ct,
                "INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, deadlock_graph_xml, database_name) VALUES ($1,$2,$3,'s',$2,'<deadlock/>','db')",
                CollectionIdGenerator.Next(), at, id);
        }

        /* A PostgreSQL target: instance CPU with no capacity sample, and a deadlock counter that steps up. */
        await ExecAsync(connection, ct,
            "INSERT INTO pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent, acu_utilization_percent, serverless_capacity_acu, max_configured_acu) VALUES ($1,$2,$3,'s',$2,33.0,NULL,NULL,NULL)",
            CollectionIdGenerator.Next(), Ago(1.5), PgTarget);
        foreach (var (minutes, deadlocks) in new[] { (4.5, 0L), (3.5, 1L), (2.5, 1L), (1.5, 3L) })
        {
            await ExecAsync(connection, ct,
                "INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset) VALUES ($1,$2,$3,'s','appdb',100,0,100,9000,0,0,$4,NULL)",
                CollectionIdGenerator.Next(), Ago(minutes), PgTarget, deadlocks);
        }
    }

    private static Task CpuAsync(NpgsqlConnection connection, CancellationToken ct, int id, DateTime at, int sql, int? other) =>
        ExecAsync(connection, ct,
            "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization) VALUES ($1,$2,$3,'s',$2,$4,$5)",
            CollectionIdGenerator.Next(), at, id, sql, other);

    private static Task MemoryAsync(NpgsqlConnection connection, CancellationToken ct, int id, DateTime at, decimal total, decimal? bufferPool) =>
        ExecAsync(connection, ct,
            "INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_server_memory_mb, target_server_memory_mb, buffer_pool_mb) VALUES ($1,$2,$3,'s',$4,8000,$5)",
            CollectionIdGenerator.Next(), at, id, total, bufferPool);
}
