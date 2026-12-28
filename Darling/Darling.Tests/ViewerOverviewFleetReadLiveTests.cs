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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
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
            /* #11968: the history behind the snapshot window is compressed where the cluster has TimescaleDB, and plain rows where it has not. */
            var timescale = await DatabaseStatesOldChunks.PrepareAsync(connection, scratch.ConnectionString, ct);
            await SeedAsync(connection, timescale, ct);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var servers = Ids.Select(id => new DarlingServer(id, "s" + id, "s" + id, true, null)).ToList();
            var tiers = await viewer.GetDeadlockRateThresholdsAsync(ct);

            var perServerReads = new List<int>();
            viewer.SummaryReadHookForTests = perServerReads.Add;
            var now = DateTime.UtcNow;
            var fleet = await viewer.GetServerSummariesAsync(servers, now, tiers, ct);
            /* #11968: the facts the fleet read leaves off come from one read each for the whole fleet, the PostgreSQL target and the servers with no rows among them. */
            var steps = new[]
            {
                await viewer.ReadIdentityCapacityExtraAsync(Ids, now, ct),
                await viewer.ReadDatabaseStatesExtraAsync(Ids, now, ct),
                await viewer.ReadAgentAlertGapsExtraAsync(Ids, now, ct),
                (await viewer.ReadDatabaseProtectionExtraAsync(Ids, now, ct)).Step,
            };
            foreach (var card in fleet.Cards.Values)
            {
                foreach (var step in steps)
                {
                    step(card);
                }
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

            /* The extras seeds reach the read too: a server with a column near its limit, one with a deviating database, one with an alert nobody hears. */
            Assert.NotNull(fleet.Cards[DmvOnly].IdentityCapacity);
            Assert.Equal(1, fleet.Cards[DmvOnly].IdentityCapacity!.ColumnsAtBar);
            Assert.Equal(["Broken"], fleet.Cards[DmvOnly].DatabaseStates!.Deviations.Select(d => d.Database));
            Assert.NotEmpty(fleet.Cards[Busy].AgentAlertGaps);
            Assert.NotNull(fleet.Cards[Busy].DatabaseProtectionChipValue);
            Assert.Null(fleet.Cards[DmvOnly].DatabaseProtectionChipValue);
            Assert.Null(fleet.Cards[NeverCollected].IdentityCapacity);
            Assert.False(fleet.Cards[PgTarget].DatabaseStates!.Collected);
            Assert.Empty(fleet.Cards[NeverCollected].AgentAlertGaps);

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
        c.DatabaseProtectionOverdueCount, string.Join(",", c.AgentAlertGaps.Select(g => g.Code + ":" + string.Join("+", g.Alerts))), c.AgReplicaReason,
        c.DatabaseStates?.Collected, string.Join(",", c.DatabaseStates?.Deviations.Select(d => d.Database + ":" + d.State + ":" + d.Expected) ?? []),
        c.IdentityCapacity?.ColumnsAtBar, c.IdentityCapacity?.CriticalColumns);

    /// <summary>#13925: a server whose protection read fails is reported as not read, and the others keep their chips. A store without the table is
    /// no failure. The failing row holds a date before year 1, which PostgreSQL stores and DateTime cannot hold.</summary>
    [Fact]
    public async Task TheProtectionRead_NamesTheServerItCouldNotRead_AndNoneWhenTheStoreHasNoTable()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live protection read.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            foreach (var (server, created) in new[] { (Busy, "2020-01-01"), (DmvOnly, "0044-03-15 BC") })
            {
                await ExecAsync(connection, ct,
                    "INSERT INTO collect.database_protection (collection_id, collection_time, server_id, server_name, database_name, state_desc, recovery_model_desc, create_date, last_good_checkdb_time, checkdb_state, last_full_backup_time, full_backup_state, last_log_backup_time, log_backup_state) "
                    + "VALUES ($1,$2,$3,'s','Sales','ONLINE','SIMPLE',CAST($4::text AS timestamp),$5,'checked',$6,'recorded',NULL,'not_expected')",
                    CollectionIdGenerator.Next(), Ago(30), server, created, Ago(24 * 60.0), Ago(24 * 60.0 * 20));
            }

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            int[] ids = [Busy, DmvOnly, NeverCollected];
            var read = await viewer.ReadDatabaseProtectionExtraAsync(ids, DateTime.UtcNow, ct);
            var card = new ServerSummaryItem { ServerId = Busy };
            read.Step(card);

            Assert.NotNull(card.DatabaseProtectionChipValue);
            Assert.Equal([DmvOnly], read.NotRead);

            await ExecAsync(connection, ct, "DROP TABLE collect.database_protection CASCADE");
            Assert.Empty((await viewer.ReadDatabaseProtectionExtraAsync(ids, DateTime.UtcNow, ct)).NotRead);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    [Fact]
    public async Task BothCards_ColourDeadlocksOnTheSavedTiers()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live deadlock tier read.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var timescale = await DatabaseStatesOldChunks.PrepareAsync(connection, scratch.ConnectionString, ct);
            await SeedAsync(connection, timescale, ct);

            /* #3368: saved away from the shipped pair, under which two deadlocks an hour are healthy. */
            var saved = new DeadlockRateThresholds(1, 1.5);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await new StoreConfigProvider(postgres).SeedIfEmptyAsync(new DarlingConfig(), ct);
            await ExecAsync(connection, ct, "UPDATE config_alert_settings SET deadlock_warn_per_hour = 1, deadlock_critical_per_hour = 1.5 WHERE id = 1");

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var tiers = await viewer.GetDeadlockRateThresholdsAsync(ct);
            Assert.Equal(saved, tiers);

            var card = await viewer.GetServerSummaryAsync(Busy, "s", tiers, ct);
            var metrics = card.ToHealthMetrics();
            Assert.Equal(HealthSeverity.Critical, card.DeadlockSeverity);
            Assert.Equal(
                ((DeadlockRateThresholds?)saved, card.DeadlockWindow, card.BlockingWindow, card.CollectorCount),
                (metrics.DeadlockRateThresholds, metrics.DeadlockWindow, metrics.BlockingWindow, metrics.CollectorCount));

            /* One read of the settings row serves a refresh: a card carries the pair it is handed and reads none itself. */
            var handed = new DeadlockRateThresholds(7, 9);
            var servers = new[] { new DarlingServer(Busy, "s", "s", true, null) };
            Assert.Equal(handed, (await viewer.GetServerSummaryAsync(Busy, "s", handed, ct)).DeadlockRateThresholds);
            Assert.Equal(handed, (await viewer.GetServerSummariesAsync(servers, DateTime.UtcNow, handed, ct)).Cards[Busy].DeadlockRateThresholds);

            /* The service card, on a server where two deadlocks are the only thing wrong. */
            foreach (var minutes in new[] { 5.5, 30.5 })
            {
                await ExecAsync(connection, ct,
                    "INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, deadlock_graph_xml, database_name) VALUES ($1,$2,$3,'s',$2,'<deadlock/>','db')",
                    CollectionIdGenerator.Next(), Ago(minutes), NullMetrics);
            }

            var now = DateTime.UtcNow;
            var overview = await DarlingFleetReader.GetFleetOverviewAsync(postgres, now.AddHours(-1), now, now, cancellationToken: ct);
            var serviceCard = overview.Cards.Single(c => c.ServerId == NullMetrics);
            var rebuilt = serviceCard.ToHealthMetricsValue;
            Assert.Equal((saved, FleetHealthBand.Critical), (serviceCard.DeadlockRateThresholds, serviceCard.Band));
            Assert.Equal(
                ((DeadlockRateThresholds?)saved, serviceCard.DeadlockWindow, serviceCard.BlockingWindow, serviceCard.CollectorCount),
                (rebuilt.DeadlockRateThresholds, rebuilt.DeadlockWindow, rebuilt.BlockingWindow, rebuilt.CollectorCount));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    private static Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object?[] args) =>
        DarlingMcpTestData.ExecAsync(connection, ct, sql, args.Select(a => a ?? DBNull.Value).ToArray());

    private static async Task SeedAsync(NpgsqlConnection connection, bool timescale, CancellationToken ct)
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

        await SeedExtrasAsync(connection, ct);

        /* #11968: weeks of compressed database_states history older than the snapshot window, behind the servers the identity read judges by that snapshot. */
        await DatabaseStatesOldChunks.SeedAndCompressAsync(connection, [DmvOnly, Busy], LiveClock.NowNotAfterReal(), timescale, ct);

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

    private static async Task SeedExtrasAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        /* Database states: two snapshots, one database that deviates in both (SUSPECT, no expected state), one OFFLINE that does not deviate and one that is fine. The PostgreSQL target has none. */
        /* One snapshot is one instant for every database in it. */
        var snapshotAt = new Dictionary<double, DateTime> { [30.0] = Ago(30), [15.0] = Ago(15) };
        foreach (var (minutes, database, state) in new[] { (30.0, "Sales", "ONLINE"), (30.0, "Orders", "OFFLINE"), (15.0, "Sales", "ONLINE"), (15.0, "Orders", "OFFLINE"), (30.0, "Broken", "SUSPECT"), (15.0, "Broken", "SUSPECT") })
        {
            await ExecAsync(connection, ct,
                "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) VALUES ($1,$2,$3,'s',$4,$6,$5,FALSE)",
                CollectionIdGenerator.Next(), snapshotAt[minutes], DmvOnly, database, state, database == "Sales" ? 5 : database == "Orders" ? 6 : 7);
        }

        /* Identity capacity, scanned a day ago: a column at the critical band, one in a database the snapshot records OFFLINE and one in a database it no
           longer names (both left out of the chip), and a clean database. */
        foreach (var (database, percent) in new[] { ("Sales", 97.0), ("Orders", 98.0), ("Gone", 99.0), ("Clean", 0.0) })
        {
            var at = Ago(24 * 60.0);
            await ExecAsync(connection, ct,
                "INSERT INTO collect.identity_capacity (collection_id, collection_time, server_id, server_name, database_name, column_name, skip_reason) VALUES ($1,$2,$3,'s',$4,NULL,NULL)",
                CollectionIdGenerator.Next(), at, DmvOnly, database);
            if (percent > 0)
            {
                await ExecAsync(connection, ct,
                    "INSERT INTO collect.identity_capacity (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name, data_type, type_precision, last_value, seed_value, increment_value, percent_used) VALUES ($1,$2,$3,'s',$4,'dbo','T','Id','int',10,$5,1,1,$6)",
                    CollectionIdGenerator.Next(), at, DmvOnly, database, (long)(percent * 21474836.47), percent);
            }
        }

        /* Database protection: the busy server's newest capture holds a database whose last full backup is twenty days old (overdue by the shipped ages), the
           other server's holds one backed up and checked a day ago. */
        foreach (var (server, database, fullDaysAgo) in new[] { (Busy, "Sales", 20.0), (DmvOnly, "Archive", 1.0) })
        {
            await ExecAsync(connection, ct,
                "INSERT INTO collect.database_protection (collection_id, collection_time, server_id, server_name, database_name, state_desc, recovery_model_desc, create_date, last_good_checkdb_time, checkdb_state, last_full_backup_time, full_backup_state, last_log_backup_time, log_backup_state) "
                + "VALUES ($1,$2,$3,'s',$4,'ONLINE','SIMPLE',$5,$6,'checked',$7,'recorded',NULL,'not_expected')",
                CollectionIdGenerator.Next(), Ago(30), server, database, Ago(24 * 60.0 * 400), Ago(24 * 60.0), Ago(24 * 60.0 * fullDaysAgo));
        }

        /* Agent alerts: the busy server's newest capture has one alert that tells no operator. The never-collected server has no capture. */
        await ExecAsync(connection, ct,
            "INSERT INTO collect.agent_alerts (collection_id, collection_time, server_id, server_name, alert_id, alert_name, enabled, event_source, message_id, severity, delay_between_responses, occurrence_count, has_notification, operator_count) VALUES ($1,$2,$3,'s',1,'Severity 19',TRUE,'MSSQLSERVER',0,19,300,0,0,0)",
            CollectionIdGenerator.Next(), Ago(10), Busy);
        await ExecAsync(connection, ct,
            "INSERT INTO collect.agent_alerts (collection_id, collection_time, server_id, server_name, alert_id) VALUES ($1,$2,$3,'s',NULL)",
            CollectionIdGenerator.Next(), Ago(10), NullMetrics);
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
