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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the class reads the database DarlingSpeedBudgetSeedFixture seeds on the DARLING_TEST_PG cluster (scale 0.01, no service-state
   phases) and the fixture drops it through LiveStoreCleanup.RunOwnedAsync. #11715 phase 2, part F4. */

/// <summary>
/// The PostgreSQL target and store-health families of the speed-budget seed hold rows in the shape their reads filter on (#11715): each assertion is
/// the filter of the read that answered empty, unavailable or not_collected without it.
/// </summary>
public sealed class DarlingSpeedBudgetStorePgAndStoreTests : IClassFixture<DarlingSpeedBudgetSeedFixture>
{
    private readonly DarlingSpeedBudgetSeedFixture _fixture;

    public DarlingSpeedBudgetStorePgAndStoreTests(DarlingSpeedBudgetSeedFixture fixture) => _fixture = fixture;

    private DarlingSeeded Seeded
    {
        get
        {
            Assert.SkipWhen(_fixture.Seeded is null, "Set DARLING_TEST_PG to a Postgres connection string to run the speed-budget seed tests.");
            return _fixture.Seeded!;
        }
    }

    private async Task<long> CountAsync(string sql)
    {
        await using var connection = new NpgsqlConnection(Seeded.ConnectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        return Convert.ToInt64(await command.ExecuteScalarAsync(TestContext.Current.CancellationToken));
    }

    private int PgServerId => Seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.PostgreSql).ServerId;

    [Fact]
    public async Task PostgreSqlTarget_HasRisingCountersServerWideSettingsAndRankedLogEvents()
    {
        var pg = PgServerId;

        /* The I/O and database trends difference consecutive snapshots: a counter that never rises reads as an idle window. */
        Assert.True(await CountAsync($@"SELECT count(*) FROM (SELECT reads - lag(reads) OVER (PARTITION BY backend_type, object_type, context ORDER BY collection_time) AS d
            FROM collect.pg_io_stats WHERE server_id = {pg}) x WHERE d > 0") > 0, "pg_io_stats has no rising counter");
        Assert.True(await CountAsync($@"SELECT count(*) FROM (SELECT xact_commit - lag(xact_commit) OVER (PARTITION BY database_name ORDER BY collection_time) AS d
            FROM collect.pg_database_stats WHERE server_id = {pg}) x WHERE d > 0") > 0, "pg_database_stats has no rising counter");

        /* The configuration reads take the newest server-wide snapshot: no database and no role name. */
        Assert.True(await CountAsync($@"SELECT count(*) FROM collect.pg_server_config WHERE server_id = {pg} AND database_name IS NULL AND role_name IS NULL
            AND name = 'log_min_duration_statement'") > 0, "pg_server_config has no server-wide logging setting");
        Assert.True(await CountAsync($@"SELECT count(*) FROM (SELECT setting, lag(setting) OVER (PARTITION BY name ORDER BY collection_time) AS prev
            FROM collect.pg_server_config WHERE server_id = {pg} AND database_name IS NULL AND role_name IS NULL) x WHERE prev IS NOT NULL AND setting IS DISTINCT FROM prev") > 0,
            "no setting changes value between snapshots");

        /* The log reads rank by severity and need the line hash. */
        Assert.True(await CountAsync($@"SELECT count(*) FROM collect.pg_log_events WHERE server_id = {pg} AND severity = 'ERROR' AND raw_line_hash IS NOT NULL
            AND occurred_at > now() AT TIME ZONE 'UTC' - interval '24 hours'") > 0, "no ranked log event in the last day");
    }

    [Fact]
    public async Task StoreLogCensus_HasCapturesEventsCheckpointsAndLockWaits()
    {
        Assert.True(await CountAsync("SELECT count(*) FROM collect.store_log_captures WHERE capture_time > now() AT TIME ZONE 'UTC' - interval '24 hours'") > 0, "no store-log capture in the last day");
        Assert.True(await CountAsync("SELECT count(*) FROM collect.store_log_events WHERE capture_time > now() AT TIME ZONE 'UTC' - interval '24 hours'") > 0, "no store-log event in the last day");
        Assert.True(await CountAsync("SELECT count(*) FROM collect.store_checkpoints WHERE started_at > now() AT TIME ZONE 'UTC' - interval '24 hours' AND reason = 'wal'") > 0, "no checkpoint in the last day");
        Assert.True(await CountAsync("SELECT count(*) FROM collect.store_lock_waits WHERE wait_started_at > now() AT TIME ZONE 'UTC' - interval '7 days' AND outcome = 'acquired'") > 0, "no lock wait");
    }

    [Fact]
    public async Task StoreSelfTelemetry_HasHourlyRowsForTheWeek()
    {
        Assert.True(await CountAsync("SELECT count(*) FROM collect.store_pass_steps WHERE started_at > now() AT TIME ZONE 'UTC' - interval '24 hours'") > 0, "no pass step in the last day");
        Assert.True(await CountAsync("SELECT count(*) FROM collect.store_connection_slots WHERE sample_time > now() AT TIME ZONE 'UTC' - interval '1 hour'") > 0, "no connection sample in the last hour");
        Assert.True(await CountAsync("SELECT count(DISTINCT metric_time::date) FROM collect.collector_cost") >= 5, "the collector cost has no baseline days");
        Assert.True(await CountAsync("SELECT count(*) FROM collect.store_metrics") > 0, "no store self-metrics");
        Assert.True(await CountAsync("SELECT count(*) FROM collect.store_setting_state") > 0, "no settings baseline");
        Assert.True(await CountAsync("SELECT count(*) FROM collect.store_setting_changes") > 0, "no setting change");
        Assert.True(await CountAsync("SELECT count(*) FROM collect.store_statement_captures WHERE outcome <> 'precondition'") > 0, "no statement snapshot");
        Assert.True(await CountAsync("SELECT count(*) FROM collect.store_statement_history") > 0, "no statement history");
    }

    [Fact]
    public async Task ServiceState_HasStartsSweepsProbesBacklogAndScheduleOverrides()
    {
        Assert.True(await CountAsync("SELECT count(*) FROM collect.service_starts") > 1, "no service start history");
        Assert.True(await CountAsync("SELECT count(*) FROM collect.fleet_sweep_runs") > 0, "no fleet sweep");
        Assert.True(await CountAsync($"SELECT count(*) FROM collect.collector_stall_probes WHERE probe_time > now() AT TIME ZONE 'UTC' - interval '7 days' AND outcome = '{StallWaitProbePolicy.OutcomeSampled}'") > 0, "no sampled stall probe");
        Assert.True(await CountAsync("SELECT count(*) FROM collect.oversized_plan_backlog WHERE captured_at IS NULL AND expired_at IS NULL") > 0, "no waiting oversized plan");
        Assert.True(await CountAsync("SELECT count(*) FROM config.config_collector_schedules") > 0, "no schedule override");
    }
}
