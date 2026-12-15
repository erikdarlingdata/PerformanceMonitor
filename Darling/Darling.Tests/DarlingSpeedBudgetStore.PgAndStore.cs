/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// The store-health and service-state families of the speed-budget seed (#11715 phase 2, part F4): the rows the service writes about itself
/// (its hourly self-metrics tick, the store log census, the connection and checkpoint samplers, the collector cost flush, the start history,
/// the stall probes) and the settings baseline. Each is written with the service's own writer SQL where it is public, in the shape the read
/// filters on, so the first-call pass times a read that answers with rows and not an empty one.
/// </summary>
internal static partial class DarlingSpeedBudgetStore
{
    /// <summary>The hours the hourly tick writes for: the whole 7-day window.</summary>
    private const int TickHours = Days * 24;

    private static async Task WriteStoreAndServiceFamiliesAsync(
        NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime start, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        await WritePassStepsAsync(dataSource, end, rows, ct);
        await WriteStoreLogAsync(dataSource, end, rows, ct);
        await WriteStoreConnectionsAsync(dataSource, end, rows, ct);
        await WriteCollectorCostAsync(dataSource, servers, end, rows, ct);
        await WriteServiceStartsAsync(dataSource, end, rows, ct);
        await WriteStallProbesAsync(dataSource, servers, end, rows, ct);
        await WriteStoreSelfMetricsAsync(dataSource, end, rows, ct);
        await WriteSettingChangesAsync(dataSource, rows, ct);
    }

    private static async Task RunSeedSqlAsync(NpgsqlDataSource dataSource, string sql, string table, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(sql);
        command.CommandTimeout = 300;
        var inserted = (long)await command.ExecuteNonQueryAsync(ct);
        rows.AddOrUpdate(table, inserted, (_, before) => before + inserted);
    }

    private static string StampSql(DateTime end) => "TIMESTAMP '" + end.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";

    /// <summary>Two steps of the hourly self-metrics pass, every hour: the rows <c>PassSteps.StepAsync</c> writes (<see cref="StorePassSteps.InsertSql"/>'s columns).</summary>
    private static Task WritePassStepsAsync(NpgsqlDataSource dataSource, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct) =>
        RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.store_pass_steps (pass, step, started_at, finished_at, outcome, built, removed, detail)
SELECT '{StorePassSteps.StoreSelfMetricsPass}', s.step, t.ts, t.ts + (s.ms * INTERVAL '1 millisecond'),
       CASE WHEN s.step = 'store_log_capture' AND t.h % 50 = 0 THEN '{StorePassSteps.OutcomeFailed}' ELSE '{StorePassSteps.OutcomeOk}' END,
       s.built, NULL,
       CASE WHEN s.step = 'store_log_capture' AND t.h % 50 = 0 THEN 'seeded capture failure' END
FROM (SELECT g AS h, {StampSql(end)} - g * INTERVAL '1 hour' AS ts FROM generate_series(0, {TickHours - 1}) AS g) AS t
CROSS JOIN (VALUES ('store_metrics_sweep', 400, 140), ('store_log_capture', 250, 3)) AS s(step, ms, built)", "store_pass_steps", rows, ct);

    /// <summary>
    /// The store log census (<see cref="StoreLogSweep.CaptureInsertSql"/> and <see cref="StoreLogSweep.EventInsertSql"/>): one capture an hour with
    /// three event classes, the checkpoint rows the sweep parses from the same log, one lock wait a day, and the resume marker.
    /// </summary>
    private static async Task WriteStoreLogAsync(NpgsqlDataSource dataSource, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var hours = $"(SELECT g AS h, {StampSql(end)} - g * INTERVAL '1 hour' AS ts FROM generate_series(0, {TickHours - 1}) AS g)";
        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.store_log_captures (capture_time, log_file, bytes_read, bytes_pending, lines_read, entries_read, offset_reset, groups_dropped)
SELECT t.ts, 'postgresql-' || to_char(t.ts, 'Dy') || '.log', 40000 + t.h, 0, 300, 120, false, 0 FROM {hours} AS t", "store_log_captures", rows, ct);

        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.store_log_events (capture_time, event_class, severity, occurrences, message_text, sample_line)
SELECT t.ts, e.event_class, e.severity, e.n + t.h % 5, e.message, e.message
FROM {hours} AS t
CROSS JOIN (VALUES
    ('{StoreLogClassifier.RoutineClass}', 'LOG', 40, 'checkpoint complete'),
    ('{StoreLogClassifier.SlowStatementClass}', 'LOG', 2, 'duration: ... ms  statement: SELECT ...'),
    ('{StoreLogClassifier.AutovacuumCancelClass}', 'ERROR', 1, 'canceling autovacuum task')) AS e(event_class, severity, n, message)", "store_log_events", rows, ct);

        /* One checkpoint every five minutes on the time schedule, a wal-started one every hour, each parsed from its complete line. */
        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.store_checkpoints (kind, started_at, ended_at, reason, flags, buffers_written, buffers_pct, slru_buffers_written, wal_files_added,
    wal_files_removed, wal_files_recycled, write_ms, sync_ms, total_ms, files_synced, longest_sync_ms, average_sync_ms, distance_kb, estimate_kb, lsn, redo_lsn, unparsed, capture_time)
SELECT 'checkpoint', t.ts, t.ts + INTERVAL '30 seconds', CASE WHEN t.g % 12 = 0 THEN 'wal' ELSE 'time' END, 'wait', 1000 + t.g % 500, 1.5, 0, 0, 1, 2,
       29000, 20 + t.g % 40, 29100 + t.g % 40, 12, 10 + t.g % 30, 4, 20000, 21000,
       '0/' || upper(to_hex(16000000 + t.g)), '0/' || upper(to_hex(15900000 + t.g)), false, date_trunc('hour', t.ts) + INTERVAL '1 hour'
FROM (SELECT g, {StampSql(end)} - g * INTERVAL '5 minutes' AS ts FROM generate_series(0, {Days * 24 * 12 - 1}) AS g) AS t", "store_checkpoints", rows, ct);

        /* Threshold-crossing waits: one a day, a few seconds, ended by acquiring the lock. */
        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.store_lock_waits (wait_started_at, captured_at, waiter_pid, waiter_role, waiter_application, holder_pids, holder_roles, holder_applications,
    lock_mode, lock_object, relation_name, duration_ms, outcome)
SELECT t.ts, t.ts + INTERVAL '10 seconds', 4000 + t.g, 'darling_owner', 'PerformanceMonitor.Darling.Service', ARRAY[3000 + t.g], ARRAY['darling_owner'], ARRAY['PerformanceMonitor.Darling.Service'],
       'ShareUpdateExclusiveLock', 'relation 16384', 'collect.wait_stats', {StoreLockWaits.ThresholdMilliseconds} + 2000 + t.g, 'acquired'
FROM (SELECT g, {StampSql(end)} - (g * 24 + 3) * INTERVAL '1 hour' AS ts FROM generate_series(0, {Days - 1}) AS g) AS t", "store_lock_waits", rows, ct);

        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO config.store_log_read_marker (log_file, byte_offset, last_size, updated_at)
VALUES ('postgresql-' || to_char({StampSql(end)}, 'Dy') || '.log', 40000, 40000, {StampSql(end)})
ON CONFLICT (log_file) DO NOTHING", "store_log_read_marker", rows, ct);
    }

    /// <summary>The connection sampler's minute (<c>store_connection_slots</c> and the per-role groups beside it), every five minutes.</summary>
    private static async Task WriteStoreConnectionsAsync(NpgsqlDataSource dataSource, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var minutes = $"(SELECT g, date_trunc('minute', {StampSql(end)}) - g * INTERVAL '5 minutes' AS ts FROM generate_series(0, {Days * 24 * 12 - 1}) AS g)";
        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.store_connection_slots (sample_time, max_connections, superuser_reserved_connections, reserved_connections, backends_total, slots_available,
    host_cpu_percent, host_available_memory_bytes, host_disk_queue)
SELECT t.ts, 200, 3, 0, 40 + t.g % 20, 157 - t.g % 20, 10 + (t.g % 30), 8000000000, 0.1
FROM {minutes} AS t", "store_connection_slots", rows, ct);

        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.store_connection_samples (sample_time, role_name, application_name, state, wait_event_type, backends)
SELECT t.ts, r.role_name, r.app, r.state, r.wait, r.n + t.g % 3
FROM {minutes} AS t
CROSS JOIN (VALUES
    ('darling_owner', 'PerformanceMonitor.Darling.Service', 'idle', 'Client', 25),
    ('darling_owner', 'PerformanceMonitor.Darling.Service', 'active', NULL, 3),
    ('darling_reader', 'PerformanceMonitor.Darling.Viewer', 'idle', 'Client', 4)) AS r(role_name, app, state, wait, n)", "store_connection_samples", rows, ct);
    }

    /// <summary>The collector cost flush (<c>collect.collector_cost</c>): one row an hour per server and collector, six collectors, so the 7-day baseline has its days.</summary>
    private static Task WriteCollectorCostAsync(NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var ids = string.Join(", ", servers.Select(s => s.ServerId.ToString(CultureInfo.InvariantCulture)));
        return RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.collector_cost (metric_time, server_id, database_name, collector_name, run_count, total_sql_ms, max_sql_ms, total_storage_ms, total_rows)
SELECT t.ts, s.server_id, NULL, c.name, 4, c.sql_ms * 4 + t.h % 7, c.sql_ms * 2, c.sql_ms, c.sql_ms * 10
FROM (SELECT g AS h, date_trunc('hour', {StampSql(end)}) - g * INTERVAL '1 hour' AS ts FROM generate_series(0, {TickHours - 1}) AS g) AS t
CROSS JOIN unnest(ARRAY[{ids}]) AS s(server_id)
CROSS JOIN (VALUES ('wait_stats', 120), ('query_stats', 900), ('file_io_stats', 60), ('memory_stats', 20), ('perfmon_stats', 150), ('query_store_stats', 1200)) AS c(name, sql_ms)", "collector_cost", rows, ct);
    }

    /// <summary>
    /// The service's start history (<see cref="ServiceStartHistory"/>): one service host, four starts over the week with a build change on the third,
    /// each with the rungs of its schema ladder, the newest the running one.
    /// </summary>
    private static async Task WriteServiceStartsAsync(NpgsqlDataSource dataSource, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.service_starts (start_id, service_host, product_version, commit_id, process_started_at, schema_version_before, schema_version_after,
    store_ready_at, previous_stop_at, last_flush_at, error_count, warn_count, first_errors, first_warns, errors_10m, warns_10m, errors_30m, warns_30m)
SELECT md5('seed-start-' || g)::uuid, 'seed-service-host', CASE WHEN g >= 2 THEN '3.15.0' ELSE '3.14.0' END, 'seed' || g,
       {StampSql(end)} - (6 - 2 * g) * INTERVAL '1 day' - INTERVAL '2 hours',
       300 + g, 301 + g, {StampSql(end)} - (6 - 2 * g) * INTERVAL '1 day' - INTERVAL '2 hours' + INTERVAL '20 seconds',
       CASE WHEN g > 0 THEN {StampSql(end)} - (6 - 2 * g) * INTERVAL '1 day' - INTERVAL '2 hours 1 minute' END,
       {StampSql(end)} - (6 - 2 * g) * INTERVAL '1 day' - INTERVAL '2 hours' + INTERVAL '1 hour', g, 2 * g + 1, ARRAY[]::text[], ARRAY['seeded warning'], g, 1, g, 2
FROM generate_series(0, 3) AS g", "service_starts", rows, ct);

        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.service_start_rungs (start_id, rung_version, attempt, rung_name, started_at, elapsed_ms, outcome, error_text)
SELECT md5('seed-start-' || g)::uuid, 300 + r, 1, 'rung_' || (300 + r), {StampSql(end)} - (6 - 2 * g) * INTERVAL '1 day' - INTERVAL '2 hours' + r * INTERVAL '1 second', 100 + r * 10, 'ok', NULL
FROM generate_series(0, 3) AS g CROSS JOIN generate_series(1, 3) AS r", "service_start_rungs", rows, ct);
    }

    /// <summary>The collector stall probes: a few a day per SQL Server, each an outcome the probe records.</summary>
    private static Task WriteStallProbesAsync(NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var values = string.Join(", ", servers.Where(s => s.Kind != DarlingSeededServerKind.PostgreSql)
            .Select(s => $"({s.ServerId.ToString(CultureInfo.InvariantCulture)}, '{s.ServerName}')"));
        return RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.collector_stall_probes (probe_time, server_id, server_name, collector_name, outcome, budget_ms, trigger_elapsed_ms, trigger_rows_read, trigger_bytes_read,
    trigger_last_read_ms, connect_ms, query_ms, waiting_task_count, distinct_wait_types, top_wait_type, top_wait_total_ms, top_wait_max_ms, wait_summary, scheduler_count,
    runnable_tasks, work_queue_length, pending_disk_io, max_runnable_tasks, error_message)
SELECT {StampSql(end)} - (t.g * 3 + 1) * INTERVAL '1 hour', s.server_id, s.name, 'wait_stats', CASE WHEN t.g % 4 = 0 THEN 'connect_failed' ELSE 'responsive' END, 30000, 45000 + t.g,
       0, 0, 40000, 20 + t.g, 15, 12, 4, 'PAGEIOLATCH_SH', 800, 300, 'PAGEIOLATCH_SH 800 ms', 8, 2, 0, 1, 2, CASE WHEN t.g % 4 = 0 THEN 'seeded connect failure' END
FROM generate_series(0, {Days * 8 - 1}) AS t(g)
CROSS JOIN (VALUES {values}) AS s(server_id, name)", "collector_stall_probes", rows, ct);
    }

    /// <summary>
    /// The store's hourly self-metrics sweep (<see cref="StoreSelfMetrics.SweepAsync"/>, the service's own writer) at every sixth hour of the week, oldest
    /// first, so the sizes, the aggregate rows, the background job rows and the checkpointer row each have a week of points.
    /// </summary>
    private static async Task WriteStoreSelfMetricsAsync(NpgsqlDataSource dataSource, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        long written = 0;
        for (var hoursBack = TickHours; hoursBack >= 0; hoursBack -= 6)
        {
            written += await StoreSelfMetrics.SweepAsync(connection, timescaleAvailable: true, end.AddHours(-hoursBack), logger: null, checkpointLongestSyncMs: 30 + hoursBack % 7,
                checkpointLongestSyncAt: end.AddHours(-hoursBack).AddMinutes(-5), ct);
        }

        rows.AddOrUpdate("store_metrics", written, (_, before) => before + written);
    }

    /// <summary>The settings baseline (<see cref="StoreSettingChanges.CaptureAsync(NpgsqlConnection, CancellationToken)"/>) and then two changes it sees: the state row of two settings holds an older value.</summary>
    private static async Task WriteSettingChangesAsync(NpgsqlDataSource dataSource, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await StoreSettingChanges.CaptureAsync(connection, ct);
        await using (var older = new NpgsqlCommand(
            "UPDATE collect.store_setting_state SET setting = '1' || setting WHERE setting_name IN ('work_mem', 'shared_buffers', 'max_connections')", connection))
        {
            await older.ExecuteNonQueryAsync(ct);
        }

        await StoreSettingChanges.CaptureAsync(connection, ct);
        rows.AddOrUpdate("store_setting_changes", 1, (_, before) => before + 1);
    }
}
