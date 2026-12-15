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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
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

    /* A plain string, not inside the interpolated SQL: the build without the Viewer (-p:DarlingTestsWithoutViewer=true, the Linux build) leaves out any file
       whose code, an interpolated string included, holds this name, and with it every file that uses the partial type. */
    private const string ViewerApplicationName = "PerformanceMonitor.Darling.Viewer";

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
        await WriteScheduleOverridesAsync(dataSource, servers, rows, ct);
        await WriteOversizedPlanBacklogAsync(dataSource, servers, end, rows, ct);
        await WriteStatementHistoryAsync(dataSource, end, rows, ct);
        await WriteFleetSweepsAsync(dataSource, servers, end, rows, ct);
    }

    /// <summary>
    /// The oversized-plan backlog (<see cref="OversizedPlanBacklog.TableName"/>) the query-stats and procedure-stats collectors keep on the two heavy SQL Servers:
    /// plans too large to capture inline, some still waiting, some captured and some expired after their attempts, with the hourly drop counts beside them.
    /// </summary>
    private static async Task WriteOversizedPlanBacklogAsync(NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var ids = string.Join(", ", servers.Where(s => s.Kind is DarlingSeededServerKind.Busy or DarlingSeededServerKind.Blocking).Select(s => s.ServerId.ToString(CultureInfo.InvariantCulture)));
        var now = StampSql(end);
        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.oversized_plan_backlog (server_id, collector_name, plan_handle, sql_handle, statement_start_offset, statement_end_offset, database_name, query_hash,
    observed_bytes, first_seen_at, last_seen_at, plan_xml, captured_at, expired_at, last_attempt_at, attempt_count)
SELECT s.server_id, CASE WHEN g % 2 = 0 THEN '{OversizedPlanBacklog.QueryStatsCollectorName}' ELSE '{OversizedPlanBacklog.ProcedureStatsCollectorName}' END,
       '0x06' || upper(md5('ph' || s.server_id || g)), '0x02' || upper(md5('sh' || s.server_id || g)), 0, -1, 'SeedDb' || lpad((g % 20)::text, 3, '0'),
       '0x' || upper(substr(md5('qh' || g), 1, 16)), 3000000 + g * 1000, {now} - (1 + g % 6) * INTERVAL '1 day', {now} - (g % 20) * INTERVAL '1 hour',
       CASE WHEN g % 3 = 1 THEN '<ShowPlanXML/>' END,
       CASE WHEN g % 3 = 1 THEN {now} - (g % 20) * INTERVAL '1 hour' END,
       CASE WHEN g % 3 = 2 THEN {now} - (g % 20) * INTERVAL '1 hour' END,
       CASE WHEN g % 3 <> 0 THEN {now} - (g % 20) * INTERVAL '1 hour' END,
       CASE WHEN g % 3 = 0 THEN 0 ELSE 1 + g % 3 END
FROM generate_series(0, 59) AS g CROSS JOIN unnest(ARRAY[{ids}]) AS s(server_id)", "oversized_plan_backlog", rows, ct);

        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.oversized_plan_backlog_drops (server_id, collector_name, hour_start, rows_dropped, rows_first_seen)
SELECT s.server_id, c.name, date_trunc('hour', {now}) - h * INTERVAL '1 hour', h % 4, 2 + h % 3
FROM generate_series(0, {TickHours - 1}) AS h CROSS JOIN unnest(ARRAY[{ids}]) AS s(server_id)
CROSS JOIN (VALUES ('{OversizedPlanBacklog.QueryStatsCollectorName}'), ('{OversizedPlanBacklog.ProcedureStatsCollectorName}')) AS c(name)", "oversized_plan_backlog_drops", rows, ct);
    }

    /// <summary>
    /// The store's own statement history (<c>collect.store_statement_captures</c> and <c>store_statement_history</c>, the hourly pg_stat_statements delta
    /// snapshot): a capture every hour with its outcome, and the twenty statements an hour keeps, each the change since the previous snapshot.
    /// </summary>
    private static async Task WriteStatementHistoryAsync(NpgsqlDataSource dataSource, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var hours = $"(SELECT g AS h, date_trunc('hour', {StampSql(end)}) - g * INTERVAL '1 hour' AS ts FROM generate_series(0, {TickHours - 1}) AS g)";
        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.store_statement_captures (capture_time, interval_seconds, stats_reset, dealloc, dealloc_delta, statements_seen, statements_kept, hidden_statements, outcome)
SELECT t.ts, 3600, {StampSql(end)} - INTERVAL '30 days', 10, 0, 400, 20, 0, '{StoreStatementHistory.OutcomeOk}' FROM {hours} AS t", "store_statement_captures", rows, ct);

        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.store_statement_history (capture_time, interval_seconds, role_name, queryid, delta_calls, delta_total_exec_ms, delta_rows, delta_shared_blks_hit,
    delta_shared_blks_read, delta_temp_blks_written, max_exec_ms, first_seen, entry_restarted, reset_in_interval)
SELECT t.ts, 3600, 'darling_owner', 7000 + q.n, 100 + q.n * 10 + t.h % 7, 50.0 + q.n * 25 + t.h % 11, 200 + q.n, 5000 + q.n * 100, 20 + q.n, 0, 12.5 + q.n,
       (t.h = {TickHours - 1}), false, false
FROM {hours} AS t CROSS JOIN generate_series(0, 19) AS q(n)", "store_statement_history", rows, ct);
    }

    /// <summary>
    /// Fleet sweeps (<see cref="FleetSweepStore.RecordSweepAsync"/>, the engine's own writer): one a day for the week, each with a verdict per server, the
    /// report document and liveness block in the shape <see cref="FleetSweepEngine"/> composes, and the would-have-paged ledger entry the muted sweeps keep.
    /// The blocking server bands Warning on the first sweep and Critical after it, so the second sweep carries a band transition. The band words are the
    /// ones <c>DailyHealthBandCalculator.Label</c> gives.
    /// </summary>
    private static async Task WriteFleetSweepsAsync(NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var blocking = servers.First(s => s.Kind == DarlingSeededServerKind.Blocking);
        long? previous = null;
        var previousBlockingBand = (string?)null;
        for (var day = Days - 1; day >= 0; day--)
        {
            var sweptAt = end.AddDays(-day);
            var spanStart = sweptAt.AddDays(-1);
            var sweepId = 1000L + (Days - day);
            var first = previous is null;
            var blockingBand = first ? "Warning" : "Critical";
            var blockingReason = first ? "3 blocking events (0.1 waits/hr, peak block 8.2 s)" : "36 blocking events (1.5 waits/hr, peak block 45 s)";

            var verdicts = servers.Select(s =>
            {
                var isBlocking = s.ServerId == blocking.ServerId;
                var signals = JsonSerializer.Serialize(new
                {
                    deadlocks = 0,
                    deadlock_rate_per_hour = 0.0,
                    window_minutes = 1440.0,
                    collection_errors = 1,
                    collection_runs = 400,
                    high_cpu_events = 0,
                    blocking_events = isBlocking ? (first ? 3 : 36) : 0,
                    blocking_rate_per_hour = isBlocking ? (first ? 0.13 : 1.5) : 0.0,
                    memory_pressure_events = 0,
                    memory_critical_events = 0,
                    alert_count = 0,
                    peak_block_wait_ms = isBlocking ? (first ? 8200 : 45000) : 0,
                    has_data = true,
                });
                return new FleetSweepServerVerdict(s.ServerId, s.ServerName, isBlocking ? blockingBand : "Healthy", first ? null : (isBlocking ? previousBlockingBand : "Healthy"),
                    isBlocking ? blockingReason : null, signals);
            }).ToList();

            var critical = blockingBand == "Critical";
            var ledger = new List<FleetSweepWouldHavePagedEntry>();
            if (critical)
            {
                var evidence = JsonSerializer.Serialize(new
                {
                    derivation = "summary-scoring critical trigger under alerts_enabled: false. Not an alert-engine replay",
                    trigger = "longest single block in the sweep span, seconds",
                    value = 45.0,
                    threshold = 30.0,
                    blocking_count = 36,
                });
                ledger.Add(new FleetSweepWouldHavePagedEntry(blocking.ServerId, FleetSweepEngine.FamilyBlocking, evidence));
            }

            var liveness = JsonSerializer.Serialize(new
            {
                alive = true,
                service_started_at = end.AddDays(-2).AddHours(-2).ToString("o", CultureInfo.InvariantCulture),
                post_restart_window = false,
                baseline_reset = false,
                alert_passes_total = 300 + (Days - day) * 288,
                alert_passes_previous = first ? (long?)null : 300 + (Days - day - 1) * 288,
                alert_passes_advancing = !first,
                alert_read_failures_total = 0,
                servers_expected = servers.Count,
                servers_reported = servers.Count,
                server_read_faults = Array.Empty<object>(),
                notes = Array.Empty<string>(),
            });

            var report = new Dictionary<string, object?>
            {
                ["sweep_id"] = sweepId,
                ["swept_at"] = sweptAt.ToString("o", CultureInfo.InvariantCulture),
                ["span_start"] = spanStart.ToString("o", CultureInfo.InvariantCulture),
                ["span_end"] = sweptAt.ToString("o", CultureInfo.InvariantCulture),
                ["alerts_enabled"] = false,
                ["previous_sweep_id"] = previous,
                ["no_previous_sweep"] = first,
                ["post_restart_window"] = false,
                ["instruments_alive"] = true,
                ["fleet"] = new
                {
                    servers_expected = servers.Count,
                    servers_reported = servers.Count,
                    bands = verdicts.GroupBy(v => v.Band, StringComparer.Ordinal).OrderBy(g => g.Key, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.Count(), StringComparer.Ordinal),
                },
                ["changes"] = new
                {
                    band_transitions = verdicts.Where(v => v.PreviousBand is not null && v.PreviousBand != v.Band).Select(v => new { server = v.ServerName, from = v.PreviousBand, to = v.Band, reason = v.BandReason }),
                    new_servers = Array.Empty<string>(),
                    departed_servers = Array.Empty<string>(),
                },
                ["watch"] = new { opened = Array.Empty<object>(), closed = Array.Empty<object>(), carried = Array.Empty<object>() },
                ["would_have_paged"] = ledger.Select(w => new { server_id = w.ServerId, family = w.AlertFamily, evidence = w.EvidenceJson }),
                ["critical_servers"] = verdicts.Where(v => v.Band == "Critical").Select(v => new { server = v.ServerName, reason = v.BandReason }),
            };

            var run = new FleetSweepRun(sweepId, sweptAt, spanStart, sweptAt, previous, AlertsEnabled: false, servers.Count, servers.Count, InstrumentsAlive: true, liveness, JsonSerializer.Serialize(report));
            await FleetSweepStore.RecordSweepAsync(dataSource, run, verdicts, ledger, [], ct);
            previous = sweepId;
            previousBlockingBand = blockingBand;
        }

        rows.AddOrUpdate("fleet_sweep_runs", Days, (_, before) => before + Days);
    }

    /// <summary>The operator's schedule overrides (<c>config.config_collector_schedules</c>, the rows the schedule write tools save): a fleet-wide one, one server's and a disabled one.</summary>
    private static Task WriteScheduleOverridesAsync(NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var busy = servers.First(s => s.Kind == DarlingSeededServerKind.Busy).ServerId.ToString(CultureInfo.InvariantCulture);
        var quiet = servers.First(s => s.Kind == DarlingSeededServerKind.Quiet).ServerId.ToString(CultureInfo.InvariantCulture);
        return RunSeedSqlAsync(dataSource, $@"
INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, retention_days, enabled)
VALUES (NULL, 'wait_stats', 2, 14, TRUE), ({busy}, 'query_stats', 5, NULL, TRUE), ({quiet}, 'perfmon_stats', NULL, NULL, FALSE)
ON CONFLICT DO NOTHING", "config_collector_schedules", rows, ct);
    }

    /// <summary>
    /// The PostgreSQL target's families whose generic rows cannot answer their reads (#11715): a counter that never grows reads as an idle window
    /// (<c>pg_io_stats</c>, <c>pg_database_stats</c>), a configuration row with a database or role name is a per-database override the server-wide reads
    /// leave out (<c>pg_server_config</c>), and a log event with an unknown severity ranks 0. Runs after the day inserts: it replaces the target's
    /// rows of those four tables with rows in the shape the collector writes (the counters rise by a rate each collection, the settings have a
    /// server-wide row, the events carry the families and severities the reads rank).
    /// </summary>
    private static async Task WritePgTargetFamiliesAsync(NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var pg = servers.First(s => s.Kind == DarlingSeededServerKind.PostgreSql);
        var id = pg.ServerId.ToString(CultureInfo.InvariantCulture);
        var name = pg.ServerName;
        var now = StampSql(end);
        foreach (var table in new[] { "pg_io_stats", "pg_database_stats", "pg_server_config", "pg_log_events" })
        {
            await RunSeedSqlAsync(dataSource, $"DELETE FROM collect.{table} WHERE server_id = {id}", table + "_replaced", rows, ct);
        }

        /* pg_stat_io: five backend and context pairs, every 15 minutes, each counter a rate times the collections so far (it never falls). */
        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.pg_io_stats (collection_id, collection_time, server_id, server_name, backend_type, object_type, context, reads, read_time_ms, writes, write_time_ms,
    writebacks, writeback_time_ms, extends, extend_time_ms, op_bytes, hits, evictions, reuses, fsyncs, fsync_time_ms, stats_reset)
SELECT t.g * 5 + c.n, t.ts, {id}, '{name}', c.backend_type, 'relation', c.context,
       c.rate * (t.g + 1), c.rate * (t.g + 1) * 0.05, c.rate * (t.g + 1) / 4, c.rate * (t.g + 1) * 0.01, 0, 0, c.rate * (t.g + 1) / 20, c.rate * (t.g + 1) * 0.002, 8192,
       c.rate * (t.g + 1) * 30, c.rate * (t.g + 1) / 10, c.rate * (t.g + 1) / 5, 0, 0, {now} - INTERVAL '30 days'
FROM (SELECT g, {now} - ({Days * 96 - 1} - g) * INTERVAL '15 minutes' AS ts FROM generate_series(0, {Days * 96 - 1}) AS g) AS t
CROSS JOIN (VALUES (0, 'client backend', 'normal', 900), (1, 'client backend', 'bulkread', 300), (2, 'autovacuum worker', 'vacuum', 120),
                   (3, 'checkpointer', 'normal', 60), (4, 'background writer', 'normal', 40)) AS c(n, backend_type, context, rate)", "pg_io_stats", rows, ct);

        /* pg_stat_database: twenty databases, every 15 minutes, counters that rise. */
        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, blks_read, blks_hit,
    temp_files, temp_bytes, deadlocks, stats_reset, numbackends)
SELECT t.g * 20 + d.n, t.ts, {id}, '{name}', 'SeedDb' || lpad(d.n::text, 3, '0'),
       (500 + d.n * 20) * (t.g + 1), (3 + d.n % 4) * (t.g + 1), (200 + d.n * 10) * (t.g + 1), (20000 + d.n * 500) * (t.g + 1),
       (t.g + 1) / 40, (t.g + 1) * 4096 / 40, (t.g + 1) / 700, {now} - INTERVAL '30 days', 3 + d.n % 5
FROM (SELECT g, {now} - ({Days * 96 - 1} - g) * INTERVAL '15 minutes' AS ts FROM generate_series(0, {Days * 96 - 1}) AS g) AS t
CROSS JOIN generate_series(0, 19) AS d(n)", "pg_database_stats", rows, ct);

        /* pg_settings snapshots, hourly, server-wide rows only (no database or role). Four settings change in the week, a few a week. */
        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype, source, boot_val, reset_val,
    sourcefile, sourceline, pending_restart, short_desc, database_name, role_name)
SELECT t.g * 100 + c.n, t.ts, {id}, '{name}', c.name,
       CASE WHEN c.name = 'work_mem' AND t.g >= {TickHours / 2} THEN '8192'
            WHEN c.name = 'log_min_duration_statement' AND t.g >= {TickHours * 3 / 4} THEN '500'
            WHEN c.name = 'max_wal_size' AND t.g >= {TickHours / 4} THEN '4096'
            WHEN c.name = 'log_connections' AND t.g >= {TickHours * 7 / 8} THEN 'on'
            ELSE c.setting END,
       c.unit, 'Seeded', 'user', 'string', 'configuration file', c.boot_val, c.setting, '/etc/postgresql/postgresql.conf', 10 + c.n, false, c.name || ' (seeded)', NULL, NULL
FROM (SELECT g, {now} - ({TickHours - 1} - g) * INTERVAL '1 hour' AS ts FROM generate_series(0, {TickHours - 1}) AS g) AS t
CROSS JOIN (VALUES
    (0, 'work_mem', '4096', 'kB', '4096'), (1, 'log_min_duration_statement', '1000', 'ms', '-1'), (2, 'max_wal_size', '2048', 'MB', '1024'),
    (3, 'log_connections', 'off', NULL, 'off'), (4, 'log_lock_waits', 'on', NULL, 'off'), (5, 'log_temp_files', '0', 'kB', '-1'),
    (6, 'log_autovacuum_min_duration', '600000', 'ms', '600000'), (7, 'log_checkpoints', 'on', NULL, 'on'), (8, 'log_disconnections', 'off', NULL, 'off'),
    (9, 'log_line_prefix', '%m [%p] %q%u@%d ', NULL, '%m [%p] '), (10, 'log_autoanalyze_min_duration', '600000', 'ms', '600000'),
    (11, 'shared_buffers', '131072', '8kB', '16384'), (12, 'max_connections', '200', NULL, '100'), (13, 'track_io_timing', 'on', NULL, 'off'),
    (14, 'effective_cache_size', '524288', '8kB', '524288'), (15, 'maintenance_work_mem', '65536', 'kB', '65536'), (16, 'random_page_cost', '1.1', NULL, '4'),
    (17, 'checkpoint_timeout', '300', 's', '300'), (18, 'autovacuum_naptime', '60', 's', '60'), (19, 'logging_collector', 'on', NULL, 'off')
) AS c(n, name, setting, unit, boot_val)", "pg_server_config", rows, ct);

        /* The parsed server log: autovacuum runs, slow statements and errors, three entries an hour, each with its own line hash. */
        await RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, sqlstate, database_name, user_name, application_name,
    pid, message, detail, context, statement_fingerprint, raw_line_hash, relation_name, bytes, duration_ms, pages_removed, pages_remaining, tuples_removed, tuples_remaining,
    buffer_hits, buffer_misses)
SELECT t.g * 3 + e.n, t.ts, {id}, '{name}', t.ts - INTERVAL '1 minute', e.family, e.severity, e.sqlstate, 'SeedDb' || lpad((t.g % 20)::text, 3, '0'), 'app_login_' || (t.g % 20),
       'App.Service' || (t.g % 15), 5000 + t.g, e.message, NULL, NULL, md5('fp' || e.n || (t.g % 30)), md5('seed-line-' || t.g || '-' || e.n),
       CASE WHEN e.family = 'autovacuum' THEN 'orders' || (t.g % 40) END, NULL, 200 + t.g % 900, CASE WHEN e.family = 'autovacuum' THEN 10 + t.g % 100 END,
       CASE WHEN e.family = 'autovacuum' THEN 500 END, CASE WHEN e.family = 'autovacuum' THEN 1000 + t.g END, CASE WHEN e.family = 'autovacuum' THEN 20000 END,
       CASE WHEN e.family = 'autovacuum' THEN 5000 + t.g END, CASE WHEN e.family = 'autovacuum' THEN 300 END
FROM (SELECT g, {now} - ({TickHours - 1} - g) * INTERVAL '1 hour' AS ts FROM generate_series(0, {TickHours - 1}) AS g) AS t
CROSS JOIN (VALUES
    (0, 'autovacuum', 'LOG', NULL, 'automatic vacuum of table'), (1, 'slow_statement', 'LOG', NULL, 'duration: 1500 ms'),
    (2, 'error', 'ERROR', '23505', 'duplicate key value violates unique constraint')) AS e(n, family, severity, sqlstate, message)", "pg_log_events", rows, ct);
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
    ('darling_reader', '{ViewerApplicationName}', 'idle', 'Client', 4)) AS r(role_name, app, state, wait, n)", "store_connection_samples", rows, ct);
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

    /// <summary>
    /// The collector stall probes (<c>StallWaitProbeRunner</c>'s insert): eight a day per SQL Server, most SAMPLED with the server-wide wait picture and every
    /// fourth CONNECT_FAILED with no sample columns and the error text, the outcome words <see cref="StallWaitProbePolicy"/> names.
    /// </summary>
    private static Task WriteStallProbesAsync(NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var values = string.Join(", ", servers.Where(s => s.Kind != DarlingSeededServerKind.PostgreSql)
            .Select(s => $"({s.ServerId.ToString(CultureInfo.InvariantCulture)}, '{s.ServerName}')"));
        return RunSeedSqlAsync(dataSource, $@"
INSERT INTO collect.collector_stall_probes (probe_time, server_id, server_name, collector_name, outcome, budget_ms, trigger_elapsed_ms, trigger_rows_read, trigger_bytes_read,
    trigger_last_read_ms, connect_ms, query_ms, waiting_task_count, distinct_wait_types, top_wait_type, top_wait_total_ms, top_wait_max_ms, wait_summary, scheduler_count,
    runnable_tasks, work_queue_length, pending_disk_io, max_runnable_tasks, error_message)
SELECT {StampSql(end)} - (t.g * 3 + 1) * INTERVAL '1 hour', s.server_id, s.name, 'wait_stats', CASE WHEN t.g % 4 = 0 THEN '{StallWaitProbePolicy.OutcomeConnectFailed}' ELSE '{StallWaitProbePolicy.OutcomeSampled}' END,
       30000, 45000 + t.g, 0, 0, 40000, CASE WHEN t.g % 4 = 0 THEN NULL ELSE 20 + t.g END, CASE WHEN t.g % 4 = 0 THEN NULL ELSE 15 END,
       CASE WHEN t.g % 4 = 0 THEN NULL ELSE 12 END, CASE WHEN t.g % 4 = 0 THEN NULL ELSE 4 END, CASE WHEN t.g % 4 = 0 THEN NULL ELSE 'PAGEIOLATCH_SH' END,
       CASE WHEN t.g % 4 = 0 THEN NULL ELSE 800 END, CASE WHEN t.g % 4 = 0 THEN NULL ELSE 300 END, CASE WHEN t.g % 4 = 0 THEN NULL ELSE 'PAGEIOLATCH_SH 800 ms' END,
       CASE WHEN t.g % 4 = 0 THEN NULL ELSE 8 END, CASE WHEN t.g % 4 = 0 THEN NULL ELSE 2 END, CASE WHEN t.g % 4 = 0 THEN NULL ELSE 0 END,
       CASE WHEN t.g % 4 = 0 THEN NULL ELSE 1 END, CASE WHEN t.g % 4 = 0 THEN NULL ELSE 2 END, CASE WHEN t.g % 4 = 0 THEN 'seeded connect failure' END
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
