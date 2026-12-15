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
using PerformanceMonitor.Darling.Service;

namespace Darling.Tests;

/// <summary>
/// The SQL Agent and alert families of the speed-budget seed (#11715, part F3c): job runs, the Agent alert captures, the maintenance tags, the
/// alert log and the alert settings. The generic seed writes <c>job_history</c> and <c>agent_alerts</c> with junk values (a run status of 40000, a
/// run time that never lands in a read window once the server's clock offset is applied, one daily capture that falls on the window's edge), so
/// both are left to this file, as are <c>identity_capacity</c> and <c>database_protection</c> (daily captures whose newest generic one sits on the window's edge and whose state words are junk). The counts are our own round numbers, never a field measurement.
/// </summary>
internal static partial class DarlingSpeedBudgetStore
{
    /// <summary>The tables this file writes in place of the generic catalog seed.</summary>
    private static readonly HashSet<string> AgentSeededTables = new(StringComparer.Ordinal) { "job_history", "agent_alerts", "identity_capacity", "database_protection" };

    /// <summary>The maintenance jobs, by the names they carry in job history and in the tags: kind, finish-by time (server clock).</summary>
    private static readonly (string Name, string Kind, string FinishBy)[] MaintenanceJobs =
    [
        ("DatabaseBackup - USER_DATABASES - FULL", "backup", "04:00"),
        ("DatabaseIntegrityCheck - USER_DATABASES", "integrity_check", "05:00"),
        ("IndexOptimize - USER_DATABASES", "index_maintenance", "03:00"),
    ];

    private static string AgentTs(DateTime value) => "TIMESTAMP '" + value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";

    /// <summary>
    /// Writes the job runs every run of the week (with some failures and some long runs), the Agent alert captures, the three maintenance tags per server,
    /// the alert log (a few alerts a day on the busy and blocking servers) and the alert settings row the service seeds on its first start (#11715).
    /// </summary>
    private static async Task WriteSqlServerAgentAsync(
        NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime end, double scale, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var endTs = AgentTs(end);
        var statements = new List<Statement>();
        foreach (var server in servers.Where(s => false && s.Kind != DarlingSeededServerKind.PostgreSql))
        {
            var id = server.ServerId.ToString(CultureInfo.InvariantCulture);
            var name = "'" + server.ServerName + "'";
            var idBase = (long)server.ServerId * 10_000_000_000L;
            var jobs = Math.Clamp((int)Math.Round((server.Kind switch { DarlingSeededServerKind.Busy => 36, DarlingSeededServerKind.Blocking => 24, _ => 12 }) * scale), 8,
                server.Kind switch { DarlingSeededServerKind.Busy => 36, DarlingSeededServerKind.Blocking => 24, _ => 12 });

            /* Each job runs on its own period (15 minutes to a day) over the whole week, three rows a run: the job outcome (step 0) and two steps. The run's
               time is the server's own clock (the read subtracts the server's offset), so the seeded offset is added. Every 53rd run of an ordinary job takes
               eight times its usual time, and about one run in 41 fails. A run ends before the window's end, and its collection follows it. */
            var nameCase = "CASE j.n " + string.Join(" ", MaintenanceJobs.Select((m, i) => $"WHEN {i} THEN '{m.Name}'")) + " ELSE 'SeedJob_' || lpad(j.n::text, 3, '0') END";
            statements.Add(new Statement("job_history",
                "INSERT INTO collect.job_history (job_history_id, collection_time, server_id, server_name, instance_id, job_id, job_name, job_enabled, category_name, step_id, step_name, "
                + "run_status, run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message) "
                + $"SELECT {idBase + 9_500_000_000L} + j.n * 1000000 + r.k * 10 + st.s, LEAST({endTs}, x.start_utc + (x.dur + 60) * INTERVAL '1 second'), {id}, {name}, "
                + $"{idBase + 9_500_000_000L} + j.n * 1000000 + r.k * 10 + st.s, md5('job' || {id} || j.n)::uuid::text, {nameCase}, TRUE, "
                + "CASE WHEN j.n < 3 THEN 'Database Maintenance' ELSE (ARRAY['Data Collector', 'Report Server', '[Uncategorized (Local)]', 'Replication'])[1 + j.n % 4] END, "
                + "st.s, CASE WHEN st.s = 0 THEN '(Job outcome)' ELSE 'Step ' || st.s END, "
                + "CASE WHEN st.s = 1 THEN 1 ELSE x.status END, CASE WHEN st.s = 1 OR x.status = 1 THEN 'Succeeded' ELSE 'Failed' END, "
                + $"x.start_utc + ({ServerClockOffsetMinutes})::int * INTERVAL '1 minute' + CASE WHEN st.s = 2 THEN (x.dur * 4 / 10) * INTERVAL '1 second' ELSE INTERVAL '0' END, "
                + "CASE st.s WHEN 0 THEN x.dur WHEN 1 THEN x.dur * 4 / 10 ELSE x.dur - x.dur * 4 / 10 END, CASE WHEN x.status = 0 AND st.s = 2 THEN 1 ELSE 0 END, "
                + "CASE WHEN st.s = 1 OR x.status = 1 THEN 'The job succeeded.' ELSE 'The job failed. The Job was invoked by Schedule 1.' END "
                + $"FROM generate_series(0, {jobs - 1}) AS j(n) "
                + "CROSS JOIN LATERAL (SELECT CASE WHEN j.n < 3 THEN 1440 ELSE (ARRAY[15, 30, 60, 120, 240, 720, 1440])[1 + j.n % 7] END AS period) AS p "
                + $"CROSS JOIN LATERAL generate_series(0, {Days * 1440} / p.period - 1) AS r(k) "
                + "CROSS JOIN LATERAL (SELECT "
                + $"{endTs} - INTERVAL '10 minutes' - (j.n % 5) * INTERVAL '1 minute' - r.k * p.period * INTERVAL '1 minute' AS start_utc, "
                + "(CASE WHEN j.n < 3 THEN 600 + j.n * 900 ELSE 5 + (j.n * 37) % 300 END) * (CASE WHEN j.n >= 3 AND (r.k + j.n) % 53 = 7 THEN 8 ELSE 1 END) + (r.k * 7 + j.n * 3) % 20 AS dur, "
                + "CASE WHEN (r.k * 11 + j.n * 5) % 41 = 3 THEN 0 ELSE 1 END AS status) AS x "
                + "CROSS JOIN generate_series(0, 2) AS st(s)"));

            /* The Agent alert definitions, captured every six hours of the week and five minutes before the end: severities 19 to 25, errors 823 to 825 and a
               blocked-processes condition. */
            statements.Add(new Statement("agent_alerts",
                "INSERT INTO collect.agent_alerts (collection_id, collection_time, server_id, server_name, alert_id, alert_name, enabled, event_source, message_id, severity, "
                + "database_name, event_description_keyword, performance_condition, delay_between_responses, last_occurrence, last_response, occurrence_count, count_reset, "
                + "has_notification, operator_count, response_job_id) "
                + $"SELECT {idBase + 9_600_000_000L} + g.n * 100 + a.n, {endTs} - INTERVAL '5 minutes' - g.n * INTERVAL '6 hours', {id}, {name}, a.n + 1, "
                + "CASE WHEN a.n < 7 THEN 'Severity ' || (19 + a.n) WHEN a.n < 10 THEN 'Error ' || (813 + a.n) ELSE 'Blocked processes' END, TRUE, 'MSSQLSERVER', "
                + "CASE WHEN a.n BETWEEN 7 AND 9 THEN 813 + a.n ELSE 0 END, CASE WHEN a.n < 7 THEN 19 + a.n ELSE 0 END, NULL, NULL, "
                + "CASE WHEN a.n = 10 THEN 'SQLServer:General Statistics|Processes blocked||>|5' END, 300, "
                + $"CASE WHEN a.n % 3 = 0 THEN {endTs} - INTERVAL '2 days' + ({ServerClockOffsetMinutes})::int * INTERVAL '1 minute' END, NULL, "
                + $"CASE WHEN a.n % 3 = 0 THEN 1 + a.n END, {endTs} - INTERVAL '30 days', 1, 1, NULL "
                + "FROM generate_series(0, 27) AS g(n) CROSS JOIN generate_series(0, 10) AS a(n)"));

            /* The three maintenance tags: the names above, as set_maintenance_job stores them. */
            statements.Add(new Statement("perfcast_maintenance_jobs",
                "INSERT INTO config.perfcast_maintenance_jobs (server_id, job_name, job_kind, must_finish_by, created_by, modified_by) VALUES "
                + string.Join(", ", MaintenanceJobs.Select(m => $"({id}, '{m.Name}', '{m.Kind}', TIME '{m.FinishBy}', 'seed', 'seed')"))
                + " ON CONFLICT DO NOTHING"));

            /* The identity scan (get_identity_capacity): a daily scan of the first databases, each scan a marker row for the database (no column, no skip reason) and
               six int identity columns that fill by about a million a day, so the fullest column is tens of percent used. The newest scan is half an hour old. */
            var databases = Math.Max(3, (int)Math.Round(QueryDatabases * server.Scale));
            statements.Add(new Statement("identity_capacity",
                "INSERT INTO collect.identity_capacity (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name, data_type, "
                + "type_precision, last_value, seed_value, increment_value, percent_used, skip_reason) "
                + $"SELECT {idBase + 9_700_000_000L} + g.n * 100000 + d.n * 100 + t.n, {endTs} - INTERVAL '30 minutes' - g.n * INTERVAL '1 day', {id}, {name}, "
                + "'SeedDb' || lpad(d.n::text, 3, '0'), CASE WHEN t.n > 0 THEN 'dbo' END, CASE WHEN t.n > 0 THEN 'Orders' || (t.n - 1) END, CASE WHEN t.n > 0 THEN 'Id' END, "
                + "CASE WHEN t.n > 0 THEN 'int' END, CASE WHEN t.n > 0 THEN 10 END, CASE WHEN t.n > 0 THEN v.last END, CASE WHEN t.n > 0 THEN 1 END, CASE WHEN t.n > 0 THEN 1 END, "
                + "CASE WHEN t.n > 0 THEN v.last * 100.0 / 2147483647 END, NULL "
                + $"FROM generate_series(0, 6) AS g(n) CROSS JOIN generate_series(0, {databases - 1}) AS d(n) CROSS JOIN generate_series(0, 6) AS t(n) "
                + "CROSS JOIN LATERAL (SELECT (300000000 + t.n * 250000000 + d.n * 1000000 - g.n * 1000000)::numeric AS last) AS v"));

            /* The database protection capture (get_database_protection): the same databases, daily, each with a recent full and log backup and a CHECKDB a few days old. */
            statements.Add(new Statement("database_protection",
                "INSERT INTO collect.database_protection (collection_id, collection_time, server_id, server_name, database_name, state_desc, recovery_model_desc, create_date, replica_role, "
                + "platform, last_good_checkdb_time, checkdb_state, last_full_backup_time, full_backup_state, last_log_backup_time, log_backup_state) "
                + $"SELECT {idBase + 9_800_000_000L} + g.n * 1000 + d.n, {endTs} - INTERVAL '30 minutes' - g.n * INTERVAL '1 day', {id}, {name}, 'SeedDb' || lpad(d.n::text, 3, '0'), 'ONLINE', 'FULL', "
                + $"{endTs} - INTERVAL '400 days', NULL, 'native', {endTs} - INTERVAL '3 days' - g.n * INTERVAL '1 day', 'checked', "
                + $"{endTs} - INTERVAL '6 hours' - (d.n % 12) * INTERVAL '1 hour' - g.n * INTERVAL '1 day', 'recorded', {endTs} - INTERVAL '15 minutes' - g.n * INTERVAL '1 day', 'recorded' "
                + $"FROM generate_series(0, 6) AS g(n) CROSS JOIN generate_series(0, {databases - 1}) AS d(n)"));

            /* The newest server_config capture holds the seven settings the configuration audit reads (the generic captures carry junk setting names). */
            statements.Add(new Statement("server_config",
                "INSERT INTO collect.server_config (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced) "
                + $"SELECT {idBase + 9_900_000_000L} + c.n, {endTs} - INTERVAL '20 minutes', {id}, {name}, c.name, c.v, c.v, TRUE, TRUE FROM (VALUES "
                + "(0, 'cost threshold for parallelism', 50), (1, 'max degree of parallelism', 8), (2, 'max server memory (MB)', 100000), (3, 'min server memory (MB)', 0), "
                + "(4, 'max worker threads', 0), (5, 'priority boost', 0), (6, 'lightweight pooling', 0)) AS c(n, name, v)"));

            /* The alert log: a few fired alerts a day on the busy and blocking servers, some muted, a few dismissed. */
            var perDay = server.Kind switch { DarlingSeededServerKind.Busy => 6, DarlingSeededServerKind.Blocking => 4, _ => 0 };
            if (perDay > 0)
            {
                statements.Add(new Statement("config_alert_log",
                    "INSERT INTO config.config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, send_error, "
                    + "dismissed, muted, detail_text, context_json) "
                    + $"SELECT {endTs} - INTERVAL '20 minutes' - g.n * {1440 / perDay} * INTERVAL '1 minute', {id}, {name}, "
                    + "(ARRAY['High CPU', 'Blocking Detected', 'Deadlocks Detected', 'Long-Running Query'])[1 + g.n % 4], 90 + g.n % 10, 80, TRUE, 'email', NULL, "
                    + "g.n % 9 = 5, g.n % 7 = 0, 'Seeded alert ' || g.n, NULL "
                    + $"FROM generate_series(0, {Days * perDay - 1}) AS g(n)"));
            }
        }

        /* Agent changes (get_agent_changes): the journal rows the agent write tools leave, one a day for a week on the busy and the blocking server, each a call and the
           result row that names it. The read lists them newest first. */
        foreach (var server in servers.Where(s => s.Kind is DarlingSeededServerKind.Busy or DarlingSeededServerKind.Blocking))
        {
            var id = server.ServerId.ToString(CultureInfo.InvariantCulture);
            statements.Add(new Statement("investigation_journal",
                "WITH called AS (INSERT INTO config.investigation_journal (event_time, server_id, event, actor, reason, detail) "
                + $"SELECT {endTs} - INTERVAL '1 hour' - g.n * INTERVAL '1 day', {id}, 'action_called', 'agent:seed', 'Seeded change ' || g.n, "
                + "jsonb_build_object('kind', CASE WHEN g.n % 2 = 0 THEN 'mute' ELSE 'threshold_override' END, 'tool', CASE WHEN g.n % 2 = 0 THEN 'create_mute_rule' ELSE 'set_alert_threshold_override' END, "
                + $"'before', NULL, 'server_id', {id}, 'metric_name', 'High CPU') FROM generate_series(0, {Days - 1}) AS g(n) RETURNING journal_id, event_time, server_id) "
                + "INSERT INTO config.investigation_journal (event_time, server_id, event, actor, detail) "
                + "SELECT event_time + INTERVAL '5 seconds', server_id, 'action_done', 'agent:seed', jsonb_build_object('called_id', journal_id::text) FROM called"));
        }

        await RunStatementsAsync(dataSource, statements, rows, ct);

        /* The alert settings and notification rows the service writes on its first start (StoreConfigProvider.SeedIfEmptyAsync, idempotent). The store is
           migrated but never started, so get_alert_settings answered "no alert-settings row is present". */
        await new StoreConfigProvider(dataSource).SeedIfEmptyAsync(new DarlingConfig(), ct);

        /* A fresh settings row holds no excluded database and no excluded volume, so the answer's every top-level list is empty and the first-call pass reads it
           as hollow. An operator who leaves one seeded database out of the alerts is a settings row a real store holds. */
        await using (var exclude = dataSource.CreateCommand("UPDATE config.config_alert_settings SET excluded_databases = ARRAY['SeedDb019'] WHERE id = 1"))
        {
            await exclude.ExecuteNonQueryAsync(ct);
        }
    }
}
