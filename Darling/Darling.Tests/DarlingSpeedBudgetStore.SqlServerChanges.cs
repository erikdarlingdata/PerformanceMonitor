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

namespace Darling.Tests;

/// <summary>
/// The SQL Server change and capture families of the speed-budget seed (#11715, part F2b). Three reads diff consecutive snapshots of
/// <c>server_config</c>, <c>database_config</c> and <c>trace_flags</c>, and the generic seed writes those snapshots with the same values in every
/// one, so the diff finds nothing: <see cref="WriteSqlServerChangesAsync"/> runs after the day loop and moves a few values a week in the later
/// snapshots. Forced plans and Query Store hints need the marker row each capture writes beside its rows, query pile-ups need several sessions on one
/// statement at one capture, and client timeouts need runs of the attention collector with count rows. The counts are our own round numbers, never a
/// field measurement.
/// </summary>
internal static partial class DarlingSpeedBudgetStore
{
    /// <summary>Hours before the end of the window at which a server option changes (the n-th option shifts each by a few minutes).</summary>
    private static readonly int[] ChangeHoursBeforeEnd = [140, 100, 60, 20];

    /// <summary>Servers, databases and Query Store forces or hints the capture families write: a few dozen forces and hints per server.</summary>
    private const int ChangedOptions = 3;

    private const int CapturedDatabases = 3;

    private const int ForcesPerDatabase = 12;

    private const int CaptureHours = 7 * 24;

    private static string ChangesTs(DateTime value) => "TIMESTAMP '" + value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";

    /// <summary>The SQL that counts the change points at or before the row's <c>capture_time</c>, each shifted by <paramref name="shiftMinutes"/> (an expression).</summary>
    private static string ChangesPassed(DateTime end, string shiftMinutes) =>
        "(SELECT count(*) FROM unnest(ARRAY[" + string.Join(", ", ChangeHoursBeforeEnd.Select(h => ChangesTs(end) + " - INTERVAL '" + h + " hours'")) + "]) AS p(pt) "
        + "WHERE p.pt + (" + shiftMinutes + ") * INTERVAL '1 minute' <= t.capture_time)";

    /// <summary>
    /// Writes the change rows the three diffing reads find, the Query Store force and hint captures, the pile-ups and the attention runs (#11715).
    /// It runs after the day loop because the first three families change rows the generic seed already wrote.
    /// </summary>
    private static async Task WriteSqlServerChangesAsync(
        NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var statements = new List<Statement>();
        var endTs = ChangesTs(end);
        foreach (var server in servers.Where(s => s.Kind != DarlingSeededServerKind.PostgreSql))
        {
            var id = server.ServerId.ToString(CultureInfo.InvariantCulture);
            var name = "'" + server.ServerName + "'";
            var idBase = (long)server.ServerId * 10_000_000_000L;

            /* A few server options change a few times in the week: each of the first options (by name) moves by one at each change point, so the
               snapshots after a point hold a value the one before did not. */
            statements.Add(new Statement("server_config",
                "WITH names AS (SELECT configuration_name, row_number() OVER (ORDER BY configuration_name) AS rn FROM (SELECT DISTINCT configuration_name FROM collect.server_config WHERE server_id = " + id + ") AS d) "
                + "UPDATE collect.server_config AS t SET value_configured = coalesce(t.value_configured, 0) + " + ChangesPassed(end, "n.rn * 41")
                + ", value_in_use = coalesce(t.value_in_use, 0) + " + ChangesPassed(end, "n.rn * 41")
                + " FROM names AS n WHERE t.server_id = " + id + " AND t.capture_time >= " + endTs + " - INTERVAL '141 hours' AND n.configuration_name = t.configuration_name AND n.rn <= " + ChangedOptions));

            /* A few options of a few databases: the compatibility level steps up, auto shrink and the recovery model flip at each change point. */
            var passed = ChangesPassed(end, "n.rn * 53");
            statements.Add(new Statement("database_config",
                "WITH names AS (SELECT database_name, row_number() OVER (ORDER BY database_name) AS rn FROM (SELECT DISTINCT database_name FROM collect.database_config WHERE server_id = " + id + ") AS d) "
                + "UPDATE collect.database_config AS t SET compatibility_level = 130 + 10 * " + passed + ", is_auto_shrink_on = (" + passed + " % 2 = 1), "
                + "recovery_model = CASE WHEN " + passed + " % 2 = 1 THEN 'SIMPLE' ELSE 'FULL' END "
                + "FROM names AS n WHERE t.server_id = " + id + " AND t.capture_time >= " + endTs + " - INTERVAL '141 hours' AND n.database_name = t.database_name AND n.rn <= " + ChangedOptions));

            /* A trace flag turned on and off: during each window the snapshots hold another flag number, so the diff reports that flag enabled at the window's start
               and disabled at its end. */
            statements.Add(new Statement("trace_flags",
                "UPDATE collect.trace_flags AS t SET trace_flag = CASE WHEN t.capture_time >= " + endTs + " - INTERVAL '110 hours' AND t.capture_time < " + endTs + " - INTERVAL '62 hours' THEN 1118 ELSE 3226 END "
                + "WHERE t.server_id = " + id + " AND ((t.capture_time >= " + endTs + " - INTERVAL '110 hours' AND t.capture_time < " + endTs + " - INTERVAL '62 hours') "
                + "OR (t.capture_time >= " + endTs + " - INTERVAL '40 hours' AND t.capture_time < " + endTs + " - INTERVAL '4 hours'))"));

            /* The Query Store captures of the forced plan and hint collectors: an hourly marker row per database (plan_id or query_hint_id NULL) and the forces and hints of
               query ids and plan ids 1 to 12, the ids the Query Store tables hold on every database. */
            var capture = $" FROM generate_series(0, {CaptureHours - 1}) AS g CROSS JOIN generate_series(0, {CapturedDatabases - 1}) AS d CROSS JOIN generate_series(0, {ForcesPerDatabase}) AS n";
            statements.Add(new Statement("query_store_forced_plans",
                "INSERT INTO collect.query_store_forced_plans (collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id, query_plan_hash, plan_forcing_type, "
                + "force_failure_count, last_force_failure_reason, last_execution_time, last_compile_start_time) "
                + $"SELECT {idBase + 9_100_000_000L} + g * 1000 + d * 100 + n, {endTs} - g * INTERVAL '1 hour', {id}, {name}, 'SeedDb' || lpad(d::text, 3, '0'), "
                + "CASE WHEN n > 0 THEN n END, CASE WHEN n > 0 THEN n END, CASE WHEN n > 0 THEN '0x' || upper(substr(md5(n::text), 1, 16)) END, "
                + "CASE WHEN n > 0 THEN (ARRAY['MANUAL', 'AUTO'])[1 + n % 2] END, CASE WHEN n = 1 THEN 3 WHEN n > 0 THEN 0 END, CASE WHEN n = 1 THEN 'GENERAL_FAILURE' END, "
                + $"CASE WHEN n > 0 THEN {endTs} - g * INTERVAL '1 hour' - INTERVAL '5 minutes' END, CASE WHEN n > 0 THEN {endTs} - INTERVAL '10 days' END" + capture));
            statements.Add(new Statement("query_store_hints",
                "INSERT INTO collect.query_store_hints (collection_id, collection_time, server_id, server_name, database_name, query_hint_id, query_id, query_hint_text, "
                + "last_query_hint_failure_reason, query_hint_failure_count, source_desc) "
                + $"SELECT {idBase + 9_200_000_000L} + g * 1000 + d * 100 + n, {endTs} - g * INTERVAL '1 hour', {id}, {name}, 'SeedDb' || lpad(d::text, 3, '0'), "
                + "CASE WHEN n > 0 THEN 100 + n END, CASE WHEN n > 0 THEN n END, "
                + "CASE WHEN n > 0 THEN (ARRAY['OPTION (MAXDOP 1)', 'OPTION (RECOMPILE)', 'OPTION (USE HINT (''FORCE_LEGACY_CARDINALITY_ESTIMATION''))'])[1 + n % 3] END, "
                + "CASE WHEN n = 1 THEN 'Hint is not valid for this query.' END, CASE WHEN n > 0 THEN (CASE WHEN n = 1 THEN 2 ELSE 0 END) END, CASE WHEN n > 0 THEN 'User' END" + capture));

            /* Pile-ups: at the newest capture of each of the last 72 hours the busy statement of that capture runs on five more sessions, so six sessions share one
               query_hash at one capture time. The extra rows are copies of the generic row with another session id, so every column the read filters on is a value the
               seed already holds. */
            statements.Add(new Statement("query_snapshots",
                "INSERT INTO collect.query_snapshots SELECT (jsonb_populate_record(NULL::collect.query_snapshots, to_jsonb(t) || jsonb_build_object('session_id', 6000 + c.n))).* "
                + "FROM (SELECT DISTINCT ON (date_trunc('hour', collection_time)) * FROM collect.query_snapshots "
                + $"WHERE server_id = {id} AND collection_time > {endTs} - INTERVAL '72 hours' AND query_hash IS NOT NULL ORDER BY date_trunc('hour', collection_time), collection_time DESC) AS t "
                + "CROSS JOIN generate_series(1, 5) AS c(n)"));

            /* A baseline discontinuity: the CPU collector's run six hours before the end noted that the instance identity changed (the label ServerEpoch writes), so the Performance Trends
               read finds one marker in its window. The seed had none, so the Viewer's discontinuities read answered an empty list (#11715). */
            statements.Add(new Statement("collection_log",
                "INSERT INTO collect.collection_log (log_id, collection_time, server_id, server_name, collector_name, duration_ms, status, rows_collected, error_message) "
                + $"VALUES ({idBase + 9_950_000_000L}, {endTs} - INTERVAL '6 hours', {id}, {name}, 'cpu_utilization', 30, 'SUCCESS', 1, 'identity_epoch_changes=1')"));

            /* Client timeouts: the attention collector ran every minute for the last three hours and counted three attentions each run, and every fifth run kept a sampled
               event over the one-second floor from its own session. */
            statements.Add(new Statement("collection_log",
                "INSERT INTO collect.collection_log (log_id, collection_time, server_id, server_name, collector_name, duration_ms, status, rows_collected) "
                + $"SELECT {idBase + 9_300_000_000L} + g, {endTs} - g * INTERVAL '1 minute', {id}, {name}, 'attention', 30, 'SUCCESS', 2 FROM generate_series(0, 179) AS g"));
            statements.Add(new Statement("attention_events",
                "INSERT INTO collect.attention_events (attention_event_id, collection_time, server_id, server_name, event_kind, attention_count, database_name, client_app_name, "
                + "statement_fingerprint, statement_text, interrupt_duration_us, event_time, session_id, client_hostname) "
                + $"SELECT {idBase + 9_400_000_000L} + g * 10 + k, {endTs} - g * INTERVAL '1 minute' + INTERVAL '2 seconds', {id}, {name}, CASE WHEN k = 0 THEN 'count' ELSE 'sample' END, "
                + "CASE WHEN k = 0 THEN 3 ELSE 0 END, CASE WHEN k = 1 THEN 'SeedDb' || lpad((g % 3)::text, 3, '0') END, CASE WHEN k = 1 THEN 'App.Service' || (g % 5) END, "
                + "CASE WHEN k = 1 THEN 'fp' || (g % 5) END, CASE WHEN k = 1 THEN 'SELECT o.col_' || (g % 5) || ' FROM dbo.Orders' || (g % 40) || ' AS o WHERE o.k = @k' END, "
                + $"CASE WHEN k = 1 THEN 2000000 + g END, CASE WHEN k = 1 THEN {endTs} - g * INTERVAL '1 minute' - INTERVAL '1 second' END, CASE WHEN k = 1 THEN 200 + g % 20 END, "
                + "CASE WHEN k = 1 THEN 'APPHOST' || lpad((g % 40)::text, 2, '0') END "
                + "FROM generate_series(0, 179) AS g CROSS JOIN generate_series(0, 1) AS k WHERE k = 0 OR g % 5 = 0"));
        }

        /* The snapshot updates and the captures touch different tables, and the pile-up copies read query_snapshots only, so they can run together. */
        await RunStatementsAsync(dataSource, statements, rows, ct);
    }
}
