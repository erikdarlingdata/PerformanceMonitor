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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace Darling.Tests;

/// <summary>
/// The SQL Server event families of the speed-budget seed (#11715, part F2): the system_health events the nine health-parser reads shred and
/// the default trace events. The generic seed fills <c>event_type</c> and <c>event_xml</c> with placeholder text no read finds, so these rows
/// carry the XML each read shreds (the same shapes <c>SystemHealthParser</c> reads) and sit past each read's significance gate. The counts are
/// our own round numbers (a handful to a few hundred a day), never a field measurement.
/// </summary>
internal static partial class DarlingSpeedBudgetStore
{
    /// <summary>Placeholders in an event template: <c>{STAMP}</c> is the event's ISO timestamp, <c>{{expr}}</c> a SQL expression over <c>s.g</c>.</summary>
    private static readonly Regex EventPlaceholder = new(@"\{\{(.+?)\}\}", RegexOptions.Compiled);

    private static string EventXml(string template) =>
        "'" + EventPlaceholder.Replace(template.Replace("{STAMP}", "' || s.stamp || '"), "' || ($1) || '") + "'";

    private static string Component(string component, string state, string body) =>
        "<event name=\"sp_server_diagnostics_component_result\" package=\"sqlserver\" timestamp=\"{STAMP}\">"
        + $"<data name=\"component\"><type name=\"component_type\" package=\"sqlserver\"/><value>1</value><text>{component}</text></data>"
        + $"<data name=\"state\"><type name=\"state_type\" package=\"sqlserver\"/><value>1</value><text>{state}</text></data>"
        + $"<data name=\"data\"><value>{body}</value></data></event>";

    /// <summary>The four components one sp_server_diagnostics event type carries, chosen by <c>g % 4</c>: the system, resource, query processing and IO reads each find theirs.</summary>
    private static readonly string[] DiagnosticsComponents =
    [
        Component("SYSTEM", "CLEAN", "<system spinlockBackoffs=\"{{s.g % 5}}\" sickSpinlockType=\"none\" sickSpinlockTypeAfterAv=\"none\" latchWarnings=\"0\" isAccessViolationOccurred=\"0\" writeAccessViolationCount=\"0\" totalDumpRequests=\"0\" intervalDumpRequests=\"0\" nonYieldingTasksReported=\"0\" pageFaults=\"{{1000 + s.g % 500}}\" systemCpuUtilization=\"{{30 + s.g % 40}}\" sqlCpuUtilization=\"{{20 + s.g % 40}}\" BadPagesDetected=\"0\" BadPagesFixed=\"0\"/>"),
        Component("RESOURCE", "WARNING", "<resource lastNotification=\"RESOURCE_MEMPHYSICAL_LOW\" outOfMemoryExceptions=\"0\" isAnyPoolOutOfMemory=\"0\" processOutOfMemoryPeriod=\"0\"><memoryReport name=\"Process/System Counts\"><entry description=\"Available Physical Memory\" value=\"{{(2 + s.g % 6)::bigint * 1073741824}}\"/><entry description=\"Available Virtual Memory\" value=\"8796093022208\"/><entry description=\"Available Paging File\" value=\"{{(4 + s.g % 6)::bigint * 1073741824}}\"/><entry description=\"Working Set\" value=\"{{(20 + s.g % 20)::bigint * 1073741824}}\"/><entry description=\"Percent of Committed Memory in WS\" value=\"100\"/><entry description=\"Page Faults\" value=\"{{s.g * 1000}}\"/><entry description=\"System physical memory low\" value=\"1\"/></memoryReport></resource>"),
        Component("QUERY_PROCESSING", "WARNING", "<queryProcessing maxWorkers=\"512\" workersCreated=\"{{300 + s.g % 200}}\" workersIdle=\"{{s.g % 50}}\" tasksCompletedWithinInterval=\"{{1000 + s.g % 500}}\" pendingTasks=\"{{10 + s.g % 40}}\" oldestPendingTaskWaitingTime=\"{{1000 + s.g % 4000}}\" hasUnresolvableDeadlockOccurred=\"0\" hasDeadlockedSchedulersOccurred=\"0\"><blockingTasks/></queryProcessing>"),
        Component("IO_SUBSYSTEM", "WARNING", "<ioSubsystem ioLatchTimeouts=\"0\" intervalLongIos=\"{{1 + s.g % 5}}\" totalLongIos=\"{{10 + s.g}}\"><longestPendingRequests><pendingRequest duration=\"{{2000 + s.g % 3000}}\" filePath=\"D:\\Data\\SeedDb{{lpad((s.g % 20)::text, 3, '0')}}.mdf\"/></longestPendingRequests></ioSubsystem>"),
    ];

    private const string DiagnosticsType = "sp_server_diagnostics_component_result";

    /// <summary>The system_health event types the nine reads ask for, with the template of one event of the type (the sp_server_diagnostics type carries four components).</summary>
    private static readonly (string Type, string[] Templates)[] SystemHealthEventTypes =
    [
        (DiagnosticsType, DiagnosticsComponents),
        ("scheduler_monitor_system_health_ring_buffer_recorded",
            ["<event name=\"scheduler_monitor_system_health_ring_buffer_recorded\" package=\"sqlserver\" timestamp=\"{STAMP}\"><data name=\"process_utilization\"><value>{{90 + s.g % 10}}</value></data><data name=\"system_idle\"><value>{{s.g % 5}}</value></data><data name=\"memory_utilization\"><value>{{40 + s.g % 20}}</value></data><data name=\"page_faults\"><value>{{s.g * 100}}</value></data><data name=\"working_set_delta\"><value>1048576</value></data></event>"]),
        ("error_reported",
            ["<event name=\"error_reported\" package=\"sqlserver\" timestamp=\"{STAMP}\"><data name=\"error_number\"><value>{{(ARRAY[823, 824, 825, 9002, 1105])[1 + s.g % 5]}}</value></data><data name=\"severity\"><value>{{19 + s.g % 6}}</value></data><data name=\"state\"><value>{{1 + s.g % 4}}</value></data><data name=\"message\"><value>Seeded severe error {{s.g}}</value></data><action name=\"database_id\"><value>{{5 + s.g % 20}}</value></action></event>"]),
        ("memory_broker_ring_buffer_recorded",
            ["<event name=\"memory_broker_ring_buffer_recorded\" package=\"sqlserver\" timestamp=\"{STAMP}\"><data name=\"id\"><value>{{s.g % 6}}</value></data><data name=\"pool_metadata_id\"><value>1</value></data><data name=\"delta_time\"><value>{{1000 + s.g % 1000}}</value></data><data name=\"memory_ratio\"><value>{{1 + s.g % 3}}</value></data><data name=\"new_target\"><value>{{100000 + s.g % 1000}}</value></data><data name=\"overall\"><value>{{200000 + s.g % 1000}}</value></data><data name=\"rate\"><value>{{s.g % 100}}</value></data><data name=\"currently_predicated\"><value>{{s.g % 5000}}</value></data><data name=\"currently_allocated\"><value>{{s.g % 6000}}</value></data><data name=\"previously_allocated\"><value>{{s.g % 6000}}</value></data><data name=\"broker\"><type name=\"memory_broker_type\" package=\"sqlserver\"/><value>1</value><text>MEMORYBROKER_FOR_CACHE</text></data><data name=\"notification\"><type name=\"memory_broker_notification\" package=\"sqlserver\"/><value>{{CASE WHEN s.g % 2 = 0 THEN 'SHRINK' ELSE 'STABLE' END}}</value><text>{{CASE WHEN s.g % 2 = 0 THEN 'SHRINK' ELSE 'STABLE' END}}</text></data></event>"]),
        ("memory_node_oom_ring_buffer_recorded",
            ["<event name=\"memory_node_oom_ring_buffer_recorded\" package=\"sqlserver\" timestamp=\"{STAMP}\"><data name=\"id\"><value>{{s.g % 4}}</value></data><data name=\"memory_node_id\"><value>0</value></data><data name=\"memory_utilization_pct\"><value>{{90 + s.g % 10}}</value></data><data name=\"total_physical_memory_kb\"><value>67108864</value></data><data name=\"available_physical_memory_kb\"><value>{{100000 + s.g % 1000}}</value></data><data name=\"total_page_file_kb\"><value>75497472</value></data><data name=\"available_page_file_kb\"><value>{{200000 + s.g % 1000}}</value></data><data name=\"total_virtual_address_space_kb\"><value>137438953344</value></data><data name=\"available_virtual_address_space_kb\"><value>137000000000</value></data><data name=\"target_kb\"><value>60000000</value></data><data name=\"reserved_kb\"><value>1000</value></data><data name=\"committed_kb\"><value>58000000</value></data><data name=\"shared_committed_kb\"><value>0</value></data><data name=\"awe_kb\"><value>0</value></data><data name=\"pages_kb\"><value>50000000</value></data><data name=\"failure\"><type name=\"failure_type\" package=\"sqlserver\"/><value>1</value><text>FAIL_PAGE_ALLOCATION</text></data><data name=\"resources\"><value>1</value></data><data name=\"factor\"><type name=\"factor_type\" package=\"sqlserver\"/><value>1</value><text>FACTOR_PHYSICAL</text></data><data name=\"last_error\"><value>0</value></data><data name=\"pool_metadata_id\"><value>1</value></data><data name=\"is_process_in_job\"><value>false</value></data><data name=\"is_system_physical_memory_high\"><value>false</value></data><data name=\"is_system_physical_memory_low\"><value>true</value></data><data name=\"is_process_physical_memory_low\"><value>true</value></data><data name=\"is_process_virtual_memory_low\"><value>false</value></data></event>"]),
        ("wait_info",
            ["<event name=\"wait_info\" package=\"sqlos\" timestamp=\"{STAMP}\"><data name=\"wait_type\"><type name=\"wait_types\" package=\"sqlos\"/><value>{{68 + s.g % 3}}</value><text>{{(ARRAY['PAGEIOLATCH_SH', 'WRITELOG', 'LCK_M_X'])[1 + s.g % 3]}}</text></data><data name=\"duration\"><value>{{600 + s.g % 5000}}</value></data><data name=\"signal_duration\"><value>{{s.g % 50}}</value></data><data name=\"wait_resource\"><value>{{'5:1:' || (1000 + s.g % 5000)}}</value></data><action name=\"sql_text\"><value>SELECT TOP (10) * FROM dbo.Orders{{s.g % 40}} WHERE CustomerId = {{s.g}}</value></action><action name=\"session_id\"><value>{{51 + s.g % 100}}</value></action></event>"]),
    ];

    /// <summary>Events a day of each system_health type at scale 1.0 for the busy server (the blocking server writes half), and the floor a quiet server and a tiny scale keep.</summary>
    private const int SystemHealthBusyPerDay = 200;

    private const int SystemHealthFloorPerDay = 8;

    private const int DefaultTraceBusyPerDay = 150;

    private const int DefaultTraceFloorPerDay = 6;

    private static int EventsAday(DarlingSeededServer server, int busyPerDay, int floor, double scale) =>
        server.Kind switch
        {
            DarlingSeededServerKind.Busy => Math.Max(floor, (int)Math.Round(busyPerDay * scale)),
            DarlingSeededServerKind.Blocking => Math.Max(floor, (int)Math.Round(busyPerDay * 0.5 * scale)),
            DarlingSeededServerKind.Quiet => floor,
            _ => 0,
        };

    /// <summary>
    /// The server's UTC offset in minutes as the generic seed writes it into <c>server_properties</c> (one row per collection, so the key is 0 and every row
    /// holds this value). The default trace read converts an event's stored time from the server's own clock with that offset, so the seeded event time carries
    /// it: the read then lands the event at its UTC time.
    /// </summary>
    private static readonly string ServerClockOffsetMinutes =
        "(" + Hash("0 * 131 + " + Math.Abs(StableHash("server_properties.utc_offset_minutes")) % 100000) + " % 100000)";

    private static string StampSql(string column) => $"to_char({column}, 'YYYY-MM-DD\"T\"HH24:MI:SS\".000Z\"')";

    /// <summary>
    /// Writes the system_health events, the default trace events and the collector runs the empty-answer reads ask about (#11715). The rows are
    /// events spread evenly over each day, so every read window of a day or more holds some.
    /// </summary>
    private static async Task WriteSqlServerEventsAsync(
        NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime start, DateTime end, double scale,
        ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var statements = new List<Statement>();
        foreach (var server in servers)
        {
            if (server.Kind == DarlingSeededServerKind.PostgreSql)
            {
                continue;
            }

            var healthPerDay = EventsAday(server, SystemHealthBusyPerDay, SystemHealthFloorPerDay, scale);
            var tracePerDay = EventsAday(server, DefaultTraceBusyPerDay, DefaultTraceFloorPerDay, scale);
            for (var day = 0; day < Days; day++)
            {
                var dayStart = start.AddDays(day).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
                var typeIndex = 0;
                foreach (var (type, templates) in SystemHealthEventTypes)
                {
                    typeIndex++;
                    var idBase = (long)server.ServerId * 10_000_000_000L + (long)day * 100_000_000L + typeIndex * 1_000_000L;
                    var xml = templates.Length == 1
                        ? EventXml(templates[0])
                        : "CASE s.g % " + templates.Length + " " + string.Join(" ", System.Linq.Enumerable.Select(templates, (t, i) => $"WHEN {i} THEN {EventXml(t)}")) + " END";
                    statements.Add(new Statement("system_health_events",
                        $"INSERT INTO collect.system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml) "
                        + $"SELECT {idBase} + s.g, s.et + INTERVAL '30 seconds', {server.ServerId}, '{server.ServerName}', s.et, '{type}', {xml} "
                        + $"FROM (SELECT g, TIMESTAMP '{dayStart}' + (g * 86400 / {healthPerDay}) * INTERVAL '1 second' AS et, {StampSql("TIMESTAMP '" + dayStart + "' + (g * 86400 / " + healthPerDay + ") * INTERVAL '1 second'")} AS stamp "
                        + $"FROM generate_series(0, {healthPerDay - 1}) AS g) s"));
                }

                /* The default trace: file growths past the one-second floor, severe error-log lines, and DDL and audit events. */
                statements.Add(new Statement("default_trace_events",
                    "INSERT INTO collect.default_trace_events (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, event_class, spid, database_name, login_name, host_name, application_name, object_name, filename, text_data, error_number, severity, duration_us, integer_data, event_sequence) "
                    + $"SELECT {(long)server.ServerId * 10_000_000_000L + (long)day * 100_000_000L + 9_000_000L} + s.g, s.et + INTERVAL '1 minute', {server.ServerId}, '{server.ServerName}', s.et + {ServerClockOffsetMinutes} * INTERVAL '1 minute', "
                    + "(ARRAY['Data File Auto Grow', 'Log File Auto Grow', 'ErrorLog', 'Object:Altered', 'Audit Change Audit Event'])[1 + s.g % 5], "
                    + "(ARRAY[92, 93, 22, 164, 117])[1 + s.g % 5], 50 + s.g % 100, 'SeedDb' || lpad((s.g % 20)::text, 3, '0'), 'app_login_' || (s.g % 20), 'APPHOST' || lpad((s.g % 40)::text, 2, '0'), 'App.Service' || (s.g % 15), "
                    + "'Orders' || (s.g % 40), 'D:\\Data\\SeedDb' || lpad((s.g % 20)::text, 3, '0') || '.mdf', 'Seeded default trace event ' || s.g, "
                    + "CASE WHEN s.g % 5 = 2 THEN (ARRAY[823, 824, 825, 9002])[1 + s.g % 4] END, CASE WHEN s.g % 5 = 2 THEN 17 + s.g % 8 END, "
                    + "CASE WHEN s.g % 5 < 2 THEN 1500000 + (s.g % 40) * 100000 END, s.g % 1000, " + (long)day * 1_000_000 + " + s.g "
                    + $"FROM (SELECT g, TIMESTAMP '{dayStart}' + (g * 86400 / {tracePerDay}) * INTERVAL '1 second' AS et FROM generate_series(0, {tracePerDay - 1}) AS g) s"));
            }

            /* A SUCCESS run of each collector a read asks the collector log about, so an empty window is not read as a collector that never ran. */
            foreach (var collector in new[] { "system_health_events", "default_trace_events" })
            {
                statements.Add(new Statement("collection_log",
                    "INSERT INTO collect.collection_log (log_id, collection_time, server_id, server_name, collector_name, duration_ms, status, rows_collected) "
                    + $"SELECT {(long)server.ServerId * 10_000_000_000L + 9_500_000L + (collector == "default_trace_events" ? 10_000L : 0L)} + g, TIMESTAMP '{end.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)}' - g * INTERVAL '15 minute', {server.ServerId}, '{server.ServerName}', '{collector}', 40, 'SUCCESS', 5 "
                    + "FROM generate_series(1, 96 * 7) AS g"));
            }
        }

        await RunStatementsAsync(dataSource, statements, rows, ct);
    }
}
