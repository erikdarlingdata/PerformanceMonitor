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
/// #11715 phase 2, part F3: the seed values the FinOps reads and the SQL Server state reads need to answer with data.
/// </summary>
internal static partial class DarlingSpeedBudgetStore
{
    /// <summary>
    /// Values a real SQL Server reports, for the columns where the generic value (a hash modulo 100000) is a number no server produces and a read
    /// then fails on it: <c>get_finops</c> and <c>get_finops_inventory</c> cast <c>sqlserver_cpu_utilization</c> to <c>DECIMAL(5,2)</c> and answered
    /// <c>22003 numeric field overflow</c> on a seeded 5-digit CPU percent. A CPU percent is 0 to 100. Memory is a total below its target below the
    /// machine's memory, and a memory grant never uses more than it was given (the grant efficiency read casts that ratio to <c>DECIMAL(5,1)</c>).
    /// Returns null for every other column, which keeps its generic value. <paramref name="key"/> is the SQL name of the row's key.
    /// </summary>
    private static string? SqlServerStateValue(string table, string column, string key)
    {
        string Base(int salt) => Hash(key + " * 131 + " + salt.ToString(CultureInfo.InvariantCulture));

        switch (table, column)
        {
            case ("cpu_utilization_stats", "sqlserver_cpu_utilization"): return "(20 + " + Base(1) + " % 60)::int";
            case ("cpu_utilization_stats", "other_process_cpu_utilization"): return "(" + Base(2) + " % 10)::int";
            case ("cpu_utilization_stats", "system_idle_cpu_utilization"): return "(10 + " + Base(3) + " % 10)::int";
            case ("memory_stats", "total_server_memory_mb"): return "(60000 + " + Base(4) + " % 2000)::bigint";
            case ("memory_stats", "target_server_memory_mb"): return "65536::bigint";
            case ("memory_stats", "total_physical_memory_mb"): return "131072::bigint";
            case ("memory_stats", "buffer_pool_mb"): return "(40000 + " + Base(5) + " % 5000)::bigint";
            case ("memory_grant_stats", "granted_memory_mb"): return "(1000 + " + Base(6) + " % 1000)::bigint";
            case ("memory_grant_stats", "used_memory_mb"): return "((1000 + " + Base(6) + " % 1000) * (50 + " + Base(7) + " % 40) / 100)::bigint";
            case ("memory_grant_stats", "target_memory_mb"): return "4000::bigint";
            /* get_query_trend reads one (hash, database) of query_stats, and the pass takes the busiest hash and the busiest database as two separate facts.
               With a database per hash (k % 20) the busiest hash lived in one database and the busiest database held a different hash, so the read found
               nothing. Half the rows go to the first database, whatever their hash: that database is the busiest, and every busy hash has rows in it. */
            case ("query_stats", "database_name"):
                return "CASE WHEN " + Hash("i * 977") + " % 2 = 0 THEN 'SeedDb000' ELSE 'SeedDb' || lpad((" + key + " % " + QueryDatabases + ")::text, 3, '0') END";
            default: return null;
        }
    }

    /// <summary>
    /// The service's own telemetry the monitoring tool reads about itself: the hourly read-latency histogram (<c>get_read_latency</c>) and the log
    /// of slow reads (<c>get_slow_reads</c>). Neither table has a server key, so the generic catalog seed skips both. They are written by the service
    /// as reads finish, so a seeded store holds none until a seed writes them. A row a day per route and a few slow reads a day, on the seeded
    /// busy server and the tools the pass names, so both reads answer in any window up to the seven days.
    /// </summary>
    private static async Task WriteSqlServerStateAsync(
        NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime start, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        string Ts(DateTime value) => "TIMESTAMP '" + value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";
        var endTs = Ts(end);
        var busy = servers.First(s => s.Kind == DarlingSeededServerKind.Busy).ServerId.ToString(CultureInfo.InvariantCulture);
        /* One read in each histogram bucket: the bounds the service records and the overflow bucket (a row's array is that fixed length). */
        var buckets = PerformanceMonitor.Darling.Service.ReadLatencyAccumulator.BucketUpperBoundsMs.Length + 1;
        var statements = new List<Statement>
        {
            /* One row per hour of the seven days and route: 25 reads, one in each histogram bucket (the 24 bounds and the overflow). */
            new("read_latency",
                "INSERT INTO collect.read_latency (metric_time, surface, route, outcome, run_count, total_ms, max_ms, bucket_counts) SELECT date_trunc('hour', " + endTs +
                ") - h.n * INTERVAL '1 hour', r.surface, r.route, 'ok', " + buckets + ", " + buckets + " * (200 + r.w), 2500 + r.w, array_fill(1::bigint, ARRAY[" + buckets + "]) FROM generate_series(0, " + (Days * 24 - 1) +
                ") AS h(n) CROSS JOIN (VALUES ('mcp', 'get_top_queries_by_cpu', 10), ('mcp', 'get_wait_stats', 20), ('web', 'get_fleet_overview', 30), ('web', 'get_query_trend', 40)) AS r(surface, route, w)"),
            new("slow_reads",
                "INSERT INTO collect.slow_reads (read_time, surface, route, outcome, total_ms, server_id, window_start, window_end, arguments, arguments_truncated, source, statements, statement_count, statements_truncated, row_count) SELECT " +
                endTs + " - g.n * INTERVAL '7 hours', 'mcp', (ARRAY['get_top_queries_by_cpu', 'get_wait_stats', 'get_query_trend'])[1 + g.n % 3], 'ok', 3000 + g.n * 10, " + busy + ", " + endTs +
                " - g.n * INTERVAL '7 hours' - INTERVAL '24 hours', " + endTs + " - g.n * INTERVAL '7 hours', '{\"hours_back\":24}'::jsonb, FALSE, 'raw', '[]'::jsonb, 0, FALSE, 100 FROM generate_series(0, " +
                (Days * 24 / 7 - 1) + ") AS g(n)"),
        };

        /* The generic collection_log rows draw their collector names from the first 20 collectors of the sorted list, so the SQL Agent collectors
           (running_jobs, job_history, agent_status, agent_alerts) never logged a run and their reads answered "the collector has never run". Each
           logs a successful run every 15 minutes on the busy server, with rows, so a read that checks the log for a good run and a row count finds one. */
        statements.Add(new Statement("collection_log",
            "INSERT INTO collect.collection_log (log_id, collection_time, server_id, collector_name, status, rows_collected, duration_ms) SELECT 9000000000 + n.i * 10 + c.k, " + endTs +
            " - (n.i * 15 + 1) * INTERVAL '1 minute', " + busy + ", c.name, 'SUCCESS', 3, 40 FROM generate_series(0, " + (Days * 96 - 1) +
            ") AS n(i) CROSS JOIN (VALUES ('running_jobs', 0), ('job_history', 1), ('agent_status', 2), ('agent_alerts', 3)) AS c(name, k)"));

        await RunStatementsAsync(dataSource, statements, rows, ct);
    }
}
