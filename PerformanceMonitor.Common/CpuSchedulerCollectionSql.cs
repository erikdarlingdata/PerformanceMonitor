/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// The one statement text that turns the stored <c>cpu_scheduler_stats</c> rows of ONE collection back into ONE row
/// (#5710). Stores written by the old collector hold collections split across several rows that share a
/// <c>collection_time</c>, each covering some schedulers, all saying the same <c>scheduler_count</c>. Old rows stay
/// as they are, so every reader combines them with this text. Plain SQL that PostgreSQL (Darling) and DuckDB (Lite) both run.
///
/// <para>Combine rule: the three <c>total_*_count</c> columns are SUMs. <c>avg_runnable_tasks_count</c> is the stored
/// average for a one-row collection, otherwise the summed total over <c>scheduler_count</c>, rounded to 2 places so both engines
/// round a half value alike. The other single-row DMV columns take the MAX, except the request and memory groups below.
/// <c>worker_thread_exhaustion_warning</c> is always recomputed from the summed work queue (#8778: stored rows can carry a
/// flag raised by current workers at 90 % of max worker threads, which an idle server with pooled workers passes).
/// <c>runnable_tasks_warning</c> is recomputed for a split collection. <c>physical_memory_pressure_warning</c> is recomputed
/// from the shown row's memory pair by the collector's rule (available below 10 % of total, not while the high-memory signal
/// is set, read from <c>system_memory_state_desc</c>). The other flags are OR-ed, which follows the MAX shown.</para>
///
/// <para>Groups by <c>server_id</c> as well as <c>collection_time</c>, so a filter that reaches several servers never adds
/// two servers' rows that share a timestamp.</para>
///
/// <para>The split average's divisor is <c>NULLIF(MAX(scheduler_count), 0)</c> with nothing subtracted for
/// <c>offline_cpu_count</c>: the stored <c>scheduler_count</c> (<c>sys.dm_os_sys_info.scheduler_count</c>) is already the
/// VISIBLE ONLINE count, which is what the collector's own average runs over (checked with
/// <c>ALTER SERVER CONFIGURATION SET PROCESS AFFINITY CPU = 0</c>: cpu_count 4, scheduler_count 1).</para>
///
/// <para>Correlated columns come from ONE stored row, so independent maxima cannot print a percent that contradicts its
/// counts. <c>runnable_request_count</c>, <c>total_request_count</c> and <c>runnable_percent</c> come from the row with the
/// most requests (ties: most runnable, then newest <c>collection_id</c>). The <c>sys.dm_os_sys_memory</c> group comes from
/// the row with the LEAST available memory, and the pressure flag is recomputed from that row's pair. The pick is
/// <c>(ARRAY_AGG(col ORDER BY ...))[1]</c>, which PostgreSQL and DuckDB both run.</para>
/// </summary>
public static class CpuSchedulerCollectionSql
{
    /// <summary>
    /// Orders one collection's rows for the <c>dm_exec_requests</c> group: most requests, then most runnable, then newest
    /// <c>collection_id</c>, so the three columns come from ONE row (#5710).
    /// <c>NULLS LAST</c> is spelled out because PostgreSQL sorts NULLs first on DESC and DuckDB last.
    /// </summary>
    private const string RequestRowOrder =
        "ORDER BY total_request_count DESC NULLS LAST, runnable_request_count DESC NULLS LAST, collection_id DESC";

    /// <summary>
    /// Orders one collection's rows for the <c>sys.dm_os_sys_memory</c> group: LEAST available memory (the pressure reading),
    /// then most total memory, then newest <c>collection_id</c>.
    /// </summary>
    private const string MemoryRowOrder =
        "ORDER BY available_physical_memory_kb ASC NULLS LAST, total_physical_memory_kb DESC NULLS LAST, collection_id DESC";

    /// <summary>
    /// The <c>system_memory_state_desc</c> reported while <c>system_high_memory_signal_state</c> is 1, as a SQL literal. The
    /// collector's pressure rule does not hold while that signal is set, and the store keeps the description, not the bit, so a
    /// split collection reads the signal from the shown row's description. Another wording leaves the flag as the 10 % rule gives it.
    /// </summary>
    private const string HighMemoryStateDesc = "'Available physical memory is high'";

    /// <summary>
    /// The select list of the per-collection combine: one column per stored column the readers use, under the stored names
    /// and types, plus <c>collection_time</c> (the group key) and <c>collection_id</c> (the newest id).
    /// </summary>
    public const string CombinedColumns = $"""
        collection_time,
        MAX(collection_id) AS collection_id,
        MAX(max_workers_count) AS max_workers_count,
        MAX(scheduler_count) AS scheduler_count,
        MAX(cpu_count) AS cpu_count,
        CAST(SUM(total_runnable_tasks_count) AS integer) AS total_runnable_tasks_count,
        CAST(SUM(total_work_queue_count) AS bigint) AS total_work_queue_count,
        CAST(SUM(total_current_workers_count) AS integer) AS total_current_workers_count,
        CASE
            WHEN COUNT(*) = 1
            THEN MAX(avg_runnable_tasks_count)
            /* scheduler_count IS the online count: measured on a 4-CPU SQL Server 2019 VM, AFFINITY CPU = 0 gave cpu_count 4, scheduler_count 1, VISIBLE OFFLINE 3. */
            ELSE CAST(ROUND(CAST(SUM(total_runnable_tasks_count) AS DECIMAL(38,2)) / NULLIF(MAX(scheduler_count), 0), 2) AS DECIMAL(38,2))
        END AS avg_runnable_tasks_count,
        MAX(total_active_request_count) AS total_active_request_count,
        MAX(total_queued_request_count) AS total_queued_request_count,
        MAX(total_blocked_task_count) AS total_blocked_task_count,
        MAX(total_active_parallel_thread_count) AS total_active_parallel_thread_count,
        (ARRAY_AGG(runnable_request_count {RequestRowOrder}))[1] AS runnable_request_count,
        (ARRAY_AGG(total_request_count {RequestRowOrder}))[1] AS total_request_count,
        (ARRAY_AGG(runnable_percent {RequestRowOrder}))[1] AS runnable_percent,
        COALESCE(SUM(total_work_queue_count), 0) > 0 AS worker_thread_exhaustion_warning,
        CASE
            WHEN COUNT(*) = 1
            THEN BOOL_OR(runnable_tasks_warning)
            ELSE SUM(total_runnable_tasks_count) >= MAX(cpu_count)
        END AS runnable_tasks_warning,
        BOOL_OR(blocked_tasks_warning) AS blocked_tasks_warning,
        BOOL_OR(queued_requests_warning) AS queued_requests_warning,
        (ARRAY_AGG(total_physical_memory_kb {MemoryRowOrder}))[1] AS total_physical_memory_kb,
        (ARRAY_AGG(available_physical_memory_kb {MemoryRowOrder}))[1] AS available_physical_memory_kb,
        (ARRAY_AGG(system_memory_state_desc {MemoryRowOrder}))[1] AS system_memory_state_desc,
        CASE
            WHEN COUNT(*) = 1
            THEN BOOL_OR(physical_memory_pressure_warning)
            ELSE (ARRAY_AGG(available_physical_memory_kb {MemoryRowOrder}))[1] < (ARRAY_AGG(total_physical_memory_kb {MemoryRowOrder}))[1] * 0.10
                 AND (ARRAY_AGG(system_memory_state_desc {MemoryRowOrder}))[1] IS DISTINCT FROM {HighMemoryStateDesc}
        END AS physical_memory_pressure_warning,
        MAX(total_node_count) AS total_node_count,
        MAX(nodes_online_count) AS nodes_online_count,
        MAX(offline_cpu_count) AS offline_cpu_count,
        BOOL_OR(offline_cpu_warning) AS offline_cpu_warning
        """;

    /// <summary>
    /// One row per <c>collection_time</c> from <paramref name="table"/> (the <c>v_cpu_scheduler_stats</c> view or the
    /// <c>cpu_scheduler_stats</c> table), over the rows <paramref name="rowFilter"/> keeps (bare column names).
    /// <paramref name="newestOnly"/> looks up the newest time first, so a long window does not group every row it holds.
    /// Use it as a derived table or a CTE body.
    /// </summary>
    public static string PerCollection(string table, string rowFilter, bool newestOnly)
    {
        var newest = newestOnly
            ? $"""

              AND   collection_time =
              (
                  SELECT
                      MAX(collection_time)
                  FROM {table}
                  WHERE {rowFilter}
              )
              """
            : string.Empty;

        return $"""
            SELECT
                server_id,
                {CombinedColumns}
            FROM {table}
            WHERE {rowFilter}{newest}
            GROUP BY server_id, collection_time
            """;
    }
}
