/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The seed queries both apps run, DuckDB in Lite and PostgreSQL in Darling, so they stay in a dialect both engines read.
/// <para>$1 is <see cref="SeedCutoff"/>, bound on the outer read and the inner MAX(): either one unbounded scans the whole table (#1772).</para>
/// <para>A collector that writes every key each pass is read by its latest collection per server. One that skips idle or churned keys is
/// read by its latest row per key, and an older row gives a longer first interval, bounded by the gap policy (#3540).</para>
/// </summary>
public partial class CollectorDeltaCalculator
{
    public const string WaitStatsSeedSql = @"
SELECT server_id, wait_type, waiting_tasks_count, wait_time_ms, signal_wait_time_ms, collection_time
FROM wait_stats
WHERE collection_time >= $1
AND   (server_id, collection_time) IN (
    SELECT server_id, MAX(collection_time) FROM wait_stats WHERE collection_time >= $1 GROUP BY server_id
)";

    public const string FileIoStatsSeedSql = @"
SELECT server_id, database_name, file_name,
       num_of_reads, num_of_writes, read_bytes, write_bytes,
       io_stall_read_ms, io_stall_write_ms,
       io_stall_queued_read_ms, io_stall_queued_write_ms,
       collection_time
FROM file_io_stats
WHERE collection_time >= $1
AND   (server_id, collection_time) IN (
    SELECT server_id, MAX(collection_time) FROM file_io_stats WHERE collection_time >= $1 GROUP BY server_id
)";

    public const string PerfmonStatsSeedSql = @"
SELECT server_id, object_name, counter_name, instance_name, cntr_value, collection_time
FROM perfmon_stats
WHERE collection_time >= $1
AND   (server_id, collection_time) IN (
    SELECT server_id, MAX(collection_time) FROM perfmon_stats WHERE collection_time >= $1 GROUP BY server_id
)";

    // A baseline without collection_time disarms the gap policy for the two monotonic counters, where a stale baseline shows as a
    // fabricated spike (grant timeouts, forced grants).
    public const string MemoryGrantStatsSeedSql = @"
SELECT server_id, pool_id, resource_semaphore_id, timeout_error_count, forced_grant_count, collection_time
FROM memory_grant_stats
WHERE collection_time >= $1
AND   (server_id, collection_time) IN (
    SELECT server_id, MAX(collection_time) FROM memory_grant_stats WHERE collection_time >= $1 GROUP BY server_id
)";

    // Column lists and key formats mirror each collector's own CalculateDelta* call exactly: a key that differs by one character seeds
    // a baseline nothing reads (#3540).
    public const string LatchStatsSeedSql = @"
SELECT server_id, latch_class, waiting_requests_count, wait_time_ms, max_wait_time_ms, collection_time
FROM latch_stats
WHERE collection_time >= $1
AND   (server_id, collection_time) IN (
    SELECT server_id, MAX(collection_time) FROM latch_stats WHERE collection_time >= $1 GROUP BY server_id
)";

    public const string SpinlockStatsSeedSql = @"
SELECT server_id, spinlock_name, collisions, spins, sleep_time, backoffs, collection_time
FROM spinlock_stats
WHERE collection_time >= $1
AND   (server_id, collection_time) IN (
    SELECT server_id, MAX(collection_time) FROM spinlock_stats WHERE collection_time >= $1 GROUP BY server_id
)";

    // ProcedureStatsCollector keys on plan_handle, or database.schema.object when the handle is null. The SQL builds the same string
    // (a null part is empty, as in C# interpolation). Latest row per key, because a plan that leaves the ten-minute window readmits
    // as a first sighting.
    public const string ProcedureStatsSeedSql = @"
SELECT DISTINCT ON (server_id, delta_key)
       server_id, delta_key,
       execution_count, total_worker_time, total_elapsed_time,
       total_logical_reads, total_logical_writes, total_physical_reads, total_spills,
       collection_time
FROM (
    SELECT server_id,
           COALESCE(plan_handle, COALESCE(database_name, '') || '.' || COALESCE(schema_name, '') || '.' || COALESCE(object_name, '')) AS delta_key,
           execution_count, total_worker_time, total_elapsed_time,
           total_logical_reads, total_logical_writes, total_physical_reads, total_spills,
           collection_time
    FROM procedure_stats
    WHERE collection_time >= $1
) AS recent
ORDER BY server_id, delta_key, collection_time DESC";

    // QueryStatsCollector keys on sql_handle, both statement offsets (-1 is the end of the batch) and plan_handle.
    // A row with NULL offsets seeds no key but still feeds the pass window (#3614), so the offset filter is not in the WHERE.
    public const string QueryStatsSeedSql = @"
SELECT DISTINCT ON (server_id, sql_handle, statement_start_offset, statement_end_offset, plan_handle)
       server_id, sql_handle, statement_start_offset, statement_end_offset, plan_handle,
       execution_count, total_worker_time, total_elapsed_time,
       total_logical_reads, total_logical_writes, total_physical_reads, total_rows, total_spills,
       collection_time
FROM query_stats
WHERE collection_time >= $1
ORDER BY server_id, sql_handle, statement_start_offset, statement_end_offset, plan_handle, collection_time DESC";
}
