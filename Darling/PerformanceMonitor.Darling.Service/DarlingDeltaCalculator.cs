/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The shared <see cref="CollectorDeltaCalculator"/> core plus Postgres seeding, so the first collection after a
/// restart yields deltas, not 0. Twin of Lite's DuckDB-seeding DeltaCalculator: seed queries, delta-group names and
/// key formats match. Seeds every delta family the service monitors (#3540). The two PostgreSQL families are here only.
/// </summary>
public sealed class DarlingDeltaCalculator : CollectorDeltaCalculator
{
    // The seed queries Lite shares are CollectorDeltaCalculator's. Every monitored delta family needs a seed (#3540).
    // $1 is CollectorDeltaCalculator.SeedCutoff() in the ones here too.

    /* #10539: ResourceGovernorStatsCollector keys groups and pools on (id, name, statistics_start_time) and writes every group every
       pass, so it takes the latest-collection shape. The pool counter rides on each of its groups' rows, so the pool key is built from
       the pool columns (pool_id, pool_name, pool_statistics_start_time), never the group's. */
    public const string ResourceGovernorStatsSeedSql = @"
SELECT server_id, group_id, group_name, statistics_start_time, total_cpu_usage_ms, total_request_count,
       pool_id, pool_name, pool_statistics_start_time, pool_total_cpu_usage_ms, collection_time
FROM resource_governor_stats
WHERE collection_time >= $1
AND   (server_id, collection_time) IN (
    SELECT server_id, MAX(collection_time) FROM resource_governor_stats WHERE collection_time >= $1 GROUP BY server_id
)";

    /* PgWaitStatsCollector keys on the numeric wait_event_id (never the name — it changes case across
       Aurora majors) and skips idle rows at the write, so: latest row per (server, event id). */
    public const string PgWaitStatsSeedSql = @"
SELECT DISTINCT ON (server_id, wait_event_id)
       server_id, wait_event_id, waits, wait_time_us, collection_time
FROM pg_wait_stats
WHERE collection_time >= $1
ORDER BY server_id, wait_event_id, collection_time DESC";

    // PgStatementStatsCollector keys on the pg_stat_statements identity (queryid, database_id, user_id, toplevel) and skips idle
    // rows at the write, so: latest row per that identity. database_id is the datid OID the collector writes (#3540 A11c names the
    // DROP/CREATE reuse trap). total_exec_time_ms is a double in the store and the collector deltas it as a truncated long, so the
    // reader truncates the same way.
    public const string PgStatementStatsSeedSql = @"
SELECT DISTINCT ON (server_id, queryid, database_id, user_id, toplevel)
       server_id, queryid, database_id, user_id, toplevel,
       calls, total_exec_time_ms, rows_returned, collection_time
FROM pg_statement_stats
WHERE collection_time >= $1
ORDER BY server_id, queryid, database_id, user_id, toplevel, collection_time DESC";

    /* The delta GROUP names each family's collector passes — the pass window is keyed by these, not
       by the collector name, so a seeder that seeded "query_stats" would arm nothing. Spelled once per
       family here and read by the seeders below; the census test compares them against the
       collectors' own call sites. */
    internal static readonly string[] WaitStatsGroups = { "wait_stats_tasks", "wait_stats_time", "wait_stats_signal" };
    internal static readonly string[] FileIoStatsGroups =
    {
        "file_io_reads", "file_io_writes", "file_io_read_bytes", "file_io_write_bytes",
        "file_io_stall_read", "file_io_stall_write", "file_io_stall_queued_read", "file_io_stall_queued_write",
    };
    internal static readonly string[] PerfmonStatsGroups = { "perfmon" };
    internal static readonly string[] MemoryGrantStatsGroups = { "memory_grants_timeouts", "memory_grants_forced" };
    internal static readonly string[] LatchStatsGroups = { "latch_stats_waiting_requests", "latch_stats_wait_time", "latch_stats_max_wait" };
    internal static readonly string[] SpinlockStatsGroups = { "spinlock_stats_collisions", "spinlock_stats_spins", "spinlock_stats_sleep_time", "spinlock_stats_backoffs" };
    internal static readonly string[] ProcedureStatsGroups =
    {
        "proc_stats_exec", "proc_stats_worker", "proc_stats_elapsed", "proc_stats_reads",
        "proc_stats_writes", "proc_stats_phys_reads", "proc_stats_spills",
    };
    internal static readonly string[] QueryStatsGroups =
    {
        "query_stats_exec", "query_stats_worker", "query_stats_elapsed", "query_stats_reads",
        "query_stats_writes", "query_stats_phys_reads", "query_stats_rows", "query_stats_spills",
    };
    internal static readonly string[] ResourceGovernorStatsGroups = { "rg_group_cpu", "rg_group_requests", "rg_pool_cpu" };
    internal static readonly string[] PgWaitStatsGroups = { "pg_wait_stats_waits", "pg_wait_stats_time" };
    internal static readonly string[] PgStatementStatsGroups = { "pg_statement_stats_calls", "pg_statement_stats_time", "pg_statement_stats_rows" };

    /// <summary>
    /// Seeds the delta cache from the store. A failure logs a warning and collection proceeds with first-cycle-zero
    /// deltas. Each family seeds under its own guard (#3540), so one failure does not cost the others. Every command
    /// carries the bootstrap deadline, pinned by a test.
    /// </summary>
    public async Task SeedFromStoreAsync(NpgsqlDataSource postgres, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.DeltaCalculator, cancellationToken);

            /* One cutoff for the SeedLookback reads, so they describe the same instant. query_stats, procedure_stats and the two PostgreSQL
               families read the gap policy's hour instead (#7156, #7252, #12625): they write only keys that moved. */
            var cutoff = SeedCutoff();

            await SeedFamilyAsync("wait_stats", () => SeedWaitStatsAsync(connection, cutoff, logger, cancellationToken), logger);
            await SeedFamilyAsync("file_io_stats", () => SeedFileIoStatsAsync(connection, cutoff, logger, cancellationToken), logger);
            await SeedFamilyAsync("perfmon_stats", () => SeedPerfmonStatsAsync(connection, cutoff, logger, cancellationToken), logger);
            await SeedFamilyAsync("memory_grant_stats", () => SeedMemoryGrantStatsAsync(connection, cutoff, logger, cancellationToken), logger);
            await SeedFamilyAsync("latch_stats", () => SeedLatchStatsAsync(connection, cutoff, logger, cancellationToken), logger);
            await SeedFamilyAsync("spinlock_stats", () => SeedSpinlockStatsAsync(connection, cutoff, logger, cancellationToken), logger);
            await SeedFamilyAsync("procedure_stats", () => SeedProcedureStatsAsync(connection, GapPolicySeedCutoff(), logger, cancellationToken), logger);
            await SeedFamilyAsync("query_stats", () => SeedQueryStatsAsync(connection, QueryStatsSeedCutoff(), logger, cancellationToken), logger);
            await SeedFamilyAsync("resource_governor_stats", () => SeedResourceGovernorStatsAsync(connection, cutoff, logger, cancellationToken), logger);
            await SeedFamilyAsync("pg_wait_stats", () => SeedPgWaitStatsAsync(connection, GapPolicySeedCutoff(), logger, cancellationToken), logger);
            await SeedFamilyAsync("pg_statement_stats", () => SeedPgStatementStatsAsync(connection, GapPolicySeedCutoff(), logger, cancellationToken), logger);

            logger?.LogInformation(
                "Delta calculator seeded from Postgres store (baselines from the last {Minutes} minutes, {GapPolicyMinutes} minutes for query_stats, pg_wait_stats and pg_statement_stats)",
                (int)SeedLookback.TotalMinutes, (int)GapPolicySeedLookback.TotalMinutes);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "Failed to seed delta calculator from Postgres store, first collection will return 0 deltas");
        }
    }

    private static async Task SeedFamilyAsync(string family, Func<Task> seed, ILogger? logger)
    {
        try
        {
            await seed();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "Failed to seed {Family} delta baselines from Postgres store, its first collection will return 0 deltas", family);
        }
    }

    private async Task SeedWaitStatsAsync(NpgsqlConnection connection, DateTime cutoff, ILogger? logger, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(WaitStatsSeedSql, connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        cmd.Parameters.AddWithValue(cutoff);
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            /* #6212: every cell but the server and the time is nullable in the store, and one NULL used to throw
               out of the whole family's read, costing every server its continuity. A NULL key part reads as the
               empty string and a NULL counter as 0, the way every other family below already reads them. */
            var waitType = reader.IsDBNull(1) ? "" : reader.GetString(1);
            /* Naive-UTC storage by convention across the product — read as-is, never convert. */
            var ts = reader.IsDBNull(5) ? (DateTime?)null : reader.GetDateTime(5);
            Seed(serverId, "wait_stats_tasks", waitType, reader.IsDBNull(2) ? 0 : reader.GetInt64(2), ts);
            Seed(serverId, "wait_stats_time", waitType, reader.IsDBNull(3) ? 0 : reader.GetInt64(3), ts);
            Seed(serverId, "wait_stats_signal", waitType, reader.IsDBNull(4) ? 0 : reader.GetInt64(4), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, WaitStatsGroups);
        if (count > 0) logger?.LogDebug("Seeded {Count} wait_stats baseline rows", count);
    }

    private async Task SeedFileIoStatsAsync(NpgsqlConnection connection, DateTime cutoff, ILogger? logger, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(FileIoStatsSeedSql, connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        cmd.Parameters.AddWithValue(cutoff);
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            var dbName = reader.IsDBNull(1) ? "" : reader.GetString(1);
            var fileName = reader.IsDBNull(2) ? "" : reader.GetString(2);
            /* The collector's own key function, so the seed and the collector cannot drift (#6438). */
            var deltaKey = FileIoStatsCollector.DeltaKey(dbName, fileName);
            var ts = reader.IsDBNull(11) ? (DateTime?)null : reader.GetDateTime(11);
            Seed(serverId, "file_io_reads", deltaKey, reader.IsDBNull(3) ? 0 : reader.GetInt64(3), ts);
            Seed(serverId, "file_io_writes", deltaKey, reader.IsDBNull(4) ? 0 : reader.GetInt64(4), ts);
            Seed(serverId, "file_io_read_bytes", deltaKey, reader.IsDBNull(5) ? 0 : reader.GetInt64(5), ts);
            Seed(serverId, "file_io_write_bytes", deltaKey, reader.IsDBNull(6) ? 0 : reader.GetInt64(6), ts);
            Seed(serverId, "file_io_stall_read", deltaKey, reader.IsDBNull(7) ? 0 : reader.GetInt64(7), ts);
            Seed(serverId, "file_io_stall_write", deltaKey, reader.IsDBNull(8) ? 0 : reader.GetInt64(8), ts);
            Seed(serverId, "file_io_stall_queued_read", deltaKey, reader.IsDBNull(9) ? 0 : reader.GetInt64(9), ts);
            Seed(serverId, "file_io_stall_queued_write", deltaKey, reader.IsDBNull(10) ? 0 : reader.GetInt64(10), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, FileIoStatsGroups);
        if (count > 0) logger?.LogDebug("Seeded {Count} file_io_stats baseline rows", count);
    }

    private async Task SeedPerfmonStatsAsync(NpgsqlConnection connection, DateTime cutoff, ILogger? logger, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(PerfmonStatsSeedSql, connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        cmd.Parameters.AddWithValue(cutoff);
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            var objectName = reader.IsDBNull(1) ? "" : reader.GetString(1);
            var counter = reader.IsDBNull(2) ? "" : reader.GetString(2);
            var instance = reader.IsDBNull(3) ? "" : reader.GetString(3);
            var ts = reader.IsDBNull(5) ? (DateTime?)null : reader.GetDateTime(5);
            Seed(serverId, "perfmon", $"{objectName}|{counter}|{instance}", reader.IsDBNull(4) ? 0 : reader.GetInt64(4), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, PerfmonStatsGroups);
        if (count > 0) logger?.LogDebug("Seeded {Count} perfmon_stats baseline rows", count);
    }

    private async Task SeedMemoryGrantStatsAsync(NpgsqlConnection connection, DateTime cutoff, ILogger? logger, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(MemoryGrantStatsSeedSql, connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        cmd.Parameters.AddWithValue(cutoff);
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            var poolId = reader.IsDBNull(1) ? 0 : reader.GetInt32(1);
            var semaphoreId = reader.IsDBNull(2) ? (short)0 : reader.GetInt16(2);
            var deltaKey = $"{poolId}_{semaphoreId}";
            var ts = reader.IsDBNull(5) ? (DateTime?)null : reader.GetDateTime(5);
            Seed(serverId, "memory_grants_timeouts", deltaKey, reader.IsDBNull(3) ? 0 : reader.GetInt64(3), ts);
            Seed(serverId, "memory_grants_forced", deltaKey, reader.IsDBNull(4) ? 0 : reader.GetInt64(4), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, MemoryGrantStatsGroups);
        if (count > 0) logger?.LogDebug("Seeded {Count} memory_grant_stats baseline rows", count);
    }

    private async Task SeedLatchStatsAsync(NpgsqlConnection connection, DateTime cutoff, ILogger? logger, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(LatchStatsSeedSql, connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        cmd.Parameters.AddWithValue(cutoff);
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            var latchClass = reader.IsDBNull(1) ? "" : reader.GetString(1);
            var ts = reader.IsDBNull(5) ? (DateTime?)null : reader.GetDateTime(5);
            Seed(serverId, "latch_stats_waiting_requests", latchClass, reader.IsDBNull(2) ? 0 : reader.GetInt64(2), ts);
            Seed(serverId, "latch_stats_wait_time", latchClass, reader.IsDBNull(3) ? 0 : reader.GetInt64(3), ts);
            Seed(serverId, "latch_stats_max_wait", latchClass, reader.IsDBNull(4) ? 0 : reader.GetInt64(4), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, LatchStatsGroups);
        if (count > 0) logger?.LogDebug("Seeded {Count} latch_stats baseline rows", count);
    }

    private async Task SeedResourceGovernorStatsAsync(NpgsqlConnection connection, DateTime cutoff, ILogger? logger, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(ResourceGovernorStatsSeedSql, connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        cmd.Parameters.AddWithValue(cutoff);
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            /* The collector's own key function, so the seed and the collector cannot drift. */
            var groupKey = ResourceGovernorStatsCollector.SeriesKey(
                reader.IsDBNull(1) ? 0 : reader.GetInt32(1), reader.IsDBNull(2) ? null : reader.GetString(2), reader.IsDBNull(3) ? null : reader.GetDateTime(3));
            var poolKey = ResourceGovernorStatsCollector.SeriesKey(
                reader.IsDBNull(6) ? 0 : reader.GetInt32(6), reader.IsDBNull(7) ? null : reader.GetString(7), reader.IsDBNull(8) ? null : reader.GetDateTime(8));
            var ts = reader.IsDBNull(10) ? (DateTime?)null : reader.GetDateTime(10);
            Seed(serverId, "rg_group_cpu", groupKey, reader.IsDBNull(4) ? 0 : reader.GetInt64(4), ts);
            Seed(serverId, "rg_group_requests", groupKey, reader.IsDBNull(5) ? 0 : reader.GetInt64(5), ts);
            Seed(serverId, "rg_pool_cpu", poolKey, reader.IsDBNull(9) ? 0 : reader.GetInt64(9), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, ResourceGovernorStatsGroups);
        if (count > 0) logger?.LogDebug("Seeded {Count} resource_governor_stats baseline rows", count);
    }

    private async Task SeedSpinlockStatsAsync(NpgsqlConnection connection, DateTime cutoff, ILogger? logger, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(SpinlockStatsSeedSql, connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        cmd.Parameters.AddWithValue(cutoff);
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            var spinlockName = reader.IsDBNull(1) ? "" : reader.GetString(1);
            var ts = reader.IsDBNull(6) ? (DateTime?)null : reader.GetDateTime(6);
            Seed(serverId, "spinlock_stats_collisions", spinlockName, reader.IsDBNull(2) ? 0 : reader.GetInt64(2), ts);
            Seed(serverId, "spinlock_stats_spins", spinlockName, reader.IsDBNull(3) ? 0 : reader.GetInt64(3), ts);
            Seed(serverId, "spinlock_stats_sleep_time", spinlockName, reader.IsDBNull(4) ? 0 : reader.GetInt64(4), ts);
            Seed(serverId, "spinlock_stats_backoffs", spinlockName, reader.IsDBNull(5) ? 0 : reader.GetInt64(5), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, SpinlockStatsGroups);
        if (count > 0) logger?.LogDebug("Seeded {Count} spinlock_stats baseline rows", count);
    }

    private async Task SeedProcedureStatsAsync(NpgsqlConnection connection, DateTime cutoff, ILogger? logger, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(ProcedureStatsSeedSql, connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        cmd.Parameters.AddWithValue(cutoff);
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            /* The key exactly as ProcedureStatsCollector.WritePayload builds it — computed in the SQL so
               DISTINCT ON partitions by it; read back verbatim. */
            var deltaKey = reader.IsDBNull(1) ? "" : reader.GetString(1);
            var ts = reader.IsDBNull(9) ? (DateTime?)null : reader.GetDateTime(9);
            Seed(serverId, "proc_stats_exec", deltaKey, reader.IsDBNull(2) ? 0 : reader.GetInt64(2), ts);
            Seed(serverId, "proc_stats_worker", deltaKey, reader.IsDBNull(3) ? 0 : reader.GetInt64(3), ts);
            Seed(serverId, "proc_stats_elapsed", deltaKey, reader.IsDBNull(4) ? 0 : reader.GetInt64(4), ts);
            Seed(serverId, "proc_stats_reads", deltaKey, reader.IsDBNull(5) ? 0 : reader.GetInt64(5), ts);
            Seed(serverId, "proc_stats_writes", deltaKey, reader.IsDBNull(6) ? 0 : reader.GetInt64(6), ts);
            Seed(serverId, "proc_stats_phys_reads", deltaKey, reader.IsDBNull(7) ? 0 : reader.GetInt64(7), ts);
            Seed(serverId, "proc_stats_spills", deltaKey, reader.IsDBNull(8) ? 0 : reader.GetInt64(8), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, ProcedureStatsGroups);
        if (count > 0) logger?.LogDebug("Seeded {Count} procedure_stats baseline rows", count);
    }

    private async Task SeedQueryStatsAsync(NpgsqlConnection connection, DateTime cutoff, ILogger? logger, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(QueryStatsSeedSql, connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        cmd.Parameters.AddWithValue(cutoff);
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        var count = 0;
        var preV128 = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            var ts = reader.IsDBNull(13) ? (DateTime?)null : reader.GetDateTime(13);

            /* The pass window takes EVERY row, offsets or not — see the header. */
            passes.Observe(serverId, ts);

            /* A pre-V128 row never recorded its offsets. Its key cannot be rebuilt, and a key built from a
               guessed pair would be a baseline nothing ever reads — so it seeds nothing. */
            if (reader.IsDBNull(2) || reader.IsDBNull(3))
            {
                preV128++;
                continue;
            }

            /* The key exactly as QueryStatsCollector.WritePayload spells it: the same interpolation over
               the same raw parts, so a null handle formats as empty and the offsets — -1 included — are
               spelled by the same int formatting on both sides. Never normalized. */
            var sqlHandle = reader.IsDBNull(1) ? null : reader.GetString(1);
            var planHandle = reader.IsDBNull(4) ? null : reader.GetString(4);
            var deltaKey = $"{sqlHandle}:{reader.GetInt32(2)}:{reader.GetInt32(3)}:{planHandle}";

            Seed(serverId, "query_stats_exec", deltaKey, reader.IsDBNull(5) ? 0 : reader.GetInt64(5), ts);
            Seed(serverId, "query_stats_worker", deltaKey, reader.IsDBNull(6) ? 0 : reader.GetInt64(6), ts);
            Seed(serverId, "query_stats_elapsed", deltaKey, reader.IsDBNull(7) ? 0 : reader.GetInt64(7), ts);
            Seed(serverId, "query_stats_reads", deltaKey, reader.IsDBNull(8) ? 0 : reader.GetInt64(8), ts);
            Seed(serverId, "query_stats_writes", deltaKey, reader.IsDBNull(9) ? 0 : reader.GetInt64(9), ts);
            Seed(serverId, "query_stats_phys_reads", deltaKey, reader.IsDBNull(10) ? 0 : reader.GetInt64(10), ts);
            Seed(serverId, "query_stats_rows", deltaKey, reader.IsDBNull(11) ? 0 : reader.GetInt64(11), ts);
            Seed(serverId, "query_stats_spills", deltaKey, reader.IsDBNull(12) ? 0 : reader.GetInt64(12), ts);
            count++;
        }
        SeedPasses(passes, QueryStatsGroups);
        if (count > 0) logger?.LogDebug("Seeded {Count} query_stats baseline rows", count);
        if (preV128 > 0) logger?.LogDebug("Skipped {Count} query_stats rows with no stored statement offsets (pre-V128); their collection times still seeded the pass window", preV128);
    }

    private async Task SeedPgWaitStatsAsync(NpgsqlConnection connection, DateTime cutoff, ILogger? logger, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(PgWaitStatsSeedSql, connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        cmd.Parameters.AddWithValue(cutoff);
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            var ts = reader.IsDBNull(4) ? (DateTime?)null : reader.GetDateTime(4);

            /* #6212: a row with no event id cannot reproduce the collector's key, so it seeds nothing (the rule
               query_stats applies to a row without offsets) but still feeds the pass window. */
            if (reader.IsDBNull(1))
            {
                passes.Observe(serverId, ts);
                continue;
            }

            /* The key exactly as PgWaitStatsCollector builds it: the event id, invariant-formatted. */
            var key = reader.GetInt64(1).ToString(CultureInfo.InvariantCulture);
            Seed(serverId, "pg_wait_stats_waits", key, reader.IsDBNull(2) ? 0 : reader.GetInt64(2), ts);
            Seed(serverId, "pg_wait_stats_time", key, reader.IsDBNull(3) ? 0 : reader.GetInt64(3), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, PgWaitStatsGroups);
        if (count > 0) logger?.LogDebug("Seeded {Count} pg_wait_stats baseline rows", count);
    }

    private async Task SeedPgStatementStatsAsync(NpgsqlConnection connection, DateTime cutoff, ILogger? logger, CancellationToken cancellationToken)
    {
        using var cmd = new NpgsqlCommand(PgStatementStatsSeedSql, connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        cmd.Parameters.AddWithValue(cutoff);
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            var ts = reader.IsDBNull(8) ? (DateTime?)null : reader.GetDateTime(8);

            /* #6212: a row missing any of the three ids cannot reproduce the collector's key, so it seeds nothing
               but still feeds the pass window. One such row used to throw out of the family's read. */
            if (reader.IsDBNull(1) || reader.IsDBNull(2) || reader.IsDBNull(3))
            {
                passes.Observe(serverId, ts);
                continue;
            }

            /* The key exactly as PgStatementStatsCollector.ReadAsync builds it. */
            var key = string.Create(CultureInfo.InvariantCulture,
                $"{reader.GetInt64(1)}|{reader.GetInt64(2)}|{reader.GetInt64(3)}|{(!reader.IsDBNull(4) && reader.GetBoolean(4) ? 1 : 0)}");
            Seed(serverId, "pg_statement_stats_calls", key, reader.IsDBNull(5) ? 0 : reader.GetInt64(5), ts);
            /* (long) of the stored double — the collector's own truncation. */
            Seed(serverId, "pg_statement_stats_time", key, reader.IsDBNull(6) ? 0 : (long)reader.GetDouble(6), ts);
            Seed(serverId, "pg_statement_stats_rows", key, reader.IsDBNull(7) ? 0 : reader.GetInt64(7), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, PgStatementStatsGroups);
        if (count > 0) logger?.LogDebug("Seeded {Count} pg_statement_stats baseline rows", count);
    }
}
