/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Lite's delta calculator: the shared <see cref="CollectorDeltaCalculator"/> core (baseline, counter-reset and
/// gap-policy semantics, identical across SKUs) plus DuckDB seeding, so the first collection after a restart yields
/// real deltas for every delta family, keys and pass window both (#3540).
/// </summary>
public class DeltaCalculator : CollectorDeltaCalculator
{
    // The seed queries are CollectorDeltaCalculator's, and read the hot tables only: a restart after an archive reset seeds nothing,
    // and the first delta is then 0, not a spike. Every delta family Lite monitors needs a seed below (#3540).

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

    private readonly ILogger? _logger;

    public DeltaCalculator(ILogger? logger = null)
    {
        _logger = logger;
    }

    /// <summary>
    /// Seeds the delta cache from DuckDB so the first collection after a restart yields real deltas.
    /// <para>Each family seeds under its own guard (#3540), so one family whose table is missing or slow does not cost
    /// the others their continuity. A failing family logs a warning naming itself and the seed moves on.</para>
    /// </summary>
    public async Task SeedFromDatabaseAsync(DuckDbInitializer duckDb)
    {
        try
        {
            /* Read lock (#4343): every family below is a plain SELECT (DuckDbInitializer's own rule — an
               ordinary read only needs "the file must not be reorganized under me"), but with the sentinel
               live a connection opened with no lock at all can attach to an instance ResetDatabaseAsync is
               tearing down mid-reset, rather than merely reading stale data as before #4262. */
            using var readLock = duckDb.AcquireReadLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            /* One cutoff for all reads, so they describe the same instant. */
            var cutoff = SeedCutoff();

            await SeedFamilyAsync("wait_stats", () => SeedWaitStatsAsync(connection, cutoff));
            await SeedFamilyAsync("file_io_stats", () => SeedFileIoStatsAsync(connection, cutoff));
            await SeedFamilyAsync("perfmon_stats", () => SeedPerfmonStatsAsync(connection, cutoff));
            await SeedFamilyAsync("memory_grant_stats", () => SeedMemoryGrantStatsAsync(connection, cutoff));
            await SeedFamilyAsync("latch_stats", () => SeedLatchStatsAsync(connection, cutoff));
            await SeedFamilyAsync("spinlock_stats", () => SeedSpinlockStatsAsync(connection, cutoff));
            await SeedFamilyAsync("procedure_stats", () => SeedProcedureStatsAsync(connection, GapPolicySeedCutoff()));
            await SeedFamilyAsync("query_stats", () => SeedQueryStatsAsync(connection, QueryStatsSeedCutoff()));

            _logger?.LogInformation(
                "Delta calculator seeded from database (baselines from the last {Minutes} minutes, {QueryStatsMinutes} minutes for query_stats)",
                (int)SeedLookback.TotalMinutes, (int)QueryStatsSeedLookback.TotalMinutes);
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Failed to seed delta calculator from database, first collection will return 0 deltas");
        }
    }

    private async Task SeedFamilyAsync(string family, Func<Task> seed)
    {
        try
        {
            await seed();
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Failed to seed {Family} delta baselines from database, its first collection will return 0 deltas", family);
        }
    }

    private async Task SeedWaitStatsAsync(DuckDBConnection connection, DateTime cutoff)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = WaitStatsSeedSql;
        cmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
        using var reader = await cmd.ExecuteReaderAsync();
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync())
        {
            var serverId = reader.GetInt32(0);
            var waitType = reader.GetString(1);
            var ts = reader.IsDBNull(5) ? (DateTime?)null : reader.GetDateTime(5);
            Seed(serverId, "wait_stats_tasks", waitType, reader.GetInt64(2), ts);
            Seed(serverId, "wait_stats_time", waitType, reader.GetInt64(3), ts);
            Seed(serverId, "wait_stats_signal", waitType, reader.GetInt64(4), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, WaitStatsGroups);
        if (count > 0) _logger?.LogDebug("Seeded {Count} wait_stats baseline rows", count);
    }

    private async Task SeedFileIoStatsAsync(DuckDBConnection connection, DateTime cutoff)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = FileIoStatsSeedSql;
        cmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
        using var reader = await cmd.ExecuteReaderAsync();
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync())
        {
            var serverId = reader.GetInt32(0);
            var dbName = reader.IsDBNull(1) ? "" : reader.GetString(1);
            var fileName = reader.IsDBNull(2) ? "" : reader.GetString(2);
            var deltaKey = $"{dbName}|{fileName}";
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
        if (count > 0) _logger?.LogDebug("Seeded {Count} file_io_stats baseline rows", count);
    }

    private async Task SeedPerfmonStatsAsync(DuckDBConnection connection, DateTime cutoff)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = PerfmonStatsSeedSql;
        cmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
        using var reader = await cmd.ExecuteReaderAsync();
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync())
        {
            var serverId = reader.GetInt32(0);
            var objectName = reader.IsDBNull(1) ? "" : reader.GetString(1);
            var counter = reader.IsDBNull(2) ? "" : reader.GetString(2);
            var instance = reader.IsDBNull(3) ? "" : reader.GetString(3);
            var ts = reader.IsDBNull(5) ? (DateTime?)null : reader.GetDateTime(5);
            Seed(serverId, "perfmon", $"{objectName}|{counter}|{instance}", reader.GetInt64(4), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, PerfmonStatsGroups);
        if (count > 0) _logger?.LogDebug("Seeded {Count} perfmon_stats baseline rows", count);
    }

    private async Task SeedMemoryGrantStatsAsync(DuckDBConnection connection, DateTime cutoff)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = MemoryGrantStatsSeedSql;
        cmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
        using var reader = await cmd.ExecuteReaderAsync();
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync())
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
        if (count > 0) _logger?.LogDebug("Seeded {Count} memory_grant_stats baseline rows", count);
    }

    private async Task SeedLatchStatsAsync(DuckDBConnection connection, DateTime cutoff)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = LatchStatsSeedSql;
        cmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
        using var reader = await cmd.ExecuteReaderAsync();
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync())
        {
            var serverId = reader.GetInt32(0);
            var latchClass = reader.GetString(1);
            var ts = reader.IsDBNull(5) ? (DateTime?)null : reader.GetDateTime(5);
            Seed(serverId, "latch_stats_waiting_requests", latchClass, reader.IsDBNull(2) ? 0 : reader.GetInt64(2), ts);
            Seed(serverId, "latch_stats_wait_time", latchClass, reader.IsDBNull(3) ? 0 : reader.GetInt64(3), ts);
            Seed(serverId, "latch_stats_max_wait", latchClass, reader.IsDBNull(4) ? 0 : reader.GetInt64(4), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, LatchStatsGroups);
        if (count > 0) _logger?.LogDebug("Seeded {Count} latch_stats baseline rows", count);
    }

    private async Task SeedSpinlockStatsAsync(DuckDBConnection connection, DateTime cutoff)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = SpinlockStatsSeedSql;
        cmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
        using var reader = await cmd.ExecuteReaderAsync();
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync())
        {
            var serverId = reader.GetInt32(0);
            var spinlockName = reader.GetString(1);
            var ts = reader.IsDBNull(6) ? (DateTime?)null : reader.GetDateTime(6);
            Seed(serverId, "spinlock_stats_collisions", spinlockName, reader.IsDBNull(2) ? 0 : reader.GetInt64(2), ts);
            Seed(serverId, "spinlock_stats_spins", spinlockName, reader.IsDBNull(3) ? 0 : reader.GetInt64(3), ts);
            Seed(serverId, "spinlock_stats_sleep_time", spinlockName, reader.IsDBNull(4) ? 0 : reader.GetInt64(4), ts);
            Seed(serverId, "spinlock_stats_backoffs", spinlockName, reader.IsDBNull(5) ? 0 : reader.GetInt64(5), ts);
            passes.Observe(serverId, ts);
            count++;
        }
        SeedPasses(passes, SpinlockStatsGroups);
        if (count > 0) _logger?.LogDebug("Seeded {Count} spinlock_stats baseline rows", count);
    }

    private async Task SeedProcedureStatsAsync(DuckDBConnection connection, DateTime cutoff)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = ProcedureStatsSeedSql;
        cmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
        using var reader = await cmd.ExecuteReaderAsync();
        var count = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync())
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
        if (count > 0) _logger?.LogDebug("Seeded {Count} procedure_stats baseline rows", count);
    }

    private async Task SeedQueryStatsAsync(DuckDBConnection connection, DateTime cutoff)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = QueryStatsSeedSql;
        cmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
        using var reader = await cmd.ExecuteReaderAsync();
        var count = 0;
        var preV61 = 0;
        var passes = new SeedPassTracker();
        while (await reader.ReadAsync())
        {
            var serverId = reader.GetInt32(0);
            var ts = reader.IsDBNull(13) ? (DateTime?)null : reader.GetDateTime(13);

            /* The pass window takes EVERY row, offsets or not — see the header. */
            passes.Observe(serverId, ts);

            /* A pre-v61 row never recorded its offsets. Its key cannot be rebuilt, and a key built from a
               guessed pair would be a baseline nothing ever reads — so it seeds nothing. */
            if (reader.IsDBNull(2) || reader.IsDBNull(3))
            {
                preV61++;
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
        if (count > 0) _logger?.LogDebug("Seeded {Count} query_stats baseline rows", count);
        if (preV61 > 0) _logger?.LogDebug("Skipped {Count} query_stats rows with no stored statement offsets (pre-v61); their collection times still seeded the pass window", preV61);
    }
}
