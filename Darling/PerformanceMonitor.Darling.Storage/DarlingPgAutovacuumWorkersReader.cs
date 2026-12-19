/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12132: reads the stored <c>pg_autovacuum_workers</c> samples for <c>get_pg_autovacuum_workers</c>. Three statements over one window: the workers of the newest
/// sample, the window's sample counts (how many samples had every worker slot busy), and the longest runs, a run being one worker pid inside one transaction
/// (<c>xact_start</c>), which is one table's vacuum.
/// </summary>
public static class DarlingPgAutovacuumWorkersReader
{
    public sealed record PgAutovacuumWorkerRow(
        DateTime CapturedAt, int? Pid, string? Datname, long? Relid, string? Relation, bool? IsAnalyze, string? Phase,
        long? HeapBlksTotal, long? HeapBlksScanned, long? HeapBlksVacuumed, long? IndexVacuumCount,
        long? MaxDeadTuples, long? NumDeadTuples, long? MaxDeadTupleBytes, long? DeadTupleBytes,
        bool? ToPreventWraparound, DateTime? BackendStart, DateTime? XactStart, int? WorkersRunning, int? MaxWorkers, bool? AutovacuumOn, bool? Readable);

    /// <param name="Samples">Distinct sample times in the window.</param>
    /// <param name="SaturatedSamples">Samples where the running workers reached <c>autovacuum_max_workers</c>.</param>
    /// <param name="PeakWorkers">The most workers any sample held.</param>
    /// <param name="UnreadableSamples">Samples taken by a login that could not see other backends, whose zero count is not a measurement.</param>
    public sealed record PgAutovacuumWindow(int Samples, int SaturatedSamples, int PeakWorkers, int UnreadableSamples);

    /// <param name="LastSeen">The newest sample that showed this run. A run is still going when it is the newest sample's time.</param>
    /// <param name="Samples">How many samples showed it.</param>
    public sealed record PgAutovacuumRun(
        string? Datname, string? Relation, int Pid, DateTime XactStart, DateTime LastSeen, bool ToPreventWraparound, long? MaxIndexVacuumCount, int Samples);

    /// <summary>How many longest runs the read keeps.</summary>
    public const int LongestRunCount = 5;

    /* $1 server_id, $2 window start (exclusive), $3 window end (inclusive). The workers of the newest sample in the window: a sample is every row with one collection_time. */
    public const string NewestSql = """
        SELECT collection_time, pid, datname, relid, relation, is_analyze, phase,
               heap_blks_total, heap_blks_scanned, heap_blks_vacuumed, index_vacuum_count,
               max_dead_tuples, num_dead_tuples, max_dead_tuple_bytes, dead_tuple_bytes,
               to_prevent_wraparound, backend_start, xact_start, workers_running, max_workers, autovacuum_on, readable
        FROM pg_autovacuum_workers
        WHERE server_id = $1
        AND   collection_time = (SELECT max(n.collection_time) FROM pg_autovacuum_workers AS n
                                 WHERE n.server_id = $1 AND n.collection_time > $2 AND n.collection_time <= $3)
        ORDER BY xact_start NULLS LAST, pid
        """;

    public const string WindowSql = """
        SELECT count(*)::int,
               count(*) FILTER (WHERE max_workers > 0 AND workers_running >= max_workers)::int,
               coalesce(max(workers_running), 0)::int,
               count(*) FILTER (WHERE readable IS NOT DISTINCT FROM false)::int
        FROM (
            SELECT collection_time, max(workers_running) AS workers_running, max(max_workers) AS max_workers, bool_and(readable) AS readable
            FROM pg_autovacuum_workers
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY collection_time
        ) AS samples
        """;

    public const string LongestRunsSql = """
        SELECT datname, relation, pid, xact_start, max(collection_time) AS last_seen, bool_or(to_prevent_wraparound) AS to_prevent_wraparound,
               max(index_vacuum_count) AS max_index_vacuum_count, count(*)::int AS samples
        FROM pg_autovacuum_workers
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   pid IS NOT NULL
        AND   xact_start IS NOT NULL
        GROUP BY datname, relation, pid, xact_start
        ORDER BY max(collection_time) - xact_start DESC, pid
        LIMIT 5
        """;

    private static NpgsqlCommand Command(NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc)
    {
        var command = postgres.CreateCommand(sql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind, as every read of a naive timestamp column here does: a Utc kind infers timestamptz and slides the window east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        return command;
    }

    private static DateTime Utc(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Utc);

    /// <summary>The workers of the newest sample in the window, oldest transaction first. One row with a NULL pid when the newest sample had no worker, none when the window has no sample.</summary>
    public static async Task<List<PgAutovacuumWorkerRow>> ReadNewestAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgAutovacuumWorkerRow>();
        await using var command = Command(postgres, NewestSql, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            int? I(int i) => reader.IsDBNull(i) ? null : reader.GetInt32(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            bool? B(int i) => reader.IsDBNull(i) ? null : reader.GetBoolean(i);
            DateTime? T(int i) => reader.IsDBNull(i) ? null : Utc(reader.GetDateTime(i));
            rows.Add(new PgAutovacuumWorkerRow(
                T(0)!.Value, I(1), S(2), L(3), S(4), B(5), S(6), L(7), L(8), L(9), L(10), L(11), L(12), L(13), L(14), B(15), T(16), T(17), I(18), I(19), B(20), B(21)));
        }

        return rows;
    }

    public static async Task<PgAutovacuumWindow> ReadWindowAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = Command(postgres, WindowSql, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new PgAutovacuumWindow(reader.GetInt32(0), reader.GetInt32(1), reader.GetInt32(2), reader.GetInt32(3));
    }

    public static async Task<List<PgAutovacuumRun>> ReadLongestRunsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var runs = new List<PgAutovacuumRun>();
        await using var command = Command(postgres, LongestRunsSql, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            runs.Add(new PgAutovacuumRun(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.GetInt32(2),
                Utc(reader.GetDateTime(3)),
                Utc(reader.GetDateTime(4)),
                !reader.IsDBNull(5) && reader.GetBoolean(5),
                reader.IsDBNull(6) ? null : reader.GetInt64(6),
                reader.GetInt32(7)));
        }

        return runs;
    }
}
