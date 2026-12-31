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
/// #12132: reads the stored <c>pg_autovacuum_workers</c> samples for <c>get_pg_autovacuum_workers</c>: the workers of the newest
/// sample, the window's sample counts, and the longest runs (one worker pid inside one <c>xact_start</c> is one table's vacuum).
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

    /// <param name="HourStart">The UTC hour the samples fall in. The first and last hour of a window can be partial.</param>
    /// <param name="Samples">Readable samples in the hour, 0 when every sample of the hour was unreadable or had no positive max_workers.</param>
    /// <param name="PeakBusyShare">The most slots busy at one sample over <c>autovacuum_max_workers</c>, 0 to 1. NULL (not 0) when the hour has no readable sample.</param>
    /// <param name="MeanBusyShare">The mean of the hour's per-sample shares. NULL (not 0) when the hour has no readable sample.</param>
    public sealed record PgAutovacuumTrendHour(DateTime HourStart, int Samples, double? PeakBusyShare, double? MeanBusyShare);

    /// <summary>
    /// A gap between two readable samples longer than this ends a run of saturated samples, so a stopped collector never bridges two busy
    /// stretches into one "held" claim. Five times the one-minute cadence. Unmeasured: chosen, not measured.
    /// </summary>
    public const double SaturatedRunGapSeconds = 300.0;

    /// <summary>
    /// #12132: the longest run of consecutive readable samples with every worker slot busy, from <c>pg_autovacuum_workers</c>.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC, start exclusive), <c>$4</c> the gap in seconds that ends a run.
    /// One row always. A sample is every row with one <c>collection_time</c>. A sample with no worker is ONE row with a NULL pid and
    /// <c>workers_running</c> 0. A sample from a login that could not see other backends has <c>readable</c> false and a zero count that is
    /// not a measurement, so it is left out of every count and only the gap bound ends a run across it.
    /// </summary>
    public const string SaturationSql = @"
WITH samples AS (
    SELECT collection_time AS t,
           max(workers_running) AS running,
           max(max_workers) AS maxw,
           bool_and(readable IS DISTINCT FROM false) AS readable
    FROM pg_autovacuum_workers
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    GROUP BY collection_time
),
measured AS (
    SELECT t, running, maxw, running >= maxw AS sat
    FROM samples
    WHERE readable
    AND   maxw > 0
    AND   running IS NOT NULL
),
marked AS (
    SELECT t, running, maxw, sat, lag(sat) OVER w AS prev_sat, t - lag(t) OVER w AS gap
    FROM measured
    WINDOW w AS (ORDER BY t)
),
islands AS (
    SELECT t, sat,
           sum(CASE WHEN sat AND prev_sat IS TRUE AND gap <= make_interval(secs => $4) THEN 0 ELSE 1 END) OVER (ORDER BY t) AS island
    FROM marked
),
runs AS (
    SELECT island, count(*) AS samples, min(t) AS first_t, max(t) AS last_t
    FROM islands
    WHERE sat
    GROUP BY island
),
best AS (
    SELECT samples, first_t, last_t FROM runs ORDER BY samples DESC, last_t DESC LIMIT 1
)
SELECT
    (SELECT count(*) FROM measured)::int AS measured_samples,
    (SELECT count(*) FROM samples WHERE NOT readable)::int AS unreadable_samples,
    (SELECT count(*) FROM measured WHERE sat)::int AS saturated_samples,
    (SELECT coalesce(max(running), 0) FROM measured)::int AS peak_workers,
    (SELECT maxw FROM measured ORDER BY t DESC LIMIT 1) AS max_workers,
    b.samples::int AS run_samples,
    extract(epoch FROM (b.last_t - b.first_t)) / 60.0 AS run_minutes,
    b.last_t AS run_last_t,
    (SELECT max(t) FROM measured) AS newest_t
FROM (SELECT 1) AS one
LEFT JOIN best AS b ON true";

    /// <summary>How many longest runs the read keeps.</summary>
    public const int LongestRunCount = 5;

    /// <summary>
    /// #12132: the busy share of the <c>autovacuum_max_workers</c> slots per sample, as two CTEs to follow a <c>WITH</c>. Shared by the
    /// hourly trend and <c>PgTargetAnomalyDetector.MaintenanceShapeWindowSql</c> so they agree. A sample with <c>readable</c> false or no
    /// positive <c>max_workers</c> is left out of <c>per_capture</c>, never read as zero. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (inclusive).
    /// </summary>
    public const string BusyShareCtes = @"samples AS (
    SELECT collection_time,
           max(workers_running) AS running,
           max(max_workers) AS maxw,
           bool_and(readable IS DISTINCT FROM false) AS readable
    FROM pg_autovacuum_workers
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
    GROUP BY collection_time
),
per_capture AS (
    SELECT collection_time, LEAST(running::DOUBLE PRECISION / maxw, 1.0) AS busy_share
    FROM samples
    WHERE readable
    AND   maxw > 0
    AND   running IS NOT NULL
)";

    /* An hour that has samples and none of them readable comes back with 0 samples and NULL shares: unmeasured, not an idle hour. An hour with no sample at all has no row. */
    public const string TrendSql = "WITH " + BusyShareCtes + @",
hours AS (
    SELECT date_trunc('hour', collection_time) AS hour_start FROM samples GROUP BY 1
),
shares AS (
    SELECT date_trunc('hour', collection_time) AS hour_start,
           MAX(busy_share) AS peak_busy_share,
           AVG(busy_share) AS mean_busy_share,
           COUNT(*)::int AS readable_samples
    FROM per_capture
    GROUP BY 1
)
SELECT h.hour_start, coalesce(s.readable_samples, 0), s.peak_busy_share, s.mean_busy_share
FROM hours AS h
LEFT JOIN shares AS s ON s.hour_start = h.hour_start
ORDER BY h.hour_start";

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

    /// <summary>The most readable samples in a row with every worker slot busy, 0 when there was none (#13482). The saturation finding reads the same statement.</summary>
    public static async Task<int> ReadLongestSaturatedRunAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = Command(postgres, SaturationSql, serverId, startUtc, endUtc);
        command.Parameters.AddWithValue(SaturatedRunGapSeconds);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(5) ? reader.GetInt32(5) : 0;
    }

    /// <summary>The hourly busy-share trend over the window, oldest hour first. Window start is inclusive here, as in the shape-shift read this shares its samples with.</summary>
    public static async Task<List<PgAutovacuumTrendHour>> ReadTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var hours = new List<PgAutovacuumTrendHour>();
        await using var command = Command(postgres, TrendSql, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            hours.Add(new PgAutovacuumTrendHour(
                Utc(reader.GetDateTime(0)),
                reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetDouble(2),
                reader.IsDBNull(3) ? null : reader.GetDouble(3)));
        }

        return hours;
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
