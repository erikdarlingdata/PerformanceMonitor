/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V358 (#11247): <c>collect.query_stats_io_daily_cnt</c>, the stored count of distinct query hashes of one io daily day, for each server. The long daily summary
/// (<c>get_daily_summary_range</c>) counts a day's unique queries by reading every (day, hash) pair of the io daily for the whole window; a closed day's count
/// never changes after the daily policy has refreshed it, so a stored count answers the same question from one narrow row.
///
/// <para><b>Key and columns.</b> (server_id, bucket). <c>unique_hashes</c> is <c>count(DISTINCT query_hash)</c> of the day over every database, with NULL hashes
/// skipped as the read's <c>COUNT(query_hash)</c> skips them, so a day of only NULL hashes stores 0. <c>counted_at</c> is when the row was written, the key the
/// verify sweep orders by.</para>
///
/// <para><b>Unit of work: one day, all servers.</b> <see cref="RecountDayAsync"/> deletes the day's rows and inserts them again from the io daily in one
/// transaction. A day is stored only below the boundary (<see cref="BoundarySql(string)"/>): the daily refresh policy's window plus two whole days, so a stored day
/// is one no policy run can refresh. The boundary is the larger of <see cref="BoundaryDays"/> and the policy job's actual <c>start_offset</c> plus two days
/// (<see cref="EffectiveBoundaryDays"/>), so an operator who widened the window widens it. The writer reads the offset in C# and a pass that cannot read it does
/// nothing. A policy set to refresh from the beginning (<c>start_offset</c> NULL) can rewrite any day, so its boundary is <see cref="UnboundedBoundaryDays"/> back:
/// every day reads live, and the writer deletes every stored count and keeps none until the window is set again. The read renders the same days from the job in SQL (<see cref="ReadBoundarySql"/>), so the read stops trusting a stored day the moment the policy
/// can refresh it, with no wait for the next pass.</para>
///
/// <para><b>Who changes a stored day.</b> A manual refresh of the io daily (<see cref="RollupBackfill"/>) is the only path that rewrites a closed day. It takes
/// <see cref="LockKey"/> exclusively, deletes the range's count rows before the refresh and again after it, so a crash or a failed refresh leaves no stale
/// count (<see cref="DeleteRangeAsync"/>). The writer recounts under <c>pg_try_advisory_xact_lock_shared</c> on the same key and skips its pass when the lock
/// is refused, so it never counts a day while a refresh of that day is in flight.</para>
///
/// <para><b>The pass</b> (<see cref="RunPassAsync"/>, the hourly store-maintenance tick): delete rows at or after the boundary, recount up to
/// <see cref="CatchUpDays"/> days with no row at all, newest first (the recent days the 7 and 30 day reads cover come before an old backlog), then recount the <see cref="VerifyDays"/> stored days with the oldest <c>counted_at</c>.
/// The verify sweep bounds a refresh run by hand with TimescaleDB's own call, a restore, and a rollback to an older build followed by a re-upgrade.
/// At twelve days an hour the sweep returns to a day after one hour for each twelve days stored (a year of history is 31 hours).</para>
///
/// <para><b>Retention.</b> The io daily has no purge. <see cref="PruneAsync"/> deletes the rows older than the io daily's oldest chunk, read from chunk metadata.
/// When that read is null it deletes every row only if the io daily is missing or empty, and logs why. When the io daily has rows it deletes nothing and logs a
/// Warning, so a metadata read that cannot answer never wipes the counts.</para>
///
/// <para><b>Rolling back.</b> An older build never reads the table, so it reads nothing differently. See <c>docs/darling/admin.md</c> for the stale-count
/// line.</para>
/// </summary>
public static class QueryStatsIoDailyCount
{
    /// <summary>The store schema version of the rung that creates the table.</summary>
    public const int Version = 358;

    /// <summary>The table's name in the <c>collect</c> schema.</summary>
    public const string Table = "query_stats_io_daily_cnt";

    /// <summary>The io daily the counts are taken from.</summary>
    public const string SourceView = TimescaleSupport.QueryStatsIoDailyView;

    /// <summary>
    /// The advisory lock key shared by the manual refresh (session lock, exclusive) and the writer (transaction lock, shared). It is a plain bigint
    /// ("DARLIODC"'s low bytes) beside the store's other keys.
    /// </summary>
    public const long LockKey = 0x4441524C_494F4443;

    /// <summary>Whole days past the daily refresh policy's window before a day counts as closed for good.</summary>
    public const int BoundaryMarginDays = 2;

    /// <summary>The most days one pass counts that have no row.</summary>
    public const int CatchUpDays = 30;

    /// <summary>The days one pass recounts to check them, the ones with the oldest <c>counted_at</c>.</summary>
    public const int VerifyDays = 12;

    /// <summary>The wait for any one statement of the pass.</summary>
    public const int CommandTimeoutSeconds = 120;

    /// <summary>The table. Created empty and idempotent: the pass fills it.</summary>
    public const string CreateSql = @"
CREATE TABLE IF NOT EXISTS collect.query_stats_io_daily_cnt
(
    server_id integer NOT NULL,
    bucket timestamp NOT NULL,
    unique_hashes integer NOT NULL,
    counted_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (server_id, bucket)
);";

    /// <summary>The rung's text: only the table, with no data load.</summary>
    public const string MigrationSql = CreateSql;

    /// <summary>
    /// The writer's and the read's boundary as SQL text: the UTC day before today by the days <paramref name="daysSql"/> evaluates to, a <c>timestamp</c>. One
    /// place builds the text, so a read and a writer cannot disagree.
    /// </summary>
    public static string BoundarySql(string daysSql)
        => $"(date_trunc('day', now() AT TIME ZONE 'UTC') - make_interval(days => {daysSql}))";

    /// <summary>The boundary <paramref name="days"/> whole days before today as SQL text. See <see cref="BoundarySql(string)"/>.</summary>
    public static string BoundarySql(int days) => BoundarySql(days.ToString(CultureInfo.InvariantCulture));

    /// <summary>The days the boundary lies before today when the daily refresh policy has its built-in window: the window and <see cref="BoundaryMarginDays"/>.</summary>
    public static int BoundaryDays
        => (int)Math.Ceiling(TimescaleSupport.DailyRefreshStartSpanFor(SourceView).TotalDays) + BoundaryMarginDays;

    /// <summary>
    /// The days the boundary lies before today for a policy whose <c>start_offset</c> is <paramref name="offsetSeconds"/>: the larger of <see cref="BoundaryDays"/>
    /// and the offset in whole days (rounded up) plus <see cref="BoundaryMarginDays"/>, so an operator who widened the window widens the boundary with it.
    /// <see cref="EffectiveBoundaryDaysSql"/> is the same formula in SQL.
    /// </summary>
    public static int EffectiveBoundaryDays(long offsetSeconds)
        => Math.Max(BoundaryDays, (int)Math.Ceiling(offsetSeconds / 86400.0) + BoundaryMarginDays);

    /// <summary>
    /// The days the boundary lies before today for a policy that refreshes from the beginning (its <c>start_offset</c> is NULL, the widest window there is): older
    /// than any day the store holds, so no stored count is trusted and the writer keeps none.
    /// </summary>
    public const int UnboundedBoundaryDays = 36500;

    /// <summary>
    /// <see cref="EffectiveBoundaryDays"/> as one SQL expression: <c>GREATEST</c> of <see cref="BoundaryDays"/> and the policy offset's days plus
    /// <see cref="BoundaryMarginDays"/>, where a missing job or offset reads NULL and <c>GREATEST</c> skips it. A job row whose <c>start_offset</c> is NULL
    /// refreshes from the beginning, so it reads <see cref="UnboundedBoundaryDays"/>. The days come from a scalar subquery with no outer reference, which
    /// PostgreSQL runs once for the statement as an InitPlan and never for each row. It is an aggregate, so it returns one row.
    /// </summary>
    public static string EffectiveBoundaryDaysSql() => string.Create(CultureInfo.InvariantCulture, $@"GREATEST({BoundaryDays}, (SELECT CASE WHEN count(*) > 0 AND bool_or(j.config->>'start_offset' IS NULL) THEN {UnboundedBoundaryDays}
ELSE ceil(max(EXTRACT(EPOCH FROM (j.config->>'start_offset')::interval)::bigint) / 86400.0)::integer + {BoundaryMarginDays} END
{PolicyJobFromSql}))");

    /// <summary>The boundary a read uses: a day older than it with a stored row takes that row. It follows the policy's current window, as the writer's does.</summary>
    public static string ReadBoundarySql() => BoundarySql(EffectiveBoundaryDaysSql());

    /// <summary>The io daily's refresh policy job: the FROM and WHERE both the writer's offset read and the read's boundary expression use.</summary>
    internal const string PolicyJobFromSql = @"FROM timescaledb_information.jobs AS j
JOIN timescaledb_information.continuous_aggregates AS ca
  ON  (ca.view_schema = j.hypertable_schema AND ca.view_name = j.hypertable_name)
  OR  (ca.materialization_hypertable_schema = j.hypertable_schema AND ca.materialization_hypertable_name = j.hypertable_name)
WHERE j.proc_name = 'policy_refresh_continuous_aggregate'
  AND ca.view_schema = 'collect'
  AND ca.view_name = 'query_stats_io_daily'";

    /// <summary>
    /// The io daily's refresh policy as one row: the number of job rows, whether any has a NULL <c>start_offset</c> (refresh from the beginning), and the largest
    /// offset in seconds (null when no job has one). Read from the job, not from a constant, so "no job" and "a job that refreshes everything" are told apart.
    /// </summary>
    public const string PolicyStartOffsetSql = @"
SELECT count(*)::integer, COALESCE(bool_or(j.config->>'start_offset' IS NULL), false), max(EXTRACT(EPOCH FROM (j.config->>'start_offset')::interval)::bigint)
" + PolicyJobFromSql;

    /// <summary>
    /// The io daily's oldest chunk start as a UTC <c>timestamp</c>, from chunk metadata, never <c>min(bucket)</c> over compressed chunks. Null when the view
    /// has no chunk. <c>to_regclass</c> guards the view, so a store without it reads null instead of an error.
    /// </summary>
    public const string OldestChunkSql = @"
SELECT CASE WHEN to_regclass('collect.query_stats_io_daily') IS NULL THEN NULL ELSE
    (SELECT (min(c.range_start) AT TIME ZONE 'UTC')
     FROM timescaledb_information.chunks AS c
     JOIN timescaledb_information.continuous_aggregates AS ca
       ON ca.materialization_hypertable_schema = c.hypertable_schema AND ca.materialization_hypertable_name = c.hypertable_name
     WHERE ca.view_schema = 'collect' AND ca.view_name = 'query_stats_io_daily')
END";

    /// <summary>What a pass did.</summary>
    /// <param name="CaughtUp">Days counted that had no row.</param>
    /// <param name="Verified">Stored days recounted by the verify sweep.</param>
    /// <param name="Removed">Count rows deleted by the boundary delete.</param>
    /// <param name="Skipped">True when the pass could not run or stopped early, with the reason in <paramref name="Detail"/>.</param>
    /// <param name="Failed">Days whose recount failed.</param>
    /// <param name="Detail">A short text, or null.</param>
    public sealed record PassResult(int CaughtUp, int Verified, long Removed, bool Skipped, int Failed, string? Detail)
    {
        /// <summary>Days recounted in all.</summary>
        public int Counted => CaughtUp + Verified;
    }

    /// <summary>The outcome of one day's recount.</summary>
    public enum DayOutcome
    {
        /// <summary>The day's rows were replaced.</summary>
        Counted,

        /// <summary>A manual refresh holds the lock, so nothing was written.</summary>
        LockRefused,
    }

    /// <summary>
    /// Deletes the count rows a refresh of <c>[from, to)</c> can change: every day from the UTC day of <paramref name="from"/> up to <paramref name="to"/>. A store
    /// without the table (below V358) answers 0. Never takes the lock: the refresh path holds it.
    /// </summary>
    public static async Task<int> DeleteRangeAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken cancellationToken)
    {
        try
        {
            using var command = new NpgsqlCommand(
                "DELETE FROM collect.query_stats_io_daily_cnt WHERE bucket >= date_trunc('day', $1::timestamp) AND bucket < $2::timestamp", connection)
            {
                CommandTimeout = CommandTimeoutSeconds,
            };
            command.Parameters.Add(new NpgsqlParameter { Value = Unspecified(from), NpgsqlDbType = NpgsqlDbType.Timestamp });
            command.Parameters.Add(new NpgsqlParameter { Value = Unspecified(to), NpgsqlDbType = NpgsqlDbType.Timestamp });
            return await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return 0;
        }
    }

    /// <summary>
    /// Takes <see cref="LockKey"/> as a session lock, exclusive. A refresh of the io daily holds it from before the count rows are deleted until after the last delete.
    ///
    /// <para>The lock is polled with <c>pg_try_advisory_lock</c>, never taken with the blocking <c>pg_advisory_lock</c>, whose wait would end on the connection's command
    /// timeout (#11247, and see <c>StartupFailureTriage</c> for why the repo avoids the blocking form). A refused try behaves like TimescaleDB's concurrent-refresh
    /// error does in <c>RollupBackfill</c>: wait <see cref="RollupBackfill.ConcurrentRefreshDelay"/> and try again, up to <paramref name="attempts"/> tries and while
    /// <paramref name="budgetLeft"/> (when given) exceeds the delay, telling <paramref name="concurrentWait"/> the time of each refused try plus its wait. Out of tries or
    /// budget it throws a <see cref="PostgresException"/> with <see cref="RollupBackfill.ConcurrentRefreshSqlState"/>, the exception the refresh's own retry ends with.</para>
    /// </summary>
    public static async Task AcquireLockAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken, int attempts = RollupBackfill.ConcurrentRefreshAttempts,
        Func<TimeSpan>? budgetLeft = null, Action<TimeSpan>? concurrentWait = null)
    {
        for (var attempt = 1; ; attempt++)
        {
            var attemptClock = Stopwatch.StartNew();
            using (var command = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", connection) { CommandTimeout = CommandTimeoutSeconds })
            {
                command.Parameters.AddWithValue(LockKey);
                if (await command.ExecuteScalarAsync(cancellationToken) is true)
                {
                    return;
                }
            }

            if (attempt >= attempts || (budgetLeft is not null && budgetLeft() <= RollupBackfill.ConcurrentRefreshDelay))
            {
                throw new PostgresException(
                    "the io daily count lock is held by another refresh or by a count pass", "ERROR", "ERROR", RollupBackfill.ConcurrentRefreshSqlState);
            }

            try
            {
                await Task.Delay(RollupBackfill.ConcurrentRefreshDelay, cancellationToken);
            }
            finally
            {
                concurrentWait?.Invoke(attemptClock.Elapsed);
            }
        }
    }

    /// <summary>Releases <see cref="LockKey"/>. A broken connection has dropped the session lock already, so a failure here is not an error.</summary>
    public static async Task ReleaseLockAsync(NpgsqlConnection connection)
    {
        try
        {
            using var command = new NpgsqlCommand("SELECT pg_advisory_unlock($1)", connection) { CommandTimeout = CommandTimeoutSeconds };
            command.Parameters.AddWithValue(LockKey);
            await command.ExecuteScalarAsync(CancellationToken.None);
        }
        catch (Exception ex) when (ex is NpgsqlException or InvalidOperationException)
        {
            /* The session is gone, and its advisory locks went with it. */
        }
    }

    /// <summary>
    /// Replaces one day's count rows (all servers) in one transaction: takes the shared lock (refused while a manual refresh holds it), deletes the day's rows, and
    /// inserts a count for each server that has io daily rows on it. A day at or after the boundary is deleted and not stored.
    /// </summary>
    public static async Task<DayOutcome> RecountDayAsync(NpgsqlConnection connection, DateTime day, string boundarySql, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        using (var @lock = new NpgsqlCommand("SELECT pg_try_advisory_xact_lock_shared($1)", connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            @lock.Parameters.AddWithValue(LockKey);
            if (await @lock.ExecuteScalarAsync(cancellationToken) is not true)
            {
                await transaction.RollbackAsync(CancellationToken.None);
                return DayOutcome.LockRefused;
            }
        }

        using (var delete = new NpgsqlCommand("DELETE FROM collect.query_stats_io_daily_cnt WHERE bucket = $1", connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            delete.Parameters.Add(new NpgsqlParameter { Value = Unspecified(day), NpgsqlDbType = NpgsqlDbType.Timestamp });
            await delete.ExecuteNonQueryAsync(cancellationToken);
        }

        using (var insert = new NpgsqlCommand($@"
INSERT INTO collect.query_stats_io_daily_cnt (server_id, bucket, unique_hashes, counted_at)
SELECT d.server_id, d.bucket, count(DISTINCT d.query_hash)::integer, now()
FROM collect.{SourceView} AS d
WHERE d.bucket = $1 AND d.bucket < {boundarySql}
GROUP BY d.server_id, d.bucket", connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            insert.Parameters.Add(new NpgsqlParameter { Value = Unspecified(day), NpgsqlDbType = NpgsqlDbType.Timestamp });
            await insert.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return DayOutcome.Counted;
    }

    /// <summary>
    /// The days the catch-up counts: from the io daily's oldest chunk up to the boundary, with no count row for any server and at least one io daily row,
    /// newest first, so the recent days the 7 and 30 day windows read are counted by the first pass. $1 the oldest chunk's day, $2 the cap.
    /// </summary>
    public static string CatchUpDaysSql(string boundarySql) => $@"
SELECT g.d
FROM generate_series(date_trunc('day', $1::timestamp), {boundarySql} - INTERVAL '1 day', INTERVAL '1 day') AS g(d)
WHERE NOT EXISTS (SELECT 1 FROM collect.{Table} AS c WHERE c.bucket = g.d)
  AND EXISTS (SELECT 1 FROM collect.{SourceView} AS d WHERE d.bucket = g.d)
ORDER BY g.d DESC
LIMIT $2";

    /// <summary>The days the verify sweep recounts: the stored days below the boundary whose oldest row is the oldest, oldest first. $1 the cap.</summary>
    public static string VerifyDaysSql(string boundarySql) => $@"
SELECT bucket
FROM collect.{Table}
WHERE bucket < {boundarySql}
GROUP BY bucket
ORDER BY min(counted_at), bucket
LIMIT $1";

    /// <summary>
    /// One pass of the writer. The boundary delete, then the catch-up, then the verify sweep. Reads the policy window first and does nothing (skipped) when the
    /// io daily or its policy cannot be read. Every day is its own transaction, so a pass cut short keeps what it finished. A refused lock ends the pass at once.
    /// </summary>
    public static async Task<PassResult> RunPassAsync(NpgsqlDataSource dataSource, ILogger? logger, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);

        (int Jobs, bool Unbounded, long? OffsetSeconds) policy;
        DateTime? oldest;
        try
        {
            if (await ScalarAsync(connection, "SELECT to_regclass('collect.query_stats_io_daily_cnt') IS NOT NULL", cancellationToken) is not true)
            {
                return new PassResult(0, 0, 0, true, 0, "the count table does not exist yet");
            }

            policy = await ReadPolicyAsync(connection, cancellationToken);
            oldest = await ScalarAsync(connection, OldestChunkSql, cancellationToken) as DateTime?;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable || ex.SqlState == PostgresErrorCodes.InvalidSchemaName)
        {
            return new PassResult(0, 0, 0, true, 0, "the io daily or its job metadata is not readable on this store");
        }

        if (policy.Jobs == 0 || (!policy.Unbounded && policy.OffsetSeconds is null))
        {
            return new PassResult(0, 0, 0, true, 0, "the io daily's refresh window could not be read");
        }

        if (policy.Unbounded)
        {
            /* A policy that refreshes from the beginning can rewrite any day, so no stored count is safe: the boundary lies before every day and nothing is stored. */
            using var everything = new NpgsqlCommand(
                $"DELETE FROM collect.{Table} WHERE bucket >= {BoundarySql(UnboundedBoundaryDays)}", connection) { CommandTimeout = CommandTimeoutSeconds };
            var all = await everything.ExecuteNonQueryAsync(cancellationToken);
            return new PassResult(0, 0, all, false, 0, "the io daily's policy refreshes from the beginning (start_offset is NULL), so no count is stored");
        }

        if (oldest is null)
        {
            return new PassResult(0, 0, 0, true, 0, "the io daily has no chunk");
        }

        var boundarySql = BoundarySql(EffectiveBoundaryDays(policy.OffsetSeconds!.Value));

        long removed;
        using (var boundaryDelete = new NpgsqlCommand($"DELETE FROM collect.{Table} WHERE bucket >= {boundarySql}", connection) { CommandTimeout = CommandTimeoutSeconds })
        {
            removed = await boundaryDelete.ExecuteNonQueryAsync(cancellationToken);
        }

        var caughtUp = 0;
        var verified = 0;
        var failed = 0;
        const string refused = "a manual refresh of the io daily holds the lock, so the pass waits for the next tick";

        var catchUp = await ReadDaysAsync(connection, CatchUpDaysSql(boundarySql), cancellationToken, oldest.Value, CatchUpDays);
        foreach (var day in catchUp)
        {
            var step = await TryRecountAsync(connection, day, boundarySql, logger, cancellationToken);
            if (step is null)
            {
                failed++;
            }
            else if (step == DayOutcome.LockRefused)
            {
                return new PassResult(caughtUp, verified, removed, true, failed, refused);
            }
            else
            {
                caughtUp++;
            }
        }

        var verify = await ReadDaysAsync(connection, VerifyDaysSql(boundarySql), cancellationToken, VerifyDays);
        foreach (var day in verify)
        {
            var step = await TryRecountAsync(connection, day, boundarySql, logger, cancellationToken);
            if (step is null)
            {
                failed++;
            }
            else if (step == DayOutcome.LockRefused)
            {
                return new PassResult(caughtUp, verified, removed, true, failed, refused);
            }
            else
            {
                verified++;
            }
        }

        return new PassResult(caughtUp, verified, removed, false, failed, null);
    }

    /// <summary>
    /// The retention step: deletes the rows older than the io daily's oldest chunk. Chunk metadata makes the read cheap, and no row probes the io daily, whose old
    /// chunks are compressed. Returns the rows deleted.
    ///
    /// <para>When the chunk metadata reads null, every row is deleted only if the io daily is missing or has no row, with one Information line naming which and the
    /// rows deleted. When the io daily has rows but the metadata read null or failed with a missing-relation error (a role that cannot see it, or no
    /// <c>timescaledb_information</c>), nothing is deleted and one Warning names the reason and that the io daily has rows, so a metadata read that cannot answer
    /// never wipes the counts.</para>
    /// </summary>
    public static Task<long> PruneAsync(NpgsqlDataSource dataSource, ILogger? logger, CancellationToken cancellationToken)
        => PruneAsync(dataSource, logger, OldestChunkSql, cancellationToken);

    /// <summary>The prune with the SQL that reads the io daily's oldest chunk named, the seam the tests use to make the metadata read answer null.</summary>
    internal static async Task<long> PruneAsync(NpgsqlDataSource dataSource, ILogger? logger, string oldestChunkSql, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        if (await ScalarAsync(connection, "SELECT to_regclass('collect.query_stats_io_daily_cnt') IS NOT NULL", cancellationToken) is not true)
        {
            return 0;
        }

        DateTime? oldest;
        string? metadataFailure = null;
        try
        {
            oldest = await ScalarAsync(connection, oldestChunkSql, cancellationToken) as DateTime?;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable || ex.SqlState == PostgresErrorCodes.InvalidSchemaName)
        {
            oldest = null;
            metadataFailure = ex.SqlState;
        }

        if (oldest is DateTime floor)
        {
            using var older = new NpgsqlCommand($"DELETE FROM collect.{Table} WHERE bucket < $1", connection) { CommandTimeout = CommandTimeoutSeconds };
            older.Parameters.Add(new NpgsqlParameter { Value = Unspecified(floor), NpgsqlDbType = NpgsqlDbType.Timestamp });
            return await older.ExecuteNonQueryAsync(cancellationToken);
        }

        var viewExists = await ScalarAsync(connection, $"SELECT to_regclass('collect.{SourceView}') IS NOT NULL", cancellationToken) is true;
        var viewHasRows = viewExists
            && await ScalarAsync(connection, $"SELECT EXISTS (SELECT 1 FROM collect.{SourceView})", cancellationToken) is true;
        if (viewHasRows)
        {
            logger?.LogWarning(
                "Query stats io daily count: the io daily has rows but its oldest chunk could not be read ({Reason}), so the stored counts were not deleted",
                metadataFailure is null ? "the chunk metadata read null" : $"SQLSTATE {metadataFailure}");
            return 0;
        }

        using var delete = new NpgsqlCommand($"DELETE FROM collect.{Table}", connection) { CommandTimeout = CommandTimeoutSeconds };
        var deleted = await delete.ExecuteNonQueryAsync(cancellationToken);
        if (deleted > 0)
        {
            logger?.LogInformation(
                "Query stats io daily count: deleted every stored count ({Rows} rows) because the io daily is {Why}",
                deleted, viewExists ? "empty" : "missing");
        }

        return deleted;
    }

    /// <summary>One day's recount that fails as a unit: null on a store error, which the pass counts and goes on past.</summary>
    private static async Task<DayOutcome?> TryRecountAsync(
        NpgsqlConnection connection, DateTime day, string boundarySql, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            return await RecountDayAsync(connection, day, boundarySql, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Query stats io daily count: recounting {Day:yyyy-MM-dd} failed; the next tick retries it: {Message}", day, ex.Message);
            if (connection.State != System.Data.ConnectionState.Open)
            {
                throw;
            }

            return null;
        }
    }

    private static async Task<List<DateTime>> ReadDaysAsync(NpgsqlConnection connection, string sql, CancellationToken cancellationToken, params object[] args)
    {
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = CommandTimeoutSeconds };
        foreach (var arg in args)
        {
            command.Parameters.Add(arg is DateTime d
                ? new NpgsqlParameter { Value = Unspecified(d), NpgsqlDbType = NpgsqlDbType.Timestamp }
                : new NpgsqlParameter { Value = arg });
        }

        var days = new List<DateTime>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            days.Add(reader.GetDateTime(0));
        }

        return days;
    }

    private static async Task<(int Jobs, bool Unbounded, long? OffsetSeconds)> ReadPolicyAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        using var command = new NpgsqlCommand(PolicyStartOffsetSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (0, false, null);
        }

        return (reader.GetInt32(0), reader.GetBoolean(1), reader.IsDBNull(2) ? null : reader.GetInt64(2));
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = CommandTimeoutSeconds };
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DBNull ? null : value;
    }

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
}
