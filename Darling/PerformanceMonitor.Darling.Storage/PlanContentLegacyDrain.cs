/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The legacy drain of the plan dimension (#11516). A stamp whose <c>content_day</c> is NULL reads its plan from
/// <c>collect.query_plan_dim</c>. New content goes to <c>collect.plan_content</c> and the legacy GC retires the old rows by age, so once the
/// store has run <c>plan_content_retention_days</c> + 1 + <see cref="GraceDays"/> days past the rung only long-lived rows are left. The drain
/// copies those into today's day partition, routes their stamps there in the same statement, and then truncates the legacy table.
///
/// <para><b>The move.</b> One statement per batch of <see cref="BatchCap"/> stamps, in its own transaction, keyset-ordered by digest on the
/// partial index <c>ix_query_plan_dim_seen_legacy</c>. The statement locks each legacy row (<c>FOR SHARE</c>) and its stamp (<c>FOR UPDATE</c>)
/// before it copies, so a legacy GC delete that committed first removes the row from the batch and one that is still open makes the statement
/// wait and then skip it. A stamp moves only together with a content row, so no stamp is ever routed to a day without content: <c>plan_content</c>
/// holds one row per (digest, day), so a digest whose content today's day already holds is not inserted again (<c>ON CONFLICT (digest, day) DO
/// NOTHING</c>) and its stamp routes to the row that is there. A NULL-routed
/// stamp with no legacy row holds no content: the same statement deletes it (locked <c>FOR UPDATE</c>, with the missing legacy row and the NULL
/// route checked again in the delete), because a touch keeps its <c>last_seen</c> fresh, the legacy GC would never retire it and the finish would
/// never find the table free of NULL-routed stamps. Its next sighting reports the digest absent and writes the content under a routed stamp.</para>
///
/// <para><b>The pass cap.</b> A pass covers at most <see cref="DrainStampsPerPass"/> stamps and routes them all to today's partition, so no one
/// day receives the whole long-lived set, whose copy-forward when that day expires is one statement. A pass that stops on the cap says so and
/// does not try the finish; the retention purge runs about once a day, so the cap is about a day of moves.</para>
///
/// <para><b>The finish.</b> When no NULL-routed stamp is left, a transaction takes <c>ACCESS EXCLUSIVE</c> on <c>query_plan_dim</c> under a short
/// <c>lock_timeout</c>, checks again and truncates it. A lock timeout leaves it for the next pass. The drain runs every pass afterwards: an
/// older build rolled back to writes NULL-routed stamps again, and they move later.</para>
/// </summary>
public static class PlanContentLegacyDrain
{
    /// <summary>The stamps one move batch covers.</summary>
    public const int BatchCap = 5_000;

    /// <summary>
    /// The stamps one drain pass covers (#11516): about a normal day's copy-forward at field scale. The retention purge runs about once
    /// a day, so one day's partition never takes the whole long-lived set.
    /// </summary>
    public const int DrainStampsPerPass = 100_000;

    /// <summary>The days after the legacy retention window before the move starts.</summary>
    public const int GraceDays = 2;

    /// <summary>The partial index over the NULL-routed stamps that drives the move and the finish check.</summary>
    public const string LegacyIndexName = "ix_query_plan_dim_seen_legacy";

    /// <summary>The default wait for the finish's ACCESS EXCLUSIVE lock.</summary>
    public static readonly TimeSpan DefaultLockTimeout = TimeSpan.FromSeconds(5);

    private const int CommandTimeoutSeconds = 300;

    private const int IndexBuildTimeoutSeconds = 3600;

    private static readonly string CreateIndexSql =
        $"CREATE INDEX CONCURRENTLY IF NOT EXISTS {LegacyIndexName} ON collect.query_plan_dim_seen (digest) WHERE content_day IS NULL";

    private static readonly string DropIndexSql =
        $"DROP INDEX CONCURRENTLY IF EXISTS collect.{LegacyIndexName}";

    private static readonly string IndexStateSql =
        $"SELECT i.indisvalid FROM pg_index AS i WHERE i.indexrelid = to_regclass('collect.{LegacyIndexName}')";

    /// <summary>
    /// The move statement. Parameters: <c>$1</c> the cursor digest (NULL on the first batch), <c>$2</c> the batch cap, <c>$3</c> today's day.
    /// Returns the stamps re-routed, the NULL-routed stamps with no legacy row it deleted, the stamps the batch covered and the last digest it covered.
    /// </summary>
    public const string MoveSql = @"
WITH batch AS MATERIALIZED
(
    SELECT s.digest
    FROM collect.query_plan_dim_seen AS s
    WHERE s.content_day IS NULL
    AND   ($1::bytea IS NULL OR s.digest > $1::bytea)
    ORDER BY s.digest
    LIMIT $2
),
src AS MATERIALIZED
(
    SELECT d.digest, d.query_plan_xml, d.query_plan_gz
    FROM batch AS b
    JOIN collect.query_plan_dim AS d ON d.digest = b.digest
    ORDER BY d.digest
    FOR SHARE OF d
),
locked AS MATERIALIZED
(
    SELECT s.digest
    FROM collect.query_plan_dim_seen AS s
    JOIN src ON src.digest = s.digest
    WHERE s.content_day IS NULL
    ORDER BY s.digest
    FOR UPDATE OF s
),
orphan AS MATERIALIZED
(
    SELECT s.digest
    FROM collect.query_plan_dim_seen AS s
    JOIN batch AS b ON b.digest = s.digest
    WHERE s.content_day IS NULL
    AND   NOT EXISTS (SELECT 1 FROM collect.query_plan_dim AS d WHERE d.digest = s.digest)
    ORDER BY s.digest
    FOR UPDATE OF s
),
dropped AS
(
    DELETE FROM collect.query_plan_dim_seen AS s
    USING orphan AS o
    WHERE s.digest = o.digest
    AND   s.content_day IS NULL
    AND   NOT EXISTS (SELECT 1 FROM collect.query_plan_dim AS d WHERE d.digest = s.digest)
    RETURNING s.digest
),
moved AS
(
    INSERT INTO collect.plan_content (digest, query_plan_xml, query_plan_gz, day)
    SELECT src.digest, src.query_plan_xml, src.query_plan_gz, $3::date
    FROM src
    JOIN locked ON locked.digest = src.digest
    ON CONFLICT (digest, day) DO NOTHING
    RETURNING digest
),
held AS
(
    SELECT src.digest
    FROM src
    JOIN locked ON locked.digest = src.digest
    WHERE EXISTS (SELECT 1 FROM collect.plan_content AS t WHERE t.digest = src.digest AND t.day = $3::date)
),
rerouted AS
(
    UPDATE collect.query_plan_dim_seen AS s
    SET content_day = $3::date
    FROM (SELECT digest FROM moved UNION SELECT digest FROM held) AS m
    WHERE s.digest = m.digest
    AND   s.content_day IS NULL
    RETURNING s.digest
)
SELECT
    (SELECT count(*) FROM rerouted)::int,
    (SELECT count(*) FROM dropped)::int,
    (SELECT count(*) FROM batch)::int,
    (SELECT b.digest FROM batch AS b ORDER BY b.digest DESC LIMIT 1);";

    private const string AnyNullRoutedSql =
        "SELECT EXISTS (SELECT 1 FROM collect.query_plan_dim_seen WHERE content_day IS NULL)";

    /// <summary>
    /// A legacy row with no stamp (#11554): the routed read's LEFT JOIN gives it a NULL <c>content_day</c> and reads the legacy copy, so a
    /// truncate would erase its only copy. An older build writing beside this one, or a restore without the stamp trigger, leaves such a
    /// row. The anti-join stops at the first row it finds (EXISTS, LIMIT 1 behaviour). Each legacy row probes the stamp table's primary
    /// key on <c>digest</c> (<c>query_plan_dim_seen_pkey</c>) and never reads the plan bytes, so a table with none walks its rows once,
    /// one index probe each, under the finish's lock.
    /// </summary>
    private const string AnyUnstampedLegacySql =
        "SELECT EXISTS (SELECT 1 FROM collect.query_plan_dim AS d WHERE NOT EXISTS (SELECT 1 FROM collect.query_plan_dim_seen AS s WHERE s.digest = d.digest))";

    private const string LegacyHasRowsSql =
        "SELECT EXISTS (SELECT 1 FROM collect.query_plan_dim)";

    private const string AppliedAtSql =
        "SELECT applied_at FROM darling_schema_version WHERE version = $1";

    /// <summary>
    /// The cap a pass's batch reports once the pass has covered its stamp cap: no row count reaches it, so a drain loop that runs
    /// batches until one comes back short ends.
    /// </summary>
    private const int PassCapReached = int.MaxValue;

    /// <summary>How a finish attempt ended.</summary>
    public enum FinishOutcome
    {
        /// <summary>A NULL-routed stamp exists, or a legacy row has no stamp, so the legacy table is still read.</summary>
        NotReady,

        /// <summary>The legacy table is already empty.</summary>
        AlreadyEmpty,

        /// <summary>The lock was not granted within the lock timeout; the next pass tries again.</summary>
        RetryLater,

        /// <summary>The legacy table was truncated.</summary>
        Truncated,
    }

    /// <summary>What one drain pass did.</summary>
    /// <param name="Due">Whether the store is old enough for the move.</param>
    /// <param name="Moved">The stamps re-routed.</param>
    /// <param name="Finish">The finish attempt, <see cref="FinishOutcome.NotReady"/> when none was made.</param>
    /// <param name="Failed">True when the index build, a batch or the finish failed with an error.</param>
    /// <param name="Dropped">The NULL-routed stamps with no legacy row the move deleted.</param>
    /// <param name="StoppedOnCap">True when the pass stopped because it had covered its stamp cap, so it made no finish attempt.</param>
    public readonly record struct DrainResult(bool Due, int Moved, FinishOutcome Finish, bool Failed, int Dropped = 0, bool StoppedOnCap = false);

    /// <summary>
    /// The instant from which the move is due: the rung's <c>applied_at</c> plus the retention window, one day and <see cref="GraceDays"/>.
    /// Null when the rung's row cannot be read.
    /// </summary>
    public static async Task<DateTime?> ReadDueAtAsync(NpgsqlConnection connection, int planContentRetentionDays, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(AppliedAtSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = PlanContentPartitions.Version });
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DateTime appliedAt ? appliedAt.AddDays(planContentRetentionDays + 1 + GraceDays) : null;
    }

    /// <summary>
    /// Builds the partial index when it is absent, outside a transaction. An INVALID leftover of an interrupted build is dropped and rebuilt.
    /// </summary>
    public static async Task EnsureLegacyIndexAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using (var state = new NpgsqlCommand(IndexStateSql, connection) { CommandTimeout = CommandTimeoutSeconds })
        {
            var valid = await state.ExecuteScalarAsync(cancellationToken);
            if (valid is bool isValid && !isValid)
            {
                await using var drop = new NpgsqlCommand(DropIndexSql, connection) { CommandTimeout = IndexBuildTimeoutSeconds };
                await drop.ExecuteNonQueryAsync(cancellationToken);
            }
            else if (valid is bool)
            {
                return;
            }
        }

        await using var create = new NpgsqlCommand(CreateIndexSql, connection) { CommandTimeout = IndexBuildTimeoutSeconds };
        await create.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// One move batch in its own transaction: the stamps after <paramref name="cursor"/> in digest order, up to <paramref name="cap"/>.
    /// Returns the stamps re-routed, the NULL-routed stamps with no legacy row deleted, the stamps covered and the last digest covered
    /// (the next cursor).
    /// </summary>
    public static async Task<(int Moved, int Dropped, int Covered, byte[]? LastDigest)> MoveBatchAsync(
        NpgsqlConnection connection, byte[]? cursor, int cap, DateOnly today, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(MoveSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = (object?)cursor ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = cap });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = today });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        var moved = reader.GetInt32(0);
        var dropped = reader.GetInt32(1);
        var covered = reader.GetInt32(2);
        var last = reader.IsDBNull(3) ? null : (byte[])reader.GetValue(3);
        await reader.CloseAsync();
        await transaction.CommitAsync(cancellationToken);
        return (moved, dropped, covered, last);
    }

    /// <summary>
    /// The finish: truncates <c>query_plan_dim</c> when no NULL-routed stamp is left. The lock is taken under
    /// <paramref name="lockTimeout"/>, and the check repeats under it, with a look for a legacy row that has no stamp (#11554).
    /// </summary>
    public static async Task<FinishOutcome> FinishAsync(
        NpgsqlConnection connection, TimeSpan lockTimeout, CancellationToken cancellationToken)
    {
        if (await ScalarBoolAsync(connection, AnyNullRoutedSql, cancellationToken))
        {
            return FinishOutcome.NotReady;
        }

        if (!await ScalarBoolAsync(connection, LegacyHasRowsSql, cancellationToken))
        {
            return FinishOutcome.AlreadyEmpty;
        }

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        try
        {
            var ms = Math.Max(1, (int)lockTimeout.TotalMilliseconds);
            await using (var timeout = new NpgsqlCommand($"SET LOCAL lock_timeout = '{ms}ms'", connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
            {
                await timeout.ExecuteNonQueryAsync(cancellationToken);
            }

            await using (var @lock = new NpgsqlCommand("LOCK collect.query_plan_dim IN ACCESS EXCLUSIVE MODE", connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
            {
                await @lock.ExecuteNonQueryAsync(cancellationToken);
            }

            await using (var recheck = new NpgsqlCommand(AnyNullRoutedSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
            {
                if ((bool)(await recheck.ExecuteScalarAsync(cancellationToken))!)
                {
                    await transaction.RollbackAsync(cancellationToken);
                    return FinishOutcome.NotReady;
                }
            }

            await using (var unstamped = new NpgsqlCommand(AnyUnstampedLegacySql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
            {
                if ((bool)(await unstamped.ExecuteScalarAsync(cancellationToken))!)
                {
                    await transaction.RollbackAsync(cancellationToken);
                    return FinishOutcome.NotReady;
                }
            }

            await using (var truncate = new NpgsqlCommand("TRUNCATE collect.query_plan_dim", connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
            {
                await truncate.ExecuteNonQueryAsync(cancellationToken);
            }

            await transaction.CommitAsync(cancellationToken);
            return FinishOutcome.Truncated;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
        {
            await transaction.RollbackAsync(CancellationToken.None);
            return FinishOutcome.RetryLater;
        }
    }

    /// <summary>
    /// One drain pass: the legacy index, then (once due) the move in batches and the finish. <paramref name="drainLoop"/> runs the batch
    /// delegate until it reports fewer rows than its cap (the retention pass hands in its paced loop); <paramref name="readWal"/> and
    /// <paramref name="walSince"/> measure each batch's WAL for the pacer. <paramref name="afterBatch"/> is a test seam that runs after
    /// each batch with its number. <paramref name="planContentRetentionDays"/> is the effective retention in days, the value the plan content
    /// lifecycle gets (<c>DarlingRetention.EffectivePlanContentDays</c>), so the move is due when the legacy GC has left only the long-lived rest.
    /// <paramref name="stampsPerPass"/> caps the stamps the pass covers (<see cref="DrainStampsPerPass"/>; a test hands in a small one).
    /// </summary>
    public static async Task<DrainResult> RunAsync(
        NpgsqlDataSource postgres,
        DateTime utcNow,
        int planContentRetentionDays,
        ILogger? logger,
        CancellationToken cancellationToken,
        Func<Func<CancellationToken, Task<(int Rows, int Cap, long WalBytes)>>, CancellationToken, Task<int>>? drainLoop = null,
        Func<NpgsqlConnection, CancellationToken, Task<long?>>? readWal = null,
        Func<NpgsqlConnection, long?, CancellationToken, Task<long>>? walSince = null,
        int batchCap = BatchCap,
        TimeSpan? lockTimeout = null,
        Func<int, CancellationToken, Task>? afterBatch = null,
        int stampsPerPass = DrainStampsPerPass)
    {
        var moved = 0;
        var dropped = 0;
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            await EnsureLegacyIndexAsync(connection, cancellationToken);

            DateTime? dueAt;
            try
            {
                dueAt = await ReadDueAtAsync(connection, planContentRetentionDays, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning("Plan content drain: the rung's applied_at could not be read, so the move is not due: {Failure}", ex.Message);
                dueAt = null;
            }

            if (dueAt is null || utcNow < dueAt.Value)
            {
                return new DrainResult(false, 0, FinishOutcome.NotReady, false);
            }

            var today = DateOnly.FromDateTime(utcNow);
            byte[]? cursor = null;
            var batches = 0;
            var lastCovered = 0;
            var lastLimit = batchCap;
            var passCovered = 0;
            var passCap = Math.Max(1, stampsPerPass);
            var stoppedOnCap = false;
            Func<CancellationToken, Task<(int Rows, int Cap, long WalBytes)>> batch = async ct =>
            {
                if (passCovered >= passCap)
                {
                    return (0, PassCapReached, 0L);
                }

                /* The last batch of a pass is cut to the stamps the cap still allows. */
                var limit = Math.Min(batchCap, passCap - passCovered);
                var before = readWal is null ? null : await readWal(connection, ct);
                var (movedNow, droppedNow, covered, last) = await MoveBatchAsync(connection, cursor, limit, today, ct);
                moved += movedNow;
                dropped += droppedNow;
                passCovered += covered;
                cursor = last ?? cursor;
                lastCovered = covered;
                lastLimit = limit;
                batches++;
                if (afterBatch is not null)
                {
                    await afterBatch(batches, ct);
                }

                var wal = walSince is null ? 0L : await walSince(connection, before, ct);
                if (covered >= limit && passCovered >= passCap)
                {
                    stoppedOnCap = true;
                    return (covered, PassCapReached, wal);
                }

                return (covered, limit, wal);
            };

            if (drainLoop is not null)
            {
                await drainLoop(batch, cancellationToken);
            }
            else
            {
                while (true)
                {
                    var (rows, cap, _) = await batch(cancellationToken);
                    if (rows < cap)
                    {
                        break;
                    }
                }
            }

            /* Only a pass that walked to the end of the NULL-routed stamps may finish; a pass the budget or the stamp cap stopped leaves it for the next one. */
            var finish = batches > 0 && lastCovered >= lastLimit
                ? FinishOutcome.NotReady
                : await FinishAsync(connection, lockTimeout ?? DefaultLockTimeout, cancellationToken);
            return new DrainResult(true, moved, finish, false, dropped, stoppedOnCap);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Plan content drain failed after moving {Rows} stamp(s) and deleting {Dropped} with no legacy row: {Failure}", moved, dropped, ex.Message);
            return new DrainResult(false, moved, FinishOutcome.NotReady, true, dropped);
        }
    }

    private static async Task<bool> ScalarBoolAsync(NpgsqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = CommandTimeoutSeconds };
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }
}
