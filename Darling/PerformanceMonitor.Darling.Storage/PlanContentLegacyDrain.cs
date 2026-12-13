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
/// wait and then skip it. A stamp moves only together with a content row, so no stamp is ever routed to a day without content. A stamp with no
/// legacy row stays NULL-routed for the legacy GC to retire.</para>
///
/// <para><b>The finish.</b> When no NULL-routed stamp is left, a transaction takes <c>ACCESS EXCLUSIVE</c> on <c>query_plan_dim</c> under a short
/// <c>lock_timeout</c>, checks again and truncates it. A lock timeout leaves it for the next pass. The drain runs every pass afterwards: an
/// older build rolled back to writes NULL-routed stamps again, and they move later.</para>
/// </summary>
public static class PlanContentLegacyDrain
{
    /// <summary>The stamps one move batch covers.</summary>
    public const int BatchCap = 5_000;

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
    /// Returns the stamps re-routed, the stamps the batch covered and the last digest it covered.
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
moved AS
(
    INSERT INTO collect.plan_content (digest, query_plan_xml, query_plan_gz, day)
    SELECT src.digest, src.query_plan_xml, src.query_plan_gz, $3::date
    FROM src
    JOIN locked ON locked.digest = src.digest
    RETURNING digest
),
rerouted AS
(
    UPDATE collect.query_plan_dim_seen AS s
    SET content_day = $3::date
    FROM moved AS m
    WHERE s.digest = m.digest
    AND   s.content_day IS NULL
    RETURNING s.digest
)
SELECT
    (SELECT count(*) FROM rerouted)::int,
    (SELECT count(*) FROM batch)::int,
    (SELECT max(digest) FROM batch);";

    private const string AnyNullRoutedSql =
        "SELECT EXISTS (SELECT 1 FROM collect.query_plan_dim_seen WHERE content_day IS NULL)";

    private const string LegacyHasRowsSql =
        "SELECT EXISTS (SELECT 1 FROM collect.query_plan_dim)";

    private const string AppliedAtSql =
        "SELECT applied_at FROM darling_schema_version WHERE version = 361";

    /// <summary>How a finish attempt ended.</summary>
    public enum FinishOutcome
    {
        /// <summary>A NULL-routed stamp exists, so the legacy table is still read.</summary>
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
    public readonly record struct DrainResult(bool Due, int Moved, FinishOutcome Finish, bool Failed);

    /// <summary>
    /// The instant from which the move is due: the rung's <c>applied_at</c> plus the retention window, one day and <see cref="GraceDays"/>.
    /// Null when the rung's row cannot be read.
    /// </summary>
    public static async Task<DateTime?> ReadDueAtAsync(NpgsqlConnection connection, int planContentRetentionDays, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(AppliedAtSql, connection) { CommandTimeout = CommandTimeoutSeconds };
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
    /// Returns the stamps re-routed, the stamps covered and the last digest covered (the next cursor).
    /// </summary>
    public static async Task<(int Moved, int Covered, byte[]? LastDigest)> MoveBatchAsync(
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
        var covered = reader.GetInt32(1);
        var last = reader.IsDBNull(2) ? null : (byte[])reader.GetValue(2);
        await reader.CloseAsync();
        await transaction.CommitAsync(cancellationToken);
        return (moved, covered, last);
    }

    /// <summary>
    /// The finish: truncates <c>query_plan_dim</c> when no NULL-routed stamp is left. The lock is taken under
    /// <paramref name="lockTimeout"/>, and the check repeats under it.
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
    /// each batch with its number.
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
        Func<int, CancellationToken, Task>? afterBatch = null)
    {
        var moved = 0;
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
            Func<CancellationToken, Task<(int Rows, int Cap, long WalBytes)>> batch = async ct =>
            {
                var before = readWal is null ? null : await readWal(connection, ct);
                var (movedNow, covered, last) = await MoveBatchAsync(connection, cursor, batchCap, today, ct);
                moved += movedNow;
                cursor = last ?? cursor;
                lastCovered = covered;
                batches++;
                if (afterBatch is not null)
                {
                    await afterBatch(batches, ct);
                }

                var wal = walSince is null ? 0L : await walSince(connection, before, ct);
                return (covered, batchCap, wal);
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

            /* Only a pass that walked to the end of the NULL-routed stamps may finish; a pass the budget stopped leaves it for the next one. */
            var finish = batches > 0 && lastCovered >= batchCap
                ? FinishOutcome.NotReady
                : await FinishAsync(connection, lockTimeout ?? DefaultLockTimeout, cancellationToken);
            return new DrainResult(true, moved, finish, false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Plan content drain failed after moving {Rows} stamp(s): {Failure}", moved, ex.Message);
            return new DrainResult(false, moved, FinishOutcome.NotReady, true);
        }
    }

    private static async Task<bool> ScalarBoolAsync(NpgsqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = CommandTimeoutSeconds };
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }
}
