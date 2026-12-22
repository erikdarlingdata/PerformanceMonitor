/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V362 (#11516): plan content is stored in <c>collect.plan_content</c>, partitioned by day, and each plan's stamp
/// (<c>collect.query_plan_dim_seen</c>) records its day in <c>content_day</c>. A NULL <c>content_day</c> means the content is still in
/// <c>collect.query_plan_dim</c>.
///
/// <para><b>The rung.</b> Catalog only: the nullable column, the empty partitioned parent with a unique index on (digest, day), a DEFAULT partition, the
/// day partitions for yesterday through three days ahead (UTC), and the generated view <c>v_query_stats</c> re-emitted with the routed read
/// (<see cref="PayloadDimensions.RoutedPlanContentJoins"/>). Every stamp keeps a NULL <c>content_day</c> until a writer routes it.</para>
///
/// <para><b>One row per (digest, day).</b> The unique index lets the planner remove the view's join to <c>plan_content</c> for a reader that selects no
/// plan column. Every writer inserts with <c>ON CONFLICT (digest, day) DO NOTHING</c> and routes the stamp to the row there.</para>
///
/// <para><b>Partitions.</b> <c>plan_content_pYYYYMMDD</c> and <c>plan_content_default</c>, each with <see cref="PartitionOptions"/> from its CREATE: a
/// partition is written once and never updated, so vacuum visits it for visibility and freezing only. The parent takes no storage parameters
/// (PostgreSQL refuses them on a partitioned table).</para>
///
/// <para><b>An older build</b> reads and writes <c>query_plan_dim</c> and leaves <c>content_day</c> NULL. The rollback line is in <c>docs/darling/admin.md</c>.</para>
/// </summary>
public static class PlanContentPartitions
{
    /// <summary>The ladder number of the rung.</summary>
    public const int Version = 362;

    /// <summary>The partitioned parent, schema-qualified.</summary>
    public const string ParentTable = "collect.plan_content";

    /// <summary>The unqualified name of the partition that takes a row whose day has no partition of its own.</summary>
    public const string DefaultPartitionName = "plan_content_default";

    /// <summary>The stamp column that names the day of a plan's content (NULL: the content is in <c>query_plan_dim</c>).</summary>
    public const string ContentDayColumn = "content_day";

    /// <summary>The storage parameters every partition is created with (vacuum for visibility and freeze of an insert-only partition).</summary>
    public const string PartitionOptions = "autovacuum_vacuum_insert_scale_factor = 0.02";

    /// <summary>How many days before today the rung creates a partition for.</summary>
    public const int RungDaysBack = 1;

    /// <summary>How many days after today the rung creates a partition for, so the first write after the upgrade has a partition before any background step runs.</summary>
    public const int RungDaysAhead = 3;

    /// <summary>The unqualified name of the partition for <paramref name="day"/>.</summary>
    public static string PartitionName(DateOnly day) =>
        "plan_content_p" + day.ToString("yyyyMMdd", CultureInfo.InvariantCulture);

    /// <summary>
    /// A <c>CREATE TABLE IF NOT EXISTS ... PARTITION OF</c> for one day, from a C# date, schema-qualified, with <see cref="PartitionOptions"/>.
    /// </summary>
    public static string CreateDaySql(DateOnly day)
    {
        var from = day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        var to = day.AddDays(1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        return
            $"CREATE TABLE IF NOT EXISTS collect.{PartitionName(day)} PARTITION OF {ParentTable} " +
            $"FOR VALUES FROM ('{from}') TO ('{to}') WITH ({PartitionOptions});";
    }

    /// <summary>The DEFAULT partition, created with <see cref="PartitionOptions"/>.</summary>
    public static readonly string CreateDefaultSql =
        $"CREATE TABLE IF NOT EXISTS collect.{DefaultPartitionName} PARTITION OF {ParentTable} DEFAULT WITH ({PartitionOptions});";

    /// <summary>
    /// A DO block that creates the day partitions from <paramref name="daysBack"/> days before to <paramref name="daysAhead"/> days after a date given as an
    /// SQL expression. A day that already has a partition is left alone.
    /// </summary>
    public static string CreateDaysSql(string todayExpression, int daysBack, int daysAhead) =>
        $@"DO $partitions$
DECLARE
    d date;
BEGIN
    FOR i IN -{daysBack.ToString(CultureInfo.InvariantCulture)}..{daysAhead.ToString(CultureInfo.InvariantCulture)} LOOP
        d := ({todayExpression}) + i;
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS collect.%I PARTITION OF {ParentTable} FOR VALUES FROM (%L) TO (%L) WITH ({PartitionOptions})',
            'plan_content_p' || to_char(d, 'YYYYMMDD'), d, d + 1);
    END LOOP;
END
$partitions$;";

    /// <summary>
    /// The rung's text: the lock timeout, the stamp column, the parent and its index, the DEFAULT and day partitions, then the generated view re-emitted.
    /// The payload columns are pre-added ahead of the view, as every rung that re-emits it does (<c>MigrationLadderPins</c>).
    /// </summary>
    public static readonly string MigrationSql = @"
SET LOCAL lock_timeout = '" + (PgMigrations.MigrationCommandTimeoutSeconds - 20) + @"s';

ALTER TABLE collect.query_plan_dim_seen ADD COLUMN IF NOT EXISTS content_day date NULL;

CREATE TABLE IF NOT EXISTS collect.plan_content (
    digest bytea NOT NULL,
    query_plan_xml text NULL,
    query_plan_gz bytea NULL,
    day date NOT NULL
) PARTITION BY RANGE (day);
CREATE UNIQUE INDEX IF NOT EXISTS ux_plan_content_digest_day ON collect.plan_content (digest, day);

" + CreateDefaultSql + @"
" + CreateDaysSql("(now() AT TIME ZONE 'UTC')::date", RungDaysBack, RungDaysAhead) + @"

" + PgSchemaGenerator.GenerateQueryStatsPayloadColumnPreAdds() + @"
" + PgSchemaGenerator.GenerateQueryStatsResolvingView(routedPlanContent: true);

    // ---------------------------------------------------------------------------------------------------------------
    // The lifecycle: create the days ahead (draining DEFAULT), expire whole days behind a gate, sweep dangling stamps.
    // ---------------------------------------------------------------------------------------------------------------

    /// <summary>The days of margin a partition waits past <c>plan_content_retention_days</c> + 1 before it is copied forward and dropped.</summary>
    public const int GraceDays = 2;

    /// <summary>How many days behind the expiry edge a partition's upper bound must be for the expiry to run although the routed stamp GC did not finish.</summary>
    public const int HeldPassOverrideDays = 2;

    /// <summary>The most days one create-ahead pass moves out of DEFAULT, oldest first.</summary>
    public const int DrainDaysPerPass = 31;

    /// <summary>The rows of one batch of the dangling-stamp sweep.</summary>
    public const int DanglingBatchRows = 50_000;

    /// <summary>The most copy-forward runs one partition gets in one pass; a partition that still moves rows after that is kept for the next pass.</summary>
    public const int MaxCopyRuns = 50;

    /// <summary>The <c>lock_timeout</c> of the DROP of an expired partition.</summary>
    public static readonly TimeSpan DefaultDropLockTimeout = TimeSpan.FromSeconds(QueryStoreIntervalPartitions.LockTimeoutSeconds);

    /// <summary>The interval-table record the partition catalog read and the names of <see cref="Table"/> come from (day-keyed, date bounds).</summary>
    public static readonly QueryStoreIntervalPartitions.IntervalTable Table = new(
        "plan_content", 0, KeyColumn: "day", KeyIsDate: true, PartitionOptions: PartitionOptions);

    /// <summary>What the create-ahead step did, whether DEFAULT still holds rows afterwards (null when that could not be read), and the failure it hit, if any.</summary>
    public readonly record struct CreateAheadResult(QueryStoreIntervalPartitions.StepResult Step, bool? DefaultHoldsRows, Exception? Failure);

    /// <summary>
    /// What one walk of <see cref="CreateAheadAsync"/> did: its step result (the days it created are counted whether or not another day failed)
    /// and the first non-lock failure of a day, null when every day it tried succeeded.
    /// </summary>
    public readonly record struct CreateAheadWalk(QueryStoreIntervalPartitions.StepResult Step, Exception? Failure);

    /// <summary>
    /// What one expiry pass did. <paramref name="Held"/> counts partitions past their edge that the routed stamp GC gate kept, <paramref name="Forced"/> the
    /// ones expired although the gate was closed, <paramref name="RetryLater"/> a DROP that hit its lock timeout, <paramref name="Unsettled"/> the partitions
    /// whose copy-forward still moved rows after <see cref="MaxCopyRuns"/> runs (kept, not in <paramref name="Held"/>).
    /// </summary>
    public readonly record struct ExpiryResult(int Dropped, int Held, int Forced, long CopiedRows, bool RetryLater, int Unsettled = 0);

    private static bool IsLockContention(Exception ex) =>
        ex is PostgresException pg && (pg.SqlState == PostgresErrorCodes.LockNotAvailable || pg.SqlState == PostgresErrorCodes.DeadlockDetected);

    private static string LockReason(Exception ex) =>
        ex is PostgresException { SqlState: PostgresErrorCodes.LockNotAvailable } ? "lock timeout" : "deadlock";

    private static async Task<long> ExecAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string sql, int timeoutSeconds, CancellationToken cancellationToken, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = timeoutSeconds };
        foreach (var parameter in parameters)
        {
            command.Parameters.Add(parameter);
        }

        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static NpgsqlParameter DateParameter(DateOnly value) =>
        new() { NpgsqlDbType = NpgsqlDbType.Date, Value = value };

    private static async Task<bool> ParentExistsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL;", connection)
        {
            CommandTimeout = QueryStoreIntervalPartitions.ShortTimeoutSeconds,
        };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = ParentTable });
        return (bool)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
    }

    /// <summary>
    /// The days DEFAULT holds rows for, oldest first, at most <paramref name="limit"/>; with a <paramref name="window"/>, only the days from
    /// its first through its last day (both inclusive).
    /// </summary>
    private static async Task<IReadOnlyList<DateOnly>> ReadDefaultDaysAsync(
        NpgsqlConnection connection, int limit, (DateOnly From, DateOnly To)? window, CancellationToken cancellationToken)
    {
        var days = new List<DateOnly>();
        var filter = window is null ? string.Empty : "WHERE day >= $1 AND day <= $2 ";
        await using var command = new NpgsqlCommand(
            $"SELECT DISTINCT day FROM collect.{DefaultPartitionName} {filter}ORDER BY day LIMIT {limit.ToString(CultureInfo.InvariantCulture)};", connection)
        {
            CommandTimeout = QueryStoreIntervalPartitions.DrainTimeoutSeconds,
        };
        if (window is { } bounds)
        {
            command.Parameters.Add(DateParameter(bounds.From));
            command.Parameters.Add(DateParameter(bounds.To));
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            days.Add(reader.GetFieldValue<DateOnly>(0));
        }

        return days;
    }

    /// <summary>Whether DEFAULT holds a row (false when the store has no DEFAULT partition).</summary>
    public static async Task<bool> DefaultHoldsRowsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var exists = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL;", connection)
        {
            CommandTimeout = QueryStoreIntervalPartitions.ShortTimeoutSeconds,
        };
        exists.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = "collect." + DefaultPartitionName });
        if (!(bool)(await exists.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!)
        {
            return false;
        }

        await using var rows = new NpgsqlCommand($"SELECT EXISTS (SELECT 1 FROM collect.{DefaultPartitionName});", connection)
        {
            CommandTimeout = QueryStoreIntervalPartitions.ShortTimeoutSeconds,
        };
        return (bool)(await rows.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
    }

    /// <summary>
    /// The hourly convergence step: <see cref="CreateAheadAsync"/>, then a read of whether DEFAULT still holds rows. A failure is returned, not thrown, after
    /// the DEFAULT read ran, so the caller reports the reading and then throws. The result still carries the days the walk created.
    /// </summary>
    public static async Task<CreateAheadResult> RunCreateAheadAsync(
        NpgsqlConnection connection, DateTime utcNow, ILogger logger, CancellationToken cancellationToken)
    {
        QueryStoreIntervalPartitions.StepResult step;
        Exception? failure = null;
        try
        {
            var walk = await CreateAheadAsync(connection, utcNow, logger, cancellationToken).ConfigureAwait(false);
            step = walk.Step;
            failure = walk.Failure;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            failure = ex;
            step = new QueryStoreIntervalPartitions.StepResult(QueryStoreIntervalPartitions.StepOutcome.NotReady, ex.Message);
            logger.LogWarning(ex, "Plan content partitions: the create-ahead step failed; the next pass retries.");
        }

        bool? holds = null;
        try
        {
            holds = await DefaultHoldsRowsAsync(connection, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            failure ??= ex;
        }

        return new CreateAheadResult(step, holds, failure);
    }

    /// <summary>
    /// Creates every missing day partition from today less <see cref="RungDaysBack"/> through today plus <see cref="RungDaysAhead"/> (UTC), each in its own
    /// transaction under a 5 s <c>lock_timeout</c>. A 55P03 or deadlock leaves the rest for the next pass.
    /// PostgreSQL refuses to create or attach a partition while DEFAULT holds rows in its range, so a day DEFAULT holds rows for is built as a standalone
    /// table, DEFAULT's rows for that day are moved into it and it is attached, all in one transaction (#11516).
    ///
    /// <para><b>The walk.</b> The rung days come first, oldest first, then other days DEFAULT holds rows for (a backdated collection timestamp can land in
    /// any day), at most <see cref="DrainDaysPerPass"/> a pass. A rung day DEFAULT holds rows for is read apart from that cap and always takes the drain
    /// path, because the plain CREATE fails with 23514. A failure that is not lock contention is logged and the walk goes on, so one drain day that cannot
    /// move never keeps the days ahead from being created. A lock timeout or deadlock ends the walk with <c>RetryLater</c>.</para>
    ///
    /// <para><b>A row that arrives after the scan (#11554).</b> A writer can commit a row into DEFAULT between the scan and the plain CREATE, which then fails
    /// with 23514. The day is built again in the same pass through the move path. <paramref name="afterDefaultScan"/> is a test seam that runs after the scan.</para>
    /// </summary>
    public static async Task<CreateAheadWalk> CreateAheadAsync(
        NpgsqlConnection connection, DateTime utcNow, ILogger logger, CancellationToken cancellationToken, Func<Task>? afterDefaultScan = null)
    {
        if (!await ParentExistsAsync(connection, cancellationToken).ConfigureAwait(false))
        {
            return new CreateAheadWalk(
                new QueryStoreIntervalPartitions.StepResult(QueryStoreIntervalPartitions.StepOutcome.NotReady, $"{ParentTable} does not exist yet"), null);
        }

        var partitions = await QueryStoreIntervalPartitions.ReadPartitionsAsync(connection, Table, cancellationToken).ConfigureAwait(false);
        var hasDefault = partitions.Any(p => p.IsDefault);
        var existing = new HashSet<string>(partitions.Where(p => !p.IsDefault).Select(p => p.Name), StringComparer.Ordinal);

        var today = DateOnly.FromDateTime(utcNow);
        var rungDays = new List<DateOnly>();
        for (var offset = -RungDaysBack; offset <= RungDaysAhead; offset++)
        {
            rungDays.Add(today.AddDays(offset));
        }

        var drainDays = new HashSet<DateOnly>();
        if (hasDefault)
        {
            drainDays.UnionWith(await ReadDefaultDaysAsync(connection, DrainDaysPerPass, null, cancellationToken).ConfigureAwait(false));
            drainDays.UnionWith(
                await ReadDefaultDaysAsync(connection, rungDays.Count, (rungDays[0], rungDays[^1]), cancellationToken).ConfigureAwait(false));
        }

        var walk = new List<DateOnly>(rungDays);
        walk.AddRange(drainDays.Where(day => !rungDays.Contains(day)).OrderBy(day => day));
        if (afterDefaultScan is not null)
        {
            await afterDefaultScan().ConfigureAwait(false);
        }

        var created = 0;
        var failed = 0;
        var drained = 0L;
        Exception? firstFailure = null;
        foreach (var day in walk)
        {
            var name = "collect." + PartitionName(day);
            if (existing.Contains(name))
            {
                continue;
            }

            try
            {
                var moveDay = drainDays.Contains(day);
                try
                {
                    drained += await CreateDayAsync(connection, day, moveDay, cancellationToken).ConfigureAwait(false);
                }
                catch (PostgresException ex) when (!moveDay && ex.SqlState == PostgresErrorCodes.CheckViolation)
                {
                    /* A row for this day reached DEFAULT after the scan (#11554): the CREATE rolled back, so build the day again as a move. */
                    moveDay = true;
                    drained += await CreateDayAsync(connection, day, true, cancellationToken).ConfigureAwait(false);
                }

                created++;
                if (moveDay)
                {
                    logger.LogWarning(
                        "Plan content partitions: moved the rows of {Day:yyyy-MM-dd} out of DEFAULT into {Partition}. "
                        + "Rows reach DEFAULT when a collection timestamp falls on a day with no partition (a clock far from the store's, or a stalled create-ahead step).",
                        day, name);
                }
            }
            catch (PostgresException ex) when (IsLockContention(ex))
            {
                logger.LogWarning(
                    "Plan content partitions: creating {Partition} hit a {Reason} and rolled back; the next pass retries.", name, LockReason(ex));
                return new CreateAheadWalk(
                    new QueryStoreIntervalPartitions.StepResult(QueryStoreIntervalPartitions.StepOutcome.RetryLater, LockReason(ex), created), firstFailure);
            }
            catch (Exception ex) when (ex is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
            {
                firstFailure ??= ex;
                failed++;
                logger.LogWarning(
                    ex, "Plan content partitions: creating {Partition} failed and rolled back; the walk goes on with the next day and the next pass retries it.", name);
                if (connection.State != System.Data.ConnectionState.Open)
                {
                    break;
                }
            }
        }

        if (created > 0)
        {
            var detail = $"created {created} day partition(s), moved {drained} row(s) out of DEFAULT";
            if (failed > 0)
            {
                detail += $"; {failed} day(s) failed";
            }

            return new CreateAheadWalk(
                new QueryStoreIntervalPartitions.StepResult(QueryStoreIntervalPartitions.StepOutcome.Done, detail, created), firstFailure);
        }

        return firstFailure is null
            ? new CreateAheadWalk(
                new QueryStoreIntervalPartitions.StepResult(QueryStoreIntervalPartitions.StepOutcome.NothingToDo, "the days ahead already exist", 0), null)
            : new CreateAheadWalk(
                new QueryStoreIntervalPartitions.StepResult(QueryStoreIntervalPartitions.StepOutcome.NotReady, firstFailure.Message), firstFailure);
    }

    private static async Task<long> CreateDayAsync(NpgsqlConnection connection, DateOnly day, bool drain, CancellationToken cancellationToken)
    {
        var timeout = QueryStoreIntervalPartitions.ShortTimeoutSeconds;
        var from = day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        var to = day.AddDays(1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        var name = "collect." + PartitionName(day);
        long moved = 0;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await ExecAsync(connection, transaction, $"SET LOCAL lock_timeout = '{QueryStoreIntervalPartitions.LockTimeoutSeconds}s';", timeout, cancellationToken).ConfigureAwait(false);
        if (!drain)
        {
            await ExecAsync(connection, transaction, CreateDaySql(day), timeout, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await ExecAsync(
                connection, transaction, $"CREATE TABLE {name} (LIKE {ParentTable} INCLUDING DEFAULTS) WITH ({PartitionOptions});", timeout, cancellationToken)
                .ConfigureAwait(false);
            await ExecAsync(
                connection, transaction, $"LOCK TABLE collect.{DefaultPartitionName} IN ACCESS EXCLUSIVE MODE;", timeout, cancellationToken).ConfigureAwait(false);
            /* DEFAULT holds one row per (digest, day) (the parent's unique index covers it) and the new table starts empty, so the move cannot
               insert a second row for a digest and day, and the attach builds the table's unique index over rows that are already unique. */
            moved = await ExecAsync(
                connection,
                transaction,
                $"WITH moved AS (DELETE FROM collect.{DefaultPartitionName} WHERE day = '{from}'::date RETURNING *) INSERT INTO {name} SELECT * FROM moved;",
                QueryStoreIntervalPartitions.DrainTimeoutSeconds,
                cancellationToken).ConfigureAwait(false);
            await ExecAsync(
                connection,
                transaction,
                $"ALTER TABLE {ParentTable} ATTACH PARTITION {name} FOR VALUES FROM ('{from}') TO ('{to}');",
                timeout,
                cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return moved;
    }

    /// <summary>The newest instant a partition may end at and still be expired: <c>utcNow</c> less <c>plan_content_retention_days</c> + 1 + <see cref="GraceDays"/>.</summary>
    public static DateTime ExpiryEdge(DateTime utcNow, int retentionDays) =>
        DateTime.SpecifyKind(utcNow, DateTimeKind.Unspecified).AddDays(-(retentionDays + 1 + GraceDays));

    /// <summary>
    /// The copy-forward of one expired day (one statement, one transaction): every content row of <paramref name="source"/> whose digest's stamp still routes to
    /// <paramref name="day"/> is inserted into <paramref name="target"/>'s day and its stamp re-routed. No staleness filter, so a stamp the GC has not reached never
    /// routes to a partition about to be dropped. Content the target day already holds is not inserted again (<c>ON CONFLICT (digest, day) DO NOTHING</c>) and the
    /// stamp routes to the row there. Returns the stamps re-routed.
    /// </summary>
    internal static async Task<long> CopyForwardAsync(
        NpgsqlConnection connection, string source, DateOnly day, DateOnly target, CancellationToken cancellationToken)
    {
        var sql =
            $"WITH moved AS (\n" +
            $"    INSERT INTO {ParentTable} (digest, query_plan_xml, query_plan_gz, day)\n" +
            $"    SELECT p.digest, p.query_plan_xml, p.query_plan_gz, $2\n" +
            $"    FROM {source} AS p\n" +
            $"    JOIN collect.query_plan_dim_seen AS s ON s.digest = p.digest AND s.{ContentDayColumn} = $1\n" +
            $"    ORDER BY p.digest\n" +
            $"    ON CONFLICT (digest, day) DO NOTHING\n" +
            $"    RETURNING digest),\n" +
            $"held AS (\n" +
            $"    SELECT p.digest\n" +
            $"    FROM {source} AS p\n" +
            $"    JOIN collect.query_plan_dim_seen AS s ON s.digest = p.digest AND s.{ContentDayColumn} = $1\n" +
            $"    WHERE EXISTS (SELECT 1 FROM {ParentTable} AS t WHERE t.digest = p.digest AND t.day = $2)),\n" +
            $"rerouted AS (\n" +
            $"    UPDATE collect.query_plan_dim_seen AS s SET {ContentDayColumn} = $2\n" +
            $"    FROM (SELECT digest FROM moved UNION SELECT digest FROM held) AS m\n" +
            $"    WHERE s.digest = m.digest AND s.{ContentDayColumn} = $1\n" +
            $"    RETURNING 1)\n" +
            $"SELECT count(*) FROM rerouted;";
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = QueryStoreIntervalPartitions.DrainTimeoutSeconds };
        command.Parameters.Add(DateParameter(day));
        command.Parameters.Add(DateParameter(target));
        var rows = Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return rows;
    }

    /// <summary>
    /// The gated expiry. Every attached day partition (never DEFAULT) whose upper bound is at or before <see cref="ExpiryEdge"/>, oldest first, is copied
    /// forward to today's day (<see cref="CopyForwardAsync"/>, repeated until a run moves 0 rows), then dropped in its own transaction under
    /// <c>SET LOCAL lock_timeout</c> (<paramref name="dropLockTimeout"/>). A lock timeout (55P03) or deadlock stops the pass with <c>RetryLater</c>, so
    /// <see cref="ExpiryResult.Held"/> counts only the partitions walked before it. A partition that still moves rows after <see cref="MaxCopyRuns"/> runs is
    /// kept and counted in <see cref="ExpiryResult.Unsettled"/>, not in <see cref="ExpiryResult.Held"/>.
    ///
    /// <para><b>The gate.</b> When the routed stamp GC did not finish this pass (<paramref name="routedGcFinished"/> false) every partition is kept and
    /// counted in <see cref="ExpiryResult.Held"/>. A partition <see cref="HeldPassOverrideDays"/> or more days behind the edge expires anyway: the edge moves one
    /// day a day, so it was held at least two daily passes, and the count survives a service restart where an in-memory count would not.</para>
    ///
    /// <para><b>Why the DROP is safe.</b> A stamp's <c>content_day</c> is only written as the insert's own day or a copy-forward's target, never an earlier
    /// day, so once a run re-routes every stamp and a second run moves 0 rows, nothing routes to the day. <paramref name="beforeDrop"/> is a test seam.</para>
    /// </summary>
    public static async Task<ExpiryResult> ExpireAsync(
        NpgsqlConnection connection,
        DateTime utcNow,
        int retentionDays,
        bool routedGcFinished,
        ILogger? logger,
        CancellationToken cancellationToken,
        TimeSpan? dropLockTimeout = null,
        Func<DateOnly, Task>? beforeDrop = null)
    {
        if (!await ParentExistsAsync(connection, cancellationToken).ConfigureAwait(false))
        {
            return default;
        }

        var edge = ExpiryEdge(utcNow, retentionDays);
        var forcedEdge = edge.AddDays(-HeldPassOverrideDays);
        var today = DateOnly.FromDateTime(utcNow);
        var lockMs = Math.Max(1, (int)(dropLockTimeout ?? DefaultDropLockTimeout).TotalMilliseconds);
        var partitions = await QueryStoreIntervalPartitions.ReadPartitionsAsync(connection, Table, cancellationToken).ConfigureAwait(false);
        var expired = partitions
            .Where(p => !p.IsDefault && !p.UpperUnbounded && p.Lower is not null && p.Upper is { } upper && upper <= edge)
            .OrderBy(p => p.Upper)
            .ToList();

        var dropped = 0;
        var held = 0;
        var unsettled = 0;
        var forced = 0;
        long copied = 0;
        foreach (var partition in expired)
        {
            var isForced = partition.Upper!.Value <= forcedEdge;
            if (!routedGcFinished && !isForced)
            {
                held++;
                continue;
            }

            var day = DateOnly.FromDateTime(partition.Lower!.Value);
            var settled = false;
            long partitionCopied = 0;
            for (var run = 0; run < MaxCopyRuns; run++)
            {
                var rows = await CopyForwardAsync(connection, partition.Name, day, today, cancellationToken).ConfigureAwait(false);
                copied += rows;
                partitionCopied += rows;
                if (rows == 0)
                {
                    settled = true;
                    break;
                }
            }

            /* Rows still moving after MaxCopyRuns runs keep the partition for the next pass. That is not the routed GC gate, so it is
               counted apart from Held (the alert that reads Held names the GC). */
            if (!settled)
            {
                unsettled++;
                logger?.LogWarning(
                    "Plan content partitions: {Partition} still moved rows after {Runs} copy-forward runs ({Rows} row(s) this pass); it is kept and the next pass copies on.",
                    partition.Name, MaxCopyRuns, partitionCopied);
                continue;
            }

            if (beforeDrop is not null)
            {
                await beforeDrop(day).ConfigureAwait(false);
            }

            try
            {
                await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                await ExecAsync(
                    connection, transaction, $"SET LOCAL lock_timeout = '{lockMs.ToString(CultureInfo.InvariantCulture)}ms';",
                    QueryStoreIntervalPartitions.ShortTimeoutSeconds, cancellationToken).ConfigureAwait(false);
                await ExecAsync(
                    connection, transaction, $"DROP TABLE IF EXISTS {partition.Name};", QueryStoreIntervalPartitions.ShortTimeoutSeconds, cancellationToken)
                    .ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                dropped++;
                if (!routedGcFinished)
                {
                    forced++;
                }

                logger?.LogInformation(
                    "Plan content partitions: dropped expired partition {Partition} (upper bound {Upper:O}) after copying forward {Rows} row(s).",
                    partition.Name, partition.Upper, partitionCopied);
            }
            catch (PostgresException ex) when (IsLockContention(ex))
            {
                logger?.LogInformation(
                    "Plan content partitions: dropping {Partition} hit a {Reason}; its rows are copied forward and the next pass retries.",
                    partition.Name, LockReason(ex));
                return new ExpiryResult(dropped, held, forced, copied, RetryLater: true, Unsettled: unsettled);
            }
        }

        return new ExpiryResult(dropped, held, forced, copied, RetryLater: false, Unsettled: unsettled);
    }

    /// <summary>The once-a-day rule for the dangling-stamp sweep, held in memory like the Query Store text prune's gate.</summary>
    public sealed class DanglingStampSweepGate
    {
        /// <summary>The least time between two sweeps.</summary>
        public static readonly TimeSpan Interval = TimeSpan.FromHours(24);

        private readonly Func<DateTime> _utcNow;
        private DateTime? _lastRanUtc;

        /// <summary>Creates a gate on <paramref name="utcNow"/> (the system clock when null).</summary>
        public DanglingStampSweepGate(Func<DateTime>? utcNow = null) => _utcNow = utcNow ?? (() => DateTime.UtcNow);

        /// <summary>True when no sweep has finished yet, the last one was <see cref="Interval"/> or more ago, or the clock stepped back past it.</summary>
        public bool IsDue() => _lastRanUtc is not { } last || _utcNow() < last || _utcNow() - last >= Interval;

        /// <summary>Records that a sweep finished now.</summary>
        public void MarkRan() => _lastRanUtc = _utcNow();
    }

    /// <summary>The gate the retention pass shares across its passes.</summary>
    public static readonly DanglingStampSweepGate SweepGate = new();

    /// <summary>
    /// The dangling-stamp sweep: deletes stamps with a non-NULL <c>content_day</c> whose day has no attached day partition and whose (digest, content_day)
    /// has no row in <c>collect.plan_content</c>, so the next sighting writes the content again. The re-check runs in the same DELETE through the parent
    /// (DEFAULT included) and only for a stamp whose day has no attached partition. Keyset batches of <paramref name="batchRows"/> by digest. Returns the
    /// stamps deleted.
    /// </summary>
    public static async Task<int> SweepDanglingStampsAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken, int batchRows = DanglingBatchRows)
    {
        if (!await ParentExistsAsync(connection, cancellationToken).ConfigureAwait(false))
        {
            return 0;
        }

        var partitions = await QueryStoreIntervalPartitions.ReadPartitionsAsync(connection, Table, cancellationToken).ConfigureAwait(false);
        var attached = partitions
            .Where(p => !p.IsDefault && p.Lower is not null)
            .Select(p => DateOnly.FromDateTime(p.Lower!.Value))
            .ToArray();
        var limit = batchRows.ToString(CultureInfo.InvariantCulture);
        var deleted = 0;
        byte[]? cursor = null;
        while (true)
        {
            var sql =
                $"WITH due AS MATERIALIZED (\n" +
                $"    SELECT s.digest FROM collect.query_plan_dim_seen AS s\n" +
                $"    WHERE s.{ContentDayColumn} IS NOT NULL\n" +
                $"    AND   s.{ContentDayColumn} <> ALL ($1::date[])\n" +
                (cursor is null ? string.Empty : $"    AND   s.digest > $2\n") +
                $"    AND   NOT EXISTS (SELECT 1 FROM {ParentTable} AS pc WHERE pc.digest = s.digest AND pc.day = s.{ContentDayColumn})\n" +
                $"    ORDER BY s.digest LIMIT {limit}),\n" +
                $"gone AS (DELETE FROM collect.query_plan_dim_seen AS s USING due WHERE s.digest = due.digest RETURNING 1)\n" +
                $"SELECT (SELECT count(*) FROM gone), (SELECT d.digest FROM due AS d ORDER BY d.digest DESC LIMIT 1);";
            await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = QueryStoreIntervalPartitions.DrainTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Date, Value = attached });
            if (cursor is not null)
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = cursor });
            }

            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            var rows = Convert.ToInt32(reader.GetInt64(0), CultureInfo.InvariantCulture);
            var last = reader.IsDBNull(1) ? null : reader.GetFieldValue<byte[]>(1);
            deleted += rows;
            if (rows < batchRows || last is null)
            {
                break;
            }

            cursor = last;
        }

        if (deleted > 0)
        {
            logger?.LogWarning(
                "Plan content partitions: deleted {Stamps} stamp(s) that routed to a day with no partition and no content row; the next sighting of each writes its content again.",
                deleted);
        }

        return deleted;
    }
}

/// <summary>
/// What the plan content lifecycle steps last saw, for the self-alerts (#11516). The create-ahead step and the retention pass write here and the hourly
/// store self-metrics tick reads. DEFAULT and the held count are standing readings, the sweep's deleted count is an event taken once.
/// </summary>
public static class PlanContentLifecycleReadings
{
    private static int _defaultHoldsRows = -1;
    private static int _expiryHeld = -1;
    private static int _danglingDeleted = -1;

    /// <summary>Records whether DEFAULT held rows after the create-ahead step.</summary>
    public static void NoteDefaultHoldsRows(bool holds) => Volatile.Write(ref _defaultHoldsRows, holds ? 1 : 0);

    /// <summary>Records how many partitions the expiry gate held past their edge this pass.</summary>
    public static void NoteExpiryHeld(int held) => Volatile.Write(ref _expiryHeld, held);

    /// <summary>Records how many dangling stamps a sweep deleted.</summary>
    public static void NoteDanglingDeleted(int deleted)
    {
        /* #12628: a count nobody has been told about yet is added to, not overwritten by the next sweep. */
        int current;
        do
        {
            current = Volatile.Read(ref _danglingDeleted);
        }
        while (Interlocked.CompareExchange(ref _danglingDeleted, current > 0 ? current + deleted : deleted, current) != current);
    }

    /// <summary>Whether DEFAULT held rows after the last create-ahead step; null before one ran.</summary>
    public static bool? DefaultHoldsRows => Volatile.Read(ref _defaultHoldsRows) switch { 0 => false, 1 => true, _ => null };

    /// <summary>The partitions the last expiry pass held; null before one ran.</summary>
    public static int? ExpiryHeld => Volatile.Read(ref _expiryHeld) is var held and >= 0 ? held : null;

    /// <summary>The stamps the last sweep deleted, once; null when no sweep ran since the last take.</summary>
    public static int? DanglingDeleted => Volatile.Read(ref _danglingDeleted) is var deleted and >= 0 ? deleted : null;

    /// <summary>#12628: uses up <paramref name="announced"/> stamps of the count, once their alert got out.</summary>
    public static void ConsumeDanglingDeleted(int announced)
    {
        int current;
        do
        {
            current = Volatile.Read(ref _danglingDeleted);
            if (current < announced)
            {
                return;
            }
        }
        while (Interlocked.CompareExchange(ref _danglingDeleted, current == announced ? -1 : current - announced, current) != current);
    }

    /// <summary>Forgets every reading (tests).</summary>
    public static void Reset()
    {
        Volatile.Write(ref _defaultHoldsRows, -1);
        Volatile.Write(ref _expiryHeld, -1);
        Volatile.Write(ref _danglingDeleted, -1);
    }
}
