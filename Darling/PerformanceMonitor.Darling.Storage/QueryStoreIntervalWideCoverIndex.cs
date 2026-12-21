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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The covering index on the CLOSED day leaves of <c>collect.query_store_interval_wide</c> (#8549), built by the hourly
/// convergence pass (<see cref="QueryStoreIntervalPartitions.RunMaintenancePassAsync(NpgsqlConnection, DateTime, ILogger, CancellationToken)"/>).
///
/// <para><b>Why.</b> A 30-day Query Store read of one server's rows shares each leaf's pages with every other server. With only the
/// plain <c>(server_id, first_execution_time)</c> index it reads about 37,000 blocks a day (15.3 s cold). INCLUDEing the columns the
/// reads need (<see cref="IncludeColumns"/>) allows an index-only scan with 37 times fewer blocks.</para>
///
/// <para><b>Closed leaves only.</b> <c>execution_count</c>, <c>avg_duration_us</c> and <c>collection_time</c> are set by the upsert
/// (<see cref="QueryStoreIntervalWide.UpsertSql"/>). An index holding a column an UPDATE sets makes that update non-HOT (#4250, #4605):
/// 0 of 1,500 updates were HOT with the covering index. The upsert updates a row only through <c>ON CONFLICT</c> on the identity,
/// which holds <c>first_execution_time</c>, so a row never leaves its day leaf. It re-reads an interval only while its <c>end_time</c> is
/// past the cutoff, which <see cref="WatermarkPolicy.ClampCatchup"/> holds within <see cref="WatermarkPolicy.MaxCatchup"/> and a replica
/// look-back moves back by at most <see cref="PerformanceMonitor.Collectors.QueryStoreReplicaRouting.MaxLookBack"/> (#11207).</para>
///
/// <para><b>When a leaf closes.</b> Once the clock is <see cref="EarlyCloseReach"/> past its upper bound
/// (<see cref="IsClosed(QueryStoreIntervalPartitions.PartitionInfo, DateTime, TimeSpan)"/>): the longest interval, plus
/// <see cref="WatermarkPolicy.MaxCatchup"/>, plus <see cref="PerformanceMonitor.Collectors.QueryStoreReplicaRouting.MaxLookBack"/>, plus
/// <see cref="QueryStoreIntervalWide.MaxBelowFloorCadence"/> of slack (the terms of <see cref="QueryStoreIntervalWide.EdgeMarginFor"/>).
/// The slack covers skew between the store's clock and the monitored server's. An update on a covered leaf is not HOT (about 7.8 times
/// slower). The longest interval is read once a pass (<see cref="ResolveLongestIntervalAsync"/>). Where it is unknown the term is a day
/// (<see cref="QueryStoreIntervalWide.IntervalSpanMargin"/>) and the reach is <see cref="UpsertReach"/>. It keeps its own copy of the
/// trust tests of <see cref="QueryStoreIntervalWide.ResolveEdgeMarginAsync"/> because this answers for the whole store in one statement.
/// A catch-up or backfill INSERT writes an entry to every index either way, so it is not a HOT question.</para>
///
/// <para><b>And vacuumed.</b> An index-only scan visits the heap for each page not all-visible. Autovacuum's insert trigger waits for
/// about 20 percent new rows, so a leaf closes with up to a fifth of its pages not all-visible. The step runs <c>VACUUM (SKIP_LOCKED)</c>
/// (<see cref="VacuumAsync"/>) on a closed leaf with rows inserted since its last vacuum.</para>
///
/// <para><b>Hourly pass.</b> <see cref="EnsureAsync"/> builds <c>CREATE INDEX CONCURRENTLY IF NOT EXISTS</c> on ONE leaf at a time, newest
/// closed leaf first, at most <see cref="MaxLeavesPerPass"/> a pass, under a <c>lock_timeout</c> of <see cref="BuildLockTimeoutSeconds"/>.
/// Never on the parent (it clones onto hot leaves) and never on DEFAULT or the legacy table (<see cref="IsDayLeaf"/>). An INVALID leftover
/// is dropped and rebuilt on a later pass. The plain <c>(server_id, first_execution_time)</c> index stays for other reads.</para>
/// </summary>
public static class QueryStoreIntervalWideCoverIndex
{
    /// <summary>
    /// How far past a leaf's upper bound the clock must be before the upsert cannot update a row in it, whatever
    /// the interval length (#8549): <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>. It is <see cref="EarlyCloseReach"/> when the
    /// longest interval is unknown, and the longest reach that can answer.
    /// </summary>
    public static readonly TimeSpan UpsertReach = QueryStoreIntervalWide.PurgeEdgeMargin;

    /// <summary>
    /// How far past a leaf's upper bound the clock must be before the upsert cannot update a row in it, for a store whose
    /// longest Query Store interval is <paramref name="longestInterval"/> (#10111): <see cref="QueryStoreIntervalWide.EdgeMarginFor"/>.
    /// Null, zero, negative or a day or more takes a day (<see cref="QueryStoreIntervalWide.IntervalSpanMargin"/>), which gives
    /// <see cref="UpsertReach"/>.
    /// </summary>
    public static TimeSpan EarlyCloseReach(TimeSpan? longestInterval) =>
        QueryStoreIntervalWide.EdgeMarginFor(
            longestInterval is { } span && span > TimeSpan.Zero && span < QueryStoreIntervalWide.IntervalSpanMargin
                ? span
                : QueryStoreIntervalWide.IntervalSpanMargin);

    /// <summary>The most leaves one pass builds a covering index on (or drops an INVALID one from).</summary>
    public const int MaxLeavesPerPass = 3;

    /// <summary>The lock wait of the build, in seconds. A concurrent build waits for every older transaction in the database twice.</summary>
    public const int BuildLockTimeoutSeconds = 30;

    /// <summary>The command deadline of one leaf's build, in seconds; the pass's own budget cancels it sooner.</summary>
    public const int BuildTimeoutSeconds = 600;

    /// <summary>Deadline for the catalog read and the drop of an INVALID leftover, in seconds.</summary>
    public const int CatalogTimeoutSeconds = 60;

    /// <summary>The covering index's key columns.</summary>
    public const string KeyColumns = "server_id, first_execution_time";

    /// <summary>
    /// The columns the two 30-day Viewer reads need from the index: the grid ranking step and the slicer (#8549). The MCP top read
    /// aggregates many more columns, so it is not served.
    /// </summary>
    public const string IncludeColumns =
        "database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, collection_time, interval_start_time_utc, "
        + "execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads";

    private const string IndexPrefix = "ix_";

    private const string IndexSuffix = "_cover";

    /* Each partition directly under $1 with its bound text, and the state of its covering index (named $2 + leaf name + $3):
       NULL when it does not exist, else indisvalid. The last column is the rows inserted since the leaf was last vacuumed, by hand or by
   autovacuum (#8549: a closed leaf with some is one whose newest pages are not all-visible, see VacuumAsync). */
    internal const string StateSql = @"
SELECT format('%I.%I', n.nspname, c.relname),
       pg_get_expr(c.relpartbound, c.oid),
       (SELECT x.indisvalid FROM pg_index AS x WHERE x.indexrelid = to_regclass(format('%I.%I', n.nspname, $2 || c.relname || $3))),
       pg_stat_get_ins_since_vacuum(c.oid)
FROM pg_inherits AS ih
JOIN pg_class AS c ON c.oid = ih.inhrelid
JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE ih.inhparent = to_regclass($1)
ORDER BY c.relname DESC;";

    /// <summary>The covering index's name for a leaf (<c>collect.query_store_interval_wide_p20261101</c>), without its schema.</summary>
    public static string ShortIndexName(string leaf) => IndexPrefix + leaf[(leaf.IndexOf('.', StringComparison.Ordinal) + 1)..] + IndexSuffix;

    /// <summary>The covering index's schema-qualified name for a schema-qualified leaf.</summary>
    public static string IndexName(string leaf) => leaf[..(leaf.IndexOf('.', StringComparison.Ordinal) + 1)] + ShortIndexName(leaf);

    /// <summary>The build for one leaf. Idempotent; never run inside a transaction.</summary>
    public static string CreateSql(string leaf) =>
        $"CREATE INDEX CONCURRENTLY IF NOT EXISTS {ShortIndexName(leaf)} ON {leaf} ({KeyColumns}) INCLUDE ({IncludeColumns});";

    /// <summary>
    /// True for a day leaf: a bounded range partition (not DEFAULT, not the legacy table, whose lower bound is MINVALUE) one day wide.
    /// </summary>
    public static bool IsDayLeaf(QueryStoreIntervalPartitions.PartitionInfo partition) =>
        !partition.IsDefault
        && !partition.UpperUnbounded
        && partition.Lower is DateTime lower
        && partition.Upper is DateTime upper
        && upper - lower == TimeSpan.FromDays(1);

    /// <summary>
    /// True when the upsert cannot update a row of <paramref name="partition"/> at <paramref name="utcNow"/>, whatever the
    /// interval length: <see cref="IsClosed(QueryStoreIntervalPartitions.PartitionInfo, DateTime, TimeSpan)"/> at <see cref="UpsertReach"/>.
    /// </summary>
    public static bool IsClosed(QueryStoreIntervalPartitions.PartitionInfo partition, DateTime utcNow) =>
        IsClosed(partition, utcNow, UpsertReach);

    /// <summary>
    /// True when the upsert cannot update a row of <paramref name="partition"/> at <paramref name="utcNow"/>: it is a day leaf
    /// and <paramref name="utcNow"/> is <paramref name="reach"/> (<see cref="EarlyCloseReach"/>) or more past its upper bound.
    /// </summary>
    public static bool IsClosed(QueryStoreIntervalPartitions.PartitionInfo partition, DateTime utcNow, TimeSpan reach) =>
        IsDayLeaf(partition)
        && partition.Upper!.Value + reach <= DateTime.SpecifyKind(utcNow, DateTimeKind.Unspecified);

    /* The store's longest Query Store interval for EarlyCloseReach (#10111), read once a pass. $2 is the lower bound of the oldest leaf
       the early reach can close before UpsertReach does (a day boundary, so every leaf the skip scan reads lies wholly at or above it),
       and $1, two days below it, is the oldest capture_time read: a day of interval plus a day of capture cadence, as
       QueryStoreIntervalWide's LongestIntervalSpanSql reads. Columns: the largest positive interval_length_minutes captured since $1,
       so a length lowered in that time still counts; the oldest capture with one, which the caller requires to be a day or more below
       $2; whether a database that is not OFF reports no positive length on its latest capture (the collector writes 0 for NULL);
       whether a database with rows on those leaves has no capture since $1. Either flag makes the length unknown. The databases come
       from a skip scan of ux_query_store_interval_wide ((server_id, database_name, ...)) on those leaves: one index probe per
       database and leaf. */
    internal static readonly string LongestIntervalSql = $@"
WITH RECURSIVE wide_databases AS
(
    (
        SELECT w.server_id, w.database_name
        FROM {QueryStoreIntervalPartitions.Wide.Parent} AS w
        WHERE w.first_execution_time >= $2
        ORDER BY w.server_id, w.database_name
        LIMIT 1
    )
    UNION ALL
    SELECT n.server_id, n.database_name
    FROM wide_databases AS p
    CROSS JOIN LATERAL
    (
        SELECT w.server_id, w.database_name
        FROM {QueryStoreIntervalPartitions.Wide.Parent} AS w
        WHERE w.first_execution_time >= $2
        AND   (w.server_id, w.database_name) > (p.server_id, p.database_name)
        ORDER BY w.server_id, w.database_name
        LIMIT 1
    ) AS n
),
latest AS
(
    SELECT DISTINCT ON (h.server_id, h.database_name)
           h.server_id,
           h.database_name,
           h.interval_length_minutes,
           h.actual_state
    FROM collect.query_store_health AS h
    WHERE h.capture_time >= $1
    ORDER BY h.server_id, h.database_name, h.capture_time DESC
)
SELECT
    MAX(h.interval_length_minutes),
    MIN(h.capture_time),
    EXISTS
    (
        SELECT 1
        FROM latest AS l
        WHERE (l.interval_length_minutes IS NULL OR l.interval_length_minutes <= 0)
        AND   l.actual_state IS DISTINCT FROM 'OFF'
    ),
    EXISTS
    (
        SELECT 1
        FROM wide_databases AS d
        WHERE NOT EXISTS
        (
            SELECT 1
            FROM latest AS l
            WHERE l.server_id = d.server_id
            AND   l.database_name = d.database_name
        )
    )
FROM collect.query_store_health AS h
WHERE h.capture_time >= $1
AND   h.interval_length_minutes > 0;";

    /// <summary>
    /// The longest Query Store interval on the store at <paramref name="utcNow"/> (#10111), for <see cref="EarlyCloseReach"/>: the
    /// largest positive <c>interval_length_minutes</c> in <c>query_store_health</c> over the two days below the oldest closable leaf.
    /// Null (so the reach is <see cref="UpsertReach"/>) when no database reports one, the oldest such capture is under a day below that
    /// leaf, a database whose Query Store is not OFF reports none on its latest capture, or a database with rows on those leaves has no capture in range.
    /// </summary>
    internal static async Task<TimeSpan?> ResolveLongestIntervalAsync(NpgsqlConnection connection, DateTime utcNow, CancellationToken cancellationToken)
    {
        var oldestLeafLower = DateTime.SpecifyKind(utcNow, DateTimeKind.Unspecified).Subtract(UpsertReach).Date;
        await using var command = new NpgsqlCommand(LongestIntervalSql, connection) { CommandTimeout = CatalogTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = oldestLeafLower - 2 * QueryStoreIntervalWide.IntervalSpanMargin });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = oldestLeafLower });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
            || reader.IsDBNull(0) || reader.IsDBNull(1) || reader.GetBoolean(2) || reader.GetBoolean(3)
            || reader.GetDateTime(1) > oldestLeafLower - QueryStoreIntervalWide.IntervalSpanMargin)
        {
            return null;
        }

        return TimeSpan.FromMinutes(reader.GetInt64(0));
    }

    /// <summary>The leaf's state read from the catalog: its bound and its covering index (null: none, else whether it is valid).</summary>
    internal readonly record struct LeafState(QueryStoreIntervalPartitions.PartitionInfo Partition, bool? CoverValid, long InsertsSinceVacuum);

    internal static async Task<IReadOnlyList<LeafState>> ReadLeavesAsync(
        NpgsqlConnection connection, QueryStoreIntervalPartitions.IntervalTable table, CancellationToken cancellationToken)
    {
        var leaves = new List<LeafState>();
        await using var command = new NpgsqlCommand(StateSql, connection) { CommandTimeout = CatalogTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = table.Parent });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = IndexPrefix });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = IndexSuffix });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            if (!reader.IsDBNull(1)
                && QueryStoreIntervalPartitions.TryParsePartitionBound(
                    reader.GetString(1), out var isDefault, out var lower, out var upper, out var upperUnbounded))
            {
                var partition = new QueryStoreIntervalPartitions.PartitionInfo(reader.GetString(0), isDefault, lower, upper, upperUnbounded);
                leaves.Add(new LeafState(partition, reader.IsDBNull(2) ? null : reader.GetBoolean(2), reader.IsDBNull(3) ? 0 : reader.GetInt64(3)));
            }
        }

        return leaves;
    }

    /// <summary>
    /// The convergence step (#8549): a covering index on up to <see cref="MaxLeavesPerPass"/> closed day leaves that lack one, newest first,
    /// each then vacuumed when it has rows inserted since its last vacuum. Count is the leaves worked. Any other table, or a store with
    /// nothing to build, is <see cref="QueryStoreIntervalPartitions.StepOutcome.NothingToDo"/>. A failed longest-interval read logs one warning
    /// and closes leaves at <see cref="UpsertReach"/>. A lock timeout or deadlock ends the pass with
    /// <see cref="QueryStoreIntervalPartitions.StepOutcome.RetryLater"/>. A leaf dropped by retention between the read and its build is skipped.
    /// </summary>
    public static async Task<QueryStoreIntervalPartitions.StepResult> EnsureAsync(
        NpgsqlConnection connection, QueryStoreIntervalPartitions.IntervalTable table, DateTime utcNow, ILogger logger,
        CancellationToken cancellationToken)
    {
        if (!string.Equals(table.Name, QueryStoreIntervalPartitions.Wide.Name, StringComparison.Ordinal))
        {
            return new QueryStoreIntervalPartitions.StepResult(QueryStoreIntervalPartitions.StepOutcome.NothingToDo, "only the wide table has a covering index");
        }

        /* A failed length read (a missing table, a timeout) costs this pass the early close, not the covers the 26-hour rule closes. A
           connection the fault broke cannot read the catalog either, so that goes to the pass's catch, which reopens it. */
        TimeSpan reach;
        try
        {
            reach = EarlyCloseReach(await ResolveLongestIntervalAsync(connection, utcNow, cancellationToken).ConfigureAwait(false));
        }
        catch (NpgsqlException ex) when (!cancellationToken.IsCancellationRequested)
        {
            if (connection.State != System.Data.ConnectionState.Open)
            {
                throw;
            }

            logger.LogWarning(
                "Query Store interval table {Table}: reading the longest Query Store interval failed (SQLSTATE {SqlState}: {Message}); this pass closes day leaves at the 26-hour rule.",
                table.Parent, ex.SqlState ?? "none", ex.Message);
            reach = UpsertReach;
        }

        var work =(await ReadLeavesAsync(connection, table, cancellationToken).ConfigureAwait(false))
            .Where(leaf => IsClosed(leaf.Partition, utcNow, reach) && (leaf.CoverValid != true || leaf.InsertsSinceVacuum > 0))
            .Take(MaxLeavesPerPass)
            .ToList();
        if (work.Count == 0)
        {
            return new QueryStoreIntervalPartitions.StepResult(
                QueryStoreIntervalPartitions.StepOutcome.NothingToDo, "every closed day leaf has its covering index and is vacuumed");
        }

        var built = 0;
        var vacuumed = 0;
        var started = System.Diagnostics.Stopwatch.StartNew();
        foreach (var (partition, coverValid, insertsSinceVacuum) in work)
        {
            var leaf = partition.Name;
            var index = IndexName(leaf);
            try
            {
                if (coverValid == false)
                {
                    logger.LogWarning(
                        "Query Store interval table {Table}: covering index {Index} is INVALID (an interrupted build); dropping it, the next pass builds it again.",
                        table.Parent, index);
                    await SetLockTimeoutAsync(connection, cancellationToken).ConfigureAwait(false);
                    await using var drop = new NpgsqlCommand($"DROP INDEX CONCURRENTLY IF EXISTS {index};", connection) { CommandTimeout = CatalogTimeoutSeconds };
                    await drop.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    continue;
                }

                await SetLockTimeoutAsync(connection, cancellationToken).ConfigureAwait(false);
                if (coverValid != true)
                {
                    var leafStarted = System.Diagnostics.Stopwatch.StartNew();
                    await using var build = new NpgsqlCommand(CreateSql(leaf), connection) { CommandTimeout = BuildTimeoutSeconds };
                    await build.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    built++;
                    logger.LogInformation(
                        "Query Store interval table {Table}: built covering index {Index} on closed day leaf {Leaf} in {Seconds:F1}s.",
                        table.Parent, index, leaf, leafStarted.Elapsed.TotalSeconds);
                }

                if (insertsSinceVacuum > 0 && await VacuumAsync(connection, table, leaf, logger, cancellationToken).ConfigureAwait(false))
                {
                    vacuumed++;
                }
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
            {
                logger.LogInformation(
                    "Query Store interval table {Table}: leaf {Leaf} was dropped by retention before its covering index was built; skipping it.",
                    table.Parent, leaf);
            }
            catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.LockNotAvailable or PostgresErrorCodes.DeadlockDetected)
            {
                logger.LogInformation(
                    "Query Store interval table {Table}: building the covering index on {Leaf} hit a {Reason}; the next pass retries.",
                    table.Parent, leaf, ex.SqlState == PostgresErrorCodes.LockNotAvailable ? "lock timeout" : "deadlock");
                return new QueryStoreIntervalPartitions.StepResult(QueryStoreIntervalPartitions.StepOutcome.RetryLater, "lock contention", built);
            }
            finally
            {
                await ResetLockTimeoutAsync(connection, logger).ConfigureAwait(false);
            }
        }

        return built > 0 || vacuumed > 0
            ? new QueryStoreIntervalPartitions.StepResult(
                QueryStoreIntervalPartitions.StepOutcome.Done,
                string.Create(CultureInfo.InvariantCulture, $"built {built} covering index(es) and vacuumed {vacuumed} leaf(s) in {started.Elapsed.TotalSeconds:F1}s"),
                Math.Max(built, vacuumed))
            : new QueryStoreIntervalPartitions.StepResult(QueryStoreIntervalPartitions.StepOutcome.NothingToDo, "dropped an INVALID covering index or could not vacuum a leaf; the next pass tries again");
    }

    /// <summary>
    /// <c>VACUUM (SKIP_LOCKED)</c> of one closed leaf (#8549), under the caller's <c>lock_timeout</c>; true when it ran to the end.
    /// An index-only scan reads the heap for every page not all-visible, and autovacuum's insert trigger leaves up to the last fifth of a
    /// closed leaf unvacuumed (measured: 1,875 heap fetches and 1,455 blocks, against 0 and 301 once vacuumed).
    /// SKIP_LOCKED leaves a leaf an autovacuum is working on alone. A failure is logged and left for autovacuum.
    /// </summary>
    internal static async Task<bool> VacuumAsync(
        NpgsqlConnection connection, QueryStoreIntervalPartitions.IntervalTable table, string leaf, ILogger logger, CancellationToken cancellationToken)
    {
        try
        {
            var started = System.Diagnostics.Stopwatch.StartNew();
            await using var vacuum = new NpgsqlCommand($"VACUUM (SKIP_LOCKED) {leaf};", connection) { CommandTimeout = BuildTimeoutSeconds };
            await vacuum.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            logger.LogDebug(
                "Query Store interval table {Table}: vacuumed closed day leaf {Leaf} in {Seconds:F2}s so its covering index scans without the heap.",
                table.Parent, leaf, started.Elapsed.TotalSeconds);
            return true;
        }
        catch (NpgsqlException ex)
        {
            logger.LogInformation(
                "Query Store interval table {Table}: vacuuming closed day leaf {Leaf} failed ({Message}); autovacuum or the next pass does it.",
                table.Parent, leaf, ex.Message);
            return false;
        }
    }

    /* A concurrent build cannot run inside a transaction, so SET LOCAL is not available: the session setting is reset in a finally. */
    private static async Task SetLockTimeoutAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"SET lock_timeout = '{BuildLockTimeoutSeconds}s';", connection) { CommandTimeout = CatalogTimeoutSeconds };
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task ResetLockTimeoutAsync(NpgsqlConnection connection, ILogger logger)
    {
        if (connection.State != System.Data.ConnectionState.Open)
        {
            return;
        }

        try
        {
            await using var command = new NpgsqlCommand("RESET lock_timeout;", connection) { CommandTimeout = CatalogTimeoutSeconds };
            await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is NpgsqlException or InvalidOperationException)
        {
            logger.LogDebug("Resetting lock_timeout after a covering index build failed: {Message}", ex.Message);
        }
    }
}
