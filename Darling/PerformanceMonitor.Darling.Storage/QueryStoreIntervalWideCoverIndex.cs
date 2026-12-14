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
/// <para><b>Why.</b> A 30-day Query Store read (the Viewer's grid ranking step and its slicer) reads one server's rows of every
/// day leaf, and every server's rows share the leaf's pages. With only the plain <c>(server_id, first_execution_time)</c> index the
/// plan is a bitmap heap scan that reads nearly every heap block of every day: about 37,000 blocks a day on a field store,
/// 373,514 blocks and 15.3 s cold for the read. An index on the same two keys that also INCLUDEs the columns those two statements
/// read (<see cref="IncludeColumns"/>) lets the planner run an index-only scan: 37 times fewer blocks on a seeded store with the
/// visibility map set. No read names the index, so a leaf without it reads as it did before.</para>
///
/// <para><b>Why only closed leaves.</b> Three of the included columns (<c>execution_count</c>, <c>avg_duration_us</c>,
/// <c>collection_time</c>) are set by the collector's upsert (<see cref="QueryStoreIntervalWide.UpsertSql"/>). An index that holds
/// a column an UPDATE sets turns that update from heap-only (HOT) into a normal one, which writes a new entry into every index and
/// makes autovacuum clean them up (#4250, #4605): measured 0 of 1,500 updates HOT with the covering index and all 1,500 without it.
/// So the index may only sit where the upsert can no longer update a row.</para>
///
/// <para><b>Which leaves the upsert can reach.</b> It updates a row only through <c>ON CONFLICT</c> on the identity, which holds
/// <c>first_execution_time</c> and is never assigned, so a row never leaves its day leaf. The conflict updates a stored interval row
/// when a later collection of that same Query Store interval arrives (<c>(collection_time, execution_count)</c> newer), and the
/// collector re-reads an interval only while its <c>end_time</c> is past its cutoff, which <see cref="WatermarkPolicy.ClampCatchup"/>
/// holds within <see cref="WatermarkPolicy.MaxCatchup"/> of the collection, and which a replica look-back moves back by at most
/// <see cref="PerformanceMonitor.Collectors.QueryStoreReplicaRouting.MaxLookBack"/> more (#11207). <c>first_execution_time</c> lies inside the interval, so
/// a row of a leaf ending at U belongs to an interval that ends by U plus the interval length, and the last collection that can
/// update it comes before U + interval length + <see cref="WatermarkPolicy.MaxCatchup"/> + <see cref="PerformanceMonitor.Collectors.QueryStoreReplicaRouting.MaxLookBack"/>,
/// whatever the cadence.</para>
///
/// <para><b>When a leaf closes.</b> A leaf is closed once the clock is <see cref="EarlyCloseReach"/> past its upper bound
/// (<see cref="IsClosed(QueryStoreIntervalPartitions.PartitionInfo, DateTime, TimeSpan)"/>): the longest interval the store's
/// databases report, plus <see cref="WatermarkPolicy.MaxCatchup"/>, plus <see cref="PerformanceMonitor.Collectors.QueryStoreReplicaRouting.MaxLookBack"/>, plus
/// <see cref="QueryStoreIntervalWide.MaxBelowFloorCadence"/> of slack, the terms and constants of
/// <see cref="QueryStoreIntervalWide.EdgeMarginFor"/>, which bounds the same rows for the reads. The
/// slack stays because the comparison sets the store's clock against a leaf bound placed by the monitored server's clock, and an
/// update that does land on a covered leaf is not HOT (measured about 7.8 times slower, with an entry in every index). At 60-minute
/// intervals the reach is four hours ten minutes, so yesterday's leaf closes at 04:10 and today's leaf is always plain. The longest
/// interval is read once a pass (<see cref="ResolveLongestIntervalAsync"/>): the largest positive <c>interval_length_minutes</c>
/// any database reported in <c>query_store_health</c> over the two days below the oldest leaf the early reach can close, so a
/// length lowered in that time still counts. Where it is unknown the interval term is a day
/// (<see cref="QueryStoreIntervalWide.IntervalSpanMargin"/>), and the reach is <see cref="UpsertReach"/>, 27 hours 10 minutes: a leaf then
/// closes between 27 and 51 hours after its day began. The length is unknown when the read fails, and on the trust tests of
/// <see cref="QueryStoreIntervalWide.ResolveEdgeMarginAsync"/>, which bounds the same rows for the reads: no positive length, a
/// database with wide rows and no capture, captures that do not reach back a day, and a database that reports no length (here
/// its latest capture, and only when its Query Store is not OFF). That read is one statement per server; this one answers for
/// the whole store in one statement, so it keeps its own copy of the tests rather than one read per server. What can still
/// update a covered leaf, at the cost of that one update's HOT: clock skew past the slack, and an interval length raised after
/// the pass read it. No read result changes either way. A catch-up after an outage, and a backfill, insert old rows: an INSERT
/// writes a new entry into every index either way, so it is not a HOT question.</para>
///
/// <para><b>And vacuumed.</b> An index-only scan goes to the heap for every page the visibility map does not mark all-visible, and a
/// field leaf is never vacuumed by hand: autovacuum's insert trigger waits for about 20 percent new rows since its last run, so a
/// leaf closes with up to its last fifth of pages not all-visible, and nothing writes to it again to trigger another run. So the
/// step also runs <c>VACUUM (SKIP_LOCKED)</c> on a closed leaf that has rows inserted since its last vacuum
/// (<see cref="VacuumAsync"/>), right after the build or on a later pass when that failed or was skipped.</para>
///
/// <para><b>Built on the hourly pass, like the BRIN steps.</b> <see cref="EnsureAsync"/> reads the longest interval and then the
/// catalog (each partition's bound and whether its covering index exists and is valid), so a converged store pays those two reads
/// and nothing else.
/// Otherwise it builds <c>CREATE INDEX CONCURRENTLY IF NOT EXISTS</c> on ONE leaf at a time, newest closed leaf first (the oldest is
/// the next one retention drops), at most <see cref="MaxLeavesPerPass"/> a pass, under a <c>lock_timeout</c> of
/// <see cref="BuildLockTimeoutSeconds"/>. Never on the parent: a partitioned parent index is cloned onto every leaf, hot ones
/// included. Never on DEFAULT or the legacy table (<see cref="IsDayLeaf"/>). An INVALID index left by a build that failed or was
/// cancelled is dropped, and the leaf is built again on a later pass. A leaf dropped at retention takes its index with it. The plain
/// <c>(server_id, first_execution_time)</c> index stays: other reads and the second ranking pass still use it.</para>
/// </summary>
public static class QueryStoreIntervalWideCoverIndex
{
    /// <summary>
    /// How far past a leaf's upper bound the clock must be before the collector's upsert can no longer update a row in it, whatever
    /// the interval length (#8549): <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>, 27 hours 10 minutes. It is
    /// <see cref="EarlyCloseReach"/> when the longest interval is unknown, and the longest reach that can answer.
    /// </summary>
    public static readonly TimeSpan UpsertReach = QueryStoreIntervalWide.PurgeEdgeMargin;

    /// <summary>
    /// How far past a leaf's upper bound the clock must be before the upsert can no longer update a row in it, for a store whose
    /// longest Query Store interval is <paramref name="longestInterval"/> (#10111):
    /// <see cref="QueryStoreIntervalWide.EdgeMarginFor"/>, the interval plus <see cref="WatermarkPolicy.MaxCatchup"/> plus
    /// <see cref="PerformanceMonitor.Collectors.QueryStoreReplicaRouting.MaxLookBack"/> plus <see cref="QueryStoreIntervalWide.MaxBelowFloorCadence"/> of clock slack
    /// (see the class remarks). Null, zero or negative
    /// (unknown), or a day or more, takes a day (<see cref="QueryStoreIntervalWide.IntervalSpanMargin"/>), which gives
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
    /// The columns the two 30-day reads need from the index: the Viewer's grid ranking step (<c>keys</c>: the group key and the
    /// duration rank, plus the interval-start and collection-time window predicates) and its slicer (<c>query_id</c>, the bucket's
    /// <c>COALESCE(interval_start_time_utc, collection_time)</c>, <c>database_name</c>, <c>execution_count</c> and the five
    /// averages), as of #8549. The MCP top read ranks and aggregates in one pass over many more columns, so it is not served.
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
    /// True when the collector's upsert can no longer update a row of <paramref name="partition"/> at <paramref name="utcNow"/>,
    /// whatever the interval length: <see cref="IsClosed(QueryStoreIntervalPartitions.PartitionInfo, DateTime, TimeSpan)"/> at
    /// <see cref="UpsertReach"/>.
    /// </summary>
    public static bool IsClosed(QueryStoreIntervalPartitions.PartitionInfo partition, DateTime utcNow) =>
        IsClosed(partition, utcNow, UpsertReach);

    /// <summary>
    /// True when the collector's upsert can no longer update a row of <paramref name="partition"/> at <paramref name="utcNow"/>:
    /// it is a day leaf and <paramref name="utcNow"/> is <paramref name="reach"/> (<see cref="EarlyCloseReach"/>) or more past its
    /// upper bound.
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
    /// largest positive <c>interval_length_minutes</c> captured in <c>query_store_health</c> over the two days below the oldest leaf
    /// the early reach can close. Null (unknown, so the reach is <see cref="UpsertReach"/>) when no database reports a positive
    /// length, when the oldest capture with one is not a day or more below that leaf, when a database whose Query Store is not OFF
    /// reports none on its latest capture, or when a database with rows on the leaves at or above that leaf has no capture in range.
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
    /// The convergence step (#8549): for the wide table, a covering index on up to <see cref="MaxLeavesPerPass"/> closed day leaves
    /// that lack one, newest first, each then vacuumed when it has rows inserted since its last vacuum (a leaf that has its index and
/// still needs that is vacuumed alone). Count is the leaves worked. Any other table, and a store whose leaves all have theirs (or none is
    /// closed at <see cref="EarlyCloseReach"/>), is <see cref="QueryStoreIntervalPartitions.StepOutcome.NothingToDo"/> after the longest-interval and catalog reads. A
    /// failed longest-interval read on a connection still open is one warning, and the pass closes leaves at <see cref="UpsertReach"/>. A lock timeout or
    /// a deadlock ends the pass with <see cref="QueryStoreIntervalPartitions.StepOutcome.RetryLater"/> (not an error); the next pass
    /// drops the INVALID leftover and builds again. A leaf that retention dropped between the read and its build is skipped.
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
    /// An index-only scan reads the heap for every page the visibility map does not mark all-visible. A leaf is written all day, and
    /// autovacuum's insert trigger fires only after about 20 percent new rows since its last run, so a leaf closes with up to the last
    /// fifth of its pages not all-visible, and nothing writes to it again to trigger another run before retention drops it. Measured on
    /// a seeded store with autovacuum on at its defaults: 15 percent of a closed leaf's pages not all-visible, 1,875 heap fetches
    /// and 1,455 blocks for one server's read of the leaf, against 0 and 301 once vacuumed (about 0.1 s per leaf). SKIP_LOCKED leaves a
    /// leaf an autovacuum is working on alone instead of cancelling it (that run does the same job), and the next pass looks again.
    /// A failure is logged and left for autovacuum: a vacuum never fails the pass, and the index is already built.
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
