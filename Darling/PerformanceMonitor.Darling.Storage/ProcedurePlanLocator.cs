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
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The procedure plan locator (#10442, V335): one row per (server, sql_handle) naming the newest <c>collect.procedure_stats</c> row that
/// carries a plan, so the plan read by sql_handle is two key lookups (this table, then <c>query_plan_dim</c>) instead of a walk of every row
/// the store keeps for the server. <c>procedure_stats</c> has no index that leads with <c>sql_handle</c> (#4247, #4954), and a handle that
/// never carried a plan walked the whole server: 7.8 s cold on a lab store a twentieth of the field's size, against 2.5 ms here.
///
/// <para><b>Row meaning.</b> <c>collection_time</c> is when the plan was last seen (refreshed at least hourly while the plan is unchanged) and
/// <c>query_plan_digest</c> is its <c>query_plan_dim</c> key. A NULL digest means the plan is stored inline in <c>procedure_stats.query_plan_xml</c>
/// at that <c>collection_time</c> (rows written before #1767), and the read fetches that one row by <c>(server_id, collection_time)</c>.</para>
///
/// <para><b>Writes.</b> <see cref="TryWriteBatchAsync"/> runs one upsert per procedure_stats batch on the COPY's transaction, behind a savepoint:
/// a failure is logged and never fails the batch. It counts as lost after the batch's commit attempt (<see cref="CountLostWrite"/>), and the catch-up
/// the next hourly pass launches (<see cref="CatchUpAsync"/>) heals it. Until it has, the plan read walks procedure_stats. A handle is written only when its
/// digest changed or its stored time is over <see cref="Heartbeat"/> older than the batch, so a steady batch writes almost nothing. Newest wins
/// in every write order: the conflict arm updates only when the incoming <c>collection_time</c> is later than the stored one.</para>
///
/// <para><b>The mark.</b> <see cref="StateTable"/> holds one row. <c>high_water</c> is the instant up to which every procedure_stats row is known
/// to be in the locator; it is NULL until the first full catch-up has finished. <c>backfill_cursor</c> is the end of the last slice the full
/// catch-up finished, so a catch-up cut by its budget resumes there when the next hourly pass launches it again. Each start catches up the rows
/// from <c>high_water</c> less <see cref="CatchUpOverlap"/>, one chunk at a time, and moves the mark as each chunk commits
/// (<see cref="CatchUpAfterCollectorsStartAsync"/>, a background task the service launches once its collectors have started, so no collector
/// waits on it). That covers the rows an older build wrote after a rollback and any locator write that failed. The plan read uses the locator
/// only once this process's catch-up has walked every slice with no locator write lost since it started, and the mark is set
/// (<see cref="IsCaughtUpAsync"/>); until then it walks procedure_stats as before. The hourly pass moves the mark to one hour ago under the same
/// predicate (<see cref="NeedsCatchUp"/>, <see cref="AdvanceMarkAsync"/>), so a start catches up two to three hours of rows, and while the
/// predicate is true it launches the catch-up again.</para>
///
/// <para><b>A plain table, on both store kinds.</b> Not a collector and not a hypertable; it sits in the <c>collect</c> schema, so the blanket
/// SELECT and the owner's default privileges cover it. The only index is the key, which no update changes, so with fillfactor 80 an update is a
/// HOT update. Retention is <see cref="PrunePredicate"/>.</para>
/// </summary>
public static class ProcedurePlanLocator
{
    /// <summary>The store schema version of the rung that creates the two tables (V335).</summary>
    public const int RungVersion = 335;

    /// <summary>The locator table.</summary>
    public const string Table = "collect.procedure_plan_locator";

    /// <summary>The one-row state table holding the catch-up mark.</summary>
    public const string StateTable = "collect.procedure_plan_locator_state";

    /// <summary>How long an unchanged plan's row goes before a batch refreshes its time.</summary>
    public static readonly TimeSpan Heartbeat = TimeSpan.FromHours(1);

    /// <summary>How far before the mark each catch-up starts, for clock skew between the collector host and the mark.</summary>
    public static readonly TimeSpan CatchUpOverlap = TimeSpan.FromHours(1);

    /// <summary>The wall budget of one start's catch-up: PgTableTuning's per-statement setup budget.</summary>
    public const int CatchUpBudgetSeconds = 300;

    /// <summary>The savepoint the batch's locator write runs behind.</summary>
    internal const string SavepointName = "ppl_write";

    /// <summary>
    /// The two tables and the state row, as the V335 rung runs them. Idempotent; the locator is empty and the mark NULL when created. Editing
    /// this text edits a shipped rung: add a new rung instead.
    /// </summary>
    public const string CreateSql = """
CREATE TABLE IF NOT EXISTS collect.procedure_plan_locator
(
    server_id integer NOT NULL,
    sql_handle text NOT NULL,
    collection_time timestamp NOT NULL,
    query_plan_digest bytea,
    CONSTRAINT pk_procedure_plan_locator PRIMARY KEY (server_id, sql_handle)
) WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 1000);
CREATE TABLE IF NOT EXISTS collect.procedure_plan_locator_state
(
    id smallint NOT NULL DEFAULT 1 CONSTRAINT pk_procedure_plan_locator_state PRIMARY KEY CONSTRAINT ck_procedure_plan_locator_state_one CHECK (id = 1),
    high_water timestamp,
    backfill_cursor timestamp
);
INSERT INTO collect.procedure_plan_locator_state (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
""";

    /// <summary>
    /// The batch's write: <c>$1</c> the server id, <c>$2</c> the batch's <c>collection_time</c>. It reads the batch back by
    /// <c>(server_id, collection_time)</c> and takes each handle's plan row with the highest <c>collection_id</c>, digest or inline. The filter
    /// in the SELECT skips a handle whose stored digest is the same and whose stored time is within <see cref="Heartbeat"/> of the batch (a
    /// <c>WHERE</c> on <c>DO UPDATE</c> still locks and WAL-logs the row it skips). The conflict arm moves a row only forward in time.
    /// </summary>
    public const string UpsertSql = """
INSERT INTO collect.procedure_plan_locator AS l (server_id, sql_handle, collection_time, query_plan_digest)
SELECT b.server_id, b.sql_handle, b.collection_time, b.query_plan_digest
FROM
(
    SELECT DISTINCT ON (p.sql_handle) p.server_id, p.sql_handle, p.collection_time, p.query_plan_digest
    FROM collect.procedure_stats AS p
    WHERE p.server_id = $1::integer
    AND   p.collection_time = $2::timestamp
    AND   p.sql_handle IS NOT NULL
    AND   (p.query_plan_digest IS NOT NULL OR p.query_plan_xml IS NOT NULL)
    ORDER BY p.sql_handle, p.collection_id DESC
) AS b
WHERE NOT EXISTS
      (
          SELECT 1
          FROM collect.procedure_plan_locator AS s
          WHERE s.server_id = b.server_id
          AND   s.sql_handle = b.sql_handle
          AND   s.query_plan_digest IS NOT DISTINCT FROM b.query_plan_digest
          AND   s.collection_time >= b.collection_time - interval '1 hour'
          OFFSET 0
      )
ON CONFLICT (server_id, sql_handle) DO UPDATE SET
    collection_time = EXCLUDED.collection_time,
    query_plan_digest = EXCLUDED.query_plan_digest
WHERE EXCLUDED.collection_time > l.collection_time;
""";

    /// <summary>
    /// The read of one catch-up slice (#10482): <c>$1</c> and <c>$2</c> bound <c>collection_time</c> as <c>[$1, $2)</c>. Each (server, handle)'s
    /// newest plan row in the slice goes into a temporary table that the slice's commit drops. It reads only procedure_stats, so it holds no
    /// locator row lock however long it runs, and a collector's locator write never waits on it. <paramref name="withInline"/> adds the
    /// pre-#1767 inline rows; the full catch-up takes them, and an incremental one does not, because no build since #1767 writes an inline plan
    /// and the digest-only form can use <c>ix_procedure_stats_digest_floor</c>.
    /// </summary>
    public static string CatchUpSliceReadSql(bool withInline) => $"""
CREATE TEMP TABLE ppl_catchup_slice ON COMMIT DROP AS
SELECT DISTINCT ON (p.server_id, p.sql_handle) p.server_id, p.sql_handle, p.collection_time, p.query_plan_digest
FROM collect.procedure_stats AS p
WHERE p.collection_time >= $1::timestamp
AND   p.collection_time < $2::timestamp
AND   p.sql_handle IS NOT NULL
AND   {(withInline ? "(p.query_plan_digest IS NOT NULL OR p.query_plan_xml IS NOT NULL)" : "p.query_plan_digest IS NOT NULL")}
ORDER BY p.server_id, p.sql_handle, p.collection_time DESC, p.collection_id DESC
""";

    /// <summary>
    /// The write of one catch-up slice (#10482), the short statement after <see cref="CatchUpSliceReadSql"/> on the same transaction. It upserts
    /// the slice's rows, newest winning against the stored row, in key order as the collector's write takes its keys. A <c>WHERE</c> on
    /// <c>DO UPDATE</c> still locks the row it skips, so the filter in the SELECT leaves out, before any lock, a handle the write would not move
    /// and one <see cref="UpsertSql"/> would not move either: its stored time is at or after the slice's, or its stored digest is the same and
    /// its stored time is within <see cref="Heartbeat"/> of the slice's. The digest arm compares with <c>=</c>, so a NULL-digest inline row is
    /// skipped only by time: two different inline plans both carry a NULL digest. The conflict arm moves a row only forward in time.
    /// </summary>
    public const string CatchUpSliceWriteSql = """
INSERT INTO collect.procedure_plan_locator AS l (server_id, sql_handle, collection_time, query_plan_digest)
SELECT b.server_id, b.sql_handle, b.collection_time, b.query_plan_digest
FROM ppl_catchup_slice AS b
WHERE NOT EXISTS
      (
          SELECT 1
          FROM collect.procedure_plan_locator AS s
          WHERE s.server_id = b.server_id
          AND   s.sql_handle = b.sql_handle
          AND   (
                    s.collection_time >= b.collection_time
                 OR (s.query_plan_digest = b.query_plan_digest AND s.collection_time >= b.collection_time - interval '1 hour')
                )
          OFFSET 0
      )
ORDER BY b.server_id, b.sql_handle
ON CONFLICT (server_id, sql_handle) DO UPDATE SET
    collection_time = EXCLUDED.collection_time,
    query_plan_digest = EXCLUDED.query_plan_digest
WHERE EXCLUDED.collection_time > l.collection_time;
""";

    /// <summary>
    /// The extra predicate of the retention sweep's slice DELETE (<c>$1</c> the cutoff, <c>$2</c> the raw floor from
    /// <see cref="ProcedureStatsTotals.MeasureRawFloorAsync"/>): a row goes one hour after the oldest raw row passes it. A plan whose raw
    /// rows survive was refreshed within <see cref="Heartbeat"/> of its newest raw row, so it is at or after the floor less one hour and stays.
    /// </summary>
    public const string PrunePredicate = "collection_time < COALESCE($2::timestamp, $1) - interval '1 hour'";

    /// <summary>The read: the handle's row and its dimension content. <c>$1</c> server id, <c>$2</c> sql_handle.</summary>
    public static readonly string ReadSql = $"""
SELECT l.collection_time, l.query_plan_digest IS NULL, d.query_plan_xml, d.query_plan_gz
FROM collect.procedure_plan_locator AS l{PayloadDimensions.RoutedPlanContentLateral("ds", "l.query_plan_digest", "d")}
WHERE l.server_id = $1
AND   l.sql_handle = $2
""";

    /// <summary>
    /// The plan of the row a NULL-digest locator row names. <c>$1</c> server id, <c>$2</c> collection_time, <c>$3</c> sql_handle. It takes that
    /// collection's newest row for the handle that carries a plan, inline or through its <c>query_plan_dim</c> digest, the same row the locator's
    /// write chose, and answers its inline text, else the dimension's text or compressed content.
    /// </summary>
    public static readonly string InlinePlanSql = $"""
SELECT COALESCE(p.query_plan_xml, d.query_plan_xml), d.query_plan_gz
FROM collect.procedure_stats AS p{PayloadDimensions.RoutedPlanContentLateral("ds", "p.query_plan_digest", "d")}
WHERE p.server_id = $1
AND   p.collection_time = $2
AND   p.sql_handle = $3
AND   (COALESCE(p.query_plan_xml, d.query_plan_xml) IS NOT NULL OR d.query_plan_gz IS NOT NULL)
ORDER BY p.collection_id DESC
LIMIT 1
""";

    /// <summary>Whether the first full catch-up has finished: true once <c>high_water</c> is set.</summary>
    public const string IsCaughtUpSql = "SELECT high_water IS NOT NULL FROM collect.procedure_plan_locator_state WHERE id = 1";

    private const string ReadStateSql = "SELECT high_water, backfill_cursor FROM collect.procedure_plan_locator_state WHERE id = 1";

    private const string ChunksSql = """
SELECT range_start AT TIME ZONE 'UTC', range_end AT TIME ZONE 'UTC'
FROM timescaledb_information.chunks
WHERE hypertable_schema = 'collect'
AND   hypertable_name = 'procedure_stats'
AND   range_end AT TIME ZONE 'UTC' > $1::timestamp
ORDER BY range_start
""";

    private static long _lostWrites;

    private static long _caughtUpThisProcess;

    private static long _lostWritesHealed;

    private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<NpgsqlDataSource, object> s_caughtUp = new();

    private static readonly object s_found = new();

    /// <summary>
    /// Whether the plan read may use the locator: this process's catch-up has walked every slice since the last lost locator write
    /// (<see cref="NeedsCatchUp"/> is false), and the store's mark is set. The first part matters on every start after the first: rows an older
    /// build wrote after a rollback, or rows whose batch write failed, have no locator row until a catch-up walks them, and the mark is already
    /// set. The mark is remembered per data source once true, the way <see cref="ProcedureStatsNameIndex.IsPresentAsync"/> remembers its index:
    /// nothing sets it back to NULL. A store below V335 (no state table) or a probe that fails answers false, which is the walk.
    /// </summary>
    public static async ValueTask<bool> IsCaughtUpAsync(NpgsqlDataSource postgres, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        if (NeedsCatchUp)
        {
            return false;
        }

        if (s_caughtUp.TryGetValue(postgres, out _))
        {
            return true;
        }

        try
        {
            await using var command = postgres.CreateCommand(IsCaughtUpSql);
            command.CommandTimeout = timeoutSeconds;
            if (await command.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return false;
            }
        }
        catch (NpgsqlException) when (!cancellationToken.IsCancellationRequested)
        {
            return false;
        }

        s_caughtUp.TryAdd(postgres, s_found);
        return true;
    }

    /// <summary>Test seam: replaces <see cref="UpsertSql"/> for the batch write. Reset it in a finally.</summary>
    internal static string? UpsertSqlOverride { get; set; }

    /// <summary>How many batch writes failed in this process. One a catch-up has not yet healed is outstanding (<see cref="LostWriteOutstanding"/>).</summary>
    public static long LostWrites => Interlocked.Read(ref _lostWrites);

    /// <summary>
    /// Counts one lost locator write in <see cref="LostWrites"/>. The batch writer calls it after the commit attempt of the batch whose
    /// <see cref="TryWriteBatchAsync"/> returned -1, so a catch-up that starts before the commit, and cannot see the batch's rows, does not heal
    /// it. It counts whether the commit returns or throws: a commit that throws may still have committed, and one that really failed costs only
    /// one more catch-up walk.
    /// </summary>
    public static void CountLostWrite() => Interlocked.Increment(ref _lostWrites);

    /// <summary>
    /// Test seam: awaited inside <see cref="TryWriteBatchAsync"/> after a failed locator write has rolled back to its savepoint and before
    /// the caller commits, so a test can hold an open batch with a lost write. Reset it in a finally.
    /// </summary>
    internal static Func<CancellationToken, Task>? LostWriteHookForTests { get; set; }

    /// <summary>Test seam: clears <see cref="LostWrites"/> and the count a catch-up has healed.</summary>
    internal static void ResetLostWritesForTests()
    {
        Interlocked.Exchange(ref _lostWrites, 0);
        Interlocked.Exchange(ref _lostWritesHealed, 0);
    }

    /// <summary>
    /// Whether a locator write has failed since the start of the last catch-up that walked every slice. Such a catch-up started after the lost
    /// write, so its walk from the mark less <see cref="CatchUpOverlap"/> took the lost batch's rows; a write lost while a catch-up runs stays
    /// outstanding until the next one.
    /// </summary>
    public static bool LostWriteOutstanding => Interlocked.Read(ref _lostWrites) > Interlocked.Read(ref _lostWritesHealed);

    /// <summary>
    /// The one predicate the plan read, the hourly mark and the hourly relaunch share: true until this process's catch-up has walked every
    /// slice, and again while a lost locator write is outstanding. While it is true the read walks procedure_stats, the mark stays where it is,
    /// and the hourly pass launches the catch-up again.
    /// </summary>
    public static bool NeedsCatchUp => !CaughtUpThisProcess || LostWriteOutstanding;

    /// <summary>Test seam: the clock a catch-up or an hourly mark uses when its caller passes none, so a test can move time. Reset it in a finally.</summary>
    internal static TimeProvider? ClockForTests { get; set; }

    /// <summary>Test seam: clears <see cref="CaughtUpThisProcess"/>, as a fresh process starts.</summary>
    internal static void ResetCaughtUpForTests() => Interlocked.Exchange(ref _caughtUpThisProcess, 0);

    /// <summary>
    /// Test seam: awaited inside each catch-up's first slice, before its statement runs, so a test can hold a catch-up part way. Reset it in
    /// a finally.
    /// </summary>
    internal static Func<CancellationToken, Task>? SliceHookForTests { get; set; }

    /// <summary>
    /// Test seam: awaited inside each catch-up's first slice after its read and before its write, on the slice's open transaction, so a test
    /// can hold a slice whose read is done (#10482). Reset it in a finally.
    /// </summary>
    internal static Func<CancellationToken, Task>? SliceWriteHookForTests { get; set; }

    /// <summary>Test seam: the slice limit <see cref="CatchUpAfterCollectorsStartAsync"/> passes, so a test can cut the service's catch-up.</summary>
    internal static int? SliceLimitForTests { get; set; }

    /// <summary>Whether a catch-up has walked every slice in this process. Until one has, the hourly pass leaves the mark where it is.</summary>
    public static bool CaughtUpThisProcess => Interlocked.Read(ref _caughtUpThisProcess) == 1;

    /// <summary>
    /// The service's post-start catch-up: waits for <paramref name="collectorsStarted"/>, then runs <see cref="CatchUpAsync"/> on a connection of
    /// its own. The service launches it as a tracked background task once its collectors have started, the way the module map's refresh runs
    /// (#5578), so no collector waits on a walk of procedure_stats. A failure is logged and returns -1: the plan read keeps walking procedure_stats
    /// while <see cref="NeedsCatchUp"/> is true. A run its budget cuts, or one that failed, is launched again by the next hourly pass and resumes
    /// at the last committed slice. Cancellation (the service stopping) escapes to the caller, and a slice cut by it commits nothing. Returns the
    /// locator rows written.
    /// </summary>
    public static async Task<int> CatchUpAfterCollectorsStartAsync(
        Task collectorsStarted,
        Func<CancellationToken, Task<NpgsqlConnection>> openConnection,
        ILogger? logger,
        TimeProvider? clock,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(collectorsStarted);
        ArgumentNullException.ThrowIfNull(openConnection);
        await collectorsStarted.WaitAsync(cancellationToken);
        try
        {
            await using var connection = await openConnection(cancellationToken);
            return await CatchUpAsync(connection, logger, clock, cancellationToken, sliceLimit: SliceLimitForTests);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(
                ex,
                "Procedure plan locator catch-up (#10442) failed. The next hourly pass runs it again, and until one walks every slice the plan read " +
                "by sql_handle walks procedure_stats.");
            return -1;
        }
    }

    /// <summary>
    /// The batch's locator write (<see cref="UpsertSql"/>) on the COPY's transaction, after the COPY and before the commit, behind
    /// <see cref="SavepointName"/>. A fault rolls back to the savepoint, is logged, and returns -1; the batch commits either way, and the caller
    /// counts the lost write with <see cref="CountLostWrite"/> after that commit attempt. Only the caller's cancellation escapes. A <paramref name="rowsWritten"/> of 0 or less costs no round trip.
    /// Returns the locator rows written.
    /// </summary>
    public static async Task<int> TryWriteBatchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        int serverId,
        DateTime collectionTime,
        int rowsWritten,
        int commandTimeoutSeconds,
        ILogger? logger,
        string? serverName,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);

        if (rowsWritten <= 0)
        {
            return 0;
        }

        var stamp = DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified);
        await transaction.SaveAsync(SavepointName, cancellationToken);
        try
        {
            int written;
            await using (var command = new NpgsqlCommand(UpsertSqlOverride ?? UpsertSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = stamp });
                written = await command.ExecuteNonQueryAsync(cancellationToken);
            }

            await transaction.ReleaseAsync(SavepointName, cancellationToken);
            return written;
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            /* Logged before the rollback, which is itself a round trip and throws on a broken connection. */
            logger?.LogWarning(
                ex,
                "Procedure plan locator write (#10442) failed for server {ServerName} ({ServerId}) at {CollectionTime:o}. The batch is kept; " +
                "the plan read walks procedure_stats until the catch-up the next hourly pass launches takes the locator up from those rows.",
                serverName, serverId, stamp);

            await transaction.RollbackAsync(SavepointName, cancellationToken);
            await transaction.ReleaseAsync(SavepointName, cancellationToken);
            if (LostWriteHookForTests is { } hook)
            {
                await hook(cancellationToken);
            }

            return -1;
        }
    }

    /// <summary>
    /// The catch-up that <see cref="CatchUpAfterCollectorsStartAsync"/> runs after each start and again at each hourly pass that finds
    /// <see cref="NeedsCatchUp"/> true. With a mark it walks the procedure_stats rows from
    /// the mark less <see cref="CatchUpOverlap"/>; without one it walks from <c>backfill_cursor</c>, or from the oldest row when that is NULL too,
    /// and sets the mark when the walk ends. One slice per
    /// TimescaleDB chunk (one day per slice on a plain table), each its own transaction (a read that takes no locator lock, then one short
    /// write, <see cref="CatchUpSliceAsync"/>), and the mark or cursor moves as each slice commits, so a walk cut by <paramref name="budgetSeconds"/> or <paramref name="sliceLimit"/> resumes at the next run. The mark never
    /// moves past the walk's own start time, so a row an older build writes later is still ahead of it. A walk that reaches its last slice sets
    /// <see cref="CaughtUpThisProcess"/> and heals the lost writes counted when it started (<see cref="LostWriteOutstanding"/>); one lost while
    /// it ran waits for the next. A first slice that alone outlasts the budget is logged with its bounds, so a run that every hourly pass relaunches
    /// and that never gets past it says so. Returns the locator rows written.
    /// </summary>
    public static async Task<int> CatchUpAsync(
        NpgsqlConnection connection,
        ILogger? logger,
        TimeProvider? clock,
        CancellationToken cancellationToken,
        int budgetSeconds = CatchUpBudgetSeconds,
        int? sliceLimit = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var lostAtStart = LostWrites;
        var time = clock ?? ClockForTests ?? TimeProvider.System;
        var started = time.GetTimestamp();
        var now = DateTime.SpecifyKind(time.GetUtcNow().UtcDateTime, DateTimeKind.Unspecified);

        DateTime? highWater;
        DateTime? cursor;
        await using (var state = new NpgsqlCommand(ReadStateSql, connection) { CommandTimeout = budgetSeconds })
        await using (var reader = await state.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
            {
                return 0;
            }

            highWater = reader.IsDBNull(0) ? null : reader.GetDateTime(0);
            cursor = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
        }

        var full = highWater is null;
        var from = highWater is { } mark ? mark - CatchUpOverlap : cursor ?? DateTime.MinValue;
        var slices = await SlicesAsync(connection, from, now, budgetSeconds, cancellationToken);
        var written = 0;
        var done = 0;
        foreach (var (lo, hi) in slices)
        {
            var left = budgetSeconds - (int)time.GetElapsedTime(started).TotalSeconds;
            if (left < 1 || (sliceLimit is int limit && done >= limit))
            {
                logger?.LogWarning(
                    "Procedure plan locator catch-up (#10442) stopped after {Done} of {Total} slices ({Reason}); the next hourly pass resumes it, and the plan read walks procedure_stats until then.",
                    done, slices.Count, left < 1 ? $"budget of {budgetSeconds} s spent" : "slice limit");
                return written;
            }

            if (done == 0 && SliceHookForTests is { } hook)
            {
                await hook(cancellationToken);
            }

            try
            {
                written += await CatchUpSliceAsync(connection, full, lo, hi, left, done == 0, budgetSeconds, time, started, cancellationToken);
            }
            catch (Exception ex) when (done == 0 && IsTimeout(ex) && !cancellationToken.IsCancellationRequested)
            {
                logger?.LogWarning(
                    "Procedure plan locator catch-up (#10442): the slice from {Lo} to {Hi} alone took longer than the {Budget} s budget, so every " +
                    "run, at each start and each hourly pass, stops at it and the plan read keeps walking procedure_stats.",
                    lo, hi, budgetSeconds);
                throw;
            }

            var reached = hi < now ? hi : now;
            await ExecAsync(
                connection,
                full
                    ? "UPDATE collect.procedure_plan_locator_state SET backfill_cursor = GREATEST(COALESCE(backfill_cursor, $1), $1) WHERE id = 1"
                    : "UPDATE collect.procedure_plan_locator_state SET high_water = GREATEST(high_water, $1) WHERE id = 1",
                reached, budgetSeconds, cancellationToken);
            done++;
        }

        if (full)
        {
            await ExecAsync(
                connection,
                "UPDATE collect.procedure_plan_locator_state SET high_water = $1, backfill_cursor = NULL WHERE id = 1",
                now, budgetSeconds, cancellationToken);
        }

        Interlocked.Exchange(ref _caughtUpThisProcess, 1);
        for (var healed = Interlocked.Read(ref _lostWritesHealed); healed < lostAtStart; healed = Interlocked.Read(ref _lostWritesHealed))
        {
            if (Interlocked.CompareExchange(ref _lostWritesHealed, lostAtStart, healed) == healed)
            {
                break;
            }
        }

        return written;
    }

    /// <summary>
    /// One slice on its own transaction (#10482): <see cref="CatchUpSliceReadSql"/> within <paramref name="left"/> seconds, then
    /// <see cref="CatchUpSliceWriteSql"/> within what is left of the budget (at least one second), then the commit. Locator row locks are taken
    /// only by the write and held only until that commit, so a collector's locator write waits at most for one short upsert, never for the
    /// slice's read. A fault or a cancellation rolls the slice back whole. Returns the locator rows written.
    /// </summary>
    private static async Task<int> CatchUpSliceAsync(
        NpgsqlConnection connection,
        bool withInline,
        DateTime lo,
        DateTime hi,
        int left,
        bool first,
        int budgetSeconds,
        TimeProvider time,
        long started,
        CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var read = new NpgsqlCommand(CatchUpSliceReadSql(withInline), connection, transaction) { CommandTimeout = left })
        {
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = lo });
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hi });
            await read.ExecuteNonQueryAsync(cancellationToken);
        }

        if (first && SliceWriteHookForTests is { } between)
        {
            await between(cancellationToken);
        }

        int written;
        var writeTimeout = Math.Max(1, budgetSeconds - (int)time.GetElapsedTime(started).TotalSeconds);
        await using (var write = new NpgsqlCommand(CatchUpSliceWriteSql, connection, transaction) { CommandTimeout = writeTimeout })
        {
            written = await write.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return written;
    }

    private static bool IsTimeout(Exception ex) =>
        ex is TimeoutException || ex.InnerException is TimeoutException || ex is PostgresException { SqlState: PostgresErrorCodes.QueryCanceled };

    /// <summary>
    /// The hourly pass: moves the mark to <see cref="CatchUpOverlap"/> before now, never back, only while <see cref="NeedsCatchUp"/> is false
    /// (the read's own predicate: this process's catch-up has walked every slice since the last lost locator write), and after the first full
    /// catch-up has finished. A catch-up still running in the background, cut, or not yet run since a lost write leaves the rows past the mark
    /// for the catch-up the hourly pass launches next. Returns 1 when it moved the mark.
    /// </summary>
    public static async Task<int> AdvanceMarkAsync(NpgsqlConnection connection, TimeProvider? clock, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        if (NeedsCatchUp)
        {
            return 0;
        }

        var now = DateTime.SpecifyKind((clock ?? ClockForTests ?? TimeProvider.System).GetUtcNow().UtcDateTime, DateTimeKind.Unspecified);
        return await ExecAsync(
            connection,
            "UPDATE collect.procedure_plan_locator_state SET high_water = $1 WHERE id = 1 AND high_water IS NOT NULL AND high_water < $1",
            now - CatchUpOverlap, CatchUpBudgetSeconds, cancellationToken);
    }

    /// <summary>
    /// The slices from <paramref name="from"/>: each TimescaleDB chunk of procedure_stats that ends after it, the first one starting at
    /// <paramref name="from"/>; on a plain table (or a hypertable with no chunk), one day at a time from the later of
    /// <paramref name="from"/> and the oldest row through a day past <paramref name="now"/>. Empty when there are no rows.
    /// </summary>
    private static async Task<List<(DateTime Lo, DateTime Hi)>> SlicesAsync(
        NpgsqlConnection connection, DateTime from, DateTime now, int timeoutSeconds, CancellationToken cancellationToken)
    {
        var slices = new List<(DateTime Lo, DateTime Hi)>();
        bool hasCatalog;
        await using (var probe = new NpgsqlCommand("SELECT to_regclass('timescaledb_information.chunks') IS NOT NULL", connection) { CommandTimeout = timeoutSeconds })
        {
            hasCatalog = await probe.ExecuteScalarAsync(cancellationToken) is true;
        }

        if (hasCatalog)
        {
            await using var chunks = new NpgsqlCommand(ChunksSql, connection) { CommandTimeout = timeoutSeconds };
            chunks.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = from });
            await using var reader = await chunks.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var lo = reader.GetDateTime(0);
                slices.Add((lo < from ? from : lo, reader.GetDateTime(1)));
            }

            if (slices.Count > 0)
            {
                return slices;
            }
        }

        DateTime start;
        await using (var oldest = new NpgsqlCommand(
            "SELECT min(collection_time) FROM collect.procedure_stats WHERE collection_time >= $1", connection) { CommandTimeout = timeoutSeconds })
        {
            oldest.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = from });
            if (await oldest.ExecuteScalarAsync(cancellationToken) is not DateTime first)
            {
                return slices;
            }

            start = first;
        }

        for (var lo = start; lo <= now; lo = lo.AddDays(1))
        {
            slices.Add((lo, lo.AddDays(1)));
        }

        return slices;
    }

    private static async Task<int> ExecAsync(NpgsqlConnection connection, string sql, DateTime value, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = timeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) });
        return await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
