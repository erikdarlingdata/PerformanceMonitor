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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

public static partial class TimescaleSupport
{
    /// <summary>
    /// One collector table's hypertable conversion on its prefix time column (<c>by_range</c>). <c>migrate_data</c> moves rows a
    /// plain-PG store collected earlier. Names come from catalog constants, so interpolation is safe.
    /// </summary>
    public static string CreateHypertableSql(ICollectorSchemaInfo schema)
    {
        if (schema is null)
        {
            throw new ArgumentNullException(nameof(schema));
        }

        return CreateHypertableSql(schema.TargetTable, schema.PrefixTimeColumnName);
    }

    /// <summary>
    /// The raw-name overload for collection_log (a hypertable since V23 but outside the collector catalog). Table and column are
    /// compile-time constants, so interpolation is safe.
    /// </summary>
    public static string CreateHypertableSql(string table, string timeColumn)
        => $"SELECT create_hypertable('{table}', by_range('{timeColumn}', INTERVAL '{ChunkIntervalDays} days'), if_not_exists => true, migrate_data => true)";

    /// <summary>
    /// One collector table's compression enablement, segmented by server_id because every query filters it first. Uses the
    /// <c>timescaledb.compress</c> vocabulary, which 2.18+ keeps as aliases, for compatibility across 2.x.
    /// </summary>
    public static string EnableCompressionSql(ICollectorSchemaInfo schema)
    {
        if (schema is null)
        {
            throw new ArgumentNullException(nameof(schema));
        }

        return EnableCompressionSql(schema.TargetTable);
    }

    /// <summary>The raw-name compression-enable overload — the collection_log path (see
    /// <see cref="CreateHypertableSql(string, string)"/>).</summary>
    public static string EnableCompressionSql(string table)
        => CompressionOrderByFor(table) is { } orderBy
            ? $"ALTER TABLE {table} SET (timescaledb.compress, timescaledb.compress_segmentby = '{CompressionSegmentByFor(table)}', timescaledb.compress_orderby = '{orderBy}')"
            : $"ALTER TABLE {table} SET (timescaledb.compress, timescaledb.compress_segmentby = '{CompressionSegmentByFor(table)}')";

    /// <summary>
    /// The segmentby every collector hypertable compresses on (#3817). The ALTER and the convergence read
    /// (<see cref="ReadTablesNeedingCompressionEnableAsync"/>) both go through <see cref="CompressionSegmentByFor"/>.
    /// </summary>
    public const string CompressionSegmentByColumn = "server_id";

    /// <summary>
    /// collection_log's segmentby (#4951): collector as well, because reads ask for one collector's runs. Spelled with ", " as
    /// <see cref="CompressionEnabledStateSql"/> joins columns, so a converged store reads back what was written.
    /// </summary>
    public const string CollectionLogSegmentBy = CompressionSegmentByColumn + ", collector_name";

    /// <summary>The collector table the Performance Counters collector writes (the bare name, as
    /// <c>hypertable_name</c> spells it).</summary>
    public const string PerfmonStatsTable = "perfmon_stats";

    /// <summary>
    /// perfmon_stats's segmentby (#5574): counter as well, because the one-counter trend read filters server_id and counter_name by
    /// equality (#5562). Spelled with ", " as <see cref="CollectionLogSegmentBy"/> explains.
    /// </summary>
    public const string PerfmonStatsSegmentBy = CompressionSegmentByColumn + ", counter_name";

    /// <summary>The collector table the Client Timeouts (attention) collector writes (the bare name, as
    /// <c>hypertable_name</c> spells it).</summary>
    public const string AttentionEventsTable = "attention_events";

    /// <summary>
    /// attention_events's segmentby (#9216): event kind as well, because every read asks for one <c>event_kind</c>. Spelled with ", " as
    /// <see cref="CollectionLogSegmentBy"/> explains.
    /// </summary>
    public const string AttentionEventsSegmentBy = CompressionSegmentByColumn + ", event_kind";

    /// <summary>The collector table the file I/O collector writes (the bare name, as <c>hypertable_name</c> spells it).</summary>
    public const string FileIoStatsTable = "file_io_stats";

    /// <summary>
    /// file_io_stats's segmentby (#11222): database as well, because get_file_io_trend asks for a few named databases. Spelled with
    /// ", " as <see cref="CollectionLogSegmentBy"/> explains.
    /// </summary>
    public const string FileIoStatsSegmentBy = CompressionSegmentByColumn + ", database_name";

    /// <summary>
    /// Chunks one run of the attention_events compression policy may compress (#9267), as <c>maxchunks_to_compress</c>, so a backlog
    /// spreads over hourly runs instead of slowing store writes in one.
    /// </summary>
    public const int AttentionEventsCompressionChunkCap = 3;

    /// <summary>The collector table the Query Stats collector writes (the bare name, as <c>hypertable_name</c> spells it).</summary>
    public const string QueryStatsTable = "query_stats";

    /// <summary>
    /// query_stats's compression orderby (#11404): hash first, so a batch carries a narrow <c>query_hash</c> range and the min/max
    /// sparse index skips the others. A bloom filter on one orderby column alone is refused, so the index is left to TimescaleDB.
    /// Spelled as <see cref="CompressionEnabledStateSql"/> reads it back (<see cref="CompressionOrderByFor"/>).
    /// </summary>
    public const string QueryStatsOrderBy = "query_hash, collection_time DESC";

    /// <summary>
    /// The orderby the enable statement sets for <paramref name="table"/> and the convergence read compares against, or <c>null</c>
    /// for TimescaleDB's default (every table but query_stats, #11404). Spelled as <see cref="CompressionEnabledStateSql"/> reads it
    /// back from <c>compression_settings</c>: <c> DESC</c> when <c>orderby_asc</c> is false, NULLS FIRST or LAST only when it differs
    /// from the direction's default. A schema-qualified name matches by its last part.
    /// </summary>
    public static string? CompressionOrderByFor(string table)
    {
        var bare = table.AsSpan(table.LastIndexOf('.') + 1);
        return bare.Equals(QueryStatsTable, StringComparison.Ordinal) ? QueryStatsOrderBy : null;
    }

    /// <summary>
    /// The segmentby the enable statement sets for <paramref name="table"/> and the convergence read compares against. A
    /// schema-qualified name (<c>collect.collection_log</c>) matches by its last part.
    /// </summary>
    public static string CompressionSegmentByFor(string table)
    {
        var bare = table.AsSpan(table.LastIndexOf('.') + 1);
        if (bare.Equals(CollectionLogTable, StringComparison.Ordinal))
        {
            return CollectionLogSegmentBy;
        }

        foreach (var objectUsageTable in ObjectUsageChain.PerSnapshotTables)
        {
            if (bare.Equals(objectUsageTable, StringComparison.Ordinal))
            {
                return ObjectUsageChain.CompressionSegmentBy;
            }
        }

        if (bare.Equals(AttentionEventsTable, StringComparison.Ordinal))
        {
            return AttentionEventsSegmentBy;
        }

        if (bare.Equals(FileIoStatsTable, StringComparison.Ordinal))
        {
            return FileIoStatsSegmentBy;
        }

        return bare.Equals(PerfmonStatsTable, StringComparison.Ordinal) ? PerfmonStatsSegmentBy : CompressionSegmentByColumn;
    }

    /// <summary>
    /// One collector table's background compression policy, <c>if_not_exists</c> so a re-apply is a no-op.
    /// <para>Alone it only fixes fresh stores: <c>if_not_exists</c> returns <c>-1</c> and does not reconcile a different
    /// <c>schedule_interval</c> (measured on 2.28.1), so <see cref="ConvergeCompressionScheduleAsync"/> exists (#1778). Omitting the
    /// argument is not the same as passing it.</para>
    /// <para><c>initial_start</c> puts the job on this table's slot on the <see cref="CompressionPhaseMinutes"/> grid (#3035). The
    /// <c>-1</c> skip keys on the policy existing, so the phase reaches a deployed store only through the converge.</para>
    /// </summary>
    public static string AddCompressionPolicySql(ICollectorSchemaInfo schema)
    {
        if (schema is null)
        {
            throw new ArgumentNullException(nameof(schema));
        }

        return AddCompressionPolicySql(schema.TargetTable);
    }

    /// <summary>
    /// The raw-name compression-policy overload: the collection_log path (see <see cref="CreateHypertableSql(string, string)"/>),
    /// and the one that carries the phase.
    /// <para><c>initial_start</c> puts the job on a fixed schedule (#3035): without it TimescaleDB computes each next start from the
    /// previous finish, so a policy drifts by its own runtime and crosses each fixed refresh slot in turn. A table outside
    /// <see cref="CompressionPhaseOrder"/> gets the statement without it.</para>
    /// <para>The bare name is a caller invariant: <c>add_compression_policy</c> resolves it through the search path, so both callers
    /// pass names this product owns (<see cref="ApplyCompressionPolicyAsync"/> walks <see cref="HypertableTables"/>,
    /// <see cref="EnsureCollectionLogHypertableAsync"/> passes <see cref="CollectionLogTable"/>).</para>
    /// </summary>
    public static string AddCompressionPolicySql(string table)
    {
        var initialStart = TryCompressionPhaseMinutesFor(table, out var phase)
            ? $", initial_start => date_trunc('hour', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' + INTERVAL '1 hour' + INTERVAL '{phase.ToString(CultureInfo.InvariantCulture)} minutes'"
            : string.Empty;

        return $"SELECT add_compression_policy('{table}', compress_after => INTERVAL '{CompressAfterFor(table)}', schedule_interval => INTERVAL '{CompressScheduleInterval}', if_not_exists => true{initialStart})";
    }

    /// <summary>
    /// <c>compress_after</c> for <paramref name="table"/> as an INTERVAL literal: <see cref="CompressAfterDays"/> plus the table's
    /// <see cref="HeavyCompressAfterOffsetHours"/> entry. Accepts a bare or <c>collect.</c>-qualified name, as
    /// <see cref="TryCompressionPhaseMinutesFor"/> does.
    /// <para>Rendered as <c>'N days M hours'</c> so <c>timescaledb_information.jobs.config</c> shows the day and the stagger separately.</para>
    /// </summary>
    public static string CompressAfterFor(string table)
    {
        var extraHours = HeavyOffsetHoursFor(table);

        if (extraHours != 0)
        {
            return $"{CompressAfterDays} days {extraHours.ToString("00", CultureInfo.InvariantCulture)}:00:00";
        }

        return $"{CompressAfterDays} days";
    }

    /// <summary>The <see cref="HeavyCompressAfterOffsetHours"/> lookup, shared by <see cref="CompressAfterFor"/>
    /// (the SQL literal) and <see cref="ConvergeCompressionScheduleAsync(NpgsqlConnection, ILogger, string, CancellationToken)"/>
    /// (the C# comparison), so the two can never read a different offset for the same table. Accepts a bare
    /// or <c>collect.</c>-qualified name, the same contract every reader of this map already uses.</summary>
    public static int HeavyOffsetHoursFor(string table)
    {
        var dot = table?.LastIndexOf('.') ?? -1;
        var bare = dot >= 0 ? table![(dot + 1)..] : table;

        return bare is not null && HeavyCompressAfterOffsetHours.TryGetValue(bare, out var extraHours) ? extraHours : 0;
    }

    /// <summary>
    /// Converts every collector table to a hypertable (<see cref="ConvertedTables"/> scope, <see cref="CreateHypertableSql"/>
    /// per table). Failure-isolated per table: a failed conversion warns and the sweep continues, and the table stays a plain
    /// PG table (COPY and DELETE-based retention are hypertable-agnostic) and is retried on the next start. Returns the number
    /// of tables that converted or no-op'd cleanly.
    /// </summary>
    public static Task<int> ConvertToHypertablesAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default) =>
        ConvertToHypertablesAsync(connection, logger, AttentionConversionMaxHeapBytes, cancellationToken);

    /// <summary>
    /// The largest heap <c>collect.attention_events</c> may have for the conversion to copy it (#8967). <c>create_hypertable</c>
    /// with <c>migrate_data</c> holds an exclusive lock for the whole copy. Internal so a test can lower it.
    /// </summary>
    internal const long AttentionConversionMaxHeapBytes = 64L * 1024 * 1024;

    /// <summary>
    /// The conversion walk with the attention heap limit given. <c>attention_events</c> is converted when its own heap is under
    /// <paramref name="attentionMaxHeapBytes"/>, read from the table and not from what the swap did: a hypertable's parent has
    /// no heap, a swapped table is empty, and a populated plain table the swap could not move (a busy lock) is big. The hourly
    /// pass skips that table until the swap succeeds.
    /// </summary>
    internal static async Task<int> ConvertToHypertablesAsync(
        NpgsqlConnection connection, ILogger? logger, long attentionMaxHeapBytes, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        /* #8967: a populated plain attention table is swapped for an empty one first (a catalog-only rename, behind a short lock
           timeout), so the conversion below never runs migrate_data over a big table. A failed swap warns and the pass goes on. */
        await SwapAttentionEventsAsync(connection, logger, cancellationToken);

        var converted = 0;
        foreach (var schema in ConvertedTables)
        {
            if (string.Equals(schema.TargetTable, "attention_events", StringComparison.Ordinal)
                && await AttentionHeapBytesAsync(connection, cancellationToken) is { } heapBytes
                && heapBytes >= attentionMaxHeapBytes)
            {
                logger?.LogWarning(
                    "collect.attention_events is a plain table with {HeapMb} MB of data, so this pass does not convert it to a hypertable: the copy would hold an exclusive lock on it for its whole length. The next hourly pass tries again (#8967).",
                    heapBytes / (1024 * 1024));
                continue;
            }

            try
            {
                using var command = new NpgsqlCommand(CreateHypertableSql(schema), connection) { CommandTimeout = SetupTimeoutSeconds };
                await command.ExecuteNonQueryAsync(cancellationToken);
                converted++;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning("Hypertable conversion failed for {Table} — it stays a plain table: {Message}",
                    schema.TargetTable, ex.Message);
            }
        }

        logger?.LogInformation("TimescaleDB: {Converted}/{Total} collector table(s) are hypertables",
            converted, ConvertedTables.Count);
        return converted;
    }

    /// <summary>
    /// The heap size of <c>collect.attention_events</c> in bytes, or null when the table does not exist or the read failed (the
    /// conversion then tries as it always did). A hypertable's parent relation holds no rows, so it reads as 0.
    /// </summary>
    private static async Task<long?> AttentionHeapBytesAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        try
        {
            using var command = new NpgsqlCommand("SELECT pg_relation_size(to_regclass('collect.attention_events'))", connection) { CommandTimeout = SetupTimeoutSeconds };
            return await command.ExecuteScalarAsync(cancellationToken) as long?;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// The statement V293 (#9277) and the runtime swap both run: <c>idx_attention_events_count_time</c>, the partial index the
    /// Client Timeouts counter rows are read through. Shared so the swapped-in table gets the same index V293 gave the one it
    /// replaced (<see cref="PgMigrations.AttentionSwapSql"/> builds only the time index).
    /// </summary>
    internal const string CreateAttentionCountIndexSql =
        "CREATE INDEX IF NOT EXISTS " + PgMigrations.AttentionCountIndexName
        + " ON collect.attention_events (server_id, collection_time) INCLUDE (attention_count) WHERE event_kind = 'count';";

    /// <summary>
    /// Run by the runtime swap just before <see cref="CreateAttentionCountIndexSql"/>: the swap renames the time index with
    /// the table but not the counter-row index, and index names are unique in a schema, so the old table's index would make
    /// the build a no-op by name. A no-op when the old table has no such index (a store that never ran V293).
    /// </summary>
    internal const string RenameLegacyAttentionCountIndexSql =
        "ALTER INDEX IF EXISTS collect." + PgMigrations.AttentionCountIndexName + " RENAME TO " + PgMigrations.AttentionCountIndexName + "_legacy;";

    /// <summary>How long the runtime swap waits for its lock before it gives up (#8967). The rung waits longer, with the ladder's own budget.</summary>
    internal const string AttentionSwapLockTimeout = "5s";

    /// <summary>
    /// Runs <see cref="PgMigrations.AttentionSwapSql"/> in its own transaction (#8967): on a store with TimescaleDB and a
    /// populated plain <c>collect.attention_events</c>, renames it to <c>_legacy</c> and puts an empty table in its place for
    /// the conversion. A no-op for an empty, fresh, plain-PostgreSQL, converted or swapped table. Failure-isolated: a busy lock
    /// or other fault warns, rolls back and leaves the table as it was. Whether the conversion may then copy the table is
    /// decided from its size, not here.
    /// </summary>
    internal static async Task SwapAttentionEventsAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            var legacyExisted = await LegacyAttentionTableExistsAsync(connection, null, cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            using var command = new NpgsqlCommand(PgMigrations.AttentionSwapSql(AttentionSwapLockTimeout), connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
            await command.ExecuteNonQueryAsync(cancellationToken);

            /* #9277: the swap builds only the time index, so a swap that runs after V293 would leave the counter-row index on _legacy and none on
               the new table. Only a pass whose swap did something needs it (the statement takes a SHARE lock even when the index exists, so a
               pass that did nothing skips it), and it runs in the swap's own transaction, still under its lock timeout: the swap and the index
               land together or neither does. The new table is empty, so the build is instant. A swap renames the table it moves to _legacy,
               so a _legacy that was not there before is the sign. */
            if (!legacyExisted
                && await LegacyAttentionTableExistsAsync(connection, transaction, cancellationToken))
            {
                using var index = new NpgsqlCommand(RenameLegacyAttentionCountIndexSql + " " + CreateAttentionCountIndexSql, connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
                await index.ExecuteNonQueryAsync(cancellationToken);
            }

            await transaction.CommitAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "The attention_events swap did not run (#8967). The table stays as it was and the next hourly pass tries again: {Message}",
                ex.Message);
        }
    }

    private static async Task<bool> LegacyAttentionTableExistsAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction, CancellationToken cancellationToken)
    {
        using var command = new NpgsqlCommand("SELECT to_regclass('collect.attention_events_legacy') IS NOT NULL", connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// How long a bounded DDL statement waits for its lock on the hourly pass before it gives up (#4970). Set with
    /// <c>SET LOCAL</c> inside the statement's own transaction, so it never outlives the statement it guards.
    /// </summary>
    internal const string HourlyDdlLockTimeout = "3s";

    /// <summary>What <see cref="TryRunBoundedDdlAsync"/> did.</summary>
    internal enum BoundedDdlOutcome
    {
        /// <summary>Every statement ran and the transaction committed.</summary>
        Applied,

        /// <summary>Another session held the table past <see cref="HourlyDdlLockTimeout"/>; nothing changed.</summary>
        LockBusy,

        /// <summary>A statement failed for another reason and the transaction rolled back; nothing changed.</summary>
        Failed,

        /// <summary>The statement ran into its client timeout and rolled back; nothing changed. Returned only to a caller that
        /// asked for it (<c>distinguishTimeoutAndMissing</c>), who gives a statement a long timeout and wants to know it was the
        /// cap; every other caller keeps getting <see cref="Failed"/>.</summary>
        TimedOut,

        /// <summary>The relation the statement named is gone (42P01), and nothing changed. Returned only to a caller that asked
        /// for it (<c>distinguishTimeoutAndMissing</c>); it costs a Debug line, not a Warning.</summary>
        RelationMissing,
    }

    /// <summary>
    /// Runs DDL that takes an AccessExclusiveLock (the compression-settings ALTER on a hypertable or aggregate) without
    /// queueing indefinitely. The statements run in ONE transaction behind <c>SET LOCAL lock_timeout</c>
    /// (<see cref="HourlyDdlLockTimeout"/>, or the internal <c>lockTimeoutOverride</c> a test passes), because <c>SET LOCAL</c>
    /// outside a transaction is a no-op and a waiting AccessExclusiveLock request holds up every collector write behind it.
    /// A busy lock (<c>55P03</c>) costs one Information line and the next hourly pass retries. The same <paramref name="what"/>
    /// busy <see cref="BoundedDdlBusyStreaks.EscalateAfter"/> passes in a row costs ONE Warning, and the Information line after
    /// its eventual success says how long it was busy. Any other failure rolls back, costs one Warning and clears the streak.
    /// Neither throws, so the caller keeps its per-table isolation. Cancellation propagates.
    /// </summary>
    internal static Task<BoundedDdlOutcome> TryRunBoundedDdlAsync(
        NpgsqlConnection connection, IReadOnlyList<string> statements, ILogger? logger, string what, CancellationToken cancellationToken,
        BoundedDdlBusyStreaks? streaks = null)
        => TryRunBoundedDdlAsync(
            connection,
            async transaction =>
            {
                foreach (var statement in statements)
                {
                    using var command = new NpgsqlCommand(statement, connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
                    await command.ExecuteNonQueryAsync(cancellationToken);
                }
            },
            logger, what, cancellationToken, streaks: streaks);

    /// <summary>
    /// <see cref="TryRunBoundedDdlAsync(NpgsqlConnection, IReadOnlyList{string}, ILogger, string, CancellationToken, BoundedDdlBusyStreaks)"/>
    /// for a body that needs a statement's result (#5574: the chunk re-group counts its rows between the decompress and the
    /// compress). <paramref name="body"/> runs in the same transaction behind the same <c>SET LOCAL lock_timeout</c>. The list
    /// overload is this one with a loop for a body.
    /// </summary>
    /// <param name="streaks">
    /// #5672: the test seam for the busy streak. Production passes null and shares <see cref="BusyStreaks"/>. A test that counts
    /// passes gives its own registry, because another class's <c>BusyStreaks.Reset()</c> clears every key.
    /// </param>
    internal static async Task<BoundedDdlOutcome> TryRunBoundedDdlAsync(
        NpgsqlConnection connection, Func<NpgsqlTransaction, Task> body, ILogger? logger, string what, CancellationToken cancellationToken,
        bool recordBusyStreak = true, bool distinguishTimeoutAndMissing = false, string? lockTimeoutOverride = null,
        BoundedDdlBusyStreaks? streaks = null)
    {
        /* #5667: the test seam. Production passes null and gets HourlyDdlLockTimeout; a test whose statement cap has to be the
           only timeout that can fire on a held chunk passes a lock timeout far above the cap. */
        var lockTimeout = lockTimeoutOverride ?? HourlyDdlLockTimeout;

        var busyStreaks = streaks ?? BusyStreaks;
        try
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            using (var timeout = new NpgsqlCommand($"SET LOCAL lock_timeout = '{lockTimeout}'", connection, transaction) { CommandTimeout = SetupTimeoutSeconds })
            {
                await timeout.ExecuteNonQueryAsync(cancellationToken);
            }

            await body(transaction);

            await transaction.CommitAsync(cancellationToken);
            if (busyStreaks.Clear(what, out var busyPasses))
            {
                logger?.LogInformation(
                    "TimescaleDB: {What} changed after {Passes} busy passes in a row; the table is no longer held",
                    what, busyPasses);
            }

            return BoundedDdlOutcome.Applied;
        }
        catch (PostgresException ex) when (string.Equals(ex.SqlState, PostgresErrorCodes.LockNotAvailable, StringComparison.Ordinal))
        {
            logger?.LogInformation(
                "TimescaleDB: {What} not changed this pass: another session held the table for {Timeout}, and waiting longer would hold up every collector's writes to it; the next hourly pass tries again",
                what, lockTimeout);
            var now = DateTime.UtcNow;

            /* #5574: the compress half's in-call retries (three tries inside ten seconds) are not "passes", and counting
               them would add a "busy for 3 passes in a row" Warning to the one the half logs itself. */
            if (recordBusyStreak && busyStreaks.RecordBusy(what, now, out var passes, out var firstBusyUtc))
            {
                logger?.LogWarning(
                    "TimescaleDB: {What} has been busy for {Passes} passes in a row, since {Since:u} UTC ({Elapsed} ago); its settings stay as they are until another session releases the table",
                    what, passes, firstBusyUtc, now - firstBusyUtc);
            }

            return BoundedDdlOutcome.LockBusy;
        }
        catch (PostgresException ex) when (distinguishTimeoutAndMissing
            && string.Equals(ex.SqlState, PostgresErrorCodes.UndefinedTable, StringComparison.Ordinal))
        {
            /* #5574: probably a chunk dropped (retention) between the candidates read and the statement; the caller re-reads the
               chunk catalog to tell (ResolveMissingRelationAsync), because a chunk that still exists is a failure. */
            busyStreaks.Clear(what, out _);
            logger?.LogDebug("TimescaleDB: {What} stopped: the server reported that a relation does not exist ({Message})", what, ex.Message);
            return BoundedDdlOutcome.RelationMissing;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            busyStreaks.Clear(what, out _);
            logger?.LogWarning(
                "TimescaleDB: {What} could not be changed, so the change was rolled back and the table keeps its current settings: {Message}",
                what, ex.Message);
            return distinguishTimeoutAndMissing && IsStatementTimeout(ex, cancellationToken)
                ? BoundedDdlOutcome.TimedOut
                : BoundedDdlOutcome.Failed;
        }
    }

    /// <summary>
    /// Whether <paramref name="ex"/> is a statement that hit its client <c>CommandTimeout</c> (not the caller's cancellation):
    /// Npgsql reports it as a <see cref="TimeoutException"/> (itself or inside an <see cref="NpgsqlException"/>), or as the
    /// server's query-cancelled error (57014) its cancel request caused.
    /// </summary>
    internal static bool IsStatementTimeout(Exception ex, CancellationToken cancellationToken) =>
        !cancellationToken.IsCancellationRequested
        && (ex is TimeoutException
            || ex.InnerException is TimeoutException
            || (ex is PostgresException { SqlState: PostgresErrorCodes.QueryCanceled }));

    /// <summary>
    /// Enables compression and adds the <see cref="CompressAfterDays"/>-day background policy on every collector table,
    /// failure-isolated per table (a table that failed hypertable conversion warns and stays uncompressed). Compressed chunks
    /// stay queryable: this is Darling's archival tier. Returns the number of tables with a policy in place.
    ///
    /// <para>The enable ALTER runs through <see cref="TryRunBoundedDdlAsync"/>: it takes an AccessExclusiveLock, so behind a
    /// long reader it gives up after <see cref="HourlyDdlLockTimeout"/> instead of queueing every collector write. A table
    /// whose ALTER was busy or failed gets no policy call this pass and the next hourly pass retries. The policy call stays
    /// outside that transaction because it takes no exclusive lock on the hypertable.</para>
    ///
    /// <para><paramref name="hourly"/> is true on the hourly maintenance pass, which runs beside live collection, and false on
    /// the start path, where none runs. When the settings read fails (<see cref="ReadTablesNeedingCompressionEnableAsync"/>
    /// returns <c>null</c>), the start path issues every enable ALTER, bounded, and the hourly pass skips them with one Warning
    /// and reads again next pass.</para>
    /// </summary>
    public static Task<int> ApplyCompressionPolicyAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default) =>
        ApplyCompressionPolicyAsync(connection, logger, hourly: false, cancellationToken);

    /// <inheritdoc cref="ApplyCompressionPolicyAsync(NpgsqlConnection, ILogger, CancellationToken)"/>
    public static async Task<int> ApplyCompressionPolicyAsync(NpgsqlConnection connection, ILogger? logger, bool hourly, CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        /* #3817: ONE catalog read for the whole sweep, so the enable ALTER is issued only for tables that
           do not already carry it. The ALTER takes an AccessExclusiveLock even as a no-op (measured — see
           CompressionEnabledStateSql), which was free on the start path and is a lock convoy on the hourly
           tick at :30, in the same minute the collectors are COPYing into these tables. A null answer means
           the read failed: the start path then issues every ALTER (bounded), and the hourly pass issues none and skips the
           policy calls too. */
        var converged = await ReadTablesNeedingCompressionEnableAsync(connection, logger, cancellationToken);
        var enabledAlready = 0;
        var skipEnable = hourly && converged is null;
        if (skipEnable)
        {
            logger?.LogWarning(
                "TimescaleDB: the compression settings read failed; skipping the compression-enable ALTERs and the compression-policy calls this pass; the next hourly pass retries");
        }

        var applied = 0;
        foreach (var schema in HypertableTables)
        {
            try
            {
                /* After a failed settings read on the hourly pass the policy call is skipped with the ALTER: a
                   converged table's call is a no-op returning -1, a table without compression fails it anyway
                   (one "Compression policy failed" Warning per table per hour for as long as the read keeps
                   failing), and the next pass after a good read does both. The read-failed Warning above is
                   the one line this pass logs. */
                if (skipEnable)
                {
                    continue;
                }

                /* The POLICY half otherwise runs unconditionally: add_compression_policy's if_not_exists
                   returns -1 against an existing policy and takes no exclusive lock on the hypertable, so it
                   is idempotent in cost as well as in effect. Only the ALTER needed guarding. */
                if (converged is not null && converged.Contains(schema.TargetTable))
                {
                    enabledAlready++;
                }
                else if ((!string.Equals(CompressionSegmentByFor(schema.TargetTable), CompressionSegmentByColumn, StringComparison.Ordinal)
                        || CompressionOrderByFor(schema.TargetTable) is not null)
                    && await SettingsChangeBlockedAsync(connection, schema.TargetTable, logger, cancellationToken))
                {
                    /* #5574: a table with a grouping of its own (perfmon_stats) on a TimescaleDB that cannot change the
                       settings while compressed chunks exist keeps compressing under the ones it has, exactly as
                       collection_log does (#4951); the policy call below still runs. A table with an orderby of its own
                       (query_stats, #11404) is held back the same way. The other tables all want plain server_id and
                       the default order, so they skip this read and attempt the ALTER as before. */
                }
                else
                {
                    var outcome = await TryRunBoundedDdlAsync(
                        connection, new[] { EnableCompressionSql(schema) }, logger,
                        $"compression settings on collect.{schema.TargetTable}", cancellationToken);
                    if (outcome != BoundedDdlOutcome.Applied)
                    {
                        continue;
                    }
                }

                using (var policy = new NpgsqlCommand(AddCompressionPolicySql(schema), connection) { CommandTimeout = SetupTimeoutSeconds })
                {
                    await policy.ExecuteNonQueryAsync(cancellationToken);
                }

                applied++;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning("Compression policy failed for {Table} — it stays uncompressed: {Message}",
                    schema.TargetTable, ex.Message);
            }
        }

        if (!skipEnable)
        {
            await ConvergeRestartRowSparseIndexAsync(connection, logger, cancellationToken);
        }

        logger?.LogInformation(
            "TimescaleDB: compression policy ({Days}d) in place on {Applied}/{Total} collector table(s); {AlreadyEnabled} already had compression enabled with the shipped segmentby, so no ALTER was issued for them (#3817 — that statement takes an AccessExclusiveLock even when it changes nothing)",
            CompressAfterDays, applied, HypertableTables.Count, enabledAlready);
        return applied;
    }

    /// <summary>
    /// #11955: the per-batch sparse entries <c>collect.query_stats</c> compresses with. <c>minmax(sample_interval_seconds)</c>
    /// lets a read of the restart rows (value 0) skip a batch that has none. An explicit list replaces the entries
    /// TimescaleDB derives from the table's indexes, so the bloom from <c>idx_query_stats_server_hash_time</c> is named again.
    /// <see cref="ConvergeRestartRowSparseIndexAsync"/> looks only for the minmax entry, so a change to this list or to
    /// <see cref="ProcedureStatsSparseIndex"/> needs its own step to reach a store that has it.
    /// </summary>
    public const string QueryStatsSparseIndex = "minmax(sample_interval_seconds), bloom(query_hash, collection_time)";

    /// <summary>
    /// #11955: <c>collect.procedure_stats</c>'s list, for the reason <see cref="QueryStatsSparseIndex"/> gives, with the two blooms TimescaleDB
    /// derives from the procedure name index named again.
    /// </summary>
    public const string ProcedureStatsSparseIndex = "minmax(sample_interval_seconds), bloom(database_name), bloom(database_name, collection_time)";

    /// <summary>The sparse-entry list <paramref name="table"/> wants (#11955), or <c>null</c> for a table with none.</summary>
    public static string? RestartRowSparseIndexFor(string table)
    {
        var bare = table.AsSpan(table.LastIndexOf('.') + 1);
        if (bare.Equals(QueryStatsTable, StringComparison.Ordinal))
        {
            return QueryStatsSparseIndex;
        }

        return bare.Equals("procedure_stats", StringComparison.Ordinal) ? ProcedureStatsSparseIndex : null;
    }

    /// <summary>
    /// #11955: the statement that gives <paramref name="table"/> its sparse-entry list. Segmentby and orderby are stated as the
    /// enable statement states them (the sparse list needs an orderby, and a table with none compresses on time descending),
    /// so neither changes. Chunks already compressed keep their entries until retention drops them.
    /// </summary>
    public static string RestartRowSparseIndexSql(string table)
    {
        var bare = table.Substring(table.LastIndexOf('.') + 1);
        var orderBy = CompressionOrderByFor(bare) ?? "collection_time DESC";
        return $"ALTER TABLE collect.{bare} SET (timescaledb.compress, timescaledb.compress_segmentby = '{CompressionSegmentByFor(bare)}', "
            + $"timescaledb.compress_orderby = '{orderBy}', timescaledb.sparse_index = '{RestartRowSparseIndexFor(bare)}')";
    }

    /// <summary>
    /// #11955: the <c>collect</c> hypertables of <see cref="RestartRowSparseIndexFor"/> whose settings carry the restart-row
    /// entry. TimescaleDB keeps explicit entries in <c>_timescaledb_catalog.compression_settings.index</c>, which only releases
    /// from <see cref="RestartRowSparseIndexMinVersion"/> have, so the caller reads the version first.
    /// </summary>
    public const string RestartRowSparseIndexStateSql = @"
SELECT h.hypertable_name,
       EXISTS (
           SELECT 1
           FROM _timescaledb_catalog.compression_settings AS cs
           CROSS JOIN LATERAL jsonb_array_elements(cs.index) AS e
           WHERE cs.relid = format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass
           AND   e->>'type' = 'minmax'
           AND   e->>'column' = 'sample_interval_seconds') AS carried
FROM timescaledb_information.hypertables AS h
WHERE h.hypertable_schema = 'collect'
AND   h.compression_enabled
AND   h.hypertable_name = ANY($1)";

    /// <summary>
    /// #11955: gives <c>query_stats</c> and <c>procedure_stats</c> the restart-row sparse entry
    /// (<see cref="QueryStatsSparseIndex"/>) on a TimescaleDB that takes one (<see cref="RestartRowSparseIndexMinVersion"/>),
    /// once. An older release, a plain PostgreSQL store and a table with the entry are left alone, so the statement (an
    /// AccessExclusiveLock like every settings ALTER) runs once per table. A busy table is retried next pass. Chunks already
    /// compressed are not touched. Returns how many tables the statement was applied to.
    /// </summary>
    public static async Task<int> ConvergeRestartRowSparseIndexAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var version = await ReadTimescaleVersionAsync(connection, logger, cancellationToken);
        if (version is null || version < RestartRowSparseIndexMinVersion)
        {
            return 0;
        }

        var tables = new[] { QueryStatsTable, "procedure_stats" };
        var carried = new HashSet<string>(StringComparer.Ordinal);
        var enabled = new HashSet<string>(StringComparer.Ordinal);
        try
        {
            using var probe = new NpgsqlCommand(RestartRowSparseIndexStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            probe.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, tables);
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                enabled.Add(reader.GetString(0));
                if (!reader.IsDBNull(1) && reader.GetBoolean(1))
                {
                    carried.Add(reader.GetString(0));
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("TimescaleDB: could not read the compression sparse entries of query_stats and procedure_stats (#11955), so the next pass reads them again: {Message}", ex.Message);
            return 0;
        }

        var applied = 0;
        foreach (var table in tables)
        {
            if (!enabled.Contains(table) || carried.Contains(table))
            {
                continue;
            }

            var outcome = await TryRunBoundedDdlAsync(
                connection, new[] { RestartRowSparseIndexSql(table) }, logger,
                $"the sparse entry on collect.{table}'s restart-row column (#11955)", cancellationToken);
            if (outcome == BoundedDdlOutcome.Applied)
            {
                applied++;
            }
        }

        return applied;
    }

    /// <summary>
    /// Which hypertables in <c>collect</c> already have compression enabled, and with which <c>segmentby</c>: ONE read for the
    /// whole sweep, so the enable ALTER can be skipped on tables that carry it (#3817).
    ///
    /// <para><c>ALTER TABLE ... SET (timescaledb.compress ...)</c> is idempotent in effect but not in cost: it takes an
    /// <c>AccessExclusiveLock</c> even when every setting matches (TimescaleDB 2.28.1). Behind a session holding a plain
    /// <c>SELECT</c>, the no-op ALTER waits and an <c>INSERT</c> queues behind it, a convoy where one long reader plus one
    /// no-op DDL blocks every writer. #3817 put these statements on the hourly tick, inside the window collectors are COPYing,
    /// so the ALTER is conditional on this read.</para>
    ///
    /// <para>Uses <c>timescaledb_information.compression_settings</c> rather than the 2.18+
    /// <c>hypertable_compression_settings</c>, which is younger than the 2.x floor this file targets. Joined LEFT from
    /// <c>hypertables</c> so a table with compression enabled and NO segmentby differs from one not enabled. Both need the
    /// ALTER, and only "enabled AND segmentby is exactly ours" is skippable.</para>
    ///
    /// <para>Scoped to <c>collect</c> for the reason <see cref="CompressionPolicyStateSql"/> gives: a bring-your-own store may
    /// carry its own <c>wait_stats</c> hypertable elsewhere.</para>
    /// </summary>
    public const string CompressionEnabledStateSql = $@"
SELECT
    h.hypertable_name,
    h.compression_enabled,
    (
        SELECT string_agg(cs.attname, ', ' ORDER BY cs.segmentby_column_index)
        FROM timescaledb_information.compression_settings AS cs
        WHERE cs.hypertable_schema = h.hypertable_schema
        AND   cs.hypertable_name = h.hypertable_name
        AND   cs.segmentby_column_index IS NOT NULL
    ) AS segmentby,
    (
        SELECT {HypertableOrderBySpellingSql}
        FROM timescaledb_information.compression_settings AS cs
        WHERE cs.hypertable_schema = h.hypertable_schema
        AND   cs.hypertable_name = h.hypertable_name
        AND   cs.orderby_column_index IS NOT NULL
    ) AS orderby
FROM timescaledb_information.hypertables AS h
WHERE h.hypertable_schema = 'collect'";

    /// <summary>
    /// The select-list expression that reads a hypertable's orderby back from <c>timescaledb_information.compression_settings</c>
    /// (alias <c>cs</c>, rows with an <c>orderby_column_index</c>) in the spelling <see cref="CompressionOrderByFor"/> documents.
    /// One text for the convergence read and the re-group gate, so they cannot read the same setting two ways (#11404).
    /// </summary>
    private const string HypertableOrderBySpellingSql = @"string_agg(
                   cs.attname
                   || CASE WHEN cs.orderby_asc THEN '' ELSE ' DESC' END
                   || CASE WHEN cs.orderby_nullsfirst IS NOT DISTINCT FROM NOT cs.orderby_asc THEN ''
                           WHEN cs.orderby_nullsfirst THEN ' NULLS FIRST'
                           ELSE ' NULLS LAST' END,
                   ', ' ORDER BY cs.orderby_column_index)";

    /// <summary>
    /// Every <c>collect</c> hypertable that ALREADY has compression enabled with exactly the segmentby
    /// <see cref="CompressionSegmentByFor"/> gives it, the CONVERGED set. The enable ALTER is issued for every table NOT in it
    /// (#3817). A table absent from the read (not a hypertable yet, or a catalog too old for the view) needs the ALTER: a
    /// needless ALTER costs one lock and a skipped one leaves a table that never compresses.
    ///
    /// <para>If the read throws, this returns <c>null</c> and the caller issues every ALTER, so a store that cannot answer one
    /// catalog query keeps converging its compression settings.</para>
    /// </summary>
    public static async Task<IReadOnlySet<string>?> ReadTablesNeedingCompressionEnableAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            var converged = new HashSet<string>(StringComparer.Ordinal);
            using var probe = new NpgsqlCommand(CompressionEnabledStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var table = reader.GetString(0);
                var enabled = !reader.IsDBNull(1) && reader.GetBoolean(1);
                var segmentBy = reader.IsDBNull(2) ? null : reader.GetString(2);
                var orderBy = reader.IsDBNull(3) ? null : reader.GetString(3);

                /* Both halves, or the ALTER still has to run: a store whose segmentby was changed out from
                   under this product (or created by an older build with a different one) must converge, which
                   is the whole reason this is a settings comparison and not a boolean. A table with an orderby
                   of its own (query_stats, #11404) also compares it; every other table's comparison is the
                   segmentby alone, as it was. */
                if (enabled && string.Equals(segmentBy, CompressionSegmentByFor(table), StringComparison.Ordinal)
                    && (CompressionOrderByFor(table) is not { } wantedOrderBy || string.Equals(orderBy, wantedOrderBy, StringComparison.Ordinal)))
                {
                    converged.Add(table);
                }
            }

            return converged;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug(
                "TimescaleDB: could not read the hypertables' compression settings, so the start path issues the compression-enable statement for every table (bounded) and the hourly pass issues none and skips the compression-policy calls: {Message}",
                ex.Message);
            return null;
        }
    }

    /// <summary>
    /// Every COMPRESSION-policy job's schedule, with the three things a converged policy is made of: the cadence it wakes on,
    /// whether that cadence is a FIXED schedule, and which minute of the hour it starts on.
    ///
    /// <para>Unfiltered, with staleness decided in C# (#3035): the wanted minute is PER HYPERTABLE, so no single SQL literal
    /// can express the phase test, and a job stale only on its phase would be filtered out before the caller saw it. The
    /// cadence is emitted as SECONDS as well as text so <c>01:00:00</c> and <c>1 hour</c> cannot read as a difference and
    /// re-alter the same job every start (#1778). The text stays because the operator's log line names the cadence the policy
    /// LEFT.</para>
    ///
    /// <para>Scoped to compression jobs the SAME tolerant way <see cref="ReadStuckPolicyJobsAsync"/> is
    /// (<c>policy_compression</c> plus the 2.18+ <c>columnstore</c> rebrand). Retention, refresh and reorder jobs are
    /// untouched, and retention jobs carry an armed/paused state (#1680) this must never disturb.</para>
    ///
    /// <para><c>fixed_schedule</c> and <c>initial_start</c> entered <c>timescaledb_information.jobs</c> later than
    /// <c>schedule_interval</c>, so on an older store this statement throws. The caller retries with
    /// <see cref="CompressionCadenceOnlyStateSql"/> instead of returning zero.</para>
    ///
    /// <para>The phase is a minute-of-hour converted to UTC: a bare <c>EXTRACT(MINUTE FROM initial_start)</c> reads the SESSION
    /// time zone, a store-wide silent skew on half-hour and quarter-hour zones.</para>
    ///
    /// <para><c>hypertable_schema</c> is selected because a bare name is not an identity: <see cref="CompressionPhaseOrder"/>
    /// holds bare table names, so a bring-your-own <c>wait_stats</c> in another schema would otherwise be given a minute. The
    /// cadence converge stays unscoped (#1778), so the schema gates the PHASE only. Columns are appended so every ordinal the
    /// reader uses keeps its position.</para>
    /// </summary>
    public const string CompressionPolicyStateSql = @"
SELECT
    j.job_id,
    j.hypertable_name,
    j.schedule_interval::text,
    EXTRACT(EPOCH FROM j.schedule_interval)::bigint AS schedule_interval_seconds,
    j.fixed_schedule,
    CASE
        WHEN j.initial_start IS NULL THEN NULL
        ELSE EXTRACT(MINUTE FROM j.initial_start AT TIME ZONE 'UTC')::int
    END AS phase_minutes,
    j.hypertable_schema,
    EXTRACT(EPOCH FROM (j.config->>'compress_after')::interval)::bigint AS compress_after_seconds
FROM timescaledb_information.jobs AS j
WHERE (j.proc_name LIKE '%compression%' OR j.proc_name LIKE '%columnstore%')";

    /// <summary>
    /// <see cref="CompressionPolicyStateSql"/> minus the two columns the PHASE needs, the fallback for a store whose
    /// <c>timescaledb_information.jobs</c> lacks them.
    ///
    /// <para>Widening a read can turn a partial capability into a total outage: a store without <c>fixed_schedule</c> and
    /// <c>initial_start</c> would throw on the wide read, be caught, return 0, and lose the cadence converge (#1778) it
    /// needs only <c>schedule_interval</c> for. Falling back keeps cadence converged and skips the phase.</para>
    ///
    /// <para>No TimescaleDB floor is declared or checked. <see cref="EnableCompressionSql"/> prefers the pre-2.18 vocabulary
    /// "for compatibility across 2.x", and fixed-schedule jobs are a later 2.x addition than <c>schedule_interval</c>, so
    /// inside that target the two columns cannot be assumed present.</para>
    ///
    /// <para>The first four columns match the wide read's, in order, because the caller reads both with one set of ordinals.</para>
    /// </summary>
    public const string CompressionCadenceOnlyStateSql = @"
SELECT
    j.job_id,
    j.hypertable_name,
    j.schedule_interval::text,
    EXTRACT(EPOCH FROM j.schedule_interval)::bigint AS schedule_interval_seconds
FROM timescaledb_information.jobs AS j
WHERE (j.proc_name LIKE '%compression%' OR j.proc_name LIKE '%columnstore%')";

    /// <summary>
    /// Retunes one existing compression policy to <see cref="CompressScheduleInterval"/>. The job id is BOUND as <c>$1</c> and
    /// cast <c>::integer</c>: <c>alter_job</c> takes <c>job_id INTEGER</c> and PostgreSQL does not down-cast bigint during
    /// function resolution (#1586). The interval is a compile-time constant, so it interpolates.
    ///
    /// <para>Only <c>schedule_interval</c> is passed, and every other <c>alter_job</c> parameter defaults to NULL, which
    /// TimescaleDB reads as "leave unchanged", so this cannot arm a paused job or alter eligibility. The change also
    /// re-anchors <c>next_start</c> immediately (2.28.1), so the new cadence applies on the next tick.</para>
    ///
    /// <para>This is the FOREIGN-hypertable form. A hypertable this product owns takes
    /// <see cref="SetCompressionSchedulePhaseSql"/>, which also pins the schedule. Leaving a foreign hypertable's
    /// <c>fixed_schedule</c> alone keeps #1778's reach as wide as it was.</para>
    /// </summary>
    public static string SetCompressionScheduleSql =>
        $"SELECT alter_job($1::integer, schedule_interval => INTERVAL '{CompressScheduleInterval}')";

    /// <summary>
    /// Moves one compression policy onto <see cref="CompressScheduleInterval"/> and its slot on the phase grid.
    /// <c>$1</c> the job id (<c>::integer</c>, the #1586 trap), <c>$2</c> the minute of the hour.
    /// <para><c>initial_start</c> is named because TimescaleDB computes the next start from the previous FINISH
    /// without it, so the minute slides by the job's runtime every cycle. The anchor is the next whole hour in UTC
    /// (a bare <c>date_trunc('hour', now())</c> truncates in the session time zone), the same way
    /// <see cref="AddContinuousAggregatePolicySql"/> computes it.</para>
    /// <para><c>scheduled</c> is not named so this cannot arm a paused job. Compression tests park the policy at
    /// <c>scheduled = false</c> (#1888) and re-arming it would make them race the scheduler.</para>
    /// </summary>
    public static string SetCompressionSchedulePhaseSql =>
        $@"SELECT alter_job(
    $1::integer,
    schedule_interval => INTERVAL '{CompressScheduleInterval}',
    fixed_schedule => true,
    initial_start => date_trunc('hour', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' + INTERVAL '1 hour' + ($2::int * INTERVAL '1 minute'))";

    /// <summary>
    /// #4510: retunes one existing raw hypertable's compression policy onto its <see cref="HeavyCompressAfterOffsetHours"/>
    /// stagger. <see cref="AddCompressionPolicySql(string)"/>'s <c>if_not_exists =&gt; true</c> is a no-op against an
    /// existing policy, so this is the only path to a deployed store. <c>$1</c> the job id (<c>::integer</c>, #1586),
    /// <c>$2</c> the <c>compress_after</c> text from <see cref="CompressAfterFor"/>.
    /// <para><c>jsonb_set</c> on the job's own config keeps its other keys. Never remove and re-add the policy:
    /// that loses the job's stats history and issues a new job id.</para>
    /// </summary>
    public static string SetCompressAfterSql =>
        @"SELECT alter_job(
    j.job_id,
    config => jsonb_set(j.config, '{compress_after}', to_jsonb($2::text)))
FROM timescaledb_information.jobs AS j
WHERE j.job_id = $1::integer";

    /// <summary>
    /// Converges existing compression policies onto <see cref="CompressScheduleInterval"/> (#1778) and the
    /// <see cref="CompressionPhaseMinutes"/> grid on a fixed schedule (#3035). One function owns both because one
    /// <c>alter_job</c> sets them. Returns how many jobs it moved.
    /// <para><see cref="AddCompressionPolicySql"/> carries both, but <c>if_not_exists =&gt; true</c> keys on the policy
    /// existing, not its parameters matching (returns -1, parameters untouched), so the create path reaches fresh
    /// installs only. That is a quiet skip, unlike the <c>22023</c> raise <c>add_continuous_aggregate_policy</c> gives
    /// a differing window, so the compression create can run before this converge.</para>
    /// <para>A fresh store reads back matching and returns 0. A hand-patched minute is re-phased anyway: on a
    /// finish-to-start job it slides every cycle. Only jobs that differ on cadence or phase are altered. Foreign
    /// hypertables keep the #1778 cadence converge and stay off the grid, since <see cref="CompressionPhaseOrder"/>
    /// comes from the collector catalog.</para>
    /// <para>Failure-isolated per job (#1775): an <c>alter_job</c> that fails, usually because a least-privilege
    /// login does not own the job, leaves that table on its old schedule.</para>
    /// </summary>
    public static Task<int> ConvergeCompressionScheduleAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
        => ConvergeCompressionScheduleAsync(connection, logger, CompressionPolicyStateSql, cancellationToken);

    /// <summary>
    /// #4510: warns once per converge run when a heavy table (a <see cref="HeavyCompressAfterOffsetHours"/> key) is on
    /// 6-hour chunks. A table narrowed that far also becomes eligible at N+6 and N+18
    /// (<see cref="RawChunkIntervalPlanner"/>), which can land on another heavy table's hour. The real chunk widths
    /// are not visible to this compile-time map, so it logs. A failed read costs only the warning.
    /// </summary>
    internal static async Task WarnIfHeavyTableOnNarrowChunksAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken)
    {
        if (HeavyCompressAfterOffsetHours.Count == 0)
        {
            return;
        }

        try
        {
            using var probe = new NpgsqlCommand(
                @"
SELECT d.hypertable_name, (EXTRACT(EPOCH FROM d.time_interval) / 3600.0)::integer AS interval_hours
FROM timescaledb_information.dimensions AS d
WHERE d.hypertable_schema = 'collect' AND d.dimension_type = 'Time'",
                connection)
            { CommandTimeout = SetupTimeoutSeconds };

            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (reader.IsDBNull(0) || reader.IsDBNull(1))
                {
                    continue;
                }

                var table = reader.GetString(0);
                var hours = reader.GetInt32(1);

                if (hours == 6 && HeavyCompressAfterOffsetHours.TryGetValue(table, out var offset))
                {
                    logger?.LogWarning(
                        "TimescaleDB: {Hypertable} is a heavy table (compress_after stagger +{Offset}h, #4510) narrowed to 6-hour chunks — its N+6 eligibility hour can collide with another heavy table's own hour; the compile-time stagger map cannot see this, so review the field's chunk widths.",
                        table, offset);
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Compression-schedule converge: could not read chunk intervals for the #4510 narrow-chunk warning: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Test seam for the fallback direction: <paramref name="phasedStateSql"/> is the wide read, and a test supplies a
    /// failing one. A probe failure must cost the phase and nothing else, so an old store keeps the
    /// <see cref="CompressScheduleInterval"/> cadence converge (#1778) instead of returning 0.
    /// <para>The fallback statement (<see cref="CompressionCadenceOnlyStateSql"/>) is not injectable, so a test never
    /// proves the degradation against a statement the product does not ship.</para>
    /// </summary>
    internal static async Task<int> ConvergeCompressionScheduleAsync(
        NpgsqlConnection connection, ILogger? logger, string phasedStateSql, CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        await WarnIfHeavyTableOnNarrowChunksAsync(connection, logger, cancellationToken);

        var desiredSeconds = (long)CompressScheduleSpan.TotalSeconds;

        var stale = new List<(int JobId, string? Hypertable, string? Interval, bool WasFixed, int? WasPhase, int? Phase, string? DesiredCompressAfter)>();

        /* One reader for both statements: the narrow one is the wide one's first four columns in the same
           order, so withPhase decides which ordinals are READ rather than selecting a different shape. The
           #4510 compress_after column is on the WIDE read only — the stagger is scoped to owned hypertables
           the same way the phase is, and the narrow fallback exists for a store that lacks even the older
           phase columns, so it has no business gaining a newer one. */
        async Task ReadStateAsync(string sql, bool withPhase)
        {
            stale.Clear();

            using var probe = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var hypertable = reader.IsDBNull(1) ? null : reader.GetString(1);
                var intervalText = reader.IsDBNull(2) ? null : reader.GetString(2);
                var seconds = reader.IsDBNull(3) ? (long?)null : reader.GetInt64(3);

                var fixedSchedule = withPhase && !reader.IsDBNull(4) && reader.GetBoolean(4);
                var wasPhase = withPhase && !reader.IsDBNull(5) ? reader.GetInt32(5) : (int?)null;

                /* Schema-exact, because CompressionPhaseOrder holds BARE names: a foreign hypertable
                   named like one of ours must not inherit its minute. */
                var ours = withPhase
                    && !reader.IsDBNull(6)
                    && string.Equals(reader.GetString(6), PgSchemaGenerator.CollectSchema, StringComparison.Ordinal);

                /* #4510: present only on the wide read (ordinal 7), NULL for a policy with no compress_after
                   key at all (compress_created_before policies, which this product never creates). */
                var compressAfterSeconds = withPhase && !reader.IsDBNull(7) ? reader.GetInt64(7) : (long?)null;

                /* #3653 LC (Medium security finding): frozen rollups are removed from
                   AggregateCompressionTargets, so without this guard they fall through and get their
                   compression schedule reset to the 1-hour raw cadence on every start. Skip them
                   unconditionally — their schedule is never ours to tune. */
                if (IsFrozenRollupAggregate(hypertable))
                {
                    continue;
                }

                /* The continuous aggregates' compression policies are NOT this converge's to retune (#3581).
                   Their job reports the aggregate's user view as its hypertable (collect / <view>), so it
                   lands in this unscoped read, and its once-a-day cadence would read as stale against the
                   hourly tick — the first start after that family exists would put all twenty on the hourly
                   grid, which is the placement #3581 ruled out. They have their own converge
                   (EnsureAggregateCompressionAsync). Excluded by name on the narrow read, which carries no
                   schema, and by name-in-collect on the wide one, so a foreign hypertable in another schema
                   that happens to share an aggregate's name keeps #1778's cadence converge exactly as before. */
                if (IsAggregateCompressionTarget(hypertable) && (!withPhase || ours))
                {
                    continue;
                }

                int? phase = ours && hypertable is not null && TryCompressionPhaseMinutesFor(hypertable, out var slot)
                    ? slot
                    : null;

                /* #4510: the desired compress_after, for OWNED hypertables only — CompressAfterFor's
                   contract is scoped to the collector catalog, the same reach the phase already has, so a
                   foreign hypertable with a same-named table elsewhere keeps whatever compress_after its
                   own owner set. NULL means "nothing to converge on this axis", matching phase's own null
                   contract just above. Computed straight from the offset map rather than parsed back out of
                   CompressAfterFor's rendered literal — the literal is for the SQL statement, this is for
                   the C# comparison, and going through text twice would be one more place the two could
                   disagree. */
                string? desiredCompressAfter = ours && hypertable is not null ? CompressAfterFor(hypertable) : null;
                var desiredCompressAfterSeconds = ours && hypertable is not null
                    ? (long?)(TimeSpan.FromDays(CompressAfterDays) + TimeSpan.FromHours(HeavyOffsetHoursFor(hypertable))).TotalSeconds
                    : null;

                /* A NULL cadence is the widest wakeup there is, so it counts as stale rather than as
                   "nothing to compare". */
                var cadenceStale = seconds != desiredSeconds;
                var phaseStale = phase is int wanted && (!fixedSchedule || wasPhase != wanted);
                var compressAfterStale = desiredCompressAfterSeconds is long wantedSeconds && compressAfterSeconds != wantedSeconds;

                if (!cadenceStale && !phaseStale && !compressAfterStale)
                {
                    continue;
                }

                stale.Add((
                    Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture),
                    hypertable,
                    intervalText,
                    fixedSchedule,
                    wasPhase,
                    phase,
                    compressAfterStale ? desiredCompressAfter : null));
            }
        }

        try
        {
            await ReadStateAsync(phasedStateSql, withPhase: true);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The wide read names fixed_schedule and initial_start, which entered
               timescaledb_information.jobs later than schedule_interval did. Retry WITHOUT them rather than
               giving up: a store old enough to lack them was converged fine by #1778 before the phase was
               added to this read, and returning 0 here would silently take that away as well. See
               CompressionCadenceOnlyStateSql. */
            /* The catch is deliberately broad — the file's existing tolerant style — so this line must not
               assert a cause it has not established. It states what was observed and what it costs, and
               offers the two candidate reasons as candidates. Raised by review. */
            logger?.LogInformation(
                "TimescaleDB: could not read compression-policy schedules with their phase ({Message}) — retrying without it, so the {Interval} tick (#1778) still converges and only the phase is skipped. The reason is not established here: a job catalog predating fixed_schedule/initial_start fails this way on every start, while a transient store error fails this way once and the next start pins the phases. Either way these policies keep TimescaleDB's finish-to-start scheduling until a phased read succeeds, so they drift through the refresh slots (#3035).",
                ex.Message, CompressScheduleInterval);

            try
            {
                await ReadStateAsync(CompressionCadenceOnlyStateSql, withPhase: false);
            }
            catch (Exception narrow) when (narrow is not OperationCanceledException)
            {
                /* A plain-PostgreSQL store (the views do not exist) or a store hiccup. The caller already
                   gates on the extension; nothing to converge either way. */
                logger?.LogDebug("Compression-schedule converge: could not read policy jobs: {Message}", narrow.Message);
                return 0;
            }
        }

        var converged = 0;
        foreach (var (jobId, hypertable, interval, wasFixed, wasPhase, phase, desiredCompressAfter) in stale)
        {
            try
            {
                if (phase is int slot)
                {
                    using var alter = new NpgsqlCommand(SetCompressionSchedulePhaseSql, connection) { CommandTimeout = SetupTimeoutSeconds };
                    alter.Parameters.AddWithValue(jobId);
                    alter.Parameters.AddWithValue(slot);
                    await alter.ExecuteNonQueryAsync(cancellationToken);
                    converged++;

                    logger?.LogInformation(
                        "TimescaleDB: retuned {Hypertable}'s compression policy from a {Was} tick to {Now} on a fixed :{Phase} schedule (was fixed_schedule={WasFixed}, phase {WasPhase}) — an unpinned policy computes its next start from its last FINISH, so it drifts by its own runtime every cycle and laps the hour through every refresh slot in turn (#3035).",
                        hypertable, interval, CompressScheduleInterval, slot.ToString("00", CultureInfo.InvariantCulture), wasFixed, wasPhase);
                }
                else
                {
                    using var alter = new NpgsqlCommand(SetCompressionScheduleSql, connection) { CommandTimeout = SetupTimeoutSeconds };
                    alter.Parameters.AddWithValue(jobId);
                    await alter.ExecuteNonQueryAsync(cancellationToken);
                    converged++;

                    logger?.LogInformation(
                        "TimescaleDB: retuned {Hypertable}'s compression policy from a {Was} tick to {Now} — that is the longest an already-eligible chunk can now sit uncompressed.",
                        hypertable, interval, CompressScheduleInterval);
                }

                /* #4510: SEPARATE from the cadence/phase alter above — alter_job accepts only one config
                   argument per call and this is its own key, so a mismatch here is retuned with its own
                   statement (SetCompressAfterSql) rather than folded into either branch above. Applied
                   whichever branch ran, since a store can be stale on compress_after alone (its cadence and
                   phase already converged) as easily as it can be stale on all three. */
                if (desiredCompressAfter is not null)
                {
                    using var stagger = new NpgsqlCommand(SetCompressAfterSql, connection) { CommandTimeout = SetupTimeoutSeconds };
                    stagger.Parameters.AddWithValue(jobId);
                    stagger.Parameters.AddWithValue(desiredCompressAfter);
                    await stagger.ExecuteNonQueryAsync(cancellationToken);

                    logger?.LogInformation(
                        "TimescaleDB: retuned {Hypertable}'s compression policy onto its own {CompressAfter} eligibility delay (#4510) — spreading which hour each heavy table's chunks become eligible keeps the nightly compression burst from landing on all of them at once.",
                        hypertable, desiredCompressAfter);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Could not converge {Hypertable}'s compression policy (job {JobId}) onto a {Interval} tick — it keeps its {Was} cadence and its old schedule, so its newest closed chunk stays uncompressed longer and its tick keeps drifting through the refresh slots (often a permission issue: the store login must own the job): {Message}",
                    hypertable, jobId, CompressScheduleInterval, interval, ex.Message);
            }
        }

        if (converged > 0)
        {
            logger?.LogInformation(
                "TimescaleDB: {Converged}/{Total} compression policies converged onto a {Interval} tick and, where the hypertable is ours, onto the compression phase grid (#1778 — TimescaleDB's own default for 1-day chunks is 12 hours; #3035 — an unpinned policy drifts finish-to-start).",
                converged, stale.Count, CompressScheduleInterval);
        }

        return converged;
    }

    /// <summary>The V23 non-catalog hypertable: the per-run observability log. Bare name — the connection's
    /// <c>collect,config,public</c> search path resolves it to <c>collect.collection_log</c>, exactly like the
    /// collector tables' bare TargetTable names.</summary>
    public const string CollectionLogTable = "collection_log";

    /// <summary>collection_log's partition (prefix time) column.</summary>
    public const string CollectionLogTimeColumn = "collection_time";

    /// <summary>
    /// The authoritative conversion and compression of <c>collection_log</c>, a hypertable since V23 but outside the
    /// collector catalog, so <see cref="ConvertToHypertablesAsync"/> and <see cref="ApplyCompressionPolicyAsync"/> never
    /// reach it. The worker calls it after <see cref="TryEnableAsync"/> creates the extension. Migrations run before
    /// <c>CREATE EXTENSION</c>, so a fresh store's V23 guard skips the conversion and this heals it. It uses the
    /// raw-name overloads (<see cref="CreateHypertableSql(string, string)"/>, <c>migrate_data</c> moves existing rows)
    /// and compresses by <see cref="CollectionLogSegmentBy"/> at <see cref="CompressAfterDays"/>. Idempotent
    /// (<c>if_not_exists</c>). <see cref="SetupTimeoutSeconds"/> covers a large first <c>migrate_data</c>.
    /// <para>Settings change (#4951): a table V23 converts is enabled with <c>server_id</c> alone and V23 adds no
    /// compression policy (#8275), so this adds it after the ALTER, on the hourly cadence and its phase minute. The
    /// ALTER moves the hypertable to the new segment-by. Compressed chunks keep their settings, so no chunk is rewritten.
    /// It runs only when the settings differ, in its own transaction, waiting at most
    /// <see cref="HourlyDdlLockTimeout"/> (<see cref="TryRunBoundedDdlAsync"/>). Changing settings while compressed
    /// chunks exist needs TimescaleDB <see cref="CompressionSettingsChangeWithCompressedChunksFrom"/>, and on an older
    /// store the ALTER is not attempted (<see cref="CollectionLogSettingsChangeBlockedAsync"/>).</para>
    /// <para>Failure-isolated per step: a failed step logs what it left unchanged, the pass returns <c>false</c> and the
    /// next pass retries. A failed conversion leaves a plain table whose DELETE-based retention (DarlingRetention) still
    /// honors the horizon. A settings change that fails for any reason but a busy lock still lets the policy step run,
    /// because no other step adds a missing policy. A busy lock ends the pass before the policy step, which could queue
    /// behind the same lock.</para>
    /// </summary>
    public static async Task<bool> EnsureCollectionLogHypertableAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            using var convert = new NpgsqlCommand(CreateHypertableSql(CollectionLogTable, CollectionLogTimeColumn), connection) { CommandTimeout = SetupTimeoutSeconds };
            await convert.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "collection_log could not be converted to a hypertable, so it keeps its current form (as a plain table, its DELETE-based retention still honors its horizon); the next pass tries again: {Message}",
                ex.Message);
            return false;
        }

        /* #3817: same guard as the collector sweep's, same reason — the enable ALTER takes an
           AccessExclusiveLock even when it changes nothing (measured; CompressionEnabledStateSql carries
           the measurement), and this method is now on the hourly tick rather than only the start path.
           collection_log is written by every collector cycle, so the convoy applies to it as much as to
           the collector tables. Its own read because this method takes no set from its caller; one row
           back, and a null answer issues the ALTER exactly as before. */
        var converged = await ReadTablesNeedingCompressionEnableAsync(connection, logger, cancellationToken);
        var settingsFailed = false;
        if (converged is null || !converged.Contains(CollectionLogTable))
        {
            if (!await CollectionLogSettingsChangeBlockedAsync(connection, logger, cancellationToken))
            {
                var outcome = await TryRunBoundedDdlAsync(
                    connection, new[] { EnableCompressionSql(CollectionLogTable) }, logger,
                    "collection_log's compression settings", cancellationToken);
                switch (outcome)
                {
                    /* The table is busy, and the policy step could queue behind the same lock: the next pass does both. */
                    case BoundedDdlOutcome.LockBusy:
                        return false;

                    /* The table keeps its current settings and stays compressible under them, so the policy step
                       still runs; the pass reports the failure after it. */
                    case BoundedDdlOutcome.Failed:
                        settingsFailed = true;
                        break;
                }
            }
        }

        try
        {
            using var policy = new NpgsqlCommand(AddCompressionPolicySql(CollectionLogTable), connection) { CommandTimeout = SetupTimeoutSeconds };
            await policy.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "collection_log's compression policy could not be added; a policy that already exists keeps running, and the next pass tries again: {Message}",
                ex.Message);
            return false;
        }

        if (settingsFailed)
        {
            return false;
        }

        logger?.LogInformation("TimescaleDB: collection_log is a hypertable with a {Days}d compression policy", CompressAfterDays);
        return true;
    }

    /// <summary>
    /// Adds the attention_events compression policy (#9267): the <c>compress_after</c> and cadence of
    /// <see cref="AddCompressionPolicySql(string)"/>, plus an <c>initial_start</c> of
    /// <see cref="AttentionEventsCompressionFirstRunDelay"/> from now. <c>if_not_exists</c> returns -1 against an
    /// existing policy, so a running policy keeps its schedule.
    /// </summary>
    public static string AddAttentionEventsCompressionPolicySql() =>
        $"SELECT add_compression_policy('{AttentionEventsTable}', compress_after => INTERVAL '{CompressAfterFor(AttentionEventsTable)}', schedule_interval => INTERVAL '{CompressScheduleInterval}', if_not_exists => true, "
        + $"initial_start => now() + INTERVAL '{AttentionEventsCompressionFirstRunDelay.TotalMinutes.ToString(CultureInfo.InvariantCulture)} minutes')";

    /// <summary>
    /// Sets <c>maxchunks_to_compress</c> on the attention_events compression job (#9267), only when it differs from
    /// <see cref="AttentionEventsCompressionChunkCap"/> (<c>$1</c>, an integer), so a converged store issues no
    /// <c>alter_job</c>. The policy function has no argument for the key, so it goes into the job's config with
    /// <c>jsonb_set</c>. Only <c>config</c> is named, so the schedule, <c>next_start</c> and a paused job stay as they
    /// are (TimescaleDB 2.32.1). Returns a row for each job changed.
    /// </summary>
    public const string SetAttentionEventsChunkCapSql = @"
SELECT alter_job(j.job_id, config => jsonb_set(j.config, '{maxchunks_to_compress}', to_jsonb($1::int)))
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_compression'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '" + AttentionEventsTable + @"'
AND   (j.config ->> 'maxchunks_to_compress') IS DISTINCT FROM $1::int::text";

    /// <summary>Whether <c>collect.attention_events</c> is a hypertable now: false on a store without TimescaleDB, and on a
    /// store whose attention table is still plain (its heap was over <see cref="AttentionConversionMaxHeapBytes"/>, or the swap
    /// has not run), where neither compression statement can work.</summary>
    private const string AttentionEventsIsHypertableSql =
        "SELECT EXISTS (SELECT 1 FROM timescaledb_information.hypertables WHERE hypertable_schema = 'collect' AND hypertable_name = '" + AttentionEventsTable + "')";

    /// <summary>
    /// Compression for <c>collect.attention_events</c> (#9216): settings (segmentby <see cref="AttentionEventsSegmentBy"/>)
    /// and the policy at <see cref="CompressAfterDays"/>. The table is a hypertable (V277, #8967) but is in no compression
    /// list: <see cref="ApplyCompressionPolicyAsync"/> walks <see cref="HypertableTables"/>, which leaves out entries that
    /// declare <see cref="ICollectorSchemaInfo.CompressionOffGrid"/>. This is
    /// <see cref="EnsureCollectionLogHypertableAsync"/>'s settings and policy steps for a table the grid does not own:
    /// no phase slot, so the band, worker sizing and <see cref="HypertableCount"/> do not move. The schedule converge still
    /// keeps its cadence and <c>compress_after</c> (it keys on ownership, not phase).
    /// <para>Nothing updates or deletes an attention row outside retention, so compressed chunks are never rewritten by a
    /// writer. The legacy copy (#8967) only inserts, and a compressed chunk takes inserts.</para>
    /// <para>The ALTER takes an ACCESS EXCLUSIVE lock even when it changes nothing (#3817), so it runs only when settings
    /// differ, in its own transaction, waiting at most <see cref="HourlyDdlLockTimeout"/> (#4951). A busy lock ends the
    /// pass before the policy step. Another failure still lets the policy step run, as for collection_log. A table that
    /// is not a hypertable is left alone, and the conversion step names why.</para>
    /// <para>#9267: the policy's first run is <see cref="AttentionEventsCompressionFirstRunDelay"/> after it is added, and
    /// the job takes <see cref="AttentionEventsCompressionChunkCap"/> as <c>maxchunks_to_compress</c>, so weeks of
    /// uncompressed events compress over several hourly runs and not in one at restart.</para>
    /// <para>Returns true only when the table is a hypertable with the settings and the policy in place.</para>
    /// </summary>
    public static async Task<bool> EnsureAttentionEventsCompressionAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            using var probe = new NpgsqlCommand(AttentionEventsIsHypertableSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            if (await probe.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return false;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Could not read whether attention_events is a hypertable, so its compression is left for the next pass (#9216): {Message}", ex.Message);
            return false;
        }

        var converged = await ReadTablesNeedingCompressionEnableAsync(connection, logger, cancellationToken);
        var settingsFailed = false;
        if (converged is null || !converged.Contains(AttentionEventsTable))
        {
            var outcome = await TryRunBoundedDdlAsync(
                connection, new[] { EnableCompressionSql(AttentionEventsTable) }, logger,
                "attention_events's compression settings", cancellationToken);
            switch (outcome)
            {
                /* The table is busy, and the policy step could queue behind the same lock: the next pass does both. */
                case BoundedDdlOutcome.LockBusy:
                    return false;

                case BoundedDdlOutcome.Failed:
                    settingsFailed = true;
                    break;
            }
        }

        try
        {
            using var policy = new NpgsqlCommand(AddAttentionEventsCompressionPolicySql(), connection) { CommandTimeout = SetupTimeoutSeconds };
            await policy.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "attention_events's compression policy could not be added; a policy that already exists keeps running, and the next pass tries again: {Message}",
                ex.Message);
            return false;
        }

        /* #9267: the cap on how many chunks one run compresses, so a backlog goes over several runs. */
        try
        {
            using var cap = new NpgsqlCommand(SetAttentionEventsChunkCapSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            cap.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Integer, AttentionEventsCompressionChunkCap);
            await cap.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "attention_events's compression policy could not be capped at {Cap} chunks a run; the next pass tries again: {Message}",
                AttentionEventsCompressionChunkCap, ex.Message);
            return false;
        }

        return !settingsFailed;
    }

    /// <summary>
    /// Whether the store cannot take a compression-settings change (#4951): only below
    /// <see cref="CompressionSettingsChangeWithCompressedChunksFrom"/> and only while a chunk is compressed. An unknown
    /// version is not blocked, the opposite of <see cref="SchedulerRecoversNegativeInfinity"/> for the mirror reason:
    /// treating a new store as old would keep it on the old setting forever, while trying the ALTER on an old one costs
    /// a rolled-back statement and a log line. Pure, so the arms pin.
    /// </summary>
    public static bool CompressionSettingsChangeBlocked(Version? timescaleVersion, bool hasCompressedChunks)
        => hasCompressedChunks && timescaleVersion is not null && timescaleVersion < CompressionSettingsChangeWithCompressedChunksFrom;

    /// <summary>The TimescaleDB version and whether the <c>collect</c> table in $1 has a compressed chunk, in one round
    /// trip (collection_log since #4951, perfmon_stats since #5574).</summary>
    private const string SettingsChangeStateSql = @"
SELECT (SELECT e.extversion FROM pg_extension AS e WHERE e.extname = 'timescaledb'),
       EXISTS (SELECT 1
               FROM timescaledb_information.chunks AS c
               WHERE c.hypertable_schema = 'collect'
               AND   c.hypertable_name = $1
               AND   c.is_compressed)";

    /// <summary>
    /// Whether collection_log's settings change must wait for a newer TimescaleDB (#4951, see
    /// <see cref="CompressionSettingsChangeBlocked"/>). It logs one Information line on each pass that finds the settings
    /// differ, so the line says what changes it. A failed read is not a block: the ALTER is attempted.
    /// </summary>
    private static Task<bool> CollectionLogSettingsChangeBlockedAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken)
        => SettingsChangeBlockedAsync(connection, CollectionLogTable, logger, cancellationToken);

    /// <summary>
    /// <see cref="CollectionLogSettingsChangeBlockedAsync"/> for any <c>collect</c> table (#5574 asks it for
    /// perfmon_stats). Every table that asks has a segmentby on top of plain <c>server_id</c>, so "keeps compressing by
    /// server_id" is true of each.
    /// </summary>
    private static async Task<bool> SettingsChangeBlockedAsync(NpgsqlConnection connection, string table, ILogger? logger, CancellationToken cancellationToken)
    {
        Version? version;
        bool hasCompressedChunks;
        try
        {
            using var command = new NpgsqlCommand(SettingsChangeStateSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            command.Parameters.AddWithValue(table);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return false;
            }

            version = ParseTimescaleVersion(reader.IsDBNull(0) ? null : reader.GetString(0));
            hasCompressedChunks = !reader.IsDBNull(1) && reader.GetBoolean(1);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Could not read the TimescaleDB version or {Table}'s compressed chunks, so the compression settings change is attempted (#4951): {Message}", table, ex.Message);
            return false;
        }

        if (!CompressionSettingsChangeBlocked(version, hasCompressedChunks))
        {
            return false;
        }

        logger?.LogInformation(
            "TimescaleDB: {Table} keeps compressing {Keeps}: TimescaleDB {Version} cannot change compression settings while compressed chunks exist, and {Floor} and later can. Each hourly pass checks again, so the change applies after the extension is upgraded (#4951, #5574, #11404)",
            table, CompressionOrderByFor(table) is null ? "by server_id" : "in its current order", version, CompressionSettingsChangeWithCompressedChunksFrom);
        return true;
    }

    /* ---------------- perfmon_stats chunk re-group (#5574) ---------------- */

    /// <summary>
    /// How many days back the perfmon chunk re-group reaches (#5574): the web and MCP trend reads' 30-day raw reach.
    /// An older chunk is never read by the one-counter trend and ages out with retention.
    /// </summary>
    public const int PerfmonRegroupReachDays = 30;

    /// <summary>Chunks in a row that fail (not a busy lock) before the drain stops: a condition that fails one chunk (a full
    /// disk, a missing privilege) fails the next one too, and each attempt decompresses a whole chunk first. The next
    /// hourly check starts it again.</summary>
    internal const int PerfmonRegroupFailureLimit = 3;

    /// <summary>Rewrites of one chunk a busy lock may cost before the drain stops trying it for the life of the process (#10007): the probe that
    /// found a reader on the chunk, or a decompress that rolled back at its final lock, each count. A held chunk would otherwise be tried at every
    /// hourly start.</summary>
    internal const int PerfmonRegroupLostRewriteLimit = 3;

    /// <summary>
    /// How many times the compress half of one chunk's re-group is tried (#5574). The decompress has committed, so a busy
    /// lock is worth a short retry. After the last try the compression policy compresses the chunk with the
    /// hypertable's current grouping.
    /// </summary>
    internal const int PerfmonRegroupCompressAttempts = 3;

    /// <summary>The version, whether the per-chunk settings view exists, and perfmon_stats's own segmentby, in one round
    /// trip. The view test is <c>to_regclass</c>, which answers NULL rather than raising on a store without it.</summary>
    private const string PerfmonRegroupStateSql = @"
SELECT (SELECT e.extversion FROM pg_extension AS e WHERE e.extname = 'timescaledb'),
       to_regclass('timescaledb_information.chunk_compression_settings') IS NOT NULL,
       (SELECT string_agg(cs.attname, ', ' ORDER BY cs.segmentby_column_index)
        FROM timescaledb_information.compression_settings AS cs
        WHERE cs.hypertable_schema = 'collect'
        AND   cs.hypertable_name = $1
        AND   cs.segmentby_column_index IS NOT NULL)";

    /// <summary>
    /// The compressed perfmon_stats chunks inside the reach that were compressed with another grouping, newest first:
    /// $1 the reach in days, $2 the wanted grouping in the per-chunk view's spelling. Each chunk's own setting is read,
    /// since the hypertable's setting says nothing about a chunk compressed before it changed. <c>range_end</c> is a real
    /// instant, so it compares to <c>now()</c> without a time zone step. The LEFT JOIN (#5574) counts a compressed chunk
    /// with no per-chunk settings row as the old grouping, and the drain's done-set stops any loop over it.
    /// </summary>
    private const string PerfmonRegroupCandidatesSql = @"
SELECT format('%I.%I', c.chunk_schema, c.chunk_name), s.segmentby
FROM timescaledb_information.chunks AS c
LEFT JOIN timescaledb_information.chunk_compression_settings AS s
  ON s.chunk = to_regclass(format('%I.%I', c.chunk_schema, c.chunk_name))
WHERE c.hypertable_schema = 'collect'
AND   c.hypertable_name = $3
AND   c.is_compressed
AND   c.range_end > now() - make_interval(days => $1)
AND   s.segmentby IS DISTINCT FROM $2
ORDER BY c.range_start DESC";

    /// <summary>
    /// Why the perfmon chunk re-group cannot run now, or <c>null</c> when it can (#5574). Pure, so the arms pin. In order:
    /// a TimescaleDB below <see cref="CompressionSettingsChangeWithCompressedChunksFrom"/>, no per-chunk settings view
    /// (<see cref="PerChunkCompressionSettingsViewFrom"/>), and a hypertable without the wanted grouping yet (a chunk
    /// compressed now would get the old grouping again). An unknown version is not a reason, as in
    /// <see cref="CompressionSettingsChangeBlocked"/>.
    /// </summary>
    internal static string? PerfmonRegroupBlockedReason(
        Version? timescaleVersion, bool hasPerChunkSettingsView, string? hypertableSegmentBy,
        string table = PerfmonStatsTable, string wantedSegmentBy = PerfmonStatsSegmentBy)
    {
        if (timescaleVersion is not null && timescaleVersion < CompressionSettingsChangeWithCompressedChunksFrom)
        {
            return $"TimescaleDB {timescaleVersion} cannot change compression settings while compressed chunks exist, so {table} was never re-grouped";
        }

        if (!hasPerChunkSettingsView)
        {
            return $"this TimescaleDB has no timescaledb_information.chunk_compression_settings (added in {PerChunkCompressionSettingsViewFrom}), so a chunk's grouping cannot be read";
        }

        if (!string.Equals(hypertableSegmentBy, wantedSegmentBy, StringComparison.Ordinal))
        {
            return $"{table} still has segmentby '{hypertableSegmentBy ?? "(none)"}', not '{wantedSegmentBy}' (the settings change has not applied), and a chunk compressed now would get the old grouping again";
        }

        return null;
    }

    /// <summary>A compressed chunk inside the reach that was compressed with other settings than its hypertable now has: a perfmon_stats
    /// chunk compressed with another grouping (#5574), or (#10007) an aggregate's chunk compressed in its old order, whose
    /// <paramref name="Table"/> is the aggregate's view name and whose <paramref name="Wanted"/> is the hypertable's settings. A null
    /// <paramref name="Wanted"/> is perfmon_stats's wanted grouping, <see cref="PerfmonStatsChunkSegmentBy"/>.</summary>
    internal readonly record struct PerfmonRegroupCandidate(string Chunk, string? OldSegmentBy, string Table = PerfmonStatsTable, string? Wanted = null);

    /// <summary>What <see cref="RegroupPerfmonChunkAsync"/> did to one chunk.</summary>
    internal enum PerfmonRegroupChunkResult
    {
        /// <summary>Decompressed and compressed again with the wanted grouping.</summary>
        Regrouped,

        /// <summary>The decompress could not get its lock in time, so nothing changed.</summary>
        LockBusy,

        /// <summary>The decompress failed and rolled back, so nothing changed.</summary>
        Failed,

        /// <summary>The decompress was cancelled, by its statement cap (<see cref="PerfmonRegroupStatementTimeoutSeconds"/>) or by
        /// the server (a shorter <c>statement_timeout</c>, a cancel), and rolled back, so nothing changed. The drain does not try the chunk again while the process lives.</summary>
        TimedOut,

        /// <summary>The chunk was gone (retention dropped it; the chunk catalog confirmed it) when the decompress, or the
        /// compress after it, asked for it, so nothing failed and there is nothing left to do.</summary>
        Gone,

        /// <summary>The decompress committed and the compress did not (a busy lock on every try, a failure, or the
        /// service stopping): the chunk is uncompressed and the compression policy compresses it with the wanted grouping.</summary>
        LeftUncompressed,
    }

    /// <summary>One chunk's result, the rows it held (-1 when the count failed) and how long it took.</summary>
    internal readonly record struct PerfmonRegroupChunkOutcome(PerfmonRegroupChunkResult Result, long Rows, TimeSpan Elapsed);

    /// <summary>The longest one re-group statement (the decompress, the compress) may run before the client gives up on it
    /// (#5574): 30 minutes, far above the ~90-180 s a 13 M-row chunk takes, so only a chunk several times that size, or a
    /// store that is struggling, reaches it. The service's stopping token cancels a statement long before.</summary>
    internal const int PerfmonRegroupStatementTimeoutSeconds = 1800;

    /// <summary>The state of the candidates read (#5574): which of the three things the old <c>null</c> stood for it was.</summary>
    internal enum PerfmonRegroupReadStatus
    {
        /// <summary>The gate is open and the catalog was read; the list may be empty (converged).</summary>
        Candidates,

        /// <summary>The gate is closed (<see cref="PerfmonRegroupBlockedReason"/>); the reason is in the detail.</summary>
        Blocked,

        /// <summary>The catalog could not be read; the error message is in the detail.</summary>
        ReadFailed,
    }

    /// <summary>One candidates read: its status, the chunks (empty unless <see cref="PerfmonRegroupReadStatus.Candidates"/>),
    /// and the reason or error text for the other two.</summary>
    internal readonly record struct PerfmonRegroupRead(
        PerfmonRegroupReadStatus Status, IReadOnlyList<PerfmonRegroupCandidate> Candidates, string? Detail, IReadOnlyList<string>? LeftOutNoCompressionPolicy = null);

    /// <summary>The configured fleet retention of the perfmon collector in days, or <c>null</c> when it could not be read
    /// (#5574). The drain clamps its reach to it.</summary>
    internal static async Task<int?> ReadPerfmonRetentionDaysAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        try
        {
            using var command = new NpgsqlCommand(
                "SELECT retention_days FROM config.config_collector_schedules WHERE server_id IS NULL AND lower(collector_name) = $1 AND retention_days >= 1 LIMIT 1",
                connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            command.Parameters.AddWithValue(PerfmonStatsTable);
            var value = await command.ExecuteScalarAsync(cancellationToken);
            return DarlingRetentionHorizons.ResolveFleetRetentionDays(PerfmonStatsTable, value is int days ? days : (int?)null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// The compressed perfmon_stats chunks inside the reach that still have the old grouping, newest first (#5574), as a
    /// <see cref="PerfmonRegroupRead"/>: the candidates (empty means converged), the gate blocked it
    /// (<see cref="PerfmonRegroupBlockedReason"/>, one Debug line), or the catalog could not be read.
    /// <para>The drain repeats this before every chunk. The hypertable's setting is checked each time because compressing
    /// under the old one would undo the work, and a chunk the policy compressed meanwhile drops out on its own.</para>
    /// </summary>
    internal static Task<PerfmonRegroupRead> ReadPerfmonRegroupCandidatesAsync(
        NpgsqlConnection connection, ILogger? logger, int reachDays, CancellationToken cancellationToken)
        => ReadRegroupCandidatesAsync(connection, logger, reachDays, PerfmonStatsTable, PerfmonStatsSegmentBy, PerfmonStatsChunkSegmentBy, cancellationToken);

    /// <summary><see cref="ReadPerfmonRegroupCandidatesAsync"/> for file_io_stats (#11222): its chunks compressed by <c>server_id</c> alone.</summary>
    internal static Task<PerfmonRegroupRead> ReadFileIoRegroupCandidatesAsync(
        NpgsqlConnection connection, ILogger? logger, int reachDays, CancellationToken cancellationToken)
        => ReadRegroupCandidatesAsync(connection, logger, reachDays, FileIoStatsTable, FileIoStatsSegmentBy, FileIoStatsChunkSegmentBy, cancellationToken);

    /* ---------------- query_stats chunk recompress (#11404) ---------------- */

    /// <summary>How many days of the raw tier's retention the query_stats recompress leaves unreached (#11404): a chunk whose upper bound is within this many
    /// days of the raw purge's cutoff is dropped before a rewrite could pay off, and the drain reaches chunks newest first, so a busy lock can hold a chunk
    /// for several hourly starts.</summary>
    public const int QueryStatsRegroupRetentionMarginDays = 1;

    /// <summary>The multiple of a chunk's uncompressed size that must be free before the drain decompresses it (#11404): the decompressed heap, and about the
    /// same again in WAL and index writes before the compress half frees it.</summary>
    internal const int QueryStatsRegroupFreeDiskMultiplier = 2;

    /// <summary>Free bytes kept beyond <see cref="QueryStatsRegroupFreeDiskMultiplier"/> times the chunk (#11404): 1 GiB, room for the collectors' own writes and
    /// the compressed copy while the rewrite runs.</summary>
    internal const long QueryStatsRegroupFreeDiskHeadroomBytes = 1L << 30;

    /// <summary>The free bytes the query_stats recompress needs before it decompresses a chunk of <paramref name="uncompressedBytes"/> (#11404). Pure, so the
    /// bar pins.</summary>
    internal static long QueryStatsRegroupNeededFreeBytes(long uncompressedBytes)
        => checked((QueryStatsRegroupFreeDiskMultiplier * Math.Max(0, uncompressedBytes)) + QueryStatsRegroupFreeDiskHeadroomBytes);

    /// <summary>
    /// The compressed query_stats chunks inside the reach ($1 days) whose own settings differ from the hypertable's,
    /// newest first (#11404). Both sides come from the settings views, as <see cref="AggregateRecompressCandidatesSql"/>
    /// reads them, so they are spelled alike on any TimescaleDB release. Segmentby and orderby are both compared.
    /// A compressed chunk with no per-chunk settings row counts as old.
    /// </summary>
    private const string QueryStatsRegroupCandidatesSql = $@"
SELECT format('%I.%I', c.chunk_schema, c.chunk_name),
       CASE WHEN s.chunk IS NULL THEN NULL ELSE 'segmentby ' || coalesce(s.segmentby, '(none)') || ', orderby ' || coalesce(s.orderby, '(none)') END,
       'segmentby ' || coalesce(hs.segmentby, '(none)') || ', orderby ' || coalesce(hs.orderby, '(none)')
FROM timescaledb_information.chunks AS c
JOIN timescaledb_information.hypertable_compression_settings AS hs
  ON hs.hypertable = to_regclass('collect.{QueryStatsTable}')
LEFT JOIN timescaledb_information.chunk_compression_settings AS s
  ON s.chunk = to_regclass(format('%I.%I', c.chunk_schema, c.chunk_name))
WHERE c.hypertable_schema = 'collect'
AND   c.hypertable_name = '{QueryStatsTable}'
AND   c.is_compressed
AND   c.range_end > now() - make_interval(days => $1)
AND   (s.segmentby IS DISTINCT FROM hs.segmentby OR s.orderby IS DISTINCT FROM hs.orderby)
ORDER BY c.range_start DESC";

    /// <summary>
    /// Why the query_stats recompress cannot run now, or <c>null</c> when it can (#11404). Pure, so the arms pin. In order:
    /// a TimescaleDB below <see cref="CompressionSettingsChangeWithCompressedChunksFrom"/>, no per-chunk or per-hypertable
    /// settings view (<see cref="PerChunkCompressionSettingsViewFrom"/>), and a hypertable without
    /// <see cref="QueryStatsOrderBy"/> yet (a chunk compressed now would get the old order again). An unknown version is
    /// not a reason, as in <see cref="CompressionSettingsChangeBlocked"/>.
    /// </summary>
    internal static string? QueryStatsRegroupBlockedReason(Version? timescaleVersion, bool hasViews, string? hypertableOrderBy)
    {
        if (timescaleVersion is not null && timescaleVersion < CompressionSettingsChangeWithCompressedChunksFrom)
        {
            return $"TimescaleDB {timescaleVersion} cannot change compression settings while compressed chunks exist, so {QueryStatsTable} was never recompressed in a new order";
        }

        if (!hasViews)
        {
            return $"this TimescaleDB has no timescaledb_information.chunk_compression_settings or hypertable_compression_settings (added in {PerChunkCompressionSettingsViewFrom}), so a chunk's order cannot be compared with its hypertable's";
        }

        if (!string.Equals(hypertableOrderBy, QueryStatsOrderBy, StringComparison.Ordinal))
        {
            return $"{QueryStatsTable} still has orderby '{hypertableOrderBy ?? "(none)"}', not '{QueryStatsOrderBy}' (the settings change has not applied), and a chunk compressed now would get the old order again";
        }

        return null;
    }

    /// <summary><see cref="ReadPerfmonRegroupCandidatesAsync"/> for query_stats (#11404): its compressed chunks whose segmentby or orderby differs from the hypertable's,
    /// which is <see cref="QueryStatsOrderBy"/> once the gate is open.</summary>
    internal static async Task<PerfmonRegroupRead> ReadQueryStatsRegroupCandidatesAsync(
        NpgsqlConnection connection, ILogger? logger, int reachDays, CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var candidates = new List<PerfmonRegroupCandidate>();
        try
        {
            Version? version;
            bool hasViews;
            string? current;
            using (var state = new NpgsqlCommand(QueryStatsRegroupStateSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds })
            await using (var reader = await state.ExecuteReaderAsync(cancellationToken))
            {
                if (!await reader.ReadAsync(cancellationToken))
                {
                    return new PerfmonRegroupRead(PerfmonRegroupReadStatus.ReadFailed, candidates, "the state query returned no row");
                }

                if (reader.IsDBNull(0))
                {
                    return new PerfmonRegroupRead(PerfmonRegroupReadStatus.Blocked, candidates, "TimescaleDB is not installed");
                }

                version = ParseTimescaleVersion(reader.GetString(0));
                hasViews = !reader.IsDBNull(1) && reader.GetBoolean(1) && !reader.IsDBNull(2) && reader.GetBoolean(2);
                current = reader.IsDBNull(3) ? null : reader.GetString(3);
            }

            var blocked = QueryStatsRegroupBlockedReason(version, hasViews, current);
            if (blocked is not null)
            {
                logger?.LogDebug("TimescaleDB: {Table} chunks are not recompressed now: {Reason} (#11404)", QueryStatsTable, blocked);
                return new PerfmonRegroupRead(PerfmonRegroupReadStatus.Blocked, candidates, blocked);
            }

            using var find = new NpgsqlCommand(QueryStatsRegroupCandidatesSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            find.Parameters.AddWithValue(reachDays);
            await using var chunks = await find.ExecuteReaderAsync(cancellationToken);
            while (await chunks.ReadAsync(cancellationToken))
            {
                candidates.Add(new PerfmonRegroupCandidate(
                    chunks.GetString(0), chunks.IsDBNull(1) ? null : chunks.GetString(1), QueryStatsTable, chunks.IsDBNull(2) ? null : chunks.GetString(2)));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The drain logs this one (a Warning the first time in the process, then Debug), so it is not logged here. */
            return new PerfmonRegroupRead(PerfmonRegroupReadStatus.ReadFailed, new List<PerfmonRegroupCandidate>(), ex.Message);
        }

        return new PerfmonRegroupRead(PerfmonRegroupReadStatus.Candidates, candidates, null);
    }

    /// <summary>
    /// A query_stats chunk's uncompressed size in bytes, or <c>null</c> when the catalog cannot say (#11404). Read from <c>chunk_compression_stats</c>
    /// (<c>before_compression_total_bytes</c>: heap, index and TOAST before the chunk was compressed), the figure a decompress puts back on disk.
    /// </summary>
    internal static async Task<long?> ReadChunkUncompressedBytesAsync(NpgsqlConnection connection, string chunk, CancellationToken cancellationToken)
    {
        try
        {
            using var command = new NpgsqlCommand(
                $"SELECT s.before_compression_total_bytes FROM chunk_compression_stats('collect.{QueryStatsTable}') AS s WHERE format('%I.%I', s.chunk_schema, s.chunk_name) = $1",
                connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            command.Parameters.AddWithValue(chunk);
            var value = await command.ExecuteScalarAsync(cancellationToken);
            return value is null or DBNull ? null : Convert.ToInt64(value, CultureInfo.InvariantCulture);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    private static async Task<PerfmonRegroupRead> ReadRegroupCandidatesAsync(
        NpgsqlConnection connection, ILogger? logger, int reachDays, string table, string wantedSegmentBy, string wantedChunkSegmentBy,
        CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var candidates = new List<PerfmonRegroupCandidate>();
        try
        {
            Version? version;
            bool hasView;
            string? current;
            using (var state = new NpgsqlCommand(PerfmonRegroupStateSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds })
            await using (var reader = await ExecuteStateReaderAsync(state, table, cancellationToken))
            {
                if (!await reader.ReadAsync(cancellationToken))
                {
                    return new PerfmonRegroupRead(PerfmonRegroupReadStatus.ReadFailed, candidates, "the state query returned no row");
                }

                version = ParseTimescaleVersion(reader.IsDBNull(0) ? null : reader.GetString(0));
                hasView = !reader.IsDBNull(1) && reader.GetBoolean(1);
                current = reader.IsDBNull(2) ? null : reader.GetString(2);
            }

            var blocked = PerfmonRegroupBlockedReason(version, hasView, current, table, wantedSegmentBy);
            if (blocked is not null)
            {
                logger?.LogDebug("TimescaleDB: {Table} chunks are not re-grouped now: {Reason} (#5574, #11222)", table, blocked);
                return new PerfmonRegroupRead(PerfmonRegroupReadStatus.Blocked, candidates, blocked);
            }

            using var find = new NpgsqlCommand(PerfmonRegroupCandidatesSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            find.Parameters.AddWithValue(reachDays);
            find.Parameters.AddWithValue(wantedChunkSegmentBy);
            find.Parameters.AddWithValue(table);
            await using var chunks = await find.ExecuteReaderAsync(cancellationToken);
            while (await chunks.ReadAsync(cancellationToken))
            {
                candidates.Add(new PerfmonRegroupCandidate(chunks.GetString(0), chunks.IsDBNull(1) ? null : chunks.GetString(1), table, wantedChunkSegmentBy));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The drain logs this one (a Warning the first time in the process, then Debug), so it is not logged here. */
            return new PerfmonRegroupRead(PerfmonRegroupReadStatus.ReadFailed, new List<PerfmonRegroupCandidate>(), ex.Message);
        }

        return new PerfmonRegroupRead(PerfmonRegroupReadStatus.Candidates, candidates, null);
    }

    private static Task<NpgsqlDataReader> ExecuteStateReaderAsync(NpgsqlCommand state, string table, CancellationToken cancellationToken)
    {
        state.Parameters.AddWithValue(table);
        return state.ExecuteReaderAsync(cancellationToken);
    }

    /// <summary>
    /// Re-groups one perfmon_stats chunk that was compressed by <c>server_id</c> alone, so a one-counter trend read skips
    /// other counters' batches as it does on a chunk compressed after the settings change (#5574).
    /// <para>The settings change (<see cref="PerfmonStatsSegmentBy"/>) reaches only chunks compressed after it
    /// (<see cref="EnsureCollectionLogHypertableAsync"/>), and the trend read reaches 30 days while chunks compress after a
    /// day, so old-shape chunks would be read for most of a month. The drain (<see cref="PerfmonRegroupDrain"/>) calls this
    /// for chunks inside <see cref="PerfmonRegroupReachDays"/>. Older ones go with retention.</para>
    /// <para>Two transactions, because of when the lock escalates. <c>decompress_chunk</c> holds EXCLUSIVE, which lets reads
    /// go on, until it takes ACCESS EXCLUSIVE at the very end to drop the old compressed chunk (TimescaleDB 2.30.1,
    /// <c>tsl/src/compression/api.c</c>). <c>compress_chunk</c> holds EXCLUSIVE throughout. In one transaction every read
    /// waited through the compress half (54 s of a 113 s re-group on a 13.1 M-row chunk). Two put the ACCESS EXCLUSIVE at
    /// the end of the first, so a read waits at most <see cref="HourlyDdlLockTimeout"/>. <c>compress_chunk(..., recompress =&gt; true)</c>
    /// runs the same two halves in one statement and measured a 34 s wait of 85 s.</para>
    /// <para>A crash between the two leaves an uncompressed chunk, not a broken one: the compression policy compresses it
    /// with the current grouping at its next run. The compress half is retried
    /// <see cref="PerfmonRegroupCompressAttempts"/> times and passes <c>if_not_compressed</c> so a policy run that got there
    /// first is not an error. Between the calls the chunk's rows are counted for the log line. It needs room for the whole
    /// chunk uncompressed plus indexes, and writes it to the WAL.</para>
    /// <para>Marker (#10046): the decompress transaction also writes a <c>collect.collector_state</c> row
    /// (<see cref="LeftUncompressedMarkerSql"/>: server 0, <see cref="LeftUncompressedMarkerOwner"/>, the chunk's quoted name
    /// as key), so it commits and rolls back with the decompress. <see cref="CompressRegroupedChunkAsync"/> deletes it in
    /// the transaction that compresses the chunk. A chunk the compress half left uncompressed keeps its marker, and the next
    /// start finds the chunk by it (<see cref="ReadLeftUncompressedChunksAsync"/>), the only way the drain takes a chunk it
    /// did not just decompress. A marker whose chunk was dropped or compressed is deleted by that read.</para>
    /// <para>Never throws, except for cancellation.</para>
    /// </summary>
    internal static async Task<PerfmonRegroupChunkOutcome> RegroupPerfmonChunkAsync(
        NpgsqlConnection connection, ILogger? logger, PerfmonRegroupCandidate candidate, CancellationToken cancellationToken,
        int statementTimeoutSeconds = PerfmonRegroupStatementTimeoutSeconds, string? lockTimeoutOverride = null,
        Func<string, Task>? afterDecompress = null, TimeSpan? compressRetryDelay = null)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var chunk = candidate.Chunk;
        var clock = Stopwatch.StartNew();

        /* #10007: the probe. The decompress takes ACCESS EXCLUSIVE at its END, and a reader that holds the chunk then rolls the whole
           decompress back (minutes of work, and a heap that grows with each try). A short transaction that takes the same lock first, behind
           the same lock timeout, finds that reader for the price of the wait. The lock is released at the commit, never held through the
           work (#5574 measured 54 s of read waits that way). A test that passes a lock timeout is aiming the statement cap at a held chunk,
           so it skips the probe, which would end the wait at the lock timeout. */
        if (lockTimeoutOverride is null)
        {
            var probed = await TryRunBoundedDdlAsync(
                connection,
                async transaction =>
                {
                    /* The chunk's name came out of the catalog already quoted by format('%I.%I'), so it is safe to splice. */
                    using var probe = new NpgsqlCommand($"LOCK TABLE {chunk} IN ACCESS EXCLUSIVE MODE", connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
                    await probe.ExecuteNonQueryAsync(cancellationToken);
                },
                logger, $"re-grouping {candidate.Table} chunk {chunk} (probe)", cancellationToken,
                recordBusyStreak: false, distinguishTimeoutAndMissing: true);
            if (probed != BoundedDdlOutcome.Applied)
            {
                return new PerfmonRegroupChunkOutcome(
                    probed switch
                    {
                        BoundedDdlOutcome.LockBusy => PerfmonRegroupChunkResult.LockBusy,
                        BoundedDdlOutcome.TimedOut => PerfmonRegroupChunkResult.TimedOut,
                        BoundedDdlOutcome.RelationMissing => await ResolveMissingRelationAsync(connection, logger, chunk, "probe", cancellationToken, candidate.Table),
                        _ => PerfmonRegroupChunkResult.Failed,
                    },
                    0, clock.Elapsed);
            }
        }

        var decompressed = await TryRunBoundedDdlAsync(
            connection,
            async transaction =>
            {
                /* The marker goes in first, so the decompress's closing ACCESS EXCLUSIVE lock is not held for one more statement. It commits with the
                   decompress or not at all. */
                using var mark = new NpgsqlCommand(LeftUncompressedMarkerSql, connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
                mark.Parameters.AddWithValue(chunk);
                mark.Parameters.AddWithValue(candidate.Table);
                mark.Parameters.AddWithValue(candidate.Wanted ?? PerfmonStatsChunkSegmentBy);
                await mark.ExecuteNonQueryAsync(cancellationToken);

                using var decompress = new NpgsqlCommand("SELECT decompress_chunk($1::regclass)", connection, transaction) { CommandTimeout = statementTimeoutSeconds };
                decompress.Parameters.AddWithValue(chunk);
                await decompress.ExecuteNonQueryAsync(cancellationToken);
            },
            logger, $"re-grouping {candidate.Table} chunk {chunk} (decompress)", cancellationToken,
            distinguishTimeoutAndMissing: true, lockTimeoutOverride: lockTimeoutOverride);

        if (decompressed != BoundedDdlOutcome.Applied)
        {
            return new PerfmonRegroupChunkOutcome(
                decompressed switch
                {
                    BoundedDdlOutcome.LockBusy => PerfmonRegroupChunkResult.LockBusy,
                    BoundedDdlOutcome.TimedOut => PerfmonRegroupChunkResult.TimedOut,
                    BoundedDdlOutcome.RelationMissing => await ResolveMissingRelationAsync(connection, logger, chunk, "decompress", cancellationToken, candidate.Table),
                    _ => PerfmonRegroupChunkResult.Failed,
                },
                0, clock.Elapsed);
        }

        if (afterDecompress is not null)
        {
            /* The test seam (#10007): runs with the decompress committed and the compress half still to come. */
            await afterDecompress(chunk);
        }

        long rows = -1;
        try
        {
            /* The chunk's name came out of the catalog already quoted by format('%I.%I'), so it is safe to splice. */
            using var count = new NpgsqlCommand($"SELECT count(*) FROM {chunk}", connection) { CommandTimeout = SetupTimeoutSeconds };
            rows = Convert.ToInt64(await count.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("TimescaleDB: could not count the rows of {Table} chunk {Chunk} before compressing it again: {Message}", candidate.Table, chunk, ex.Message);
        }

        var compressResult = await CompressRegroupedChunkAsync(connection, logger, chunk, PerfmonRegroupCompressAttempts, compressRetryDelay ?? PerfmonRegroupCompressRetryDelay, cancellationToken, statementTimeoutSeconds, lockTimeoutOverride, candidate.Table, candidate.Wanted);
        if (compressResult == PerfmonRegroupChunkResult.Regrouped)
        {
            logger?.LogInformation(
                "TimescaleDB: re-grouped {Table} chunk {Chunk} ({Rows} rows) from '{Old}' to '{New}' in {ElapsedMs} ms (#5574, #10007)",
                candidate.Table, chunk, rows, candidate.OldSegmentBy ?? "(none)", candidate.Wanted ?? PerfmonStatsChunkSegmentBy, clock.ElapsedMilliseconds);
        }

        return new PerfmonRegroupChunkOutcome(compressResult, rows, clock.Elapsed);
    }

    /// <summary>
    /// What a "relation does not exist" (42P01) from either half of a chunk's re-group means (#5574): the chunk catalog is
    /// read again. A chunk that is really gone (retention dropped it between the halves) is
    /// <see cref="PerfmonRegroupChunkResult.Gone"/>, a Debug line. A chunk the catalog still lists failed for another reason
    /// (a name or quoting bug), so it is <see cref="PerfmonRegroupChunkResult.Failed"/> with a Warning. An unreadable
    /// catalog proves nothing and counts as Failed.
    /// </summary>
    internal static async Task<PerfmonRegroupChunkResult> ResolveMissingRelationAsync(
        NpgsqlConnection connection, ILogger? logger, string chunk, string half, CancellationToken cancellationToken, string table = PerfmonStatsTable)
    {
        bool? listed;
        try
        {
            using var read = new NpgsqlCommand(
                @"SELECT EXISTS (SELECT 1 FROM timescaledb_information.chunks AS c
WHERE format('%I.%I', c.chunk_schema, c.chunk_name) = $1)",
                connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            read.Parameters.AddWithValue(chunk);
            listed = (bool?)await read.ExecuteScalarAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("TimescaleDB: could not re-read the chunk catalog for {Table} chunk {Chunk}: {Message}", table, chunk, ex.Message);
            listed = null;
        }

        if (listed == false)
        {
            logger?.LogDebug("TimescaleDB: {Table} chunk {Chunk} no longer exists ({Half} half; retention dropped it), so it is not re-grouped (#5574)", table, chunk, half);
            return PerfmonRegroupChunkResult.Gone;
        }

        logger?.LogWarning(
            "TimescaleDB: the {Half} of {Table} chunk {Chunk} reported that a relation does not exist, but {Catalog}, so this is a failure and not a chunk that retention dropped (#5574)",
            half, table, chunk, listed == true ? "the chunk catalog still lists the chunk" : "the chunk catalog could not be read to tell");
        return PerfmonRegroupChunkResult.Failed;
    }

    /// <summary>
    /// The compress half of a chunk's re-group (#5574): the chunk is uncompressed now, so a busy lock is worth
    /// <paramref name="attempts"/> tries, <paramref name="retryDelay"/> apart, each behind the lock timeout
    /// (<see cref="HourlyDdlLockTimeout"/> unless <paramref name="lockTimeoutOverride"/>). Returns
    /// <see cref="PerfmonRegroupChunkResult.Regrouped"/> when compressed again, <see cref="PerfmonRegroupChunkResult.Gone"/>
    /// when retention dropped it, and <see cref="PerfmonRegroupChunkResult.LeftUncompressed"/> otherwise (one Warning, and the
    /// policy compresses it later). <c>if_not_compressed</c> makes a policy run that got there first a success.
    /// A cancellation leaves the chunk the same way, says so at Information, and propagates.
    /// <para><paramref name="extraTry"/> (#10046) marks the drain's single attempt on a chunk an earlier re-group left
    /// uncompressed. A chunk still busy logs Debug, not the Warning, and any other failure returns
    /// <see cref="PerfmonRegroupChunkResult.Failed"/> so the caller does not repeat a failed compression.</para>
    /// <para>Every try deletes the chunk's marker (<see cref="LeftUncompressedMarkerOwner"/>) inside the
    /// <c>compress_chunk</c> transaction, also when <c>if_not_compressed</c> is a no-op. A try that rolls back leaves it for
    /// the next start.</para>
    /// <para>Only a busy lock (55P03) is retried. Any other error, a statement that hit its cap included, ends the tries,
    /// since a retry is another whole compression. Busy tries are not fed to <see cref="BusyStreaks"/> (three tries in ten
    /// seconds are not three passes).</para>
    /// </summary>
    internal static async Task<PerfmonRegroupChunkResult> CompressRegroupedChunkAsync(
        NpgsqlConnection connection, ILogger? logger, string chunk, int attempts, TimeSpan retryDelay, CancellationToken cancellationToken,
        int statementTimeoutSeconds = PerfmonRegroupStatementTimeoutSeconds, string? lockTimeoutOverride = null,
        string table = PerfmonStatsTable, string? wanted = null, bool extraTry = false)
    {
        wanted ??= PerfmonStatsChunkSegmentBy;
        try
        {
            for (var attempt = 1; attempt <= attempts; attempt++)
            {
                var compressed = await TryRunBoundedDdlAsync(
                    connection,
                    async transaction =>
                    {
                        using var compress = new NpgsqlCommand("SELECT compress_chunk($1::regclass, if_not_compressed => true)", connection, transaction) { CommandTimeout = statementTimeoutSeconds };
                        compress.Parameters.AddWithValue(chunk);
                        await compress.ExecuteNonQueryAsync(cancellationToken);

                        /* #10046: the chunk is compressed (or was already, when the policy got there first), so it keeps no marker. The delete commits
                           with the compression and rolls back with it. */
                        using var unmark = new NpgsqlCommand(DeleteLeftUncompressedMarkerSql, connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
                        unmark.Parameters.AddWithValue(chunk);
                        await unmark.ExecuteNonQueryAsync(cancellationToken);
                    },
                    logger, $"re-grouping {table} chunk {chunk} (compress)", cancellationToken,
                    recordBusyStreak: false, distinguishTimeoutAndMissing: true, lockTimeoutOverride: lockTimeoutOverride);

                if (compressed == BoundedDdlOutcome.Applied)
                {
                    return PerfmonRegroupChunkResult.Regrouped;
                }

                if (compressed == BoundedDdlOutcome.RelationMissing
                    && await ResolveMissingRelationAsync(connection, logger, chunk, "compress", cancellationToken, table) == PerfmonRegroupChunkResult.Gone)
                {
                    /* Retention dropped the chunk between the two halves: there is nothing for the policy to compress, and
                       nothing failed (a chunk the catalog still lists is the Warning above, and stays uncompressed). */
                    return PerfmonRegroupChunkResult.Gone;
                }

                if (compressed != BoundedDdlOutcome.LockBusy)
                {
                    /* Not a busy lock (an error, the cap, a relation error on a chunk that still exists): the line above says
                       why, and the chunk is the compression policy's. */
                    logger?.LogInformation(
                        "TimescaleDB: {Table} chunk {Chunk} was decompressed for re-grouping and compressing it again did not work ({Outcome}), so it stays uncompressed until the compression policy compresses it with '{New}' at its next run (#5574, #10007: the drain only touches a table that has that policy)",
                        table, chunk, compressed, wanted);

                    /* The extra try (#10046) reports a compression that failed as Failed, so its caller does not repeat a compression that just failed or ran into its cap. */
                    return extraTry ? PerfmonRegroupChunkResult.Failed : PerfmonRegroupChunkResult.LeftUncompressed;
                }

                if (attempt < attempts)
                {
                    await Task.Delay(retryDelay, cancellationToken);
                }
            }
        }
        catch (OperationCanceledException)
        {
            logger?.LogInformation(
                "TimescaleDB: the service is stopping with {Table} chunk {Chunk} decompressed; the compression policy compresses it again with '{New}' at its next run (#5574)",
                table, chunk, wanted);
            throw;
        }

        if (!extraTry)
        {
            logger?.LogWarning(
                "TimescaleDB: {Table} chunk {Chunk} was decompressed for re-grouping but could not be compressed again after {Attempts} tries, so it stays uncompressed until the compression policy compresses it with '{New}' at its next run; reads of it use the heap and its indexes meanwhile (#5574)",
                table, chunk, attempts, wanted);
        }
        else
        {
            /* The extra try for a chunk an earlier re-group left uncompressed (#10046) runs at every start, so a chunk someone holds for hours would
               be a Warning an hour. The re-group that left it already logged the Warning. */
            logger?.LogDebug("TimescaleDB: {Table} chunk {Chunk} is still busy, so it is left uncompressed for the next start (#10046)", table, chunk);
        }

        return PerfmonRegroupChunkResult.LeftUncompressed;
    }

    /* ---------------- aggregate chunk recompress (#10007) ---------------- */

    /// <summary>
    /// How many days back the aggregate recompress reaches (#10007): the rollup trend reads' reach
    /// (<c>WebReadReach.RollupTrendHours</c>, 90 days). An aggregate with a retention policy reaches
    /// <see cref="AggregateRecompressRetentionMarginDays"/> less than its <c>drop_after</c> when that is shorter.
    /// </summary>
    public const int AggregateRecompressReachDays = 90;

    /// <summary>A chunk that retention drops within this many days is not rewritten (#10007): a rewrite takes minutes to hours per chunk, the drain
    /// reaches the chunks newest first, and a busy lock can skip a chunk for several hourly starts, so a chunk a week from its drop is not worth the
    /// disk work.</summary>
    public const int AggregateRecompressRetentionMarginDays = 7;

    /// <summary>The version, whether the aggregate order history, the per-chunk settings view and the per-hypertable settings view
    /// exist, in one round trip. <c>to_regclass</c> answers NULL rather than raising on a store without them.</summary>
    private const string AggregateRecompressStateSql = @"
SELECT (SELECT e.extversion FROM pg_extension AS e WHERE e.extname = 'timescaledb'),
       to_regclass('collect.aggregate_compression_order_history') IS NOT NULL,
       to_regclass('timescaledb_information.chunk_compression_settings') IS NOT NULL,
       to_regclass('timescaledb_information.hypertable_compression_settings') IS NOT NULL";

    /// <summary>
    /// The compressed chunks of aggregates whose compression order changed (an <c>applied</c> row in
    /// <c>collect.aggregate_compression_order_history</c>, from V279, V294 and V324) that were compressed with other
    /// settings than the materialization hypertable has now, newest first: $1 the reach in days, $2 the clock
    /// (<c>timestamptz</c>), $3 the retention margin in days (<see cref="AggregateRecompressRetentionMarginDays"/>). Each
    /// chunk's own settings are read, as <see cref="PerfmonRegroupCandidatesSql"/> does, because a catalog-only settings
    /// change never touches an earlier chunk. A chunk with no per-chunk settings row counts as a candidate. The reach is
    /// the smaller of $1 and the retention <c>drop_after</c> less $3 days.
    /// <para>Both job lookups are by the aggregate's view name (<c>j.hypertable_name = m.view_name</c>), because
    /// <c>timescaledb_information.jobs</c> lists a continuous aggregate's jobs under the view (trap #3610, as
    /// <see cref="ConsumerRetentionHorizonSql"/>). The fifth column says whether a scheduled compression policy job
    /// exists (a paused one compresses nothing). A decompressed chunk is left for that policy, so an aggregate without one
    /// (a frozen daily whose policy V324 removes once drained) is left out by the reader, which names it once.</para>
    /// </summary>
    private const string AggregateRecompressCandidatesSql = @"
WITH applied AS (
    SELECT DISTINCT h.view_name
    FROM collect.aggregate_compression_order_history AS h
    WHERE h.outcome = 'applied'
),
mat AS (
    SELECT a.view_name,
           ca.materialization_hypertable_schema AS mat_schema,
           ca.materialization_hypertable_name AS mat_name,
           to_regclass(format('%I.%I', ca.materialization_hypertable_schema, ca.materialization_hypertable_name)) AS relid
    FROM applied AS a
    JOIN timescaledb_information.continuous_aggregates AS ca
      ON ca.view_schema = 'collect' AND ca.view_name = a.view_name
)
SELECT format('%I.%I', c.chunk_schema, c.chunk_name),
       m.view_name,
       CASE WHEN s.chunk IS NULL THEN NULL ELSE 'segmentby ' || coalesce(s.segmentby, '(none)') || ', orderby ' || coalesce(s.orderby, '(none)') END,
       'segmentby ' || coalesce(hs.segmentby, '(none)') || ', orderby ' || coalesce(hs.orderby, '(none)'),
       EXISTS (SELECT 1
               FROM timescaledb_information.jobs AS cj
               WHERE cj.proc_name = 'policy_compression'
               AND   cj.hypertable_schema = 'collect'
               AND   cj.scheduled
               AND   cj.hypertable_name::text = m.view_name::text)
FROM mat AS m
JOIN timescaledb_information.hypertable_compression_settings AS hs
  ON hs.hypertable = m.relid
JOIN timescaledb_information.chunks AS c
  ON c.hypertable_schema = m.mat_schema AND c.hypertable_name = m.mat_name
LEFT JOIN timescaledb_information.chunk_compression_settings AS s
  ON s.chunk = to_regclass(format('%I.%I', c.chunk_schema, c.chunk_name))
LEFT JOIN LATERAL (
    SELECT (j.config->>'drop_after')::interval AS drop_after
    FROM timescaledb_information.jobs AS j
    WHERE j.proc_name = 'policy_retention'
    AND   j.hypertable_schema = 'collect'
    AND   j.hypertable_name::text = m.view_name::text
    LIMIT 1
) AS r ON true
WHERE c.is_compressed
AND   c.range_end > $2::timestamptz - LEAST(make_interval(days => $1), r.drop_after - make_interval(days => $3))
AND   (s.segmentby IS DISTINCT FROM hs.segmentby OR s.orderby IS DISTINCT FROM hs.orderby)
ORDER BY c.range_start DESC";

    /// <summary>
    /// Why the aggregate recompress cannot run now, or <c>null</c> when it can (#10007). Pure, so the arms pin. In order:
    /// a TimescaleDB below <see cref="CompressionSettingsChangeWithCompressedChunksFrom"/>, no order history (a store
    /// before V279), and no per-chunk or per-hypertable settings view (<see cref="PerChunkCompressionSettingsViewFrom"/>).
    /// An unknown version is not a reason, as in <see cref="CompressionSettingsChangeBlocked"/>. There is no "hypertable not
    /// yet in the wanted settings" reason as perfmon has: a candidate differs from the hypertable's current settings, and an
    /// aggregate whose ALTER never applied has no <c>applied</c> row.
    /// </summary>
    internal static string? AggregateRecompressBlockedReason(Version? timescaleVersion, bool hasHistory, bool hasPerChunkSettingsView, bool hasPerHypertableSettingsView)
    {
        if (timescaleVersion is not null && timescaleVersion < CompressionSettingsChangeWithCompressedChunksFrom)
        {
            return $"TimescaleDB {timescaleVersion} cannot change compression settings while compressed chunks exist, so no aggregate chunk was compressed in an older order";
        }

        if (!hasHistory)
        {
            return "this store has no collect.aggregate_compression_order_history, so no aggregate's compression order was changed";
        }

        if (!hasPerChunkSettingsView || !hasPerHypertableSettingsView)
        {
            return $"this TimescaleDB has no timescaledb_information.chunk_compression_settings or hypertable_compression_settings (added in {PerChunkCompressionSettingsViewFrom}), so a chunk's settings cannot be compared with its hypertable's";
        }

        return null;
    }

    /// <summary>
    /// The compressed chunks of every aggregate whose compression order changed that still carry their old settings,
    /// newest first (#10007), shaped like <see cref="ReadPerfmonRegroupCandidatesAsync"/>: the candidates (empty means
    /// converged), the gate (<see cref="AggregateRecompressBlockedReason"/>), or a failed read. A store without
    /// TimescaleDB is blocked, never read.
    /// </summary>
    internal static async Task<PerfmonRegroupRead> ReadAggregateRecompressCandidatesAsync(
        NpgsqlConnection connection, ILogger? logger, int reachDays, CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var candidates = new List<PerfmonRegroupCandidate>();
        var noPolicy = new List<string>();
        try
        {
            Version? version;
            bool hasHistory;
            bool hasChunkView;
            bool hasHypertableView;
            using (var state = new NpgsqlCommand(AggregateRecompressStateSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds })
            await using (var reader = await state.ExecuteReaderAsync(cancellationToken))
            {
                if (!await reader.ReadAsync(cancellationToken))
                {
                    return new PerfmonRegroupRead(PerfmonRegroupReadStatus.ReadFailed, candidates, "the state query returned no row");
                }

                if (reader.IsDBNull(0))
                {
                    return new PerfmonRegroupRead(PerfmonRegroupReadStatus.Blocked, candidates, "TimescaleDB is not installed");
                }

                version = ParseTimescaleVersion(reader.GetString(0));
                hasHistory = !reader.IsDBNull(1) && reader.GetBoolean(1);
                hasChunkView = !reader.IsDBNull(2) && reader.GetBoolean(2);
                hasHypertableView = !reader.IsDBNull(3) && reader.GetBoolean(3);
            }

            var blocked = AggregateRecompressBlockedReason(version, hasHistory, hasChunkView, hasHypertableView);
            if (blocked is not null)
            {
                logger?.LogDebug("TimescaleDB: aggregate chunks are not recompressed now: {Reason} (#10007)", blocked);
                return new PerfmonRegroupRead(PerfmonRegroupReadStatus.Blocked, candidates, blocked);
            }

            using var find = new NpgsqlCommand(AggregateRecompressCandidatesSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            find.Parameters.AddWithValue(reachDays);
            find.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.TimestampTz, DateTime.UtcNow);
            find.Parameters.AddWithValue(AggregateRecompressRetentionMarginDays);
            await using var chunks = await find.ExecuteReaderAsync(cancellationToken);
            while (await chunks.ReadAsync(cancellationToken))
            {
                if (!chunks.GetBoolean(4))
                {
                    /* #10007: no compression policy, so a chunk this drain could not compress again would stay uncompressed for good. */
                    var view = chunks.GetString(1);
                    if (!noPolicy.Contains(view))
                    {
                        noPolicy.Add(view);
                    }

                    continue;
                }

                candidates.Add(new PerfmonRegroupCandidate(
                    chunks.GetString(0), chunks.IsDBNull(2) ? null : chunks.GetString(2), chunks.GetString(1), chunks.IsDBNull(3) ? null : chunks.GetString(3)));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The drain logs this one (a Warning the first time in the process, then Debug), so it is not logged here. */
            return new PerfmonRegroupRead(PerfmonRegroupReadStatus.ReadFailed, new List<PerfmonRegroupCandidate>(), ex.Message);
        }

        return new PerfmonRegroupRead(PerfmonRegroupReadStatus.Candidates, candidates, null, noPolicy);
    }

    /* ---------------- chunks a re-group left uncompressed (#10046) ---------------- */

    /// <summary>The most chunks one start tries to compress again for a job: the read is one statement, the list is cut at newest first, and the rest
    /// wait for the next start. A backlog of uncompressed chunks is the compression policy's to work off: the drain takes only the chunks it
    /// decompressed itself, which are the ones a rewrite of its own could not compress again.</summary>
    internal const int LeftUncompressedSweepLimit = 16;

    /// <summary>The <c>collect.collector_state</c> owner of the markers the drain writes for the chunks it decompresses (#10046), under server 0.</summary>
    internal const string LeftUncompressedMarkerOwner = "regroup_left_uncompressed";

    /// <summary>
    /// The marker of a chunk the drain has decompressed (#10046): $1 the chunk's quoted name (the state key), $2 the table
    /// the drain-level lines name (the hypertable, or the aggregate's view), $3 the grouping the compress writes, the last
    /// two as a JSON object in the state value. It runs inside the decompress transaction.
    /// </summary>
    private const string LeftUncompressedMarkerSql = $@"
INSERT INTO collect.collector_state AS s (server_id, collector_name, state_key, state_value, updated_at)
VALUES (0, '{LeftUncompressedMarkerOwner}', $1, jsonb_build_object('table', $2::text, 'wanted', $3::text)::text, now() AT TIME ZONE 'UTC')
ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at";

    /// <summary>Deletes a chunk's marker ($1 the chunk's quoted name). It runs inside the transaction that compresses the chunk.</summary>
    private const string DeleteLeftUncompressedMarkerSql = $@"
DELETE FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{LeftUncompressedMarkerOwner}' AND state_key = $1";

    /// <summary>A chunk of one of the drain's tables that it decompressed and has not compressed again (#10046): the chunk, the table name the
    /// drain-level lines use, and the settings the compress writes, as the Warning of the compress half names them.</summary>
    internal readonly record struct LeftUncompressedChunk(string Chunk, string Table, string Wanted);

    /// <summary>
    /// The chunks the drain decompressed and has not compressed again, for the perfmon job ($1 false) or the aggregate job
    /// ($1 true), newest first, at most $2 (#10046). A chunk is in the list when it has a marker
    /// (<see cref="LeftUncompressedMarkerSql"/>) and the catalog shows it uncompressed, so a chunk an operator decompressed
    /// is never in it. A marker whose chunk is compressed or gone is deleted by the same statement, through a
    /// data-modifying CTE.
    /// <para>The marker is the whole eligibility. The policy's <c>compress_after</c> is not read, since the chunk was
    /// compressed when the drain took it. The chunk's hypertable is found by the marker's table (a perfmon_stats marker names
    /// the hypertable, an aggregate marker its view), so the chunk catalog is read for those hypertables only.</para>
    /// </summary>
    private const string LeftUncompressedSql = $@"
WITH m AS MATERIALIZED (
    SELECT s.state_key, s.state_value::jsonb AS v
    FROM collect.collector_state AS s
    WHERE s.server_id = 0 AND s.collector_name = '{LeftUncompressedMarkerOwner}'
    AND   ((s.state_value::jsonb->>'table') = '{PerfmonStatsTable}') <> $1
),
live AS (
    SELECT m.state_key, m.v, c.range_start, c.is_compressed
    FROM m
    LEFT JOIN timescaledb_information.continuous_aggregates AS ca
      ON ca.view_schema = 'collect' AND ca.view_name = m.v->>'table'
    JOIN timescaledb_information.chunks AS c
      ON c.hypertable_schema = COALESCE(ca.materialization_hypertable_schema, 'collect')
     AND c.hypertable_name = COALESCE(ca.materialization_hypertable_name, m.v->>'table')
     AND format('%I.%I', c.chunk_schema, c.chunk_name) = m.state_key
    WHERE EXISTS (SELECT 1 FROM m)
),
stale AS (
    DELETE FROM collect.collector_state AS d
    USING m
    WHERE d.server_id = 0 AND d.collector_name = '{LeftUncompressedMarkerOwner}' AND d.state_key = m.state_key
    AND   NOT EXISTS (SELECT 1 FROM live AS l WHERE l.state_key = m.state_key AND NOT l.is_compressed)
    RETURNING d.state_key
)
SELECT l.state_key, l.v->>'table', l.v->>'wanted'
FROM live AS l
WHERE NOT l.is_compressed
ORDER BY l.range_start DESC
LIMIT $2";

    /// <summary>
    /// The chunks the drain decompressed and has not compressed again (#10046), for the perfmon job
    /// (<paramref name="aggregates"/> false) or the aggregate job: one statement through
    /// <see cref="JobCatalogReadTimeoutSeconds"/> (<see cref="LeftUncompressedSql"/>) that also deletes markers whose chunk is
    /// compressed or gone. The marker is durable, so a chunk left by an earlier process or a cancelled compress half is
    /// found too. A failed read returns an empty list (Debug) and nothing else depends on it.
    /// </summary>
    internal static async Task<IReadOnlyList<LeftUncompressedChunk>> ReadLeftUncompressedChunksAsync(
        NpgsqlConnection connection, ILogger? logger, bool aggregates, CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var found = new List<LeftUncompressedChunk>();
        try
        {
            using var read = new NpgsqlCommand(LeftUncompressedSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            read.Parameters.AddWithValue(aggregates);
            read.Parameters.AddWithValue(LeftUncompressedSweepLimit);
            await using var chunks = await read.ExecuteReaderAsync(cancellationToken);
            while (await chunks.ReadAsync(cancellationToken))
            {
                found.Add(new LeftUncompressedChunk(chunks.GetString(0), chunks.GetString(1), chunks.GetString(2)));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("TimescaleDB: could not read the {Job} chunks left uncompressed (#10046): {Message}", aggregates ? "aggregate" : "perfmon_stats", ex.Message);
            return new List<LeftUncompressedChunk>();
        }

        return found;
    }
}
