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

    /// <summary>The collector table the Procedure Stats collector writes (the bare name, as <c>hypertable_name</c> spells it).</summary>
    public const string ProcedureStatsTable = "procedure_stats";

    /// <summary>
    /// procedure_stats's compression orderby (#14024): name first, so a read of named procedures skips the batches whose min and max
    /// <c>object_name</c> hold none of them. A chunk compressed in another order keeps it until retention drops it.
    /// </summary>
    public const string ProcedureStatsOrderBy = "object_name, collection_time DESC";

    /// <summary>
    /// The orderby for <paramref name="table"/>, or <c>null</c> for the default (#11404), spelled as
    /// <see cref="CompressionEnabledStateSql"/> reads it back so the two compare equal.
    /// </summary>
    public static string? CompressionOrderByFor(string table)
    {
        var bare = table.AsSpan(table.LastIndexOf('.') + 1);
        if (bare.Equals(QueryStatsTable, StringComparison.Ordinal))
        {
            return QueryStatsOrderBy;
        }

        return bare.Equals(ProcedureStatsTable, StringComparison.Ordinal) ? ProcedureStatsOrderBy : null;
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
    /// One collector table's compression policy. <c>if_not_exists</c> returns <c>-1</c> without reconciling a different
    /// schedule or phase, so existing stores need <see cref="ConvergeCompressionScheduleAsync"/> (#1778, #3035).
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
    /// The raw-name compression-policy overload. <c>initial_start</c> puts the job on a fixed schedule (#3035), so it does
    /// not drift across the refresh slots. A table outside <see cref="CompressionPhaseOrder"/> gets none.
    /// <para>The bare name resolves through the search path, so callers pass only names this product owns.</para>
    /// </summary>
    public static string AddCompressionPolicySql(string table)
    {
        var initialStart = TryCompressionPhaseMinutesFor(table, out var phase)
            ? $", initial_start => date_trunc('hour', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' + INTERVAL '1 hour' + INTERVAL '{phase.ToString(CultureInfo.InvariantCulture)} minutes'"
            : string.Empty;

        return $"SELECT add_compression_policy('{table}', compress_after => INTERVAL '{CompressAfterFor(table)}', schedule_interval => INTERVAL '{CompressScheduleInterval}', if_not_exists => true{initialStart})";
    }

    /// <summary>
    /// <c>compress_after</c> for <paramref name="table"/>: <see cref="CompressAfterDays"/> plus its
    /// <see cref="HeavyCompressAfterOffsetHours"/> entry. Accepts a bare or <c>collect.</c>-qualified name.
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
    /// Converts every collector table to a hypertable, failure-isolated per table. A failed one stays a plain table and is
    /// retried on the next start. Returns the number converted or already converted.
    /// </summary>
    public static Task<int> ConvertToHypertablesAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default) =>
        ConvertToHypertablesAsync(connection, logger, AttentionConversionMaxHeapBytes, cancellationToken);

    /// <summary>
    /// The largest heap <c>collect.attention_events</c> may have for the conversion to copy it (#8967). <c>create_hypertable</c>
    /// with <c>migrate_data</c> holds an exclusive lock for the whole copy. Internal so a test can lower it.
    /// </summary>
    internal const long AttentionConversionMaxHeapBytes = 64L * 1024 * 1024;

    /// <summary>
    /// <c>attention_events</c> is converted only when its heap is under <paramref name="attentionMaxHeapBytes"/>. A
    /// populated plain table that the swap could not move is big, and the hourly pass skips it until the swap succeeds.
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
    /// Runs <see cref="PgMigrations.AttentionSwapSql"/> in its own transaction (#8967), swapping a populated plain
    /// <c>attention_events</c> to <c>_legacy</c> so an empty table can be converted. A busy lock warns and rolls back.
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
    /// Runs AccessExclusiveLock DDL in one transaction behind <c>SET LOCAL lock_timeout</c>, because a waiting lock request
    /// holds up every collector write behind it. A busy lock (55P03) is retried next pass, with one Warning after
    /// <see cref="BoundedDdlBusyStreaks.EscalateAfter"/> passes. Only cancellation throws.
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
    /// The list overload of <c>TryRunBoundedDdlAsync</c> with a <paramref name="body"/> that can use a statement's result,
    /// in the same transaction and lock timeout (#5574).
    /// </summary>
    /// <param name="streaks">Test seam for the busy streak (#5672). Null shares <see cref="BusyStreaks"/>.</param>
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
    /// Enables compression and adds the background policy on every collector table, failure-isolated per table. Returns
    /// the number of tables with a policy.
    /// <para>The ALTER is bounded (<see cref="TryRunBoundedDdlAsync"/>) for its AccessExclusiveLock. When the settings read
    /// fails, the start path issues every ALTER and the <paramref name="hourly"/> pass, beside collection, skips them.</para>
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
                       (query_stats #11404, procedure_stats #14024) is held back the same way. The other tables all want plain server_id and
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
    /// The sparse entries <c>query_stats</c> compresses with (#11955). An explicit list replaces the derived ones, so the
    /// blooms the hash index and the text search's sample index give are named again (#14120: a text search opens nearly every
    /// batch without the digest's). An entry added here goes into <see cref="RestartRowSparseIndexStateSql"/> too, or a store with the older list never gets it.
    /// </summary>
    public const string QueryStatsSparseIndex = "minmax(sample_interval_seconds), bloom(query_hash, collection_time), bloom(query_text_digest)";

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

        return bare.Equals(ProcedureStatsTable, StringComparison.Ordinal) ? ProcedureStatsSparseIndex : null;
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
    /// #11955: the <c>collect</c> hypertables of <see cref="RestartRowSparseIndexFor"/>, and whether their settings carry the
    /// entries named below: each table's <c>minmax</c>, and the digest bloom a 3.16.0 list lacks (#14120). TimescaleDB keeps explicit entries in <c>_timescaledb_catalog.compression_settings.index</c>, which only releases
    /// from <see cref="RestartRowSparseIndexMinVersion"/> have, so the caller reads the version first.
    /// </summary>
    public const string RestartRowSparseIndexStateSql = @"
SELECT h.hypertable_name,
       NOT EXISTS (
           SELECT 1
           FROM (VALUES ('query_stats', 'minmax', 'sample_interval_seconds'),
                        ('query_stats', 'bloom', 'query_text_digest'),
                        ('procedure_stats', 'minmax', 'sample_interval_seconds')) AS w(table_name, entry_type, column_name)
           WHERE w.table_name = h.hypertable_name
           AND   NOT EXISTS (
               SELECT 1
               FROM _timescaledb_catalog.compression_settings AS cs
               CROSS JOIN LATERAL jsonb_array_elements(cs.index) AS e
               WHERE cs.relid = format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass
               AND   e->>'type' = w.entry_type
               AND   e->>'column' = w.column_name)) AS carried
FROM timescaledb_information.hypertables AS h
WHERE h.hypertable_schema = 'collect'
AND   h.compression_enabled
AND   h.hypertable_name = ANY($1)";

    /// <summary>
    /// Sets the sparse entries of a table that lacks one of them (#11955, #14120) once, on TimescaleDB from <see cref="RestartRowSparseIndexMinVersion"/>,
    /// because the ALTER takes AccessExclusiveLock. Compressed chunks are not touched. Returns tables applied.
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

        var tables = new[] { QueryStatsTable, ProcedureStatsTable };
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
                $"the sparse entries of collect.{table} (#11955, #14120)", cancellationToken);
            if (outcome == BoundedDdlOutcome.Applied)
            {
                applied++;
            }
        }

        return applied;
    }

    /// <summary>
    /// Which <c>collect</c> hypertables have compression enabled and with which <c>segmentby</c>. The enable ALTER takes
    /// <c>AccessExclusiveLock</c> even when nothing changes, so it is skipped on tables that already match (#3817).
    /// <para>Uses <c>compression_settings</c> because <c>hypertable_compression_settings</c> needs TimescaleDB 2.18+.</para>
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
    /// The <c>collect</c> hypertables already compressed with the wanted segmentby, so the rest get the enable ALTER
    /// (#3817). A needless ALTER costs one lock, a skipped one leaves a table that never compresses. A failed read returns
    /// <c>null</c> and the caller issues every ALTER.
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
                   of its own (query_stats #11404, procedure_stats #14024) also compares it; every other table's comparison is the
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
    /// Every compression-policy job's cadence (also in seconds, #1778), fixed-schedule flag and start minute. Unfiltered:
    /// the wanted minute is per hypertable, so C# decides staleness (#3035). Older TimescaleDB lacks <c>fixed_schedule</c>
    /// and <c>initial_start</c> (<see cref="CompressionCadenceOnlyStateSql"/>). The minute is converted to UTC because a
    /// bare <c>EXTRACT</c> reads the session time zone. <c>hypertable_schema</c> gates only the phase, so a foreign
    /// <c>wait_stats</c> gets no minute.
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
    /// <see cref="CompressionPolicyStateSql"/> without <c>fixed_schedule</c> and <c>initial_start</c>, for a TimescaleDB
    /// that lacks them, so the cadence still converges (#1778). The first columns match the wide read's ordinals.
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
    /// Retunes a foreign hypertable's compression policy to <see cref="CompressScheduleInterval"/> (#1778). The id is cast
    /// <c>$1::integer</c> because PostgreSQL does not down-cast bigint in function resolution (#1586). Unnamed
    /// <c>alter_job</c> parameters stay unchanged, so this cannot arm a paused job. Owned hypertables use
    /// <see cref="SetCompressionSchedulePhaseSql"/>.
    /// </summary>
    public static string SetCompressionScheduleSql =>
        $"SELECT alter_job($1::integer, schedule_interval => INTERVAL '{CompressScheduleInterval}')";

    /// <summary>
    /// Moves one compression policy onto <see cref="CompressScheduleInterval"/> and its phase minute: <c>$1</c> job id
    /// (#1586), <c>$2</c> minute. <c>initial_start</c> is named, in UTC, or the next start drifts off the previous finish.
    /// <c>scheduled</c> is not named, so a paused job stays paused (#1888).
    /// </summary>
    public static string SetCompressionSchedulePhaseSql =>
        $@"SELECT alter_job(
    $1::integer,
    schedule_interval => INTERVAL '{CompressScheduleInterval}',
    fixed_schedule => true,
    initial_start => date_trunc('hour', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' + INTERVAL '1 hour' + ($2::int * INTERVAL '1 minute'))";

    /// <summary>
    /// Moves one policy onto its <see cref="HeavyCompressAfterOffsetHours"/> stagger (#4510): <c>$1</c> job id (#1586),
    /// <c>$2</c> <see cref="CompressAfterFor"/>. Never remove and re-add a policy: that loses its job stats and job id.
    /// </summary>
    public static string SetCompressAfterSql =>
        @"SELECT alter_job(
    j.job_id,
    config => jsonb_set(j.config, '{compress_after}', to_jsonb($2::text)))
FROM timescaledb_information.jobs AS j
WHERE j.job_id = $1::integer";

    /// <summary>
    /// Converges existing compression policies onto <see cref="CompressScheduleInterval"/> (#1778) and the phase grid
    /// (#3035), because <c>add_compression_policy</c> with <c>if_not_exists</c> leaves an existing policy untouched.
    /// Foreign hypertables get the cadence but no phase. Failure-isolated per job (#1775). Returns the jobs moved.
    /// </summary>
    public static Task<int> ConvergeCompressionScheduleAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
        => ConvergeCompressionScheduleAsync(connection, logger, CompressionPolicyStateSql, cancellationToken);

    /// <summary>
    /// #4510: warns when a heavy table is on 6-hour chunks, because it then also becomes eligible at N+6 and N+18
    /// (<see cref="RawChunkIntervalPlanner"/>), which can land on another heavy table's hour. The compile-time map cannot
    /// see real chunk widths. A failed read costs only the warning.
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
    /// Test seam: <paramref name="phasedStateSql"/> lets a test supply a failing wide read. The fallback
    /// (<see cref="CompressionCadenceOnlyStateSql"/>) is not injectable, so tests exercise the shipped one (#1778).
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
    /// Converts and compresses <c>collection_log</c>, which is outside the collector catalog. Idempotent. Migrations run
    /// before <c>CREATE EXTENSION</c>, so a fresh store's V23 guard skips the conversion and this heals it.
    /// <para>V23 adds no policy (#8275) and segments by <c>server_id</c> alone, so this adds the policy and converges the
    /// setting (#4951). That change with compressed chunks needs TimescaleDB
    /// <see cref="CompressionSettingsChangeWithCompressedChunksFrom"/>.</para>
    /// <para>A failed step returns <c>false</c> and the next pass retries. A busy lock ends the pass before the policy step,
    /// which could queue behind the same lock.</para>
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
    /// Adds the attention_events compression policy with a delayed first run (#9267). <c>if_not_exists</c> returns -1
    /// against an existing policy, so that one keeps its schedule.
    /// </summary>
    public static string AddAttentionEventsCompressionPolicySql() =>
        $"SELECT add_compression_policy('{AttentionEventsTable}', compress_after => INTERVAL '{CompressAfterFor(AttentionEventsTable)}', schedule_interval => INTERVAL '{CompressScheduleInterval}', if_not_exists => true, "
        + $"initial_start => now() + INTERVAL '{AttentionEventsCompressionFirstRunDelay.TotalMinutes.ToString(CultureInfo.InvariantCulture)} minutes')";

    /// <summary>
    /// Sets <c>maxchunks_to_compress</c> on the attention_events compression job when it differs from <c>$1</c> (#9267).
    /// The policy function has no argument for it. Only <c>config</c> is named, so the schedule and a pause stay.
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
    /// Compression settings and policy for <c>collect.attention_events</c> (#9216). It declares
    /// <see cref="ICollectorSchemaInfo.CompressionOffGrid"/>, so the grid sweep skips it. The ALTER takes ACCESS EXCLUSIVE
    /// even when nothing changes (#3817), so it runs only when settings differ (#4951). The delayed first run and chunk cap
    /// spread a backlog over several runs (#9267). True only when hypertable, settings and policy are all in place.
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
    /// Whether the store cannot take a compression-settings change (#4951): an old version with a compressed chunk. An
    /// unknown version is not blocked, because a wrong guess that way would keep the old setting forever.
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
    /// Compressed perfmon_stats chunks in reach compressed with another grouping, newest first: $1 reach in days, $2 wanted
    /// grouping. Each chunk's own setting is read, and a chunk with no settings row counts as old (#5574).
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
    /// Why the perfmon re-group cannot run, or <c>null</c> (#5574). The hypertable must already have the wanted grouping, or
    /// a chunk compressed now gets the old one. An unknown version is not a reason.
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
    /// (#5574): 30 minutes, so only a very large chunk, or a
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
    /// The perfmon_stats re-group candidates, a gate block or a failed catalog read (#5574). The drain repeats it before
    /// every chunk, so a hypertable setting change or a policy compression is seen.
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
    /// Compressed query_stats chunks in reach ($1 days) whose segmentby or orderby differs from the hypertable's, newest
    /// first (#11404). Both sides are read from the settings views so they are spelled alike. No settings row counts as old.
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
    /// Why the query_stats recompress cannot run, or <c>null</c> (#11404). The hypertable must already have
    /// <see cref="QueryStatsOrderBy"/>. An unknown version is not a reason.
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
    /// Re-groups one perfmon_stats chunk compressed by <c>server_id</c> alone: a segment-by change
    /// (<see cref="PerfmonStatsSegmentBy"/>) reaches only chunks compressed after it (#5574). Throws only for cancellation.
    /// <para>Two transactions: <c>decompress_chunk</c> takes ACCESS EXCLUSIVE only at its end, so in one transaction reads
    /// would wait through the whole compress. A crash between them leaves an uncompressed chunk for the compression policy.
    /// Needs disk room for the uncompressed chunk plus indexes, and writes it to the WAL.</para>
    /// <para>The decompress writes a <c>collect.collector_state</c> marker that the compress deletes, so the next start finds
    /// a chunk left uncompressed (#10046, <see cref="ReadLeftUncompressedChunksAsync"/>).</para>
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
    /// Resolves a 42P01 from either half of a re-group (#5574): a chunk missing from the catalog is
    /// <see cref="PerfmonRegroupChunkResult.Gone"/>. A listed chunk or an unreadable catalog is
    /// <see cref="PerfmonRegroupChunkResult.Failed"/>.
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
    /// The compress half of a chunk's re-group (#5574). Only a busy lock (55P03) is retried, <paramref name="attempts"/>
    /// times <paramref name="retryDelay"/> apart, as any other retry is another whole compression. Lock timeout is
    /// <see cref="HourlyDdlLockTimeout"/> unless <paramref name="lockTimeoutOverride"/>. Busy tries are not fed to
    /// <see cref="BusyStreaks"/>. The marker (<see cref="LeftUncompressedMarkerOwner"/>) is deleted in the same transaction.
    /// <para><paramref name="extraTry"/> (#10046) is the drain's one attempt on a chunk left uncompressed: busy logs Debug,
    /// and other failures return <see cref="PerfmonRegroupChunkResult.Failed"/> so they are not repeated.</para>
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
    /// Compressed chunks of reordered aggregates whose per-chunk settings differ from the current ones, newest first: $1
    /// reach in days, $2 the clock (<c>timestamptz</c>), $3 retention margin in days
    /// (<see cref="AggregateRecompressRetentionMarginDays"/>). A chunk with no settings row is a candidate. <c>jobs</c> lists
    /// a continuous aggregate's jobs under the view name (#3610). A decompressed chunk is left for the compression policy,
    /// so an aggregate without a scheduled one is left out.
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
    /// Why the aggregate recompress cannot run, or <c>null</c> (#10007). An unknown version is not a reason. A missing
    /// wanted setting is not one either, since a candidate is defined by the current settings.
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
    /// The aggregate chunks still carrying old compression settings, newest first (#10007): candidates, a gate block
    /// (<see cref="AggregateRecompressBlockedReason"/>) or a failed read. Without TimescaleDB it is blocked, never read.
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
    /// The chunks the drain decompressed and has not recompressed, for the perfmon job ($1 false) or aggregate job (true),
    /// newest first, at most $2 (#10046). Only marked chunks (<see cref="LeftUncompressedMarkerSql"/>) qualify, so one an
    /// operator decompressed is never taken. A CTE deletes markers whose chunk is compressed or gone.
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
    /// The chunks the drain left uncompressed (#10046), for the perfmon or <paramref name="aggregates"/> job
    /// (<see cref="LeftUncompressedSql"/>). The marker is durable, so an earlier process's chunks are found too. A failed
    /// read returns an empty list.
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
