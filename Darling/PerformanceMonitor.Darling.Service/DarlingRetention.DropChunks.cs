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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingRetention
{
    /// <summary>
    /// The prefix time column of a dim-feeding fact table, resolved from the catalog so the floor probe cannot disagree with the
    /// table's schema.
    /// </summary>
    private static string PrefixTimeColumn(string factTable) =>
        CollectorCatalog.All.First(c => string.Equals(c.TargetTable, factTable, StringComparison.Ordinal)).PrefixTimeColumnName;

    /// <summary>
    /// The Timescale purge statement for one collector table: <c>drop_chunks</c> detaches every chunk wholly older than the horizon,
    /// so rows in a partly expired chunk survive up to about <see cref="!:TimescaleSupport.ChunkIntervalDays"/> of grace.
    /// RetentionDays comes from <see cref="CollectorScheduleDefaults"/>, never user input.
    /// </summary>
    internal static string DropChunksSqlFor(ICollectorSchemaInfo schema, int retentionDays)
        => DropChunksSqlFor(schema.TargetTable, retentionDays);

    /// <summary>
    /// The <c>drop_chunks</c> statement for a hypertable by raw table name, for collection_log (a hypertable outside the collector
    /// catalog, so no <see cref="ICollectorSchemaInfo"/>). The table name is a compile-time constant, never user input.
    /// </summary>
    internal static string DropChunksSqlFor(string table, int retentionDays)
        => $"SELECT drop_chunks('{table}', older_than => make_interval(days => {retentionDays}))";

    /// <summary>
    /// How long one <c>drop_chunks</c> waits for a lock before it gives way, in milliseconds (#9102). The expired chunks' own locks
    /// are taken without waiting (<see cref="DropChunksGivingWaySql"/>), and this bounds any other wait. Half of PostgreSQL's default
    /// <c>deadlock_timeout</c>, so a drop leaves before the deadlock check runs. A lower <c>deadlock_timeout</c> can still pick the
    /// drop as victim, which <see cref="ExecuteDropChunksWithDeadlockRetryAsync"/> retries.
    /// </summary>
    internal const int DropChunksLockTimeoutMilliseconds = 500;

    /// <summary>How many times one pass tries a table's <c>drop_chunks</c> when each try gives way to a lock holder (#9102).</summary>
    internal const int DropChunksLockAttempts = 3;

    /// <summary>What <see cref="DropChunksGivingWaySql"/> answers when the drop gave way to a lock holder and dropped nothing.</summary>
    internal const int DropChunksGaveWay = -1;

    /// <summary>The transaction-local setting that carries <see cref="DropChunksGivingWaySql"/>'s answer from its block to the read after it.</summary>
    private const string DropChunksAnswerSetting = "performance_monitor.drop_chunks";

    /// <summary>
    /// One table's <c>drop_chunks</c> (<see cref="DropChunksSqlFor(string, int)"/>) as one command that gives way to a lock holder
    /// instead of waiting behind it (#9102). <c>drop_chunks</c> takes AccessExclusive on each expired chunk in turn, so a drop that
    /// waits for one chunk while holding another closes a lock cycle with a reader, and PostgreSQL cancels whichever began waiting
    /// first. The block takes AccessExclusive on every expired chunk with <c>NOWAIT</c> before dropping any, and waits at most
    /// <see cref="DropChunksLockTimeoutMilliseconds"/> for any other lock. A refusal is <c>lock_not_available</c>, caught in the block
    /// (no ERROR reaches the store's log), and the read after it answers the chunks dropped or <see cref="DropChunksGaveWay"/>.
    /// Both settings are transaction-local.
    /// </summary>
    internal static string DropChunksGivingWaySql(string table, int retentionDays) => $@"DO $do$
DECLARE
    expired regclass;
    dropped integer;
BEGIN
    PERFORM pg_catalog.set_config('lock_timeout', '{DropChunksLockTimeoutMilliseconds}ms', true);
    FOR expired IN SELECT show_chunks('{table}', older_than => make_interval(days => {retentionDays})) LOOP
        EXECUTE pg_catalog.format('LOCK TABLE %s IN ACCESS EXCLUSIVE MODE NOWAIT', expired);
    END LOOP;
    SELECT count(*) INTO dropped FROM ({DropChunksSqlFor(table, retentionDays)}) AS chunk;
    PERFORM pg_catalog.set_config('{DropChunksAnswerSetting}', dropped::text, true);
EXCEPTION WHEN lock_not_available THEN
    PERFORM pg_catalog.set_config('{DropChunksAnswerSetting}', '{DropChunksGaveWay}', true);
END
$do$;
SELECT pg_catalog.current_setting('{DropChunksAnswerSetting}')::integer";

    /// <summary>What one table's <c>drop_chunks</c> came to in a pass.</summary>
    private enum DropChunksOutcome
    {
        /// <summary>The statement ran; the count is the chunks it dropped, zero when none had expired.</summary>
        Dropped,

        /// <summary>Every try met a lock another session holds (warned). Nothing was dropped.</summary>
        GaveWay,

        /// <summary>The statement failed for any other reason (warned).</summary>
        Failed,
    }

    /// <summary>
    /// <c>drop_chunks</c> for <c>collect.job_history_oldest_daily</c> (#8549) at <c>job_history</c>'s own horizon. A no-op where the
    /// relation is absent or a plain view: the DO block asks the catalog first, as <see cref="TimescaleSupport.DropBaselineFallbackViewSql"/>
    /// does. A failure is logged and never fails the purge.
    /// </summary>
    private static async Task DropJobHistoryOldestDailyAsync(
        NpgsqlDataSource postgres, int retentionDays, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            using var command = new NpgsqlCommand(DropJobHistoryOldestDailySql(retentionDays), connection) { CommandTimeout = DeleteTimeoutSeconds };
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Could not drop the aged buckets of {View} (#8549): {Message}", TimescaleSupport.JobHistoryOldestDailyView, ex.Message);
        }
    }

    /// <summary>The statement <see cref="DropJobHistoryOldestDailyAsync"/> runs. <paramref name="retentionDays"/> is the clamped integer the raw
    /// purge's own <see cref="DropChunksSqlFor(string, int)"/> interpolates.</summary>
    internal static string DropJobHistoryOldestDailySql(int retentionDays) => $@"DO $do$
DECLARE
    is_continuous_aggregate boolean := false;
BEGIN
    IF to_regclass('timescaledb_information.continuous_aggregates') IS NOT NULL
    THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates WHERE view_schema = ''collect'' AND view_name = ''{TimescaleSupport.JobHistoryOldestDailyView}'')'
        INTO is_continuous_aggregate;
    END IF;

    IF is_continuous_aggregate
    THEN
        PERFORM drop_chunks('collect.{TimescaleSupport.JobHistoryOldestDailyView}', older_than => make_interval(days => {retentionDays}));
    END IF;
END
$do$";

    /// <summary>
    /// One table's drop_chunks through <see cref="DropChunksGivingWaySql"/> (#9102), up to <see cref="DropChunksLockAttempts"/> tries
    /// <see cref="DropChunksLockRetryPause"/> apart. <see cref="DropChunksOutcome.GaveWay"/> means a session held its lock through
    /// every try: the caller leaves the table for the next pass and does not fall back to DELETE, which is for a table with no
    /// chunks. <see cref="DropChunksOutcome.Failed"/> is any other failure (warned), and the caller falls back to DELETE.
    /// </summary>
    private static async Task<(DropChunksOutcome Outcome, int ChunksDropped)> DropChunksOneAsync(
        NpgsqlDataSource postgres,
        string tableName,
        int retentionDays,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        var givingWaySql = DropChunksGivingWaySql(tableName, retentionDays);
        for (var attempt = 1; ; attempt++)
        {
            var dropped = await ExecuteDropChunksWithDeadlockRetryAsync(async () =>
            {
                await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
                using var command = new NpgsqlCommand(givingWaySql, connection) { CommandTimeout = DeleteTimeoutSeconds };
                var answer = await command.ExecuteScalarAsync(cancellationToken);
                if (answer is null or DBNull)
                {
                    /* No answer is not "dropped nothing": say it failed, so the caller does not count a drop that may not have run. */
                    throw new InvalidOperationException("the drop_chunks command returned no answer.");
                }

                return Convert.ToInt32(answer, CultureInfo.InvariantCulture);
            }, tableName, logger);

            if (dropped is null)
            {
                return (DropChunksOutcome.Failed, 0);
            }

            if (dropped.Value != DropChunksGaveWay)
            {
                return (DropChunksOutcome.Dropped, dropped.Value);
            }

            if (attempt >= DropChunksLockAttempts)
            {
                logger?.LogWarning(
                    "Retention purge (drop_chunks) for {Table} gave way to another session's lock {Attempts} times; its expired chunks stay until the next retention pass.",
                    tableName, DropChunksLockAttempts);
                return (DropChunksOutcome.GaveWay, 0);
            }

            logger?.LogInformation(
                "Retention purge (drop_chunks) for {Table} met a lock another session holds and gave way; try {Attempt} of {Attempts}, the next in {PauseMilliseconds} ms.",
                tableName, attempt, DropChunksLockAttempts, (int)DropChunksLockRetryPause.TotalMilliseconds);
            await Task.Delay(DropChunksLockRetryPause, cancellationToken);
        }
    }

    /// <summary>
    /// Runs one table's drop_chunks with a single immediate retry on deadlock (#2143). 40P01 is transient: the partner (a
    /// TimescaleDB background job) commits or aborts within milliseconds. A second deadlock in a row means standing contention, so
    /// the DELETE fallback and the next cycle take over.
    /// </summary>
    internal static async Task<int?> ExecuteDropChunksWithDeadlockRetryAsync(
        Func<Task<int>> dropChunks, string tableName, ILogger? logger)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await dropChunks();
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.DeadlockDetected && attempt == 1)
            {
                logger?.LogWarning(
                    "Retention purge (drop_chunks) deadlocked for {Table} — retrying once (the partner clears in milliseconds): {Message}",
                    tableName, ex.Message);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* Failure-isolated per table — warned here, then the caller's DELETE fallback runs. */
                logger?.LogWarning("Retention purge (drop_chunks) failed for {Table} — falling back to DELETE: {Message}",
                    tableName, ex.Message);
                return null;
            }
        }
    }

    /// <summary>
    /// The raw relations (<see cref="TimescaleSupport.RawRelations"/>) this sweep leaves to the gated raw purge (#4299): the ones
    /// that are hypertables in this store, read from the extension's catalog. A plain raw table is not in the set, so this sweep's
    /// DELETE is its only purge. Decided on the catalogs, not the worker's <c>timescaleAvailable</c> latch, which can read false
    /// while the hypertables exist. No extension returns the empty set. A probe that cannot answer returns all three, logged once,
    /// because the failure direction is deleting held history.
    /// </summary>
    internal static async Task<IReadOnlySet<string>> ProbeGatedRawRelationsAsync(NpgsqlDataSource postgres, ILogger? logger, CancellationToken cancellationToken)
    {
        var read = await TryProbeGatedRawRelationsAsync(postgres, logger, cancellationToken);
        return read ?? new HashSet<string>(TimescaleSupport.RawRelations, StringComparer.Ordinal);
    }

    /// <summary>The note the MCP tool and the CLI read-back give when <see cref="ReadGatedRawForDisplayAsync"/> could not read the catalog (#11043).</summary>
    internal const string GatedRawUnreadableNote = "could not read which raw tables the gated purge owns, so no raw figure is shown";

    /// <summary>
    /// The set a display of the raw days reads (#11043): the confirmed gated raw relations, or <c>Unreadable</c> true with an empty set when
    /// the catalog read failed, so a plain store whose read failed prints no raw figure instead of the TimescaleDB store's.
    /// </summary>
    internal static async Task<(IReadOnlySet<string> Relations, bool Unreadable)> ReadGatedRawForDisplayAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var read = await TryProbeGatedRawRelationsAsync(postgres, null, cancellationToken);
        return read is null ? (new HashSet<string>(StringComparer.Ordinal), true) : (read, false);
    }

    /// <summary>
    /// <see cref="ProbeGatedRawRelationsAsync"/>'s read with a failed read left as null (#11043). The sweep needs the all-three
    /// answer to fail toward keeping rows, but a display must tell an unreadable catalog from a confirmed set.
    /// </summary>
    internal static async Task<IReadOnlySet<string>?> TryProbeGatedRawRelationsAsync(NpgsqlDataSource postgres, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            return await TimescaleSupport.ReadRawHypertablesAsync(connection, DeleteTimeoutSeconds, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not read this store's TimescaleDB state ({Message}) — keeping the three raw tables out of this sweep's drop path rather than deleting on a guess.",
                ex.Message);
            return null;
        }
    }

    /// <summary>
    /// True when every raw relation leaves this sweep's DELETE and drop paths: each is a hypertable the gated purge owns, or the
    /// store's TimescaleDB state could not be read (<see cref="ProbeGatedRawRelationsAsync"/>, which fails toward keeping rows).
    /// </summary>
    internal static async Task<bool> ProbeRawSkipSafeAsync(NpgsqlDataSource postgres, ILogger? logger, CancellationToken cancellationToken) =>
        (await ProbeGatedRawRelationsAsync(postgres, logger, cancellationToken)).Count == TimescaleSupport.RawRelations.Count;

    /// <summary>
    /// May this table's expired chunks be dropped, per the coverage gate (#1680, #1784)? Delegates to
    /// <see cref="TimescaleSupport.IsRawTierDropSafeAsync"/>. Non-tiered tables are always safe.
    /// <para>A connection failure answers "not safe": a drop fails closed and is judged again next cycle.</para>
    /// </summary>
    private static async Task<bool> IsTieredDropSafeAsync(
        NpgsqlDataSource postgres,
        string tableName,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        /* Membership first: the sweep calls this for EVERY catalog table, and only the three raw tiers are
           gated. Opening a pooled connection just to have the predicate return true for the other thirty is
           avoidable work on a path that already runs per table per day. */
        if (!TimescaleSupport.IsCoverageGatedRelation(tableName))
        {
            return true;
        }

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            return await TimescaleSupport.IsRawTierDropSafeAsync(connection, tableName, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not establish rollup coverage for {Table} ({Message}) — skipping its drop this cycle rather than deleting history on an assumption.",
                tableName, ex.Message);
            return false;
        }
    }
}
