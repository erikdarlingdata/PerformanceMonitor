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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The one-time rebuild of the stored statement text table's indexes (#12193), a tenant of the hourly store-maintenance tick. The stamp
/// (<see cref="PgStatementTextStamp"/>, #12181) updates every stored row of <c>collect.pg_statement_text</c> once. Each update writes a new row version and a
/// new entry in every index that covers the row (a partial index takes an entry only for a row it covers), vacuum only makes the dead space reusable,
/// and the table's indexes keep the size they grew to.
///
/// <para><b>When it runs.</b> Once per store. The done marker is a <c>collect.collector_state</c> row under the fleet sentinel server id and
/// <see cref="PgStatementText.CollectorName"/>, key <see cref="PgStatementText.StoredTextIndexesRebuiltStateKey"/>: with it the pass reads that one row and
/// does nothing else. Without it the pass waits until every enabled server that holds stored text has its <see cref="PgStatementText.StoredTextStampedStateKey"/> key (a rebuild
/// while the stamp still writes would be undone by it). A disabled server and a server with no stored text hold nothing, and there is no time limit on the wait. A server enabled again
/// after the marker is written is stamped later, and the growth that stamp causes is not rebuilt (#12208).</para>
///
/// <para><b>How.</b> <see cref="StoreIndexRebuild"/> with <see cref="Targets"/> does the work: it drops the invalid <c>_ccnew</c> and <c>_ccold</c> copies a failed build left on the table, then rebuilds each
/// index the store's estimate says would give back <see cref="RebuildThresholdBytes"/> with <c>REINDEX INDEX CONCURRENTLY</c>, one at a time and with no
/// <c>lock_timeout</c> (see <see cref="StoreIndexRebuild"/> for why). The marker is written when no rebuild failed and no invalid copy stays on the table,
/// also when no index cleared the threshold. A failed rebuild, or a copy the drop could not remove, leaves no marker, so the next tick drops what it left
/// and tries again. The targets are not part of <see cref="StoreIndexRebuild.Targets"/>: this pass runs once, the hourly one does not. A first background
/// build of an index on this table (<c>CREATE INDEX CONCURRENTLY</c>) can make the pass wait.</para>
///
/// <para><b>The fingerprint index is left as it is.</b> It is partial, the stamp's growth of it is mostly new entries for rows that had none, and the
/// store's estimate gives no reclaimable bytes for a partial index, so the pass could never pick it.</para>
/// </summary>
public static class PgStatementTextIndexRebuild
{
    /// <summary>Rebuild an index when the estimate says at least this many bytes would come back: 32 MB.</summary>
    public const long RebuildThresholdBytes = 32L * 1024 * 1024;

    /// <summary>The server id the store-wide marker is written under: the fleet sentinel, never a monitored server (the id <c>DarlingObservability.FleetServerId</c> holds in the service).</summary>
    private const int FleetServerId = 0;

    private const int CommandTimeoutSeconds = 60;

    /// <summary>The step's name in <c>collect.store_pass_steps</c>.</summary>
    public const string StepName = "pg_statement_text_index_rebuild";

    /// <summary>The step's detail when the marker says the rebuild is done.</summary>
    public const string NotDueDetail = "the stored statement text indexes were rebuilt already";

    /// <summary>The step's detail while an enabled server still has stored statement text to stamp.</summary>
    public const string NotReadyDetail = "waiting for the stored statement text stamp of every enabled server";

    /// <summary>The step's detail when the rebuilds ended without a failure and an invalid index copy stays on the table, so no marker is written.</summary>
    public const string LeftoverStaysDetail = "an invalid index copy stays on the table, the next tick drops it and tries again";

    private const string Table = "pg_statement_text";

    /// <summary>
    /// The indexes of <c>collect.pg_statement_text</c> the stamp grows and the store's estimate can measure, as the store names them. The partial
    /// fingerprint index is not listed: the estimate gives no reclaimable bytes for a partial index, and the stamp's growth of it is mostly new entries
    /// for rows that had none.
    /// </summary>
    public static readonly IReadOnlyList<StoreIndexRebuild.Target> Targets =
    [
        new(Table, "pg_statement_text_pkey"),
        new(Table, "ix_pg_statement_text_server_last_seen"),
        new(Table, "idx_pg_statement_text_last_seen"),
    ];

    /// <summary>What a run found: not due (the marker exists), not ready (the stamp is still writing), finished (the marker is written) or retry (a rebuild failed or an invalid index copy stays, no marker).</summary>
    public enum Outcome
    {
        NotDue,
        NotReady,
        Finished,
        Retry,
    }

    /// <summary>What a run did. <paramref name="Rebuild"/> is the rebuild pass's result, default unless the pass ran.</summary>
    public readonly record struct Result(Outcome Outcome, StoreIndexRebuild.Result Rebuild);

    /// <summary>
    /// The step row a run records (#12208). A retry records a failed count of at least 1, so its outcome reads failed: the pass did not finish and no marker
    /// is written. A retry over a leftover copy counts 1 with the leftover detail, and a retry after a failed rebuild keeps the rebuild's own count and detail.
    /// A finished run records what the rebuild counted, and a run with nothing to do is skipped.
    /// </summary>
    public static StorePassSteps.StepCounts StepCountsFor(Result result) => result.Outcome switch
    {
        Outcome.NotDue => new StorePassSteps.StepCounts(Skipped: true, Detail: NotDueDetail),
        Outcome.NotReady => new StorePassSteps.StepCounts(Skipped: true, Detail: NotReadyDetail),
        Outcome.Retry => new StorePassSteps.StepCounts(
            Built: result.Rebuild.Rebuilt, Removed: result.Rebuild.Dropped, Failed: Math.Max(1, result.Rebuild.Failed), Detail: result.Rebuild.Detail),
        _ => new StorePassSteps.StepCounts(
            Built: result.Rebuild.Rebuilt, Removed: result.Rebuild.Dropped, Failed: result.Rebuild.Failed, Detail: result.Rebuild.Detail),
    };

    private static readonly string MarkerExistsSql = FormattableString.Invariant($"""
SELECT EXISTS (SELECT 1 FROM collect.collector_state
               WHERE server_id = {FleetServerId} AND collector_name = '{PgStatementText.CollectorName}' AND state_key = '{PgStatementText.StoredTextIndexesRebuiltStateKey}');
""");

    /// <summary>Writes the done marker like <see cref="PgStatementTextStamp.DoneKeyUpsertSql"/>: `$1` the time text (<see cref="PgStatementText.MarkerFormat"/>), `$2` the same time as updated_at.</summary>
    public static readonly string MarkerUpsertSql = FormattableString.Invariant($"""
INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ({FleetServerId}, '{PgStatementText.CollectorName}', '{PgStatementText.StoredTextIndexesRebuiltStateKey}', $1, $2)
ON CONFLICT (server_id, collector_name, state_key)
DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at;
""");

    /* Whether an invalid index a failed concurrent build left (<index>_ccnew or <index>_ccold, a number on a collision) is on the table: the predicate StoreIndexRebuild drops leftovers by. */
    private static readonly string InvalidCopyExistsSql = FormattableString.Invariant($"""
SELECT EXISTS (SELECT 1
               FROM pg_catalog.pg_index AS x
               JOIN pg_catalog.pg_class AS ic ON ic.oid = x.indexrelid
               WHERE NOT x.indisvalid
                 AND x.indrelid = pg_catalog.to_regclass('{StoreIndexRebuild.Schema}.{Table}')
                 AND ic.relname ~ '_cc(new|old)[0-9]*$');
""");

    /// <summary>One run with <see cref="RebuildThresholdBytes"/>.</summary>
    public static Task<Result> RunOnceAsync(NpgsqlDataSource dataSource, ILogger logger, CancellationToken cancellationToken) =>
        RunOnceAsync(dataSource, logger, RebuildThresholdBytes, cancellationToken);

    /// <summary><see cref="RunOnceAsync(NpgsqlDataSource, ILogger, CancellationToken)"/> with the threshold supplied (a test seam).</summary>
    public static async Task<Result> RunOnceAsync(NpgsqlDataSource dataSource, ILogger logger, long thresholdBytes, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);

        if (await ReadFlagAsync(dataSource, MarkerExistsSql, cancellationToken).ConfigureAwait(false))
        {
            return new Result(Outcome.NotDue, default);
        }

        if (await StampStillWritesAsync(dataSource, cancellationToken).ConfigureAwait(false))
        {
            return new Result(Outcome.NotReady, default);
        }

        var rebuild = await StoreIndexRebuild.RunAsync(dataSource, logger, thresholdBytes, cancellationToken, Targets).ConfigureAwait(false);
        if (rebuild.Failed > 0)
        {
            logger.LogInformation(
                "PostgreSQL stored statement text index rebuild: rebuilt {Rebuilt}, {Failed} failed, the next tick retries ({Detail})", rebuild.Rebuilt, rebuild.Failed, rebuild.Detail);
            return new Result(Outcome.Retry, rebuild);
        }

        if (await ReadFlagAsync(dataSource, InvalidCopyExistsSql, cancellationToken).ConfigureAwait(false))
        {
            logger.LogWarning(
                "PostgreSQL stored statement text index rebuild: an invalid index copy stays on collect.pg_statement_text, no marker is written and the next tick drops it and retries");
            var detail = rebuild.Detail is null ? LeftoverStaysDetail : LeftoverStaysDetail + "; " + rebuild.Detail;
            return new Result(Outcome.Retry, rebuild with { Detail = detail });
        }

        await WriteMarkerAsync(dataSource, cancellationToken).ConfigureAwait(false);
        logger.LogInformation(
            "PostgreSQL stored statement text index rebuild: finished, rebuilt {Rebuilt} index(es) from {Before} to {After} bytes", rebuild.Rebuilt, rebuild.BytesBefore, rebuild.BytesAfter);
        return new Result(Outcome.Finished, rebuild);
    }

    /// <summary>Whether an enabled server that holds stored text has no done key from the stamp: <see cref="PgStatementTextStamp.ServersSql"/> lists exactly those.</summary>
    private static async Task<bool> StampStillWritesAsync(NpgsqlDataSource dataSource, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(PgStatementTextStamp.ServersSql);
        command.CommandTimeout = CommandTimeoutSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        return await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task<bool> ReadFlagAsync(NpgsqlDataSource dataSource, string sql, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(sql);
        command.CommandTimeout = CommandTimeoutSeconds;
        return (bool)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) ?? false);
    }

    private static async Task WriteMarkerAsync(NpgsqlDataSource dataSource, CancellationToken cancellationToken)
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await using var command = dataSource.CreateCommand(MarkerUpsertSql);
        command.CommandTimeout = CommandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = now.ToString(PgStatementText.MarkerFormat, CultureInfo.InvariantCulture) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }
}
