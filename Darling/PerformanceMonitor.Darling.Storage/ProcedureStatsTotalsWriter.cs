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
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The write half of the per-collection procedure totals (#5638): brings <see cref="ProcedureStatsTotals.Table"/> up to date
/// after a <c>collect.procedure_stats</c> batch. <c>DarlingCollectorRunner.CopyBatchOnceAsync</c> is the only writer of
/// <c>collect.procedure_stats</c> and the caller.
/// <para><see cref="UpsertBatchAsync"/> runs on the COPY's transaction with no savepoint and no catch (#4605), so rows and
/// totals commit together or not at all.</para>
/// <para>The gap fill (collections a pre-V176 binary wrote) must never fail the batch (#5706): a failure would repeat and
/// stop that server's collection. It runs behind a savepoint (#3953) with a server-side <c>statement_timeout</c> of half the
/// command timeout, because Npgsql's client cancel can break the connection. A fault rolls back to it and only warns.</para>
/// <para>The anchor takes rows AT the batch's time (<see cref="ProcedureStatsTotals.GapProbeSql"/>), so a gap is tried once
/// per committed batch. The upsert recomputes from stored rows, so a repeat writes the same totals.</para>
/// </summary>
public static class ProcedureStatsTotalsWriter
{
    /// <summary>The savepoint the gap fill runs behind.</summary>
    internal const string GapSavepointName = "pst_gap";

    /// <summary>
    /// The databases a procedure_stats batch holds, for the read-back limit: one entry per distinct database, null for the NULL
    /// database. Matches any <see cref="IEnumerable{T}"/> of <see cref="ProcedureStatsCollector.Row"/>. Anything else returns null,
    /// which reads the whole collection (correct, but unbounded).
    /// </summary>
    public static IReadOnlyCollection<string?>? DatabaseNamesOf(object? rows) =>
        rows is IEnumerable<ProcedureStatsCollector.Row> typed
            ? typed.Select(static row => (string?)row.DatabaseName).Distinct().ToList()
            : null;

    /// <summary>
    /// Upserts the totals of the collection stamped <paramref name="collectionTime"/> for <paramref name="serverId"/> on the
    /// COPY's transaction (<see cref="ProcedureStatsTotals.UpsertSql"/>), after trying any gap fill
    /// (<see cref="ProcedureStatsTotals.GapFillSql"/>, whose failure is logged to <paramref name="logger"/> and never fails the
    /// batch). A <paramref name="rowsWritten"/> of 0 or less writes nothing. <paramref name="databaseNames"/> limits the
    /// read-back (a null entry is the NULL database, a null collection reads the whole collection).
    /// <paramref name="gapStatementTimeoutMilliseconds"/> bounds the gap fill (default half of
    /// <paramref name="commandTimeoutSeconds"/>, at least a second). Returns the upsert's rows, not gap rows.
    /// </summary>
    public static async Task<int> UpsertBatchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        int serverId,
        DateTime collectionTime,
        int rowsWritten,
        int commandTimeoutSeconds,
        IReadOnlyCollection<string?>? databaseNames,
        CancellationToken cancellationToken,
        ILogger? logger = null,
        string? serverName = null,
        int? gapStatementTimeoutMilliseconds = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);

        if (rowsWritten <= 0)
        {
            return 0;
        }

        /* Naive-UTC storage: Npgsql 6+ rejects Kind=Utc against `timestamp` - see PgCollectorRowWriter. */
        var stamp = DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified);

        await TryGapFillAsync(
            connection, transaction, serverId, stamp, commandTimeoutSeconds,
            gapStatementTimeoutMilliseconds ?? Math.Max(1000, commandTimeoutSeconds * 500),
            logger, serverName, cancellationToken);

        await using var command = new NpgsqlCommand(ProcedureStatsTotals.UpsertSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = stamp });

        /* $3: the non-NULL names (NULL array = no limit); $4: whether the batch holds the NULL database. */
        var names = databaseNames?.Where(static name => name is not null).Distinct(StringComparer.Ordinal).ToArray();
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = names is null ? DBNull.Value : names });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = databaseNames?.Any(static name => name is null) ?? false });
        return await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Fills a gap an older binary left before this batch, found by one probe (<see cref="ProcedureStatsTotals.GapProbeSql"/>)
    /// across all databases. It runs behind <see cref="GapSavepointName"/> with a server-side <c>statement_timeout</c> restored
    /// on success, since a <c>SET LOCAL</c> outlives the savepoint and would bound the batch's upsert. A fault rolls back and is
    /// logged. Only the caller's cancellation escapes.
    /// </summary>
    private static async Task TryGapFillAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        int serverId,
        DateTime stamp,
        int commandTimeoutSeconds,
        int statementTimeoutMilliseconds,
        ILogger? logger,
        string? serverName,
        CancellationToken cancellationToken)
    {
        string previousTimeout;
        DateTime anchor;
        await using (var probe = new NpgsqlCommand(ProcedureStatsTotals.GapProbeSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            probe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            probe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = stamp });
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            previousTimeout = reader.GetString(0);

            /* No totals row yet (a server's first batch) or no gap after the anchor: the normal path, nothing more to run. */
            if (reader.IsDBNull(1) || !reader.GetBoolean(2))
            {
                return;
            }

            anchor = reader.GetDateTime(1);
        }

        await transaction.SaveAsync(GapSavepointName, cancellationToken);
        try
        {
            await SetStatementTimeoutAsync(
                connection, transaction, statementTimeoutMilliseconds.ToString(CultureInfo.InvariantCulture) + "ms", commandTimeoutSeconds, cancellationToken);

            /* The client's own deadline stays at the full command timeout, above the server's bound, so the server cancels first. */
            await using (var gap = new NpgsqlCommand(ProcedureStatsTotals.GapFillSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
            {
                gap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                gap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = stamp });
                gap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = anchor });
                await gap.ExecuteNonQueryAsync(cancellationToken);
            }

            await SetStatementTimeoutAsync(connection, transaction, previousTimeout, commandTimeoutSeconds, cancellationToken);
            await transaction.ReleaseAsync(GapSavepointName, cancellationToken);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            /* Logged before the savepoint is rolled back, because the rollback is itself a round trip to the store: on a broken
               connection it throws too, and that throw would leave this arm before the fault that broke it was ever recorded.
               The batch then fails with the rollback's own exception, as it must on a dead transaction, with the gap fill's
               fault already in the log ahead of it. */
            logger?.LogWarning(
                ex,
                "Procedure totals gap fill (#5638) failed for server {ServerName} ({ServerId}): the collections after {GapAfter:o} and before {GapBefore:o} " +
                "were not totalled, so they stay out of the duration trend (as before the fix). The batch tries to continue (it fails if the savepoint rollback fails too) and its own totals row becomes the new anchor; " +
                "once this batch commits the gap is not retried, by a later batch of this cycle or of any other.",
                serverName, serverId, anchor, stamp);

            /* The transaction is aborted until this runs; it also undoes the SET LOCAL above. */
            await transaction.RollbackAsync(GapSavepointName, cancellationToken);
            await transaction.ReleaseAsync(GapSavepointName, cancellationToken);
        }
    }

    private static async Task SetStatementTimeoutAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string value,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        await using var set = new NpgsqlCommand("SELECT set_config('statement_timeout', $1, true)", connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        set.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = value });
        await set.ExecuteScalarAsync(cancellationToken);
    }
}
