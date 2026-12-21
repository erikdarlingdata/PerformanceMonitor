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
/// The store side of #3691: <c>collect.analysis_collection_caveats</c> (V141), one row per (server, family) currently failing to read, the
/// <see cref="OversizedPlanBacklog"/> shape applied to the analysis pass's collection caveats.
/// <para>It sits beside the in-memory <c>PerformanceMonitor.Analysis.CollectionCaveatLedger.Shared</c> (shared with Lite) because a Viewer
/// process cannot read the ledger of the process that ran the pass. This table is what both can reach.</para>
/// <para>It holds the current state only: <see cref="ApplyPassAsync"/> upserts each unread family and deletes each family read successfully.</para>
/// <para>Best effort: a store failure must not fail the analysis pass (#2826), so every public method logs once at Warning and swallows.</para>
/// </summary>
public static class CollectionCaveatStore
{
    /// <summary>
    /// The command deadline for this table's statements, matching <see cref="OversizedPlanBacklog.CommandTimeoutSeconds"/>. They touch at most
    /// (servers x families) rows, a few hundred, so 30 s is far above the work.
    /// </summary>
    public const int CommandTimeoutSeconds = 30;

    /// <summary>The table, schema-qualified for the same reason <see cref="OversizedPlanBacklog.TableName"/> is.</summary>
    public const string TableName = "collect.analysis_collection_caveats";

    /// <summary>
    /// One unread family this pass, and the reason it could not be read — the payload spelling from
    /// <c>CollectionFailure.Label</c> (<c>timeout</c>, <c>cancelled</c>, <c>missing_schema</c>, <c>error</c>).
    /// </summary>
    public readonly record struct UnreadFamily(string Family, string Reason);

    /// <summary>
    /// Upserts every family this pass could not read (<paramref name="unread"/>), keeping <c>first_seen_utc</c> and refreshing
    /// <c>last_seen_utc</c> and <c>reason</c>, and deletes every OTHER row the server had: a family not in <paramref name="unread"/> was read
    /// successfully (or stopped existing). No collector names its successful families (<see cref="AnalysisContext.CollectionFailures"/> names
    /// only failures), so replacing the server's row set with the unread list is the only way to retire read ones.
    /// <para>It always runs the DELETE, even when <paramref name="unread"/> is empty, to avoid reading the table first. The upsert is skipped
    /// when nothing is unread.</para>
    /// <para>Scheduled passes only (#5633): the worker's pass, as the service role, calls this. An on-demand pass (the MCP <c>analyze_server</c>
    /// tool) never writes the table, and the <c>mcp</c> role holds no write on it (see <c>DarlingAnalysisService.AnalyzeAsync</c>'s
    /// <c>persistCollectionCaveats</c>).</para>
    /// <para>Never throws. A failure is logged once at Warning, and the next pass tries again.</para>
    /// </summary>
    public static async Task ApplyPassAsync(
        NpgsqlDataSource postgres,
        int serverId,
        IReadOnlyCollection<UnreadFamily> unread,
        DateTime nowUtc,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        unread ??= Array.Empty<UnreadFamily>();

        /* Naive-UTC storage: Npgsql 6+ infers timestamptz from Kind=Utc and silently zone-shifts — the
           PgCollectorRowWriter discipline, restated in OversizedPlanBacklog.RecordSightingsAsync. */
        var now = DateTime.SpecifyKind(nowUtc, DateTimeKind.Unspecified);

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.CollectionCaveats, cancellationToken).ConfigureAwait(false);

            if (unread.Count > 0)
            {
                await using var upsert = new NpgsqlCommand(UpsertUnreadFamilySql, connection)
                {
                    CommandTimeout = CommandTimeoutSeconds,
                };
                upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                var family = upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
                var reason = upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
                upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });

                foreach (var entry in unread)
                {
                    family.Value = entry.Family;
                    reason.Value = entry.Reason;
                    await upsert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }
            }

            await using var clear = new NpgsqlCommand(DeleteReadFamiliesSql(unread.Count), connection)
            {
                CommandTimeout = CommandTimeoutSeconds,
            };
            clear.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            foreach (var entry in unread)
            {
                clear.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = entry.Family });
            }

            await clear.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "[CollectionCaveatStore] Failed to persist collection caveats for server {ServerId}: {Message}",
                serverId, ex.Message);
        }
    }

    /// <summary>
    /// Deletes rows whose <c>last_seen_utc</c> is older than <paramref name="olderThanUtc"/>: a server that is not analysed any more will never send a
    /// verdict to retire its rows. Called on the cadence of <see cref="OversizedPlanBacklog"/>'s cleanup, not retention's catalog purge,
    /// because this table is absent from <see cref="CollectorCatalog"/> for the same reason that table is.
    /// </summary>
    /// <returns>How many rows were removed, or 0 on a failed prune (logged, never thrown).</returns>
    public static async Task<int> PruneAsync(
        NpgsqlDataSource postgres,
        DateTime olderThanUtc,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var cutoff = DateTime.SpecifyKind(olderThanUtc, DateTimeKind.Unspecified);

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.CollectionCaveats, cancellationToken).ConfigureAwait(false);
            await using var command = new NpgsqlCommand(PruneStaleSql, connection)
            {
                CommandTimeout = CommandTimeoutSeconds,
            };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = cutoff });
            return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("[CollectionCaveatStore] Failed to prune stale collection caveats: {Message}", ex.Message);
            return 0;
        }
    }

    /// <summary>
    /// One family's upsert: <c>first_seen_utc</c> is kept across a re-sighting ($1,$2,$4,$4) so a chronic caveat's age is not reset.
    /// <c>last_seen_utc</c> and <c>reason</c> take the newest values.
    /// </summary>
    public const string UpsertUnreadFamilySql = @"
INSERT INTO collect.analysis_collection_caveats AS c
(server_id, family, reason, first_seen_utc, last_seen_utc)
VALUES ($1, $2, $3, $4, $4)
ON CONFLICT ON CONSTRAINT pk_analysis_collection_caveats DO UPDATE SET
    reason = EXCLUDED.reason,
    last_seen_utc = EXCLUDED.last_seen_utc;";

    /// <summary>
    /// Every row for the server NOT in the still-unread set. <paramref name="unreadCount"/> is the number of <c>$2..</c> parameters bound, so
    /// an empty set clears every row the server has.
    /// </summary>
    public static string DeleteReadFamiliesSql(int unreadCount)
    {
        if (unreadCount == 0)
        {
            return @"
DELETE FROM collect.analysis_collection_caveats
WHERE server_id = $1;";
        }

        var placeholders = string.Join(", ", Enumerable.Range(2, unreadCount).Select(i => "$" + i.ToString(CultureInfo.InvariantCulture)));
        return @"
DELETE FROM collect.analysis_collection_caveats
WHERE server_id = $1
AND   family NOT IN (" + placeholders + @");";
    }

    /// <summary>Every row whose last sighting predates the cutoff — a server no longer being analysed.</summary>
    public const string PruneStaleSql = @"
DELETE FROM collect.analysis_collection_caveats
WHERE last_seen_utc < $1;";

    /// <summary>How long a row survives past its last sighting before <see cref="PruneAsync"/> reaps it. Rows are cheap to regenerate on the
    /// next successful pass, so a stale caveat is almost certainly a decommissioned or long-paused server.</summary>
    public const int PruneAfterDays = 7;
}
