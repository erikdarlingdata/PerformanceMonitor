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
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The events a collector's runs over a range logged as lost, from <c>collection_log</c> (#8146). The MCP tools and the Viewer call it,
/// each on its own data source and deadline. Lite's twin is <c>LocalDataService.GetLossRunsInWindowAsync</c>.
/// </summary>
public static class CollectorLossReader
{
    /// <summary>
    /// The candidate runs of a window [$3, $4], oldest first, with the first good run after it, because the loss a run measures is the
    /// span before it ran. The regex is a pre-filter: <see cref="RingBufferLossNote.LossWindow.FromRuns"/> decides every returned row.
    /// <para>$1 server_id, $2 collector_name, $3 window start, $4 window end.</para>
    /// </summary>
    public const string LossRunsInWindowSql = $$"""
        SELECT collection_time,
               error_message
        FROM v_collection_log
        WHERE server_id = $1
        AND   collector_name = $2
        AND   collection_time >= $3
        AND   collection_time <= COALESCE(
              (
                  SELECT MIN(a.collection_time)
                  FROM v_collection_log AS a
                  WHERE a.server_id = $1
                  AND   a.collector_name = $2
                  AND   a.collection_time > $4
                  AND   a.status = 'SUCCESS'
              ), $4)
        AND   status = 'SUCCESS'
        AND   error_message ~ '({{RingBufferLossNote.EvictedLabel}}|{{RingBufferLossNote.DroppedLabel}}|{{RingBufferLossNote.UnknownLabel}}|{{RingBufferTruncationNote.TruncatedLabel}})=0*[1-9]'
        ORDER BY collection_time
        """;

    /// <summary>Runs <see cref="LossRunsInWindowSql"/>: null when no run that read the window logged lost events or a cut-off ring buffer.
    /// A failure goes to <paramref name="onFailure"/> and gives <see cref="RingBufferLossNote.LossWindow.Unread"/>. A requested cancellation is thrown.</summary>
    public static async Task<RingBufferLossNote.LossWindow?> ReadAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime startUtc, DateTime endUtc,
        Action<Exception> onFailure, int timeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(onFailure);

        try
        {
            await using var command = postgres.CreateCommand(LossRunsInWindowSql);
            command.CommandTimeout = timeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = collectorName });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            var runs = new List<(DateTime CollectionTime, string? Note)>();
            while (await reader.ReadAsync(cancellationToken))
            {
                runs.Add((reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetString(1)));
            }

            return RingBufferLossNote.LossWindow.FromRuns(runs);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            onFailure(ex);
            return RingBufferLossNote.LossWindow.Unread(startUtc, endUtc);
        }
    }
}
