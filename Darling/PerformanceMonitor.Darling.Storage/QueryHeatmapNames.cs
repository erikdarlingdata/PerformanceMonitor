/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #13812: the query that names a heatmap cell whose most-executed statement is a WAITFOR shell: the next ranked one of the cell.
/// Only the cells that need it are read. The cell's count stays, and a cell that holds nothing but shells keeps the shell's name.
/// </summary>
public static class QueryHeatmapNames
{
    /// <summary>The most cells one read looks up, the newest first. The lookup reads each cell's whole bin from the raw rows, so its time grows with the cells.</summary>
    public const int MaxCells = 300;

    private const string Savepoint = "heatmap_names";

    /// <summary>
    /// $1 server_id, $2 bin minutes, $3 databases (text[] or NULL), $4 bins, $5 magnitude buckets, $6 window start (exclusive), $7 end (inclusive).
    /// The rows of a cell rank as the cell statement's array does, and texts are read in that order until one is no shell.
    /// </summary>
    public static string BuildSql(int metric)
    {
        var expr = QueryHeatmapHourly.MetricExpressions[metric];
        return $"""
            SELECT t.ord, n.query_hash, n.query_text
            FROM unnest($4::timestamp[], $5::integer[]) WITH ORDINALITY AS t(time_bin, bucket_index, ord)
            INNER JOIN LATERAL
            (
                SELECT convert_from(r.top_row[2], 'UTF8') AS query_hash, LEFT(x.query_text, {QueryHeatmapHourly.PreviewWidth}) AS query_text
                FROM
                (
                    SELECT ARRAY[int8send(q.delta_execution_count), convert_to(q.query_hash, 'UTF8'), convert_to(LEFT(q.query_text, {QueryHeatmapHourly.PreviewWidth}), 'UTF8'), q.query_text_digest] AS top_row
                    FROM collect.query_stats AS q
                    WHERE q.server_id = $1
                    AND   q.collection_time >= t.time_bin
                    AND   q.collection_time < t.time_bin + ($2::integer * INTERVAL '1 minute')
                    AND   q.collection_time > $6
                    AND   q.collection_time <= $7
                    AND   ($3::text[] IS NULL OR q.database_name = ANY($3))
                    AND   q.delta_execution_count > 0
                    AND   {expr} IS NOT NULL
                    AND   {QueryHeatmapHourly.MagnitudeCase(expr)} = t.bucket_index
                    ORDER BY top_row DESC
                    OFFSET 0
                ) AS r
                CROSS JOIN LATERAL
                (
                    SELECT COALESCE(convert_from(r.top_row[3], 'UTF8'), (SELECT d.query_text FROM collect.query_text_dim AS d WHERE d.digest = r.top_row[4])) AS query_text
                    OFFSET 0
                ) AS x
                WHERE x.query_text IS NULL OR {WaitForText.Before}x.query_text{WaitForText.After}
                ORDER BY r.top_row DESC
                LIMIT 1
            ) AS n ON TRUE
            """;
    }

    /// <summary>
    /// Whether a cell is named by a shell and can hold another query. One hash alone in a cell has no next one, unless it is NULL or all zero:
    /// different statements share those.
    /// </summary>
    public static bool NeedsName(long queryCount, string? hash, string? text) =>
        text is not null && WaitForText.StartsWithWaitFor(text) && (queryCount > 1 || QueryHashIdentity.IsUnknown(hash));

    /// <summary>
    /// <see cref="ReadAsync"/> for a heatmap that shows its cells without the names too: a failed or timed-out lookup goes to
    /// <paramref name="failed"/> and names no cell, and the transaction stays usable. A cancel is thrown.
    /// </summary>
    public static async Task<List<(int Index, string? Hash, string? Text)>> TryReadAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, int metric, IReadOnlyList<string>? databaseNames, int binMinutes,
        DateTime startUtc, DateTime endUtc, IReadOnlyList<(DateTime TimeBin, int BucketIndex)> cells, int commandTimeoutSeconds, Action<Exception>? failed, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(cells);
        if (cells.Count == 0)
        {
            return new List<(int, string?, string?)>();
        }

        if (transaction is not null)
        {
            await transaction.SaveAsync(Savepoint, cancellationToken);
        }

        try
        {
            return await ReadAsync(connection, transaction, serverId, metric, databaseNames, binMinutes, startUtc, endUtc, cells, commandTimeoutSeconds, cancellationToken);
        }
        catch (Exception ex) when (IsLookupFailure(ex, cancellationToken))
        {
            failed?.Invoke(ex);
            if (transaction is not null && connection.State == ConnectionState.Open)
            {
                await transaction.RollbackAsync(Savepoint, cancellationToken);
            }

            return new List<(int, string?, string?)>();
        }
    }

    /// <summary>Whether a name lookup failed by itself, a time-out included, and not because the caller cancelled.</summary>
    public static bool IsLookupFailure(Exception failure, CancellationToken cancellationToken) =>
        failure is NpgsqlException or TimeoutException && !cancellationToken.IsCancellationRequested;

    /// <summary>Names the newest <see cref="MaxCells"/> of <paramref name="cells"/>: the index in that list, with the hash and the preview of the query that takes the shell's place.</summary>
    public static async Task<List<(int Index, string? Hash, string? Text)>> ReadAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, int metric, IReadOnlyList<string>? databaseNames, int binMinutes,
        DateTime startUtc, DateTime endUtc, IReadOnlyList<(DateTime TimeBin, int BucketIndex)> cells, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(cells);
        var names = new List<(int, string?, string?)>();
        if (cells.Count == 0)
        {
            return names;
        }

        var asked = Enumerable.Range(0, cells.Count).OrderByDescending(i => cells[i].TimeBin).Take(MaxCells).ToList();
        static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
        await using var command = new NpgsqlCommand(BuildSql(metric), connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = binMinutes });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = databaseNames is { Count: > 0 } ? databaseNames.ToArray() : DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = asked.Select(i => Unspecified(cells[i].TimeBin)).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = asked.Select(i => cells[i].BucketIndex).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(startUtc) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(endUtc) });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            names.Add((asked[Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture) - 1], reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2)));
        }

        return names;
    }
}
