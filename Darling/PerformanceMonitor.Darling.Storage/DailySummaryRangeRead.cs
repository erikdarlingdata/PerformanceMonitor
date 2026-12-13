/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The two values the Daily Summary range statement binds beyond <c>$1</c> to <c>$8</c> (#11482). <see cref="RawFloor"/> is <c>$9</c>, the day the raw tail
/// starts at (NULL when the rollup holds nothing for the server, so the statement falls back to the window start), and <see cref="ReadBoundary"/> is <c>$10</c>,
/// the stored-count read boundary.
/// </summary>
public readonly record struct DailySummaryRangeBounds(DateTime? RawFloor, DateTime? ReadBoundary);

/// <summary>
/// The Daily Summary range statement with its bound floor and boundary, and the one-row read that gives the two values (#11482). See
/// <see cref="DailySummarySql.RangeReadFor"/> for why the values are bound.
///
/// <para><b>How a caller binds.</b> After <see cref="CollectionLogDaily.BeginReadAsync"/> and <see cref="CollectionLogDaily.ReadRunAsync"/>, a caller runs
/// <see cref="ReadBoundsAsync"/> on the same connection and transaction with the statement text it is about to run (the master-scoped form of <see cref="Sql"/>
/// carries the same two parameters), then <see cref="CollectionLogDaily.BindRun"/> and <see cref="Bind"/> in that order. Both calls decide from the
/// statement text, so the raw tier and the stitched routes, which name neither parameter, bind nothing and read nothing.</para>
/// </summary>
public sealed record DailySummaryRangeRead(string Sql, string? BoundsSql)
{
    private const string RawFloorParameter = "$9";
    private const string ReadBoundaryParameter = "$10";

    /// <summary>Whether <paramref name="sql"/> names <c>$9</c> or <c>$10</c>, so the caller binds them after <c>$8</c>.</summary>
    public static bool Binds(string sql)
    {
        ArgumentNullException.ThrowIfNull(sql);
        return sql.Contains(RawFloorParameter, StringComparison.Ordinal) || sql.Contains(ReadBoundaryParameter, StringComparison.Ordinal);
    }

    /// <summary>
    /// Reads the two values for <paramref name="serverId"/> on <paramref name="connection"/> and <paramref name="transaction"/>, the transaction the statement runs
    /// in, so the floor sees the statement's snapshot and the boundary the statement's <c>now()</c>. Returns an empty value, with no read, when
    /// <paramref name="sql"/> names neither parameter.
    /// </summary>
    public async Task<DailySummaryRangeBounds> ReadBoundsAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction, string sql, int serverId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        if (BoundsSql is null || !Binds(sql))
        {
            return default;
        }

        await using var command = new NpgsqlCommand(BoundsSql, connection, transaction);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new DailySummaryRangeBounds(
            reader.IsDBNull(0) ? null : reader.GetDateTime(0),
            reader.IsDBNull(1) ? null : reader.GetDateTime(1));
    }

    /// <summary>
    /// Binds <c>$9</c>, and <c>$10</c> when <paramref name="sql"/> names it, after <c>$8</c>. Binds nothing when <paramref name="sql"/> names neither, so the
    /// statement's parameters stay exactly as many as it reads.
    /// </summary>
    public static void Bind(NpgsqlParameterCollection parameters, string sql, DailySummaryRangeBounds bounds)
    {
        ArgumentNullException.ThrowIfNull(parameters);
        if (!Binds(sql))
        {
            return;
        }

        parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = (object?)bounds.RawFloor ?? DBNull.Value });
        if (sql.Contains(ReadBoundaryParameter, StringComparison.Ordinal))
        {
            parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = (object?)bounds.ReadBoundary ?? DBNull.Value });
        }
    }
}
