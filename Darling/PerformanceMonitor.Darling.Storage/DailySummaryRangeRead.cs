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
/// The values the Daily Summary range statement binds beyond <c>$1</c> to <c>$8</c>. <see cref="RawFloor"/> is <c>$9</c> (#11482), the day the raw tail
/// starts at (NULL when the rollup holds nothing for the server, so the statement falls back to the window start), and <see cref="ReadBoundary"/> is
/// <c>$10</c>, the stored-count read boundary. <see cref="WaitRunLo"/> and <see cref="WaitRunHi"/> are <c>$11</c> and <c>$12</c> (#11722), the longest run
/// of whole days <c>collect.wait_stats_daily</c> holds in the window as <c>[lo, hi)</c>, and <see cref="QueryRunLo"/> and <see cref="QueryRunHi"/> are
/// <c>$13</c> and <c>$14</c>, the same for the stitched daily query stats rollups. A run that is empty reads as <c>lo = hi =</c> the window start.
/// </summary>
public readonly record struct DailySummaryRangeBounds(
    DateTime? RawFloor,
    DateTime? ReadBoundary,
    DateTime? WaitRunLo = null,
    DateTime? WaitRunHi = null,
    DateTime? QueryRunLo = null,
    DateTime? QueryRunHi = null);

/// <summary>
/// The Daily Summary range statement with its bound floor, boundary and runs, and the one-row read that gives the values (#11482, #11722). See
/// <see cref="DailySummarySql.RangeReadFor"/> for why the values are bound.
///
/// <para><b>How a caller binds.</b> After <see cref="CollectionLogDaily.BeginReadAsync"/> and <see cref="CollectionLogDaily.ReadRunAsync"/>, a caller runs
/// <see cref="ReadBoundsAsync"/> on the same connection and transaction with the statement text it is about to run (the master-scoped form of <see cref="Sql"/>
/// carries the same parameters) and the window it binds as <c>$2</c> and <c>$3</c>, then <see cref="CollectionLogDaily.BindRun"/> and <see cref="Bind"/> in
/// that order. Both calls decide from the statement text, so the raw tier and the routes that name none of <c>$9</c> to <c>$14</c> bind nothing and read nothing.</para>
/// </summary>
public sealed record DailySummaryRangeRead(string Sql, string? BoundsSql)
{
    /// <summary>
    /// #11787: the rollup relation (no schema) the statement's query stats part reads when the route is one relation, whichever the stitch answers
    /// (the legacy, the interval or the io rollup of the tier); <c>null</c> on the stitched, raw and plain-store routes, which read more than one relation or none.
    /// </summary>
    internal string? Relation { get; init; }

    /// <summary>The parameters after <c>$8</c>, in order: the raw floor, the read boundary, the wait run's two ends and the query stats run's two ends.</summary>
    private static readonly string[] BoundParameters = ["$9", "$10", "$11", "$12", "$13", "$14"];

    /// <summary>The number of parameters after <c>$8</c> that <paramref name="sql"/> needs bound: the highest one it names, counted from <c>$9</c>.</summary>
    private static int BoundCount(string sql)
    {
        for (var index = BoundParameters.Length - 1; index >= 0; index--)
        {
            if (sql.Contains(BoundParameters[index], StringComparison.Ordinal))
            {
                return index + 1;
            }
        }

        return 0;
    }

    /// <summary>Whether <paramref name="sql"/> names any of <c>$9</c> to <c>$14</c>, so the caller binds them after <c>$8</c>.</summary>
    public static bool Binds(string sql)
    {
        ArgumentNullException.ThrowIfNull(sql);
        return BoundCount(sql) > 0;
    }

    /// <summary>
    /// Reads the values for <paramref name="serverId"/> over <c>[startUtc, endUtc)</c>, the window the caller binds as <c>$2</c> and <c>$3</c>, on
    /// <paramref name="connection"/> and <paramref name="transaction"/>, the transaction the statement runs in, so the floor and the runs see the statement's
    /// snapshot and the boundary the statement's <c>now()</c>. Returns an empty value, with no read, when <paramref name="sql"/> names none of them.
    /// </summary>
    public async Task<DailySummaryRangeBounds> ReadBoundsAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string sql, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        if (BoundsSql is null || !Binds(sql))
        {
            return default;
        }

        await using var command = new NpgsqlCommand(BoundsSql, connection, transaction);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);

        DateTime? At(int ordinal) => reader.FieldCount > ordinal && !reader.IsDBNull(ordinal) ? reader.GetDateTime(ordinal) : null;
        return new DailySummaryRangeBounds(At(0), At(1), At(2), At(3), At(4), At(5));
    }

    /// <summary>
    /// Binds <c>$9</c> to the highest of <c>$9</c> to <c>$14</c> that <paramref name="sql"/> names, after <c>$8</c>, so the statement's parameters stay numbered
    /// without a gap. Binds nothing when <paramref name="sql"/> names none, so the statement's parameters stay exactly as many as it reads. A run the text names
    /// and <paramref name="bounds"/> does not hold is refused: a NULL end would read no row at all.
    /// </summary>
    public static void Bind(NpgsqlParameterCollection parameters, string sql, DailySummaryRangeBounds bounds)
    {
        ArgumentNullException.ThrowIfNull(parameters);
        var count = BoundCount(sql);
        if (count == 0)
        {
            return;
        }

        DateTime?[] values = [bounds.RawFloor, bounds.ReadBoundary, bounds.WaitRunLo, bounds.WaitRunHi, bounds.QueryRunLo, bounds.QueryRunHi];
        for (var index = 0; index < count; index++)
        {
            var named = sql.Contains(BoundParameters[index], StringComparison.Ordinal);
            if (index >= 2 && named && values[index] is null)
            {
                throw new InvalidOperationException(
                    $"The Daily Summary statement names {BoundParameters[index]}, a run bound ReadBoundsAsync reads, and the caller bound none (#11722).");
            }

            parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = (object?)values[index] ?? DBNull.Value });
        }
    }
}
