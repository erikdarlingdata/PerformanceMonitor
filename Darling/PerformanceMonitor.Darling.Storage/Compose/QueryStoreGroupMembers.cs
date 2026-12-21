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
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #5582: how many members the group dimension of a Query Store RankedTimeSeries panel has, so the compiler can bound the
/// single-scan base CTE (<see cref="ComposeLimits.MaxSingleScanBaseRows"/>) before it picks that shape.
/// <para>For <c>server</c> the count is exact. For <c>database_name</c> and <c>module_name</c> it is <c>pg_stats.n_distinct</c>
/// of the wide parent (a negative value is a fraction of <c>pg_class.reltuples</c>), times <see cref="NDistinctSafetyFactor"/>:
/// a sampled <c>n_distinct</c> runs low for a long-tailed column, and a low guess picks a scan that can pass the 1 GB
/// <c>temp_file_limit</c>. No statistics row, and any dimension that cannot be bounded this way (<c>query_hash</c>), is unknown
/// and compiles two scans.</para>
/// </summary>
internal static class QueryStoreGroupMembers
{
    /// <summary>The table the members are counted on: the wide table, a plain table before V171 and a partitioned parent after it.</summary>
    internal const string WideTable = "query_store_interval_wide";

    /// <summary>#5582: the multiplier on every member count that comes from <c>pg_stats.n_distinct</c>, per dimension, before the product.
    /// A sampled <c>n_distinct</c> runs low for a long-tailed column (1.7x low in the field for <c>module_name</c>); 4 keeps the choice safe
    /// to an estimate about 9x low. See the type summary.</summary>
    internal const double NDistinctSafetyFactor = 4d;

    /// <summary>One group dimension's member count before the factor: <see cref="Value"/> is null when unknown, and
    /// <see cref="FromNDistinct"/> says it is a <c>pg_stats</c> estimate (factored) rather than exact (the server count).</summary>
    internal readonly record struct MemberCount(double? Value, bool FromNDistinct);

    /// <summary>The <c>n_distinct</c> of column <c>$1</c> on table <c>$2</c> of the <c>collect</c> schema, and that table's <c>reltuples</c>.
    /// No row: no statistics. The <c>inherited</c> flag follows the table's kind: true for a partitioned parent, false for a plain table.</summary>
    internal const string NDistinctSql = @"
SELECT s.n_distinct::double precision, c.reltuples::double precision
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_stats AS s
  ON s.schemaname = n.nspname
 AND s.tablename = c.relname
 AND s.attname = $1
 AND s.inherited = (c.relkind = 'p')
WHERE n.nspname = 'collect'
  AND c.relname = $2;";

    /// <summary>
    /// The members of the plan's group dimensions (the product when there are several), or null when unknown. Never throws except for
    /// cancellation: a fault leaves it unknown, which compiles the two-scan text.
    /// </summary>
    internal static async Task<long?> ResolveAsync(
        NpgsqlConnection connection, PanelPlan plan, int serversInScope,
        int commandTimeoutSeconds, CancellationToken cancellationToken, ILogger? logger = null)
    {
        if (plan.Mode != PanelMode.RankedTimeSeries)
        {
            return null;
        }

        try
        {
            var counts = new List<MemberCount>();
            foreach (var dimension in plan.GroupBy)
            {
                if (dimension.ViaModuleJoin || dimension.TrailingSpaceHistory)
                {
                    return null;
                }

                if (string.Equals(dimension.Name, MeasureCatalog.ServerDimensionName, StringComparison.Ordinal))
                {
                    counts.Add(new MemberCount(serversInScope, false));
                }
                else if (string.Equals(dimension.Column, "database_name", StringComparison.Ordinal)
                    || string.Equals(dimension.Column, "module_name", StringComparison.Ordinal))
                {
                    counts.Add(new MemberCount(await NDistinctMembersAsync(connection, dimension.Column, commandTimeoutSeconds, cancellationToken), true));
                }
                else
                {
                    return null;
                }
            }

            return Combine(counts);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug(ex, "The #5582 Query Store group-member count could not be read; the panel compiles the two-scan text.");
            return null;
        }
    }

    /// <summary>
    /// The product of the dimensions' member counts, each <c>n_distinct</c>-derived one multiplied by <see cref="NDistinctSafetyFactor"/>
    /// first, or null when any is unknown (null or under one). No store needed.
    /// </summary>
    internal static long? Combine(IEnumerable<MemberCount> counts)
    {
        var product = 1d;
        foreach (var count in counts)
        {
            if (count.Value is not { } known || known < 1d)
            {
                return null;
            }

            product *= count.FromNDistinct ? known * NDistinctSafetyFactor : known;
        }

        return (long)Math.Ceiling(Math.Min(product, long.MaxValue / 4d));
    }

    /// <summary>One column's member count from <c>pg_stats</c>, or null when there is no statistics row or no usable <c>reltuples</c>.</summary>
    internal static async Task<double?> NDistinctMembersAsync(NpgsqlConnection connection, string column, int commandTimeoutSeconds, CancellationToken cancellationToken, string table = WideTable)
    {
        await using var command = new NpgsqlCommand(NDistinctSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Name, Value = column });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Name, Value = table });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0))
        {
            return null;
        }

        var nDistinct = reader.GetDouble(0);
        if (nDistinct >= 0d)
        {
            return nDistinct;
        }

        var reltuples = reader.IsDBNull(1) ? -1d : reader.GetDouble(1);
        return reltuples > 0d ? -nDistinct * reltuples : null;
    }
}
