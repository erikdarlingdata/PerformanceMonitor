/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #12277: the write rate of the tables <c>get_pg_index_candidates</c> names, from the same differenced <c>pg_table_bloat_stats</c> read the duplicate index and foreign key findings use
/// (<c>PgTargetFactCollector.IndexGapsTableRatesSql</c>), over the same <see cref="PgIndexGapsFinding.CounterLookbackDays"/> days. A table with no pair of samples that carry the counters
/// has no entry, so the candidate's write cost is null and never 0.
/// </summary>
public static class PgIndexCandidateRates
{
    public static async Task<Dictionary<(string, string, string), PgIndexGapsFinding.TableRate>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime endUtc, IReadOnlyList<(string Database, string Schema, string Table)> tables,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rates = new Dictionary<(string, string, string), PgIndexGapsFinding.TableRate>();
        if (tables.Count == 0)
            return rates;

        await using var command = postgres.CreateCommand(PgTargetFactCollector.IndexGapsTableRatesSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc.AddDays(-PgIndexGapsFinding.CounterLookbackDays), DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, tables.Select(t => t.Database).ToArray());
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, tables.Select(t => t.Schema).ToArray());
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, tables.Select(t => t.Table).ToArray());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* A table with a single sample has no difference: every sum is NULL and it has no rate. */
            if (reader.IsDBNull(3) || reader.IsDBNull(4) || reader.IsDBNull(5) || reader.IsDBNull(7))
                continue;
            rates[PgIndexGapsFinding.TableKey(
                reader.IsDBNull(0) ? null : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2))] =
                new PgIndexGapsFinding.TableRate(
                    reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5), reader.IsDBNull(6) ? 0 : reader.GetInt64(6), reader.GetDouble(7));
        }

        return rates;
    }
}
