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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// A short read-only transaction for the missing_index older-plan search (#11191, <see cref="DarlingHeadroomReader.CeilingsOlderPlansSql"/>).
/// In an uncompressed chunk an index scan on (server, hash, time) reads one heap page per index row, which on a cold cache
/// is the whole cost. With index scans off the planner uses a bitmap heap scan, which sorts and prefetches the pages. The
/// parallel costs and minimum scan sizes are 0 so the compressed chunks' batches are read by parallel workers.
/// <c>SET LOCAL</c> ends with the transaction, so no setting stays on the pooled connection.
/// </summary>
internal static class PrefetchingScanRead
{
    internal static readonly string[] LocalSettings =
    [
        "SET LOCAL enable_indexscan = off",
        "SET LOCAL parallel_setup_cost = 0",
        "SET LOCAL parallel_tuple_cost = 0",
        "SET LOCAL min_parallel_table_scan_size = 0",
        "SET LOCAL min_parallel_index_scan_size = 0",
    ];

    /// <summary>Opens the transaction a prefetching statement runs in: read-only, with <see cref="LocalSettings"/> set for its length.</summary>
    internal static async Task<NpgsqlTransaction> BeginAsync(NpgsqlConnection connection, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var transaction = await connection.BeginTransactionAsync(cancellationToken);
        try
        {
            await using (var readOnly = new NpgsqlCommand(NoNestLoopRead.ReadOnlySql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(cancellationToken);
            }

            foreach (var setting in LocalSettings)
            {
                await using var set = new NpgsqlCommand(setting, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
                await set.ExecuteNonQueryAsync(cancellationToken);
            }

            return transaction;
        }
        catch
        {
            await transaction.DisposeAsync();
            throw;
        }
    }
}
