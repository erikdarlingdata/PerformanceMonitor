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
/// A short read-only transaction with hash joins only, for reads that join a window of an append-only table in memory on equalities. Rows past the statistics are
/// estimated at a few, which picks nested loops with an index scan per row (#8570, #8909) or a merge join on a part of the key that tests the rest on every
/// pair (#14246). A hash join uses every equality, so it is right at every size. Both settings are a cost only: a join that cannot hash still runs.
/// </summary>
internal static class NoNestLoopRead
{
    internal const string ReadOnlySql = "SET TRANSACTION READ ONLY";

    internal const string NoNestLoopSql = "SET LOCAL enable_nestloop = off";

    internal const string NoMergeJoinSql = "SET LOCAL enable_mergejoin = off";

    /// <summary>
    /// Opens the transaction a guarded statement runs in: read-only, with <see cref="NoNestLoopSql"/> and <see cref="NoMergeJoinSql"/> set for its length.
    /// <c>SET LOCAL</c> ends with the transaction, so a caller that disposes it leaves no setting on the pooled connection.
    /// </summary>
    internal static async Task<NpgsqlTransaction> BeginAsync(NpgsqlConnection connection, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var transaction = await connection.BeginTransactionAsync(cancellationToken);
        try
        {
            foreach (var setting in new[] { ReadOnlySql, NoNestLoopSql, NoMergeJoinSql })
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
