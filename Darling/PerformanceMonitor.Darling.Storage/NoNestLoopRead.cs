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
/// A short read-only transaction with nested loops off, for readers that read a window of a plain table that grows by appends and join it in memory
/// (#8570 the forced plan list, #8909 the Query Store hints list). Autoanalyze waits for 10 percent of the table to change, so the newest hours often lie
/// past the end of the <c>collection_time</c> histogram. The planner then estimates every window scan at one row and picks nested loops that rerun an index scan
/// per row (33.5 s for 274 forces against 45 ms with nested loops off). A hash or merge join is right at every size. The statement text is unchanged.
/// </summary>
internal static class NoNestLoopRead
{
    internal const string ReadOnlySql = "SET TRANSACTION READ ONLY";

    internal const string NoNestLoopSql = "SET LOCAL enable_nestloop = off";

    /// <summary>
    /// Opens the transaction a guarded statement runs in: read-only, with <see cref="NoNestLoopSql"/> set for its length. <c>SET LOCAL</c> ends with
    /// the transaction, so a caller that disposes it leaves no setting on the pooled connection.
    /// </summary>
    internal static async Task<NpgsqlTransaction> BeginAsync(NpgsqlConnection connection, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var transaction = await connection.BeginTransactionAsync(cancellationToken);
        try
        {
            foreach (var setting in new[] { ReadOnlySql, NoNestLoopSql })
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
