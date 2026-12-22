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
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

public static partial class TimescaleSupport
{
    /// <summary>
    /// Hypertable conversion, compression settings and policy for the object usage chain tables (#9349), which are outside
    /// the collector catalog and can migrate before the extension exists. The ALTER takes ACCESS EXCLUSIVE even when it
    /// changes nothing (#3817), so it is conditional and bounded by <see cref="HourlyDdlLockTimeout"/>.
    /// <para>Returns true only when both tables are hypertables with the settings and the policy in place.</para>
    /// </summary>
    public static async Task<bool> EnsureObjectUsageHypertablesAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var allReady = true;
        foreach (var table in ObjectUsageChain.PerSnapshotTables)
        {
            var qualified = "collect." + table;
            try
            {
                using var convert = new NpgsqlCommand(CreateHypertableSql(qualified, ObjectUsageChain.TimeColumn), connection) { CommandTimeout = SetupTimeoutSeconds };
                await convert.ExecuteNonQueryAsync(cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "{Table} could not be converted to a hypertable, so it keeps its current form (as a plain table, its DELETE-based retention still honors its horizon); the next pass tries again: {Message}",
                    qualified, ex.Message);
                allReady = false;
                continue;
            }

            var converged = await ReadTablesNeedingCompressionEnableAsync(connection, logger, cancellationToken);
            if (converged is null || !converged.Contains(table))
            {
                var outcome = await TryRunBoundedDdlAsync(
                    connection, new[] { EnableCompressionSql(qualified) }, logger, qualified + "'s compression settings", cancellationToken);
                if (outcome == BoundedDdlOutcome.LockBusy)
                {
                    allReady = false;
                    continue;
                }

                if (outcome == BoundedDdlOutcome.Failed)
                {
                    allReady = false;
                }
            }

            try
            {
                using var policy = new NpgsqlCommand(AddCompressionPolicySql(qualified), connection) { CommandTimeout = SetupTimeoutSeconds };
                await policy.ExecuteNonQueryAsync(cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "{Table}'s compression policy could not be added; a policy that already exists keeps running, and the next pass tries again: {Message}",
                    qualified, ex.Message);
                allReady = false;
            }
        }

        return allReady;
    }
}
