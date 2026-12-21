/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Carries a per-database run's fan-out cost on the exception the runner rethrows when every database failed, so the
/// worker's ERROR row can write <c>fanout_item_count</c>, <c>slowest_item</c> and <c>slowest_item_ms</c> (#5813).
///
/// <para>Without it a Query Store read that times out on every database leaves <c>slowest_item</c> NULL and
/// <c>get_collection_health</c> cannot name the database. The fan-out holds only what
/// <see cref="QueryStoreReadBudget.ObserveTimeout"/> put there.</para>
///
/// <para>It rides on <see cref="Exception.Data"/> for the reason <see cref="CollectorFaultDatabase"/> gives.</para>
/// </summary>
internal static class CollectorFaultFanout
{
    /// <summary>The <see cref="Exception.Data"/> key, named so a test asserts the producer's own identity.</summary>
    internal const string DataKey = "PerformanceMonitor.FaultedFanout";

    /// <summary>
    /// Records <paramref name="fanout"/> on <paramref name="exception"/>. Does nothing for a null fan-out. Best-effort, as
    /// <see cref="CollectorFaultDatabase.Stamp"/> is.
    /// </summary>
    internal static void Stamp(Exception? exception, FanoutCost? fanout)
    {
        if (exception is null || fanout is null)
        {
            return;
        }

        try
        {
            exception.Data[DataKey] = fanout.Value;
        }
        catch
        {
            /* Intentionally empty - see the summary. */
        }
    }

    /// <summary>The stamped fan-out, or null for an exception that carries none, which is every fault but an
    /// all-failed per-database run that observed something.</summary>
    internal static FanoutCost? For(Exception? exception)
    {
        try
        {
            if (exception?.Data[DataKey] is FanoutCost stamped)
            {
                return stamped;
            }
        }
        catch
        {
            /* Fall back rather than fault while reporting a fault. */
        }

        return null;
    }
}
