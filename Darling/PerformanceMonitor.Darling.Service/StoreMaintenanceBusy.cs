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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #10112: says whether a store retention pass is running in this process (the hourly retention re-evaluation, the daily purge), so the
/// hourly relation-size measurement (<see cref="StoreRelationSizesWriter"/>) waits for it to end instead of sizing every relation beside it.
/// A counter, so two passes at once keep it busy until both end. Whatever minute the passes run at, the measurement defers.
/// <para>The store's own TimescaleDB policy jobs (retention, compression, continuous aggregate refresh) run in the store's background workers, which
/// the service does not schedule, so the counter cannot see them. <see cref="PolicyJobRunningAsync"/> asks the store.</para>
/// </summary>
internal static class StoreMaintenanceBusy
{
    private static int s_running;

    /// <summary>
    /// #10112: true when a TimescaleDB policy job of this database has a live backend. A job's worker names its backend after the job
    /// (<c>Retention Policy [1001]</c>, <c>Compression Policy [1002]</c>, <c>Refresh Continuous Aggregate Policy [1003]</c>, <c>Columnstore Policy [1004]</c>),
    /// and <c>application_name</c> and <c>datid</c> are shown to every role. Only <c>pg_stat_activity</c> is read, so a store without the extension has
    /// no such backend and answers false, with no error. User-defined actions and reorder jobs are left out.
    /// </summary>
    internal const string PolicyJobRunningSql = @"
SELECT EXISTS (
    SELECT 1
    FROM pg_catalog.pg_stat_activity AS a
    WHERE a.datid = (SELECT d.oid FROM pg_catalog.pg_database AS d WHERE d.datname = pg_catalog.current_database())
    AND   a.application_name ~ '^(Retention|Compression|Columnstore|Refresh Continuous Aggregate) Policy \[')";

    /// <summary>Whether a store policy job is running now (<see cref="PolicyJobRunningSql"/>).</summary>
    internal static async Task<bool> PolicyJobRunningAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RelationSizes, cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(PolicyJobRunningSql, connection);
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
    }

    /// <summary>True while any pass that entered has not ended.</summary>
    internal static bool IsBusy => Volatile.Read(ref s_running) > 0;

    /// <summary>Marks a pass running until the returned scope is disposed.</summary>
    internal static IDisposable Enter()
    {
        Interlocked.Increment(ref s_running);
        return new Scope();
    }

    private sealed class Scope : IDisposable
    {
        private int _ended;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _ended, 1) == 0)
            {
                Interlocked.Decrement(ref s_running);
            }
        }
    }
}
