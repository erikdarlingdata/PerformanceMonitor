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
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The service's refill of a rollup the ensure sweep rebuilt WITH NO DATA while its raw table still held rows (#10320).
///
/// <para>The ensure sweep creates a missing rollup WITH NO DATA, and its refresh policy reaches only its own start offset back.
/// When the rollup was dropped (a reshape, a convergence rebuild, an operator drop) on a store whose raw table still holds rows,
/// every older day raw holds would stay empty in it and in every aggregate built on it until an operator ran
/// <c>--backfill-rollups</c>. The raw coverage gate keeps the raw purge held meanwhile, so the rows are there to rebuild from.</para>
///
/// <para><b>The marker.</b> The sweep writes one <c>collect.collector_state</c> row (server 0, <see cref="RebuiltRollupRefillOwner"/>,
/// the view as the key) for each rollup on <see cref="RollupBackfill.Targets"/> it creates while that rollup's raw table holds rows.
/// The row is durable, so the refill resumes after a restart, and it needs no store object of its own. A store whose raw table holds
/// no rows writes none: its rollups will hold everything raw ever gets.</para>
///
/// <para><b>The refill.</b> <see cref="RefillRebuiltRollupsAsync"/> runs inside a housekeeping pass's own budget and works the marked
/// rollups in <see cref="RollupBackfill.Targets"/> order (by depth from raw), so an hourly is refilled before any daily on it: a marked
/// rollup waits while any rollup in its source chain is still marked. Each rollup is planned the way the operator verb plans it
/// (<see cref="RollupBackfill.Plan"/>, from its measured floor down to its source's oldest row) and refreshed by the verb's slice runner
/// (<see cref="RollupBackfill.RunSliceAsync"/>), newest first, at most <c>maxSlices</c> slices per pass across every rollup. Each slice
/// keeps the slice runner's bounds (one slice width, its timeout, its 55P03 wait). A pass cut off by its budget leaves the floor inside
/// ground already refreshed, so the next pass re-plans from the measured floor and goes on (RollupBackfill's newest-first resume). The
/// marker is deleted once the rollup's floor reaches its source's oldest row.</para>
///
/// <para><b>Beside the operator verb.</b> The verb and the refill plan from the same measured floor and the same invalidation log, and
/// TimescaleDB serializes refreshes of one aggregate (55P03, which the slice runner waits out). A slice one of them has already refreshed
/// has no invalidation left over it, so the other's plain refresh of that slice materializes nothing, and the floor it then reads is the
/// deeper one. Once the verb is done, the refill's next plan is complete and it deletes the marker.</para>
/// </summary>
public static partial class TimescaleSupport
{
    /// <summary>The <c>collect.collector_state</c> owner of the rebuilt-rollup refill markers (#10320), under server 0.</summary>
    internal const string RebuiltRollupRefillOwner = "rebuilt_rollup_refill";

    /// <summary>The most slices one housekeeping pass refreshes across every marked rollup (#10320). One slice is one
    /// <see cref="RollupBackfill.SliceWidth"/>, so a pass rebuilds at most this many days of one rollup; the pass's own time budget
    /// bounds it as well.</summary>
    public const int RebuiltRollupRefillSlicesPerPass = 8;

    /// <summary>Writes a rollup's refill marker: $1 the view, the raw table it is rebuilt from in the state value.</summary>
    private const string MarkRebuiltRollupSql = $@"
INSERT INTO collect.collector_state AS s (server_id, collector_name, state_key, state_value, updated_at)
VALUES (0, '{RebuiltRollupRefillOwner}', $1, $2, now() AT TIME ZONE 'UTC')
ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at";

    /// <summary>Deletes a rollup's refill marker ($1 the view).</summary>
    private const string DeleteRebuiltRollupMarkerSql = $@"
DELETE FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{RebuiltRollupRefillOwner}' AND state_key = $1";

    /// <summary>Every rollup that still has a refill marker.</summary>
    private const string RebuiltRollupMarkersSql = $@"
SELECT state_key
FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{RebuiltRollupRefillOwner}'";

    /// <summary>The backfill target for <paramref name="view"/>, or null when the view is not on <see cref="RollupBackfill.Targets"/>.</summary>
    internal static RollupBackfillTarget? RebuiltRollupRefillTargetFor(string view)
        => Array.Find(RollupBackfill.Targets, t => string.Equals(t.View, view, StringComparison.Ordinal));

    /// <summary>Writes the refill marker for <paramref name="view"/> (#10320).</summary>
    internal static async Task MarkRebuiltRollupAsync(NpgsqlConnection connection, string view, string rawTable, CancellationToken cancellationToken)
    {
        using var mark = new NpgsqlCommand(MarkRebuiltRollupSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        mark.Parameters.AddWithValue(view);
        mark.Parameters.AddWithValue(rawTable);
        await mark.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>The rollups that still have a refill marker (#10320), in no order.</summary>
    public static async Task<IReadOnlySet<string>> ReadRebuiltRollupMarkersAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var marked = new HashSet<string>(StringComparer.Ordinal);
        using var read = new NpgsqlCommand(RebuiltRollupMarkersSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            marked.Add(reader.GetString(0));
        }

        return marked;
    }

    private static async Task DeleteRebuiltRollupMarkerAsync(NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        using var delete = new NpgsqlCommand(DeleteRebuiltRollupMarkerSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        delete.Parameters.AddWithValue(view);
        await delete.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>True when a rollup in <paramref name="target"/>'s source chain still has a marker, so its refill waits.</summary>
    private static bool SourceChainMarked(RollupBackfillTarget target, IReadOnlySet<string> marked)
    {
        var source = target.Source;
        for (var hop = 0; hop < RollupViews.Length; hop++)
        {
            var current = source;
            var parent = Array.FindIndex(RollupViews, r => string.Equals(r.View, current, StringComparison.Ordinal));
            if (parent < 0)
            {
                return false;
            }

            if (marked.Contains(current))
            {
                return true;
            }

            source = RollupViews[parent].Source;
        }

        return false;
    }

    /// <summary>
    /// Works the refill markers the ensure sweep wrote (#10320); see the type's remarks above. Refreshes at most
    /// <paramref name="maxSlices"/> slices in all. <paramref name="afterSlice"/> is called after each slice with the view and the
    /// slice's bounds. Failure-isolated per rollup: a throw other than cancellation logs, counts, and the next rollup goes on.
    /// Cancellation propagates, and the markers stay for the next pass.
    /// </summary>
    public static async Task<RebuiltRollupRefillSummary> RefillRebuiltRollupsAsync(
        NpgsqlConnection connection, ILogger? logger, int maxSlices, CancellationToken cancellationToken,
        Action<string, DateTime, DateTime>? afterSlice = null)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var marked = new HashSet<string>(await ReadRebuiltRollupMarkersAsync(connection, cancellationToken), StringComparer.Ordinal);
        if (marked.Count == 0)
        {
            return new RebuiltRollupRefillSummary(0, 0, 0, 0, 0);
        }

        var disclosure = new RefreshDisclosure(message => logger?.LogWarning("Rebuilt rollup refill: {Message}", message));
        var slicesRun = 0;
        var completed = 0;
        var deferred = 0;
        var failures = 0;

        /* A marker whose view is no longer a backfill target (frozen since, or retired) has nothing to refill. */
        foreach (var stale in marked.Where(v => RebuiltRollupRefillTargetFor(v) is null).ToArray())
        {
            await DeleteRebuiltRollupMarkerAsync(connection, stale, cancellationToken);
            marked.Remove(stale);
        }

        foreach (var target in RollupBackfill.Targets)
        {
            if (!marked.Contains(target.View))
            {
                continue;
            }

            if (SourceChainMarked(target, marked) || slicesRun >= maxSlices)
            {
                deferred++;
                continue;
            }

            try
            {
                var sourceOldest = await RollupBackfill.OldestInstantAsync(connection, target.Source, target.SourceTimeColumn, cancellationToken);
                var floor = await RollupBackfill.ReadCoverageFloorAsync(connection, target.View, cancellationToken);
                var plan = RollupBackfill.Plan(target.View, sourceOldest, floor, 0, 0, 0, target.BucketWidth);
                if (plan.Refusal is not null)
                {
                    failures++;
                    logger?.LogWarning(
                        "Rebuilt rollup refill: {View} is not refilled, its plan is refused: {Refusal} The marker stays until --backfill-rollups or a later pass can refill it.",
                        target.View, plan.Refusal);
                    continue;
                }

                if (!plan.IsComplete)
                {
                    var invalidations = await RollupBackfill.ReadInvalidationLogAsync(connection, target.View, cancellationToken);
                    var slices = RollupBackfill.Slices(plan.FromUtc, plan.ToUtc).ToList();
                    var ranAll = true;
                    foreach (var (from, to) in slices)
                    {
                        if (slicesRun >= maxSlices)
                        {
                            ranAll = false;
                            break;
                        }

                        var force = invalidations.Count > 0 && RollupBackfill.CountedAsBuilt(invalidations, from, to);
                        await RollupBackfill.RunSliceAsync(connection, target.View, from, to, disclosure, cancellationToken, force: force);
                        slicesRun++;
                        afterSlice?.Invoke(target.View, from, to);
                    }

                    if (!ranAll)
                    {
                        deferred++;
                        continue;
                    }

                    floor = await RollupBackfill.ReadCoverageFloorAsync(connection, target.View, cancellationToken);
                    sourceOldest = await RollupBackfill.OldestInstantAsync(connection, target.Source, target.SourceTimeColumn, cancellationToken);
                    if (sourceOldest is DateTime oldest && (floor is not DateTime reached || reached > oldest))
                    {
                        /* Every slice of the plan ran and the floor still stops short: the slice runner has done what it does, and the
                           forced whole-range repair is the operator verb's. Said once and the marker cleared, so no pass repeats it. */
                        logger?.LogWarning(
                            "Rebuilt rollup refill: {View} stops at {Floor} after every slice down to its source's oldest row ({Oldest}); --backfill-rollups repairs the rest.",
                            target.View, floor, oldest);
                    }
                }

                await DeleteRebuiltRollupMarkerAsync(connection, target.View, cancellationToken);
                marked.Remove(target.View);
                completed++;
                logger?.LogInformation("Rebuilt rollup refill: {View} holds its source's history again.", target.View);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failures++;
                logger?.LogWarning(
                    "Rebuilt rollup refill of {View} failed; the marker stays and a later pass resumes it from the measured floor: {Message}",
                    target.View, ex.Message);
            }
        }

        return new RebuiltRollupRefillSummary(slicesRun, completed, deferred, failures, marked.Count);
    }
}

/// <summary>One pass of the rebuilt-rollup refill (#10320): slices refreshed, rollups finished (marker deleted), rollups left for a
/// later pass (a source still marked, or the pass's slice cap reached), isolated failures, and markers still standing.</summary>
public readonly record struct RebuiltRollupRefillSummary(int SlicesRun, int Completed, int Deferred, int Failures, int MarkersLeft);
