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

namespace PerformanceMonitor.Collectors;

/// <summary>
/// A delta collector's rows with a snapshot of the baselines its run advances (#7419). A host that ends the run
/// before the rows are stored calls <see cref="RollBackBaselines"/>, so the next delta covers both intervals.
/// Keys are captured before their first delta call: at once at the end of the read
/// (<see cref="DeltaBaselineRollbackRows.Capture{TRow}"/>) when <c>WritePayload</c> advances them, else one by
/// one via <see cref="CaptureKey"/> as the reader yields. Restore undoes only what the run wrote, leaving
/// baselines a failed write never reached or anyone else replaced or cleared since. A key with no prior baseline
/// keeps the run's, unless <see cref="CaptureKey"/> was asked to drop it.
/// </summary>
public sealed class DeltaBaselineRollbackRows<TRow> : List<TRow>, IBaselineRollback
{
    private readonly CollectorContext _context;
    private readonly IReadOnlyList<string> _groups;
    private readonly HashSet<string> _captured = new(StringComparer.Ordinal);
    private List<IDeltaBaselineSnapshot>? _snapshots = new();

    /// <param name="groups">The delta groups the family's <c>CalculateDelta*</c> calls advance.</param>
    public DeltaBaselineRollbackRows(CollectorContext context, IReadOnlyList<string> groups)
    {
        _context = context;
        _groups = groups;
    }

    /// <summary>
    /// Captures <paramref name="key"/>'s baselines unless this run already has. Call before its first delta call.
    /// <paramref name="keepIfNew"/> false drops a baseline the run creates for a key it first saw, so the next run meets the key with
    /// none: for a family that knows the key's counters began since the previous run and credits them in full (pg_statement_stats,
    /// stats_since, and procedure_stats, the plan's age). True keeps it, so the next delta is one interval.
    /// </summary>
    public void CaptureKey(string key, bool keepIfNew = true)
    {
        if (_captured.Add(key))
        {
            Snapshot(new[] { key }, keepIfNew);
        }
    }

    /// <summary>Captures every key of <paramref name="keys"/> this run has not captured yet, in one snapshot. <paramref name="keepIfNew"/> as in <see cref="CaptureKey"/>.</summary>
    public void CaptureKeys(IEnumerable<string> keys, bool keepIfNew = true)
    {
        var fresh = keys.Where(_captured.Add).ToList();
        if (fresh.Count > 0)
        {
            Snapshot(fresh, keepIfNew);
        }
    }

    /// <summary>Adds a snapshot taken elsewhere for this run (a pass window the collector moves itself) to what the rollback restores.</summary>
    public void CaptureSnapshot(IDeltaBaselineSnapshot? snapshot)
    {
        if (snapshot is not null)
        {
            _snapshots?.Add(snapshot);
        }
    }

    private void Snapshot(IReadOnlyCollection<string> keys, bool keepNewKeys)
    {
        var snapshot = _context.Deltas.CaptureBaselines(_context.ServerId, _groups, keys, _context.CollectionTime, keepNewKeys);
        if (snapshot is not null)
        {
            _snapshots?.Add(snapshot);
        }
    }

    /// <summary>Restores every snapshot, latest first, so the earliest capture of a group's pass window is what stands.</summary>
    public void RollBackBaselines()
    {
        var snapshots = _snapshots;
        _snapshots = null;
        if (snapshots is null)
        {
            return;
        }

        for (var i = snapshots.Count - 1; i >= 0; i--)
        {
            snapshots[i].Restore();
        }
    }
}

/// <summary>Builds a <see cref="DeltaBaselineRollbackRows{TRow}"/> at the end of a delta collector's read.</summary>
public static class DeltaBaselineRollbackRows
{
    /// <summary>
    /// Wraps <paramref name="rows"/> with a snapshot of the baselines <paramref name="groups"/> hold for each row's delta key, before
    /// the write advances them. <paramref name="deltaKey"/> is the derivation the family's <c>CalculateDelta*</c> calls use.
    /// </summary>
    public static List<TRow> Capture<TRow>(List<TRow> rows, CollectorContext context, IReadOnlyList<string> groups, Func<TRow, string> deltaKey)
    {
        var wrapped = new DeltaBaselineRollbackRows<TRow>(context, groups);
        wrapped.CaptureKeys(rows.Select(deltaKey));
        wrapped.AddRange(rows);
        return wrapped;
    }
}
