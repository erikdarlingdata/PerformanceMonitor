/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Merges blocked-process-report (BPR) and DMV-snapshot pair-rows for the Dashboard and Lite block-chain paths.
/// Both sources are kept: reconstruction is scoped per scan (#6931) and BPR and DMV rows never share one (DMV uses a
/// negative monitor_loop), so an equivalent edge is not a double count. Dropping one would split a real chain: A blocks
/// B blocks C could lose B to C.
/// </summary>
internal static class BlockingPairRowMerge
{
    /// <summary>Append <paramref name="snapshots"/> (DMV) to <paramref name="primary"/> (BPR) in place.</summary>
    internal static void MergeInto(List<BlockingPairRow> primary, IReadOnlyList<BlockingPairRow> snapshots)
    {
        if (snapshots == null || snapshots.Count == 0)
            return;

        primary.AddRange(snapshots);
    }
}
