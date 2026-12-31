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

namespace PerformanceMonitor.Common;

/// <summary>
/// The High Impact places without WAITFOR statements (#13836). The read ranks more hashes than it shows, and this cut gives the
/// place of a WAITFOR to the next hash of the same measure.
/// </summary>
public static class HighImpactPlaces
{
    /// <summary>
    /// The hashes with a place among the first <paramref name="top"/> of any measure, in the order of <paramref name="rows"/>, and the
    /// number of places the emptiest measure could fill.
    /// </summary>
    /// <param name="rows">The read's rows in its final order, which breaks a tie on a measure.</param>
    /// <param name="ranked">How many hashes the read ranked on each measure. A measure's order is known for that many rows only.</param>
    public static (List<T> Kept, int Fewest) Cut<T>(
        IReadOnlyList<T> rows, IReadOnlyList<Func<T, decimal>> measures, Func<T, bool> isWaitFor, int ranked, int top)
        where T : class
    {
        var placed = new HashSet<T>(ReferenceEqualityComparer.Instance);
        var fewest = top;
        foreach (var measure in measures)
        {
            var places = rows.OrderByDescending(measure).Take(ranked).Where(r => !isWaitFor(r)).Take(top).ToList();
            fewest = Math.Min(fewest, places.Count);
            placed.UnionWith(places);
        }

        return (rows.Where(placed.Contains).ToList(), fewest);
    }

    /// <summary>
    /// A window total without <paramref name="left"/>. A rest that is only the rounding of the stored figures reads as zero, so a
    /// measure with nothing left has no share.
    /// </summary>
    public static decimal? Without(decimal? total, decimal left)
    {
        if (total is not decimal all || left == 0m)
        {
            return total;
        }

        var rest = all - left;
        return rest <= Math.Abs(all) * 1e-13m ? 0m : rest;
    }
}
