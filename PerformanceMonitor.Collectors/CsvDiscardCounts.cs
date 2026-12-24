/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The csvlog records one read dropped, by cause (#12603). <see cref="Total"/> is what <c>csv_records_discarded</c> reports.
/// </summary>
/// <param name="ShapeRejected">Records without the shape of a csvlog record.</param>
/// <param name="HeadFragment">An unparsable first segment of a read with unknown start, usually a cut record end. Also a cut record end still held when its file rotates away.</param>
/// <param name="CarryOverBound">A carried unfinished record that grew past the carry bound.</param>
/// <param name="TruncationNotice">A portion RDS cut at its size limit and ended with its truncation notice.</param>
/// <param name="RotationDrop">Any other carried unfinished record dropped when its file rotated away.</param>
public readonly record struct CsvDiscardCounts(
    int ShapeRejected = 0, int HeadFragment = 0, int CarryOverBound = 0, int TruncationNotice = 0, int RotationDrop = 0)
{
    /// <summary>Every cause added together.</summary>
    public int Total => ShapeRejected + HeadFragment + CarryOverBound + TruncationNotice + RotationDrop;

    /// <summary>These counts and <paramref name="other"/> added cause by cause.</summary>
    public CsvDiscardCounts Plus(CsvDiscardCounts other)
        => new(
            ShapeRejected + other.ShapeRejected,
            HeadFragment + other.HeadFragment,
            CarryOverBound + other.CarryOverBound,
            TruncationNotice + other.TruncationNotice,
            RotationDrop + other.RotationDrop);
}
