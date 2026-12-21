/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The rows of one latest-snapshot read with the instant that snapshot was captured (#3541). A latest read is
/// <c>WHERE collection_time = (SELECT MAX(collection_time) ...)</c>, so every row shares one stamp and the stamp belongs
/// to the snapshot. It is not on each row because that would widen positional records or default a <c>DateTime</c>
/// on a row never stamped. The reader takes the stamp from the first row (the SELECT carries the column) because a
/// separate <c>SELECT MAX(collection_time)</c> can disagree with the rows when a collection lands between the two.
/// <see cref="CapturedAt"/> is null exactly when <see cref="Rows"/> is empty, so a tool tests <see cref="Count"/> or
/// <see cref="IsEmpty"/> before reading it.
/// </summary>
internal sealed class LatestSnapshot<TRow>
{
    /// <summary>The empty snapshot — no rows, no stamp.</summary>
    public static readonly LatestSnapshot<TRow> Empty = new(null, new List<TRow>());

    public LatestSnapshot(DateTime? capturedAt, List<TRow> rows)
    {
        if (rows.Count > 0 && capturedAt is null)
        {
            throw new ArgumentException("a latest snapshot with rows must carry the instant it was captured", nameof(capturedAt));
        }

        CapturedAt = capturedAt;
        Rows = rows;
    }

    /// <summary>The snapshot's <c>collection_time</c> / <c>capture_time</c> (naive UTC, as stored) — the ONE
    /// instant every row in <see cref="Rows"/> was captured at. Null when there are no rows.</summary>
    public DateTime? CapturedAt { get; }

    public List<TRow> Rows { get; }

    public int Count => Rows.Count;

    public bool IsEmpty => Rows.Count == 0;
}

/// <summary>
/// The one arithmetic every stamped latest read shares (#3541 A10).
/// </summary>
internal static class LatestSnapshotStamp
{
    /// <summary>
    /// Whole seconds from a snapshot's stamp to the window's end, the anchor the caller asked for, never the service
    /// clock (<c>AsOfWindowAnchorTests</c>: a tool body that names <c>DateTime.UtcNow</c> fails the census). The store
    /// stamps naive UTC and the anchor is <c>Kind=Utc</c>, which the subtraction ignores because both are UTC. Clamped at
    /// zero so a microsecond store stamp against a 100 ns anchor can never publish "-0".
    /// </summary>
    public static long AgeSeconds(DateTime capturedAt, DateTime windowEnd) =>
        Math.Max(0L, (long)Math.Round((windowEnd - capturedAt).TotalSeconds));
}
