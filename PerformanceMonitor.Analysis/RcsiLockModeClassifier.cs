/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// How a blocked-process <c>lock_mode</c> classifies for the RCSI reader-vs-writer share. RCSI eliminates only
/// reader-blocked-by-writer contention, so the numerator is reader-side rows, the denominator is reader plus writer rows,
/// and DDL/compile/bulk modes are excluded.
/// </summary>
public enum RcsiLockClass
{
    /// <summary>Excluded from the denominator (Sch-S / Sch-M / BU — RCSI-irrelevant).</summary>
    Excluded,

    /// <summary>Reader-side: S, IS, RangeS-* (the numerator; the pattern RCSI eliminates).</summary>
    Reader,

    /// <summary>Writer-side: X, IX, U, UIX, RangeX-*, RangeI-* (RCSI does NOT resolve writer/writer).</summary>
    Writer
}

/// <summary>
/// Reference classifier for the RCSI reader/writer split over the full <c>lock_mode</c> vocabulary. The Lite and Darling
/// DB_CONFIG drill-downs (#7448) classify through RcsiFigureAccumulator, which calls this class. A store SQL that classifies
/// server-side must mirror it: reader = S / IS / RangeS-*; writer = X / IX / U / UIX / RangeX-* / RangeI-*; Sch-S / Sch-M / BU
/// and unknown tokens are Excluded.
/// </summary>
public static class RcsiLockModeClassifier
{
    /// <summary>Classifies one <c>lock_mode</c> string. Null/empty/unknown → Excluded.</summary>
    public static RcsiLockClass Classify(string? lockMode)
    {
        if (string.IsNullOrEmpty(lockMode))
            return RcsiLockClass.Excluded;

        // Explicitly RCSI-irrelevant — excluded from the denominator.
        if (lockMode is "Sch-S" or "Sch-M" or "BU")
            return RcsiLockClass.Excluded;

        // Reader-side numerator.
        if (lockMode is "S" or "IS")
            return RcsiLockClass.Reader;
        if (lockMode.StartsWith("RangeS-", StringComparison.Ordinal))
            return RcsiLockClass.Reader;

        // Writer-side.
        if (lockMode is "X" or "IX" or "U" or "UIX")
            return RcsiLockClass.Writer;
        if (lockMode.StartsWith("RangeX-", StringComparison.Ordinal) ||
            lockMode.StartsWith("RangeI-", StringComparison.Ordinal))
            return RcsiLockClass.Writer;

        // Any other token (IU, SIU, SIX, unknown) is not counted in the reader/writer
        // share — neither a pure reader nor a pure writer lock for this purpose.
        return RcsiLockClass.Excluded;
    }
}
