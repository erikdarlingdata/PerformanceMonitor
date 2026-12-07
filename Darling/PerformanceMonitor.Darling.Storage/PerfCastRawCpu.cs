/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The one rule every PerfCast raw delta read counts a row by (#10892, #10899, #10910): the ceilings, the tenants and the consumers, over
/// <c>query_stats</c> and <c>procedure_stats</c> CPU and the consumers' <c>file_io_stats</c> bytes and <c>wait_stats</c> wait time. A row
/// holds the delta of its sample interval, (collection_time minus sample_interval_seconds, collection_time], and lands in the UTC hour of
/// its collection_time. Its statement binds $2 to the window start and $3 to as_of.
/// </summary>
internal static class PerfCastRawCpu
{
    /// <summary>
    /// Where the counted part of a row's interval starts, in an edge hour only: an hour the window covers in part. In a first hour that the
    /// window start $2 cuts (a start past its hour floor) it is $2, and in a last hour that as_of $3 cuts short (as_of past its hour floor)
    /// the later of $2 and that hour's start. So an edge hour counts only the part of each row's interval inside the window and inside that
    /// hour: a first row whose interval starts before the window, and a long delta after a missed poll in the last hour, keep only that
    /// part. NULL in every whole hour, which counts each row whole, as a rollup bucket does: an hour's rows carry the CPU of intervals
    /// ending in it, so a whole hour reads its rate with no trim.
    /// </summary>
    private static string CountedFrom(string p) =>
        $"(CASE WHEN $2::timestamp > date_trunc('hour', $2::timestamp) AND date_trunc('hour', {p}collection_time) = date_trunc('hour', $2::timestamp) THEN $2::timestamp WHEN $3::timestamp > date_trunc('hour', $3::timestamp) AND date_trunc('hour', {p}collection_time) = date_trunc('hour', $3::timestamp) THEN greatest($2::timestamp, date_trunc('hour', {p}collection_time)) END)";

    /// <summary>
    /// The part of a row's delta to count, over the row's columns with prefix <paramref name="p"/> ("s." or ""): 1 in a whole hour and when
    /// the interval starts at or after <see cref="CountedFrom"/>, else the part of the interval from there to collection_time over the whole
    /// interval. A row with a NULL, zero or negative interval counts whole. Every raw arm keeps collection_time at or after $2 and at or
    /// before $3, so the part is in [0, 1].
    /// </summary>
    internal static string Part(string p) => $@"CASE
            WHEN {p}sample_interval_seconds > 0 AND {p}collection_time - make_interval(secs => {p}sample_interval_seconds) < {CountedFrom(p)}
            THEN extract(epoch FROM {p}collection_time - {CountedFrom(p)}) / NULLIF({p}sample_interval_seconds, 0)
            ELSE 1
        END";

    /// <summary>The rows a raw arm reads, over prefix <paramref name="p"/>: in an edge hour, a row with a positive interval only when it is
    /// collected after <see cref="CountedFrom"/>. A row collected exactly at a window start inside an hour, or exactly at the start of a last
    /// hour that as_of cuts short, holds none of its delta inside that hour, so it is left out rather than read as a measured zero. A row in a whole
    /// hour, and a row with a NULL or negative interval, stays.</summary>
    internal static string Counts(string p) =>
        $"({CountedFrom(p)} IS NULL OR {p}collection_time > {CountedFrom(p)} OR {p}sample_interval_seconds IS NULL OR {p}sample_interval_seconds <= 0)";

    /// <summary>The summed counted delta <paramref name="value"/> (an expression over the rows with prefix <paramref name="p"/>), each row's
    /// value times its <see cref="Part"/>. A consumer read that is not CPU (database_io's bytes, wait's wait time, #10910) sums its own
    /// delta through this.</summary>
    internal static string Sum(string p, string value) => $"sum({value} * {Part(p)})";

    /// <summary>The summed counted CPU in milliseconds (worker time in microseconds) of the rows with prefix <paramref name="p"/>, each
    /// row's delta times its <see cref="Part"/>.</summary>
    internal static string SumMs(string p) => $"{Sum(p, p + "delta_worker_time")}::double precision / 1000.0";
}
