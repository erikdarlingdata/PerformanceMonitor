/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The one rule every PerfCast raw delta read counts a row by (#10892, #10899, #10910): the ceilings, the tenants and the consumers, over
/// <c>query_stats</c> and <c>procedure_stats</c> CPU and the consumers' <c>file_io_stats</c> bytes and <c>wait_stats</c> wait time. A row
/// holds the delta of its sample interval, (collection_time minus sample_interval_seconds, collection_time], and lands in the UTC hour of
/// its collection_time. Its statement binds $2 to the window start and $3 to as_of, which PostgreSQL reads at microsecond precision: a
/// reader that also works out the window's hours in C# cuts both to the microsecond first (#11004), each on its own (#11016), so an as_of
/// under 1 us past an hour is on the hour to the SQL edge trim and to the reader alike.
/// </summary>
internal static class PerfCastRawCpu
{
    /// <summary>The instant <paramref name="value"/> cut to the microsecond, the precision PostgreSQL keeps and Npgsql sends a timestamp
    /// at. Each window end is cut on its own: the start is as_of minus the lookback, cut, never the lookback taken from a cut as_of.</summary>
    internal static DateTime ToMicrosecond(DateTime value) =>
        new(value.Ticks - (value.Ticks % TimeSpan.TicksPerMicrosecond), value.Kind);

    /// <summary>
    /// Where the counted part of a row's interval starts, in an edge hour only (the row's hour is <paramref name="hour"/>, by default
    /// <see cref="HourFloor"/>): an hour the window covers in part. In a first hour that the
    /// window start $2 cuts (a start past its hour floor) it is $2, and in a last hour that as_of $3 cuts short (as_of past its hour floor)
    /// the later of $2 and that hour's start. So an edge hour counts only the part of each row's interval inside the window and inside that
    /// hour: a first row whose interval starts before the window, and a long delta after a missed poll in the last hour, keep only that
    /// part. NULL in every whole hour, which counts each row whole, as a rollup bucket does: an hour's rows carry the CPU of intervals
    /// ending in it, so a whole hour reads its rate with no trim.
    /// </summary>
    private static string CountedFrom(string p, string? hour) =>
        $"(CASE WHEN $2::timestamp > date_trunc('hour', $2::timestamp) AND {hour ?? HourFloor(p)} = date_trunc('hour', $2::timestamp) THEN $2::timestamp WHEN $3::timestamp > date_trunc('hour', $3::timestamp) AND {hour ?? HourFloor(p)} = date_trunc('hour', $3::timestamp) THEN greatest($2::timestamp, {hour ?? HourFloor(p)}) END)";

    /// <summary>The hour a row lands in by default, over prefix <paramref name="p"/>: the UTC hour of its collection_time, the key the
    /// rollup buckets use, so a raw arm stitched to a rollup tier keys its rows the same way.</summary>
    internal static string HourFloor(string p) => $"date_trunc('hour', {p}collection_time)";

    /// <summary>#11004: the hour a row's interval ends in, over prefix <paramref name="p"/>: the UTC hour of its collection_time, except
    /// that a row stamped exactly on an hour lands in the hour before, where its interval lies. A read with no rollup tier passes this
    /// as the hour to <see cref="Part"/> and <see cref="Counts"/> and groups by it, so a row stamped at 05:00:00 counts in hour 04 at an
    /// as_of of 05:00:00 and of 05:00:01 alike, and in a first hour that the window start cuts it is trimmed to its part inside the window.
    /// PostgreSQL keeps microseconds, so only a row stamped exactly on the hour moves.</summary>
    internal static string IntervalHour(string p) => $"date_trunc('hour', {p}collection_time - interval '1 microsecond')";

    /// <summary>
    /// The part of a row's delta to count, over the row's columns with prefix <paramref name="p"/> ("s." or ""): 1 in a whole hour and when
    /// the interval starts at or after <see cref="CountedFrom"/>, else the part of the interval from there to collection_time over the whole
    /// interval. A row with a NULL, zero or negative interval counts whole. <paramref name="hour"/> is the row's hour, by default
    /// <see cref="HourFloor"/>. Every raw arm keeps collection_time at or after $2 and at or
    /// before $3, so the part is in [0, 1].
    /// </summary>
    internal static string Part(string p, string? hour = null) => $@"CASE
            WHEN {p}sample_interval_seconds > 0 AND {p}collection_time - make_interval(secs => {p}sample_interval_seconds) < {CountedFrom(p, hour)}
            THEN extract(epoch FROM {p}collection_time - {CountedFrom(p, hour)}) / NULLIF({p}sample_interval_seconds, 0)
            ELSE 1
        END";

    /// <summary>The rows a raw arm reads, over prefix <paramref name="p"/>: in an edge hour, a row with a positive interval only when it is
    /// collected after <see cref="CountedFrom"/>. A row collected exactly at a window start inside an hour, or exactly at the start of a last
    /// hour that as_of cuts short, holds none of its delta inside that hour, so it is left out rather than read as a measured zero. A row in a whole
    /// hour, and a row with a NULL or negative interval, stays. <paramref name="hour"/> is the row's hour, by default <see cref="HourFloor"/>:
    /// with <see cref="IntervalHour"/> a row stamped exactly at a last hour's start is in the hour before, not left out.</summary>
    internal static string Counts(string p, string? hour = null) =>
        $"({CountedFrom(p, hour)} IS NULL OR {p}collection_time > {CountedFrom(p, hour)} OR {p}sample_interval_seconds IS NULL OR {p}sample_interval_seconds <= 0)";

    /// <summary>The summed counted delta <paramref name="value"/> (an expression over the rows with prefix <paramref name="p"/>), each row's
    /// value times its <see cref="Part"/>. A consumer read that is not CPU (database_io's bytes, wait's wait time, #10910) sums its own
    /// delta through this.</summary>
    internal static string Sum(string p, string value) => $"sum({value} * {Part(p)})";

    /// <summary>The summed counted CPU in milliseconds (worker time in microseconds) of the rows with prefix <paramref name="p"/>, each
    /// row's delta times its <see cref="Part"/>.</summary>
    internal static string SumMs(string p) => $"{Sum(p, p + "delta_worker_time")}::double precision / 1000.0";
}
