/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The hours an hourly rollup has not built yet, read from the raw rows (#13401). The duration, execution and average CPU trends of
/// the MCP reader and the viewer split their window here: whole buckets from the rollup, the buckets from the split on from raw.
/// </summary>
public static class TrendRawTail
{
    /// <summary>One statement of a split read. <paramref name="EveryRow"/> asks for the part without its database and procedure filter.</summary>
    public readonly record struct Part(bool Raw, bool EveryRow, DateTime StartUtc, DateTime EndUtc);

    /// <summary>
    /// The start of the raw part, on a bucket edge so one bucket is filled by one read, or null when the rollup answers alone: its end
    /// (<see cref="RollupCoverage.HourlyEndCeiling"/>) is unknown, or at or after the window's end.
    /// </summary>
    public static DateTime? StartUtc(DateTime? hourlyEndUtc, DateTime? rawOldestUtc, DateTime startUtc, DateTime endUtc, int bucketMinutes)
    {
        if (hourlyEndUtc is not DateTime hourlyEnd || hourlyEnd >= endUtc)
        {
            return null;
        }

        /* TrendBucketSql.OriginSql, the origin the reads bin from. */
        var origin = new DateTime(2000, 1, 1).Ticks;
        var width = TimeSpan.FromMinutes(bucketMinutes).Ticks;
        var offset = (((hourlyEnd.Ticks - origin) % width) + width) % width;
        var split = hourlyEnd.Ticks - offset;

        /* The bucket the rollup ends in stays with the rollup when raw no longer holds all of it. */
        if (offset > 0 && (rawOldestUtc is not DateTime oldest || oldest.Ticks > split))
        {
            split += width;
        }

        return split >= endUtc.Ticks ? null : new DateTime(Math.Max(split, startUtc.Ticks), startUtc.Kind);
    }

    /// <summary>
    /// The raw part. The raw reads take rows after $2 up to and including $3, and the hourly ones from $2 to before $3, so both
    /// bounds move back one microsecond, PostgreSQL's timestamp step. A part that opens the window keeps the window's start.
    /// </summary>
    public static Part RawPart(DateTime rawStartUtc, DateTime startUtc, DateTime endUtc, bool everyRow = false) =>
        new(true, everyRow, rawStartUtc > startUtc ? rawStartUtc.AddMicroseconds(-1) : startUtc, endUtc.AddMicroseconds(-1));

    /// <summary>
    /// Reads the window in one or two parts and joins them, oldest first. Each read answers empty when none of its rows match the filter,
    /// so an empty part beside one with points is read again over every row: its buckets were measured and did no matching work.
    /// </summary>
    public static async Task<List<T>> ReadAsync<T>(
        DateTime? rawStartUtc, DateTime startUtc, DateTime endUtc, Func<Part, Task<List<T>>> read, Converter<T, T> withoutWork)
    {
        ArgumentNullException.ThrowIfNull(read);
        if (rawStartUtc is not DateTime split)
        {
            return await read(new Part(false, false, startUtc, endUtc));
        }

        var hourly = split > startUtc ? await read(new Part(false, false, startUtc, split)) : new List<T>();
        var raw = await read(RawPart(split, startUtc, endUtc));
        if (raw.Count == 0 && hourly.Count > 0)
        {
            raw = (await read(RawPart(split, startUtc, endUtc, everyRow: true))).ConvertAll(withoutWork);
        }
        else if (hourly.Count == 0 && raw.Count > 0 && split > startUtc)
        {
            hourly = (await read(new Part(false, true, startUtc, split))).ConvertAll(withoutWork);
        }

        hourly.AddRange(raw);
        return hourly;
    }
}
