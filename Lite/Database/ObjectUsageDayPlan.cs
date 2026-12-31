/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// How one window reads the Query Store rows (#12402): the days whose sums it takes, and the raw rows it still reads (the
/// <c>collection_time</c> ranges of every other day). <see cref="None"/> reads every row of the window, which is the read without sums.
/// </summary>
internal sealed class ObjectUsageDayPlan
{
    /// <summary>The first day the sums keep at <paramref name="nowUtc"/>: the archive cutoff (<see cref="RetentionService.ArchiveCutoff"/>) rounded up
    /// to a whole day, so a day leaves the sums and their texts when its archive file is deleted (#12402).</summary>
    internal static DateTime FirstKeptDay(DateTime nowUtc)
    {
        var cutoff = RetentionService.ArchiveCutoff(nowUtc);
        return DateTime.SpecifyKind(cutoff == cutoff.Date ? cutoff : cutoff.Date.AddDays(1), DateTimeKind.Unspecified);
    }

    /// <summary>A window whose raw-read days form more ranges than this reads every row instead: each range is one more test per scanned
    /// row. Raw days beside each other are one range (#12496), so their number does not count (#12913).</summary>
    internal const int MaxRawRanges = 14;

    /// <summary>
    /// The fingerprint of every day of a server's rows from $2 on (the window floor $2 less a day), in the form the catalog stores it, and
    /// how many rows of the day have no interval start.
    /// </summary>
    internal const string FingerprintSql = @"
SELECT
    CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE) AS day,
    count(*) AS row_count,
    max(collection_id) AS max_collection_id,
    sum(execution_count) AS exec_sum,
    min(collection_time) AS min_ct,
    max(collection_time) AS max_ct,
    count(*) FILTER (WHERE interval_start_time_utc IS NULL) AS null_starts
FROM v_query_store_stats
WHERE server_id = $1
AND   COALESCE(interval_start_time_utc, collection_time) >= $2
AND   collection_time >= $2 - INTERVAL '1 day'
GROUP BY 1";

    /// <summary>The days of a window holding a row that shares the dedup key (the seven columns the reads group on) with a row that has no interval
    /// start: its interval's other snapshots can sit on any day, so a summed day would count it twice. Run when <see cref="PlanSql"/> finds a
    /// row with no start. $1 server_id, $2 the window start.</summary>
    internal const string TiedDaysSql = @"
WITH starless AS
(
    SELECT DISTINCT " + ObjectUsageDayFiles.IntervalKey + @"
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   interval_start_time_utc IS NULL
    AND   collection_time >= $2
)
SELECT DISTINCT CAST(CAST(COALESCE(r.interval_start_time_utc, r.collection_time) AS DATE) AS TIMESTAMP)
FROM v_query_store_stats AS r
JOIN starless AS n
  ON  r.database_name IS NOT DISTINCT FROM n.database_name
  AND r.query_id IS NOT DISTINCT FROM n.query_id
  AND r.plan_id IS NOT DISTINCT FROM n.plan_id
  AND r.runtime_stats_interval_id IS NOT DISTINCT FROM n.runtime_stats_interval_id
  AND r.first_execution_time IS NOT DISTINCT FROM n.first_execution_time
  AND r.execution_type_desc IS NOT DISTINCT FROM n.execution_type_desc
  AND r.replica_role IS NOT DISTINCT FROM n.replica_role
WHERE r.server_id = $1
AND   COALESCE(r.interval_start_time_utc, r.collection_time) >= $2
AND   r.collection_time >= $2 - INTERVAL '1 day'";

    /// <summary>Counts at most one interval that has a snapshot on the day and one on another day (#12516). The day's keys are joined to the window's
    /// other-day rows, so the query stops at the first match and never groups the window. $4 and $5 bound the window by collection time.</summary>
    internal static readonly string StraddleSql = @"
WITH win AS
(
    SELECT " + ObjectUsageDayFiles.IntervalKey + @", COALESCE(interval_start_time_utc, collection_time) AS day_key
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   collection_time >= $4
    AND   collection_time < $5
),
day_keys AS
(
    SELECT DISTINCT " + ObjectUsageDayFiles.IntervalKey + @"
    FROM win
    WHERE day_key >= $2
    AND   day_key < $3
)
SELECT count(*) FROM
(
    SELECT 1
    FROM win AS w
    JOIN day_keys AS d ON " + string.Join(" AND ", ObjectUsageDayFiles.IntervalKey.Split(", ").Select(key => $"w.{key} IS NOT DISTINCT FROM d.{key}")) + @"
    WHERE w.day_key < $2
    OR    w.day_key >= $3
    LIMIT 1
)";

    /// <summary>Builds the plan of a window from the days <see cref="PlanSql"/> returned: (day, min_ct, max_ct, summed).</summary>
    internal static ObjectUsageDayPlan BuildPlan(IReadOnlyList<(DateTime Day, DateTime MinCt, DateTime MaxCt, bool Summed)> days)
    {
        var summed = days.Where(d => d.Summed).Select(d => DateOnly.FromDateTime(d.Day)).ToList();
        if (summed.Count == 0)
        {
            return ObjectUsageDayPlan.None;
        }

        var ranges = new List<(DateTime From, DateTime To)>();
        /* Raw days with no summed day between them share one range, so the scan tests fewer of them (#12496). */
        var joins = false;
        foreach (var d in days.OrderBy(d => d.Day))
        {
            if (d.Summed)
            {
                joins = false;
                continue;
            }

            if (ranges.Count > 0 && (joins || d.MinCt <= ranges[^1].To))
            {
                var (from, to) = ranges[^1];
                ranges[^1] = (d.MinCt < from ? d.MinCt : from, d.MaxCt > to ? d.MaxCt : to);
            }
            else
            {
                ranges.Add((d.MinCt, d.MaxCt));
            }

            joins = true;
        }

        return ranges.Count > MaxRawRanges ? ObjectUsageDayPlan.None : new ObjectUsageDayPlan(summed, ranges);
    }

    internal static readonly ObjectUsageDayPlan None = new([], []);

    internal ObjectUsageDayPlan(IReadOnlyList<DateOnly> summedDays, IReadOnlyList<(DateTime From, DateTime To)> rawRanges)
    {
        SummedDays = summedDays;
        RawRanges = rawRanges;
    }

    /// <summary>How many days with rows the plan looked at (#12565). Null when the plan query did not run.</summary>
    internal int? WindowDays { get; private init; }

    /// <summary>This plan with the count of days it looked at.</summary>
    internal ObjectUsageDayPlan LookedAt(int windowDays) => new(SummedDays, RawRanges) { WindowDays = windowDays, DayPaths = DayPaths, TextPaths = TextPaths };

    /// <summary>The files of <see cref="SummedDays"/> (#14293).</summary>
    internal IReadOnlyList<string> DayPaths { get; private init; } = [];

    /// <summary>The text files of the months of <see cref="SummedDays"/>.</summary>
    internal IReadOnlyList<string> TextPaths { get; private init; } = [];

    /// <summary>This plan with the files that hold its summed days, from one listing of the server's folder.</summary>
    internal ObjectUsageDayPlan ReadFrom(IReadOnlyList<string> dayPaths, IReadOnlyList<string> textPaths) =>
        new(SummedDays, RawRanges) { WindowDays = WindowDays, DayPaths = dayPaths, TextPaths = textPaths };

    /// <summary>The days whose sums the read takes.</summary>
    internal IReadOnlyList<DateOnly> SummedDays { get; }

    /// <summary>The <c>collection_time</c> ranges of the days the read takes from the raw rows.</summary>
    internal IReadOnlyList<(DateTime From, DateTime To)> RawRanges { get; }

    /// <summary>True when the read takes any day's sums.</summary>
    internal bool UsesSums => SummedDays.Count > 0;

    /// <summary>The summed days as a list of DATE literals.</summary>
    internal string DayList => string.Join(", ", SummedDays.Select(d => "DATE '" + d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + "'"));

    /// <summary>The predicate that keeps the raw rows of the days the sums do not cover, for the statements' <c>collection_time</c> and interval start.</summary>
    internal string RawPredicate
    {
        get
        {
            if (!UsesSums)
            {
                return "true";
            }

            if (RawRanges.Count == 0)
            {
                return "false";
            }

            var ranges = string.Join(" OR ", RawRanges.Select(r =>
                "(collection_time >= TIMESTAMP '" + r.From.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture)
                + "' AND collection_time <= TIMESTAMP '" + r.To.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "')"));
            return "(" + ranges + ") AND CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE) NOT IN (" + DayList + ")";
        }
    }
}
