/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10929: the Query Store statement list over a window that holds no whole built UTC day, read by interval-start hour. The split statement
/// (<see cref="DarlingDataReader.QueryStoreTopTableSplitSql"/>) places a row by <c>COALESCE(interval_start_time_utc, collection_time)</c> and reads
/// one heap page of the wide table per row of the window. The hourly summary (<see cref="QueryStoreComposeStamp.TopHourlyTable"/>) holds each
/// collection hour's rows grouped by their interval-start hour (<c>start_hour</c>), so the whole interval-start hours <c>[S, E)</c> of the window
/// are the summary rows with <c>start_hour</c> in <c>[S, E)</c> of the collection hours that can hold them, <c>[S - 1 h, E + reach)</c>. Each such
/// collection hour is read from the summary when the ledger says its top rows were built with <c>start_hour</c> against its current
/// <c>late_seq</c> (<c>top_start_built_seq</c>), and from the wide table by <c>collection_time</c> otherwise. The partial hours at the two ends
/// keep the split statement's own two arms over their own bounds. Every row the split statement keeps is in exactly one arm, and the ranking and
/// the tail are the daily form's (<see cref="DarlingDataReader.QueryStoreTopDailyRankedSql"/>), so the answer is the split statement's.
/// </summary>
internal static class QueryStoreTopStartHours
{
    /// <summary>
    /// The arms of one read. <see cref="SummaryHours"/> are the collection hours read from the summary. <see cref="WideRuns"/> are the
    /// collection-hour ranges read from the wide table, each <c>[Start, End)</c>, ascending, touching hours merged; a null End is open (the
    /// window reaches the current hour, so every later collection is read too). <see cref="S"/> and <see cref="E"/> are the window's whole
    /// interval-start hours; <c>[ReadStart, S)</c> and <c>[E, End)</c> are its partial edges.
    /// </summary>
    internal sealed record Plan(
        DateTime ReadStart,
        DateTime WindowEnd,
        DateTime S,
        DateTime E,
        DateTime NeededStart,
        DateTime NeededEnd,
        IReadOnlyList<DateTime> SummaryHours,
        IReadOnlyList<(DateTime Start, DateTime? End)> WideRuns,
        TimeSpan LongestSpan)
    {
        /// <summary>False when no collection hour is served from the summary: the statement is then the split statement.</summary>
        public bool UsesSummary => SummaryHours.Count > 0;

        /// <summary>True when the window starts inside an hour, so <c>[ReadStart, S)</c> is read by the split statement's arms.</summary>
        public bool LeadingEdge => ReadStart < S;

        /// <summary>True when the window ends inside an hour, so <c>[E, WindowEnd)</c> is read by the split statement's arms.</summary>
        public bool TrailingEdge => E < WindowEnd;

        /// <summary>The needed collection hours read from the wide table, up to <see cref="NeededEnd"/>. The open last run, when there is one, starts at
        /// <c>NeededEnd</c> and reads every later collection, so it has no hour count and is not in this number: the reason text the read scope carries
        /// names the closed hours only (#10941).</summary>
        public int WideHours => (int)(NeededEnd - NeededStart).TotalHours - SummaryHours.Count;
    }

    /// <summary>
    /// The collection hours a window needs, <c>[S - 1 h, min(CeilHour(E + reach), FloorHour(now) + 1 h))</c>, and whether the range reaches the
    /// current hour (then the last wide run has no upper bound). An interval is collected after it starts, with an hour of clock slack
    /// (<see cref="QueryStoreIntervalWide.CollectionFloorSlackSql"/>), and is last written within the reach of its start
    /// (<see cref="QueryStoreIntervalWide.EdgeMarginFor"/>: its length, the slowest cadence and the catch-up cap). Null when the window holds no whole
    /// hour (<c>S &gt;= E</c>).
    /// </summary>
    internal static (DateTime S, DateTime E, DateTime Start, DateTime End, bool Open)? Needed(DateTime readStart, DateTime end, DateTime now, TimeSpan reach)
    {
        var s = QueryStoreTopHourlyEdges.CeilHour(readStart);
        var e = QueryStoreTopHourlyEdges.FloorHour(end);
        if (s >= e)
        {
            return null;
        }

        var start = s.AddHours(-1);
        var reachEnd = QueryStoreTopHourlyEdges.CeilHour(e + reach);
        var current = QueryStoreTopHourlyEdges.FloorHour(now).AddHours(1);
        var open = current <= reachEnd;
        var stop = open ? current : reachEnd;
        if (stop <= start)
        {
            return null;
        }

        return (s, e, start, stop, open);
    }

    /// <summary>
    /// The plan for a window: each needed collection hour in <paramref name="validHours"/> is a summary hour, every other one is a wide hour, and
    /// touching wide hours merge into one run. When the needed range reaches the current hour the last run is open. Null when the window holds
    /// no whole hour.
    /// </summary>
    internal static Plan? Segment(DateTime readStart, DateTime end, DateTime now, TimeSpan reach, TimeSpan longestSpan, IEnumerable<DateTime> validHours)
    {
        if (Needed(readStart, end, now, reach) is not var (s, e, start, stop, open))
        {
            return null;
        }

        var valid = new HashSet<DateTime>(validHours.Select(QueryStoreTopHourlyEdges.FloorHour));
        var summary = new List<DateTime>();
        var runs = new List<(DateTime Start, DateTime? End)>();
        void Wide(DateTime from, DateTime? to)
        {
            if (runs.Count > 0 && runs[^1].End == from)
            {
                runs[^1] = (runs[^1].Start, to);
            }
            else
            {
                runs.Add((from, to));
            }
        }

        for (var hour = start; hour < stop; hour = hour.AddHours(1))
        {
            if (valid.Contains(hour))
            {
                summary.Add(hour);
            }
            else
            {
                Wide(hour, hour.AddHours(1));
            }
        }

        if (open)
        {
            Wide(stop, null);
        }

        return new Plan(readStart, end, s, e, start, stop, summary, runs, longestSpan);
    }

    /// <summary>$8 <c>S</c> and $9 <c>E</c> (timestamps), $10 the candidate limit, $11 the summary hours (<c>timestamp[]</c>), then each wide run's
    /// start, and its end when it has one.</summary>
    internal const int HoursParameter = 11;

    private const string Trailing =
        "            AND   ($5::text[] IS NULL OR database_name = ANY($5))\n"
        + "            AND   ($6::text IS NULL OR execution_type_desc = $6)\n";

    private const string SummaryArm = """
            SELECT
                database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name,
                execution_count_sum AS ec,
                avg_duration_us_wsum AS duration_wsum,
                avg_cpu_time_us_wsum AS cpu_wsum,
                avg_logical_io_reads_wsum AS reads_wsum,
                avg_logical_io_writes_wsum AS writes_wsum,
                avg_physical_io_reads_wsum AS physical_wsum,
                avg_rowcount_wsum AS rowcount_wsum,
                last_execution_time_max AS last_execution_time, query_plan_hash_max AS query_plan_hash
            FROM query_store_top_hourly
            WHERE server_id = $1
            AND   hour = ANY($11::timestamp[])
            AND   start_hour >= $8::timestamp
            AND   start_hour < $9::timestamp

        """;

    private const string RawColumns = """
            SELECT
                database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name,
                CAST(execution_count AS numeric),
                CAST(avg_duration_us AS numeric) * execution_count,
                CAST(avg_cpu_time_us AS numeric) * execution_count,
                CAST(avg_logical_io_reads AS numeric) * execution_count,
                CAST(avg_logical_io_writes AS numeric) * execution_count,
                CAST(avg_physical_io_reads AS numeric) * execution_count,
                CAST(avg_rowcount AS numeric) * execution_count,
                last_execution_time, query_plan_hash
            FROM query_store_interval_wide
            WHERE server_id = $1

        """;

    /// <summary>The split statement's own per-row floors and ceiling (<see cref="QueryStoreIntervalWide.IntervalStartSplitSql"/>), as residuals of
    /// an arm that reads both kinds of row: a row with an interval start takes the hour floor, one without takes the margin floor.</summary>
    private static readonly string SplitFloors = $"""
            AND   ((interval_start_time_utc IS NOT NULL AND first_execution_time >= $2 - {QueryStoreIntervalWide.IntervalStartSlackSql})
                   OR (interval_start_time_utc IS NULL AND first_execution_time >= $2 - {QueryStoreIntervalWide.PurgeEdgeMarginSql}))
            AND   first_execution_time <= $3 + {QueryStoreIntervalWide.IntervalStartFirstExecMarginSql}

        """;

    /// <summary>One wide arm over collection hours <c>[$start, $end)</c> (no end: every later collection), keeping the rows whose interval start
    /// is in <c>[S, E)</c>. The <c>first_execution_time</c> range is the run's own (its start less the margin, which
    /// <see cref="QueryStoreIntervalWide.WithEdgeMargin"/> narrows, and its end plus <see cref="QueryStoreIntervalWide.FirstExecUpperSlackSql"/>),
    /// and the split statement's floors follow it.</summary>
    private static string WideArm(int startParameter, int? endParameter)
    {
        var s = $"${startParameter}::timestamp";
        var builder = new StringBuilder(RawColumns);
        builder.Append($"            AND   collection_time >= {s}\n");
        if (endParameter is { } endAt)
        {
            builder.Append($"            AND   collection_time < ${endAt}::timestamp\n");
        }

        builder.Append("            AND   COALESCE(interval_start_time_utc, collection_time) >= $8::timestamp\n");
        builder.Append("            AND   COALESCE(interval_start_time_utc, collection_time) < $9::timestamp\n");
        builder.Append($"            AND   first_execution_time >= {s} - {QueryStoreIntervalWide.PurgeEdgeMarginSql}\n");
        if (endParameter is { } upperAt)
        {
            builder.Append($"            AND   first_execution_time < ${upperAt}::timestamp + {QueryStoreIntervalWide.FirstExecUpperSlackSql}\n");
        }

        builder.Append(SplitFloors).Append(Trailing);
        return builder.ToString();
    }

    /// <summary>
    /// The split statement's two arms over one partial edge, <c>[from, to)</c>: rows with an interval start placed by it, rows without one by
    /// <c>collection_time</c>. The arm with a start also bounds <c>first_execution_time</c> above by <c>from + longest span + the hour slack</c>
    /// (an interval that starts before <c>to</c> holds its executions by then), so the leading edge does not read the window's rows again; the
    /// split statement's own ceiling follows as a residual, so the arm never keeps a row the split statement drops.
    /// </summary>
    private static string EdgeArms(string from, string to, string startFloor, TimeSpan longestSpan)
    {
        var upper = QueryStoreIntervalWide.EdgeMarginSqlFor(longestSpan + QueryStoreIntervalWide.IntervalStartSlack);
        return RawColumns
            + "            AND   interval_start_time_utc IS NOT NULL\n"
            + $"            AND   interval_start_time_utc >= {from}\n"
            + $"            AND   interval_start_time_utc < {to}\n"
            + $"            AND   first_execution_time >= {startFloor} - {QueryStoreIntervalWide.IntervalStartSlackSql}\n"
            + $"            AND   first_execution_time <= {to} + {upper}\n"
            + SplitFloors + Trailing
            + "            UNION ALL\n"
            + RawColumns
            + "            AND   interval_start_time_utc IS NULL\n"
            + $"            AND   collection_time >= {from}\n"
            + $"            AND   collection_time < {to}\n"
            + $"            AND   first_execution_time >= {startFloor} - {QueryStoreIntervalWide.PurgeEdgeMarginSql}\n"
            + $"            AND   first_execution_time <= {to} + {QueryStoreIntervalWide.FirstExecUpperSlackSql}\n"
            + SplitFloors + Trailing;
    }

    /// <summary>The head of the statement when a window has a partial edge: the edge arms as their own <c>MATERIALIZED</c> CTE, which
    /// <c>parts</c> then reads (<see cref="QueryStoreTopModuleParts.Apply"/> accepts it ahead of the <c>parts</c> CTE).</summary>
    internal const string EdgesHead = "WITH edges AS MATERIALIZED (\n";

    /// <summary>
    /// The statement: <c>parts</c> as the summary arm, one wide arm per run and the two edges' arms, then the daily form's two-step rank and the
    /// shared tail. It has <c>top_keys</c> after <c>parts</c>, the form <see cref="QueryStoreTopModuleParts.Apply"/> rewrites for a module call,
    /// and it carries the self-statement and tag slots in <c>top_keys</c> as the daily form does.
    /// <para>The tail reads <c>parts</c> twice (<c>top_keys</c> picks the limit's keys, <c>ranked</c> reads their rows), and <c>parts</c> is
    /// <c>NOT MATERIALIZED</c>, so each arm in it runs twice. The summary arm and the wide runs read their tables by index and stay inline. An
    /// edge is a wide-table read of one partial hour's rows by interval start, and most of what it reads the filters drop: on a 48-server store
    /// the second run of the two edges was 12.9 thousand of the statement's 18.8 thousand buffer hits (#10941). The edges are one
    /// <c>MATERIALIZED</c> CTE, run once, and their kept rows are few, so <c>parts</c> reads them back from it.</para>
    /// </summary>
    internal static string BuildSql(Plan plan)
    {
        var arms = new List<string> { SummaryArm + Trailing };
        var next = HoursParameter + 1;
        foreach (var run in plan.WideRuns)
        {
            var startAt = next++;
            int? endAt = run.End is null ? null : next++;
            arms.Add(WideArm(startAt, endAt));
        }

        var edges = new List<string>();
        if (plan.LeadingEdge)
        {
            edges.Add(EdgeArms("$2", "$8::timestamp", "$2", plan.LongestSpan));
        }

        if (plan.TrailingEdge)
        {
            edges.Add(EdgeArms("$9::timestamp", "$3", "$9::timestamp", plan.LongestSpan));
        }

        var head = "WITH parts AS NOT MATERIALIZED (\n";
        if (edges.Count > 0)
        {
            head = EdgesHead + string.Join("            UNION ALL\n", edges) + "),\n        parts AS NOT MATERIALIZED (\n";
            arms.Add("            SELECT * FROM edges\n");
        }

        return head
            + string.Join("            UNION ALL\n", arms)
            + "),\n"
            + DarlingDataReader.QueryStoreTopDailyRankedSql
            + DarlingDataReader.QueryStoreTopTailSql;
    }

    /// <summary>The summary hours as the <c>timestamp[]</c> parameter's values (<see cref="HoursParameter"/>).</summary>
    internal static DateTime[] HourValues(Plan plan) =>
        plan.SummaryHours.Select(h => DateTime.SpecifyKind(h, DateTimeKind.Unspecified)).ToArray();

    /// <summary>The run bounds after <see cref="HoursParameter"/>, in parameter order: each run's start, then its end when it has one.</summary>
    internal static IEnumerable<DateTime> RangeValues(Plan plan)
    {
        foreach (var (start, stop) in plan.WideRuns)
        {
            yield return DateTime.SpecifyKind(start, DateTimeKind.Unspecified);
            if (stop is { } end)
            {
                yield return DateTime.SpecifyKind(end, DateTimeKind.Unspecified);
            }
        }
    }

    /// <summary>The reason the read scope carries for this statement.</summary>
    internal static string Reason(Plan plan) =>
        string.Create(CultureInfo.InvariantCulture, $"{plan.SummaryHours.Count} summary hours, {plan.WideHours} wide hours");

    /// <summary>
    /// #10959: how far the server's clock runs ahead of the store's, or null when it does not by more than <see cref="ClockAheadSlack"/>. Both arms
    /// of the summary route read the collection hours <c>[S - 1 h, ...)</c>, which holds every row whose interval starts at most the hour slack
    /// (<see cref="QueryStoreIntervalWide.CollectionFloorSlackSql"/>) after it was collected. A row whose interval starts later than that, which a
    /// monitored server with a fast clock writes, sits in neither arm, so the read drops it. A clock is the server's own, so its newest collected
    /// hour shows it: the newest interval start there is compared with the newest collection time.
    /// </summary>
    internal static TimeSpan? ClockAhead(DateTime? newestCollection, DateTime? newestIntervalStart) =>
        newestCollection is { } collected && newestIntervalStart is { } started && started - collected > ClockAheadSlack
            ? started - collected
            : null;

    /// <summary>The slack a row's interval start may sit after its collection time before the summary route misses it (#10959): the hour of
    /// clock slack the collection-hour range keeps below the window's start.</summary>
    internal static readonly TimeSpan ClockAheadSlack = TimeSpan.FromHours(1);

    /// <summary>
    /// #10959: the probe, over ONE server's newest collected hour: $1 the server. <c>first_execution_time</c> is bound below by the coverage
    /// watermark less the edge margin (every stored row has <c>first_execution_time &gt; collection_time - margin</c>, so the newest hour's rows are
    /// in it) and not above, so the existing <c>first_execution_time</c> index drives the read and a fast clock's rows are kept. The newest
    /// collection time is taken from those rows, and the newest interval start is read over the collections within an hour of it. Returns one row
    /// (newest collection, newest interval start), or none when the server has no row in range.
    /// </summary>
    internal static string ClockAheadProbeSql(TimeSpan edgeMargin) => $"""
        WITH recent AS
        (
            SELECT w.collection_time, w.interval_start_time_utc
            FROM collect.query_store_interval_wide AS w
            WHERE w.server_id = $1
            AND   w.first_execution_time >=
                  (
                      SELECT c.applied_through
                      FROM collect.query_store_interval_wide_coverage AS c
                      WHERE c.server_id = $1
                  ) - {QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin)}
        ),
        newest AS
        (
            SELECT max(r.collection_time) AS collection_time
            FROM recent AS r
        )
        SELECT n.collection_time, max(r.interval_start_time_utc)
        FROM newest AS n
        JOIN recent AS r
          ON r.collection_time > n.collection_time - {QueryStoreIntervalWide.CollectionFloorSlackSql}
        GROUP BY n.collection_time
        """;

    /// <summary>The note the answer carries when <see cref="ClockAhead"/> sent a server's part of the window to the split statement (#10959).</summary>
    internal static string ClockAheadNote(string serverName, TimeSpan ahead)
    {
        var hours = Math.Round(ahead.TotalHours, 1).ToString(CultureInfo.InvariantCulture);
        return $"The clock of {serverName} runs about {hours} hours ahead of the store's: its newest Query Store interval starts that long after it was collected. "
            + "Its part of this window took the slower route, the split statement over the interval table, which keeps those rows. The hourly summary route would have dropped them.";
    }

    /// <summary>
    /// The needed collection hours <c>[$2, $3)</c> whose top rows the ledger says hold <c>start_hour</c> exactly for server $1: an hour the builder
    /// has done with no pair of the server whose <c>top_start_built_seq</c> trails <c>late_seq</c>. NULL (every pair built before V345) trails, so an hour whose rows carry no <c>start_hour</c> is never read from the summary.
    /// A pair that does not exist is valid with no rows: any later write would have created it, stale. Read in the read's own snapshot.
    /// </summary>
    internal const string ValidHoursSql = """
        SELECT h.hour
        FROM collect.query_store_compose_stamp_hours AS h
        WHERE h.hour >= $2::timestamp
        AND   h.hour < $3::timestamp
        AND   NOT EXISTS
              (
                  SELECT 1
                  FROM collect.query_store_compose_stamp_built AS b
                  WHERE b.server_id = $1
                  AND   b.hour = h.hour
                  AND   b.top_start_built_seq IS DISTINCT FROM b.late_seq
              )
        ORDER BY h.hour
        """;
}
