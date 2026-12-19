/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.FrontDoor;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #7609: <c>get_query_fleet_summary</c>, one read that answers "where does this statement run, and what does it cost on
/// each server". An agent used to call <c>get_query_trend</c> or <c>get_top_queries_by_cpu</c> once per server (40 calls on a
/// 42-target store). The store answers it with one statement: the sums per server and database for one <c>query_hash</c>.
///
/// <para><b>Source.</b> The plan-cache hourly rollup at every window age, through the SAME relation <c>get_query_trend</c> reads
/// (<see cref="RollupCoverage.StitchedRelationSql"/>: the legacy rollup stitched to its interval-honest successor). The rollup lags
/// the clock, so the hours at or after its measured materialization ceiling (<see cref="RollupCoverage.HourlyEndCeiling"/>) are summed
/// from the raw <c>query_stats</c> rows instead, and an hour is never counted from both. A store with no rollup reads raw only.</para>
///
/// <para><b>By window age (#10084).</b> A window that starts before the raw tier (<see cref="DurationTrendRouting.ResolveTier"/> names the
/// hourly tier) reads the rollup's buckets from its start, with whole closed days from the daily tier (<see cref="PlanDailyMid"/>), and the
/// raw rows past the ceiling. A window that starts inside the raw tier (<see cref="DurationTrendRouting.ShouldUseRawTier"/>) reads the
/// rollup for the whole hours it holds (<see cref="PlanRawTierHourly"/>, <see cref="BuildRawTierSql"/>) and raw rows for the rest: the
/// part of a first hour after a start that is not on the hour, and the rows from the last whole hour the rollup serves to the window's
/// end. On a compressed store the raw rows of one hash cost a decompression of every batch of every chunk in the window, and the rollup
/// reads one index range, so raw is read only where the rollup cannot answer. With no measured floor or ceiling, a stitched relation, or
/// no whole hour the rollup holds, that window reads raw only.</para>
///
/// <para><b>What the rollup's hours hold.</b> The interval-honest rollup leaves out the rows the collector writes with
/// <c>sample_interval_seconds = 0</c> (a first sighting, a counter reset, a gap past the policy). Those rows carry zero deltas, so the
/// sums are the raw rows' sums. A server and database pair seen only as such rows inside the rollup's hours is not listed, and
/// first_hour and last_hour skip an hour that holds only such rows. The raw edges read every row. A row reaches the rollup at its
/// hourly refresh, so a row written after its hour was built trails by up to the refresh interval.</para>
///
/// <para><b>Window edges inside the raw tier.</b> A raw-only read counts the rows in (start, end]. The hourly route counts the same
/// rows, with one difference: when the start is on the hour and the rollup serves that hour, a row whose <c>collection_time</c> is
/// exactly the start is counted, because it belongs to the bucket that begins there (buckets are [start, end)). A row exactly at the
/// end is counted from the raw rows, on the hour or not.</para>
///
/// <para><b>Measured</b> on a restored copy of a 42-target store, cold cache, the statement alone: 7 days 4.3 s, 28 days 5.8 s,
/// 90 days 9.0 s with planning (0.12 s, 0.29 s and 0.31 s warm). All three meet the 10-second bar, so the window reaches 90 days.</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpQueryFleetSummaryTools
{
    /// <summary>The default window: seven days.</summary>
    public const int DefaultHoursBack = 168;

    /// <summary>The default and most rows listed.</summary>
    public const int DefaultLimit = 50;

    /// <summary>The most rows a caller may ask for.</summary>
    public const int MaxLimit = 200;

    /// <summary>The label every row of the plan-cache read carries.</summary>
    public const string PlanCacheSource = "plan_cache";

    /// <summary>
    /// The fleet statement. <paramref name="hourlyRelation"/> is the hourly FROM item (aliased <c>f</c>) or null when raw serves
    /// the whole window; <paramref name="ceilingClause"/> bounds the hourly side below the rollup's materialization ceiling.
    /// $1 query_hash, $2/$3 window (naive UTC), $4 the instant raw takes over from the rollup, $5 the row cap. The rollup is read for the
    /// buckets in <c>[$2, $4)</c> below $3, raw for the rows in <c>[$4, $3]</c> after $2, so a raw row exactly at $4 is in the raw arm and
    /// an hour is never counted from both. With no rollup, or with $4 equal to $2, raw reads <c>($2, $3]</c>. Rows: server_name,
    /// display_name, database_name, executions, cpu_us, elapsed_us, first_hour, last_hour, pairs (the count of server and
    /// database pairs in the window, before the cap).
    /// </summary>
    public static string BuildSql(string? hourlyRelation, string ceilingClause)
    {
        var hourly = hourlyRelation is null
            ? ""
            : $"""
            hourly AS
            (
                SELECT f.server_id, f.database_name,
                       SUM(f.execution_count_sum) AS executions, SUM(f.worker_time_sum) AS cpu_us, SUM(f.elapsed_time_sum) AS elapsed_us,
                       MIN(f.bucket) AS first_hour, MAX(f.bucket) AS last_hour
                FROM {hourlyRelation}
                WHERE f.query_hash = $1
                AND   f.bucket >= $2
                AND   f.bucket < $3{ceilingClause}
                GROUP BY f.server_id, f.database_name
            ),
            """;
        var union = hourlyRelation is null ? "" : "SELECT * FROM hourly UNION ALL ";

        return $"""
        WITH {hourly}
        tail AS
        (
            SELECT q.server_id, q.database_name,
                   SUM(q.delta_execution_count) AS executions, SUM(q.delta_worker_time) AS cpu_us, SUM(q.delta_elapsed_time) AS elapsed_us,
                   MIN(date_trunc('hour', q.collection_time)) AS first_hour, MAX(date_trunc('hour', q.collection_time)) AS last_hour
            FROM query_stats AS q
            WHERE q.query_hash = $1
            AND   q.collection_time >= $4
            AND   q.collection_time <= $3
            AND   q.collection_time > $2
            GROUP BY q.server_id, q.database_name
        ),
        pairs AS
        (
            SELECT server_id, database_name,
                   COALESCE(SUM(executions), 0)::bigint AS executions, COALESCE(SUM(cpu_us), 0)::bigint AS cpu_us,
                   COALESCE(SUM(elapsed_us), 0)::bigint AS elapsed_us, MIN(first_hour) AS first_hour, MAX(last_hour) AS last_hour
            FROM ({union}SELECT * FROM tail) AS u
            GROUP BY server_id, database_name
        )
        SELECT s.server_name, s.display_name, p.database_name, p.executions, p.cpu_us, p.elapsed_us, p.first_hour, p.last_hour,
               COUNT(*) OVER () AS pairs
        FROM pairs AS p
        JOIN servers AS s ON s.server_id = p.server_id
        WHERE ($6::integer[] IS NULL OR p.server_id = ANY($6))
        ORDER BY p.cpu_us DESC, s.server_name, p.database_name
        LIMIT $5
        """;
    }

    /// <summary>
    /// #10084: the whole hours the hourly rollup serves in a window that starts inside the raw tier. <see cref="HourlyRelation"/> is the
    /// one hourly FROM item (aliased <c>f</c>), <see cref="HoursFrom"/> the first hour boundary the rollup is read from and
    /// <see cref="HoursTo"/> the hour boundary the raw rows take over at. Both are on the hour and <c>HoursFrom &lt; HoursTo</c>.
    /// <see cref="HourlyView"/> is the continuous aggregate <see cref="HourlyRelation"/> reads, which the hole probe scans.
    /// </summary>
    internal sealed record RawTierHourlyPlan(string HourlyRelation, DateTime HoursFrom, DateTime HoursTo, string HourlyView);

    /// <summary>
    /// #10084: where the hourly rollup can stand in for the raw rows of a window that starts inside the raw tier. Null (read raw only)
    /// unless every one holds:
    /// <list type="number">
    /// <item>ONE hourly relation serves the window. A stitched relation has an hour its two sides split, and one floor and one ceiling
    /// do not describe it.</item>
    /// <item>That relation has a measured floor and a measured ceiling. The rollup is read only for the hours from its floor up to its
    /// ceiling, so a rollup that holds less than the window (a store younger than the window, a rollup not yet backfilled) leaves the
    /// older hours to the raw rows, which still hold them.</item>
    /// <item>At least one whole hour lies between the first hour boundary at or after the later of the window start and the floor, and
    /// the last hour boundary at or before the earlier of the window end and the ceiling.</item>
    /// </list>
    /// </summary>
    internal static RawTierHourlyPlan? PlanRawTierHourly(RollupCoverage coverage, DateTime start, DateTime windowEnd)
    {
        if (coverage.StitchFloor(TimescaleSupport.QueryStatsHourlyView, RollupCoverage.StitchTier.Hourly, start) is not null)
        {
            return null;
        }

        var relation = coverage.StitchedRelationSql(
            coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start), "f", start, RollupCoverage.StitchTier.Hourly);
        if (relation.Contains("UNION", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        var view = HourlyViewNamedBy(relation);
        if (coverage.FloorOf(view) is not DateTime floor || coverage.CeilingOf(view) is not DateTime ceiling)
        {
            return null;
        }

        var from = HourAtOrAfter(start > floor ? start : floor);
        var to = HourAtOrBefore(windowEnd < ceiling ? windowEnd : ceiling);
        return to > from ? new RawTierHourlyPlan(relation, from, to, view) : null;
    }

    /// <summary>
    /// #10226: the hourly view a one-relation FROM item (<see cref="RollupCoverage.StitchedRelationSql"/> over the name
    /// <see cref="RollupCoverage.IoServedHourlyFor"/> answers) reads: the io hourly, the interval hourly, or the legacy hourly. The io hourly and the
    /// interval hourly hold the same buckets, so each carries its own floor, ceiling and hole scan and the same family in <see cref="NamesTheSuccessorFamily"/>.
    /// </summary>
    private static string HourlyViewNamedBy(string relation) =>
        NamesRelation(relation, TimescaleSupport.QueryStatsIoHourlyView) ? TimescaleSupport.QueryStatsIoHourlyView
        : NamesRelation(relation, TimescaleSupport.QueryStatsIntervalHourlyView) ? TimescaleSupport.QueryStatsIntervalHourlyView
        : TimescaleSupport.QueryStatsHourlyView;

    /// <summary>#10226: true when the one-relation hourly FROM item <paramref name="hourlyRelation"/> reads the interval hourly or its io sibling, the family
    /// the interval daily belongs to, and false when it reads the legacy hourly (whose daily is the legacy daily).</summary>
    private static bool NamesTheSuccessorFamily(string hourlyRelation) =>
        NamesRelation(hourlyRelation, TimescaleSupport.QueryStatsIoHourlyView) || NamesRelation(hourlyRelation, TimescaleSupport.QueryStatsIntervalHourlyView);

    private static bool NamesRelation(string fromItem, string view) =>
        fromItem.Contains("collect." + view + " ", StringComparison.Ordinal);

    /// <summary>
    /// #10084: true when every hour in <c>[plan.HoursFrom, plan.HoursTo)</c> has a bucket in the hourly rollup, or the raw rows hold
    /// nothing for it either: the repair pass's own hole scan (<see cref="TimescaleSupport.HoleFreeThroughAsync"/>), one range probe per
    /// hour. A measured ceiling says the rollup was refreshed up to an hour, not that every hour below it was built, so a refresh outage
    /// inside the raw tier leaves hours the rollup lacks and the raw rows still hold. The plan is read only when this is true.
    /// </summary>
    internal static Task<bool> RawTierHourlyHasNoHoleAsync(NpgsqlDataSource postgres, RawTierHourlyPlan plan, CancellationToken cancellationToken) =>
        TimescaleSupport.RollupHoleFreeAsync(postgres, plan.HourlyView, plan.HoursFrom, plan.HoursTo, fromRawFloor: false, cancellationToken);

    /// <summary>The hour boundary at or before <paramref name="instant"/>, as a naive UTC value.</summary>
    private static DateTime HourAtOrBefore(DateTime instant) =>
        new(instant.Ticks - (instant.Ticks % TimeSpan.TicksPerHour), DateTimeKind.Unspecified);

    /// <summary>The hour boundary at or after <paramref name="instant"/>, as a naive UTC value.</summary>
    private static DateTime HourAtOrAfter(DateTime instant)
    {
        var floor = HourAtOrBefore(instant);
        return floor.Ticks == instant.Ticks ? floor : floor.AddHours(1);
    }

    /// <summary>
    /// #10084: the fleet statement for a window that starts inside the raw tier and has whole hours the rollup serves
    /// (<see cref="PlanRawTierHourly"/>). Same rows as <see cref="BuildSql"/>. $1 query_hash, $2/$3 window (naive UTC), $4
    /// <see cref="RawTierHourlyPlan.HoursTo"/>, $5 the row cap, $6 the server filter, $7 <see cref="RawTierHourlyPlan.HoursFrom"/>.
    /// <c>head</c> is the raw rows in <c>($2, $7)</c>, <c>hourly</c> the rollup buckets in <c>[$7, $4)</c>, <c>tail</c> the raw rows in
    /// <c>[$4, $3]</c>. The three ranges do not overlap and together are <c>($2, $3]</c>, the rows a raw-only read sums, plus the row
    /// exactly at $2 when $2 is $7 (it is in the bucket that begins there). With $2 equal to $7 the head's range is empty, and its chunks
    /// are excluded when the statement is planned.
    /// </summary>
    public static string BuildRawTierSql(string hourlyRelation)
        => $"""
        WITH hourly AS
        (
            SELECT f.server_id, f.database_name,
                   SUM(f.execution_count_sum) AS executions, SUM(f.worker_time_sum) AS cpu_us, SUM(f.elapsed_time_sum) AS elapsed_us,
                   MIN(f.bucket) AS first_hour, MAX(f.bucket) AS last_hour
            FROM {hourlyRelation}
            WHERE f.query_hash = $1
            AND   f.bucket >= $7
            AND   f.bucket < $4
            GROUP BY f.server_id, f.database_name
        ),
        head AS
        (
            SELECT q.server_id, q.database_name,
                   SUM(q.delta_execution_count) AS executions, SUM(q.delta_worker_time) AS cpu_us, SUM(q.delta_elapsed_time) AS elapsed_us,
                   MIN(date_trunc('hour', q.collection_time)) AS first_hour, MAX(date_trunc('hour', q.collection_time)) AS last_hour
            FROM query_stats AS q
            WHERE q.query_hash = $1
            AND   q.collection_time > $2
            AND   q.collection_time < $7
            GROUP BY q.server_id, q.database_name
        ),
        tail AS
        (
            SELECT q.server_id, q.database_name,
                   SUM(q.delta_execution_count) AS executions, SUM(q.delta_worker_time) AS cpu_us, SUM(q.delta_elapsed_time) AS elapsed_us,
                   MIN(date_trunc('hour', q.collection_time)) AS first_hour, MAX(date_trunc('hour', q.collection_time)) AS last_hour
            FROM query_stats AS q
            WHERE q.query_hash = $1
            AND   q.collection_time >= $4
            AND   q.collection_time <= $3
            GROUP BY q.server_id, q.database_name
        ),
        pairs AS
        (
            SELECT server_id, database_name,
                   COALESCE(SUM(executions), 0)::bigint AS executions, COALESCE(SUM(cpu_us), 0)::bigint AS cpu_us,
                   COALESCE(SUM(elapsed_us), 0)::bigint AS elapsed_us, MIN(first_hour) AS first_hour, MAX(last_hour) AS last_hour
            FROM (SELECT * FROM hourly UNION ALL SELECT * FROM head UNION ALL SELECT * FROM tail) AS u
            GROUP BY server_id, database_name
        )
        SELECT s.server_name, s.display_name, p.database_name, p.executions, p.cpu_us, p.elapsed_us, p.first_hour, p.last_hour,
               COUNT(*) OVER () AS pairs
        FROM pairs AS p
        JOIN servers AS s ON s.server_id = p.server_id
        WHERE ($6::integer[] IS NULL OR p.server_id = ANY($6))
        ORDER BY p.cpu_us DESC, s.server_name, p.database_name
        LIMIT $5
        """;

    /// <summary>#8570: the fewest whole closed days the daily tier must hold before the mid route is worth its probes. Below it the
    /// two partial edge days are most of the window and the old statement is the same read.</summary>
    public const int MinMidDays = 2;

    /// <summary>
    /// #8570: where the daily tier can stand in for the hourly rows of whole closed days. <see cref="DailyView"/> is the daily
    /// relation (aliased <c>d</c> in <see cref="DailyRelation"/>), <see cref="DStart"/> the first midnight at or after the window
    /// start and <see cref="DEnd"/> the last midnight at or before the window end, the hourly ceiling and the daily ceiling.
    /// </summary>
    internal sealed record DailyMidPlan(string DailyRelation, string DailyView, DateTime DStart, DateTime DEnd);

    /// <summary>
    /// #8570: the coverage guards of the mid route. Null (read the hourly rollup alone, as before) unless every one holds:
    /// <list type="number">
    /// <item>The hourly relation is ONE relation for this window and the daily relation is the SAME family (both successor or both
    /// legacy), also one relation. A stitched hourly relation, or a daily one that reads a different family than the hourly one, has a
    /// day the two tiers disagree about (the day holding the stitch floor takes its hours from both sides).</item>
    /// <item>The daily tier has a measured ceiling, and so does the hourly one. A day is read from the daily only when it ends at or
    /// before both ceilings, so a daily that trails the hourly (the daily refresh runs a day behind) leaves those days to the hourly edge.</item>
    /// <item>A day is read from the daily only when it ended before <c>now - DailyRefreshStartSpan</c> (<paramref name="now"/> cut to its day): the daily
    /// policy re-reads the newer days at its next runs, and a late hourly change to one of them (a repair refreshing the hourly over a late hour) is not in
    /// the daily until then. The hourly edge reads those days, so the reply is the old statement's between the repair and the daily's next run.</item>
    /// <item>At least <see cref="MinMidDays"/> whole days remain.</item>
    /// </list>
    /// The remaining guard, no whole-day hole in the daily across <c>[DStart, DEnd)</c>, needs the store and is
    /// <see cref="DailyHasNoHoleAsync"/>. The daily policy re-reads only <see cref="TimescaleSupport.DailyRefreshStartSpan"/> of days, so
    /// a day the daily never wrote is never written later: that hole check is what stops a day with no daily row being read as an empty day.
    /// A late change older than that window is the repair pass's to chase into the daily (it does so right after the hourly repair).
    /// </summary>
    internal static DailyMidPlan? PlanDailyMid(RollupCoverage coverage, string hourlyRelation, DateTime start, DateTime windowEnd, DateTime? hourlyCeiling, DateTime now)
    {
        if (hourlyCeiling is not DateTime hourlyEnd
            || coverage.StitchFloor(TimescaleSupport.QueryStatsHourlyView, RollupCoverage.StitchTier.Hourly, start) is not null)
        {
            return null;
        }

        var dStart = start == start.Date ? start : start.Date.AddDays(1);
        var dailyRelation = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsDailyView, "d", dStart, RollupCoverage.StitchTier.Daily);
        if (dailyRelation.Contains("UNION", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        var hourlyIsSuccessor = NamesTheSuccessorFamily(hourlyRelation);
        var dailyIsSuccessor = NamesRelation(dailyRelation, TimescaleSupport.QueryStatsIntervalDailyView);
        if (hourlyIsSuccessor != dailyIsSuccessor)
        {
            return null;
        }

        /* #10226: the interval daily's mid reads the io daily where it reaches as far back from the mid's first day (RollupCoverage.IoDailyFor). The io daily
           has no successor and no stitch, so the builder names it alone, and its ceiling, its policy window and its hole scan are its own. */
        var dailyView = dailyIsSuccessor ? coverage.IoDailyFor(TimescaleSupport.QueryStatsIntervalDailyView, dStart) : TimescaleSupport.QueryStatsDailyView;
        if (dailyIsSuccessor && !string.Equals(dailyView, TimescaleSupport.QueryStatsIntervalDailyView, StringComparison.Ordinal))
        {
            dailyRelation = coverage.StitchedRelationSql(dailyView, "d", dStart, RollupCoverage.StitchTier.Daily);
        }

        if (coverage.CeilingOf(dailyView) is not DateTime dailyEnd)
        {
            return null;
        }

        /* A day inside the daily policy's re-read window can still change: the policy re-reads it at its next runs, and a repair that refreshes
           the hourly over a late hour of that day leaves the daily stale until then. Those days stay on the hourly edge. */
        var settled = (now - TimescaleSupport.DailyRefreshStartSpanFor(dailyView)).Date;
        var limit = new[] { windowEnd, hourlyEnd, dailyEnd, settled }.Min();
        var dEnd = DateTime.SpecifyKind(limit.Date, DateTimeKind.Unspecified);
        return (dEnd - dStart).TotalDays >= MinMidDays ? new DailyMidPlan(dailyRelation, dailyView, dStart, dEnd) : null;
    }

    /// <summary>
    /// #8570: true when every whole day in <c>[plan.DStart, plan.DEnd)</c> has a daily bucket, or the hourly rollup holds nothing for it
    /// either: the repair pass's own hole scan (<see cref="TimescaleSupport.HoleFreeThroughAsync"/>), one range probe per day.
    /// </summary>
    internal static async Task<bool> DailyHasNoHoleAsync(NpgsqlDataSource postgres, DailyMidPlan plan, CancellationToken cancellationToken)
    {
        var target = TimescaleSupport.RollupCoverageProbeTargets.Single(t => string.Equals(t.View, plan.DailyView, StringComparison.Ordinal));
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        return await TimescaleSupport.HoleFreeThroughAsync(
            connection, target, ("collect", plan.DailyView), plan.DStart, plan.DEnd, Array.Empty<(DateTime Start, DateTime End)>(), cancellationToken);
    }

    /// <summary>
    /// #8570: the fleet statement with the closed whole days read from the daily rollup. Same parameters and rows as
    /// <see cref="BuildSql"/> plus $7 (<see cref="DailyMidPlan.DStart"/>) and $8 (<see cref="DailyMidPlan.DEnd"/>):
    /// <c>edge_start</c> is the hourly rows in <c>[$2, $7)</c>, <c>mid</c> the daily rows in <c>[$7, $8)</c>, <c>edge_end</c> the hourly
    /// rows in <c>[$8, $3)</c> below the ceiling $4, and <c>tail</c> the raw rows in <c>[$4, $3]</c> after $2, so a raw row exactly at the
    /// ceiling is counted once, from raw. A daily row carries no hour, so first_hour and last_hour of a pair that is only in
    /// the mid are two ordered LIMIT 1 probes of the hourly rollup inside its first and last daily day (one index step each). The pair's
    /// first_hour is then the least of its parts and last_hour the greatest, as the one-relation statement computes it.
    /// <para>#10007: the sums, the server filter $6, the pair count, the order and the cap $5 need no hour, so the probes run after them, once
    /// for each row the reply lists (the cap, the server filter and the edges cut the probe count), and never for a pair the cap drops. Each probe
    /// is also bounded to <c>[$7, $8)</c>, where every daily day lies, so the planner prunes the hourly chunks outside the mid at plan time
    /// instead of planning every hourly chunk for each probe and excluding them per row at run time.</para>
    /// </summary>
    public static string BuildMidSql(string hourlyRelation, string dailyRelation)
        => $"""
        WITH edge_start AS
        (
            SELECT f.server_id, f.database_name,
                   SUM(f.execution_count_sum) AS executions, SUM(f.worker_time_sum) AS cpu_us, SUM(f.elapsed_time_sum) AS elapsed_us,
                   MIN(f.bucket) AS first_hour, MAX(f.bucket) AS last_hour
            FROM {hourlyRelation}
            WHERE f.query_hash = $1
            AND   f.bucket >= $2
            AND   f.bucket < $7
            GROUP BY f.server_id, f.database_name
        ),
        edge_end AS
        (
            SELECT f.server_id, f.database_name,
                   SUM(f.execution_count_sum) AS executions, SUM(f.worker_time_sum) AS cpu_us, SUM(f.elapsed_time_sum) AS elapsed_us,
                   MIN(f.bucket) AS first_hour, MAX(f.bucket) AS last_hour
            FROM {hourlyRelation}
            WHERE f.query_hash = $1
            AND   f.bucket >= $8
            AND   f.bucket < $3
            AND   f.bucket < $4
            GROUP BY f.server_id, f.database_name
        ),
        mid AS
        (
            SELECT d.server_id, d.database_name,
                   SUM(d.execution_count_sum) AS executions, SUM(d.worker_time_sum) AS cpu_us, SUM(d.elapsed_time_sum) AS elapsed_us,
                   MIN(d.bucket) AS first_day, MAX(d.bucket) AS last_day
            FROM {dailyRelation}
            WHERE d.query_hash = $1
            AND   d.bucket >= $7
            AND   d.bucket < $8
            GROUP BY d.server_id, d.database_name
        ),
        tail AS
        (
            SELECT q.server_id, q.database_name,
                   SUM(q.delta_execution_count) AS executions, SUM(q.delta_worker_time) AS cpu_us, SUM(q.delta_elapsed_time) AS elapsed_us,
                   MIN(date_trunc('hour', q.collection_time)) AS first_hour, MAX(date_trunc('hour', q.collection_time)) AS last_hour
            FROM query_stats AS q
            WHERE q.query_hash = $1
            AND   q.collection_time >= $4
            AND   q.collection_time <= $3
            AND   q.collection_time > $2
            GROUP BY q.server_id, q.database_name
        ),
        pairs AS
        (
            SELECT server_id, database_name,
                   COALESCE(SUM(executions), 0)::bigint AS executions, COALESCE(SUM(cpu_us), 0)::bigint AS cpu_us,
                   COALESCE(SUM(elapsed_us), 0)::bigint AS elapsed_us, MIN(first_hour) AS first_hour, MAX(last_hour) AS last_hour,
                   MIN(first_day) AS first_day, MAX(last_day) AS last_day, bool_or(part = 's') AS in_start, bool_or(part = 'e') AS in_end
            FROM
            (
                SELECT 's' AS part, server_id, database_name, executions, cpu_us, elapsed_us, first_hour, last_hour, NULL::timestamp AS first_day, NULL::timestamp AS last_day FROM edge_start
                UNION ALL SELECT 'm', server_id, database_name, executions, cpu_us, elapsed_us, NULL::timestamp, NULL::timestamp, first_day, last_day FROM mid
                UNION ALL SELECT 'e', server_id, database_name, executions, cpu_us, elapsed_us, first_hour, last_hour, NULL::timestamp, NULL::timestamp FROM edge_end
                UNION ALL SELECT 't', server_id, database_name, executions, cpu_us, elapsed_us, first_hour, last_hour, NULL::timestamp, NULL::timestamp FROM tail
            ) AS u
            GROUP BY server_id, database_name
        ),
        listed AS
        (
            SELECT s.server_name, s.display_name, p.server_id, p.database_name, p.executions, p.cpu_us, p.elapsed_us, p.first_hour, p.last_hour,
                   p.first_day, p.last_day, p.in_start, p.in_end, COUNT(*) OVER () AS pairs
            FROM pairs AS p
            JOIN servers AS s ON s.server_id = p.server_id
            WHERE ($6::integer[] IS NULL OR p.server_id = ANY($6))
            ORDER BY p.cpu_us DESC, s.server_name, p.database_name
            LIMIT $5
        )
        SELECT l.server_name, l.display_name, l.database_name, l.executions, l.cpu_us, l.elapsed_us,
               LEAST(l.first_hour, fh.bucket) AS first_hour, GREATEST(l.last_hour, lh.bucket) AS last_hour, l.pairs
        FROM listed AS l
        LEFT JOIN LATERAL
        (
            SELECT f.bucket FROM {hourlyRelation}
            WHERE l.first_day IS NOT NULL AND NOT l.in_start
            AND   f.query_hash = $1 AND f.server_id = l.server_id AND f.database_name IS NOT DISTINCT FROM l.database_name
            AND   f.bucket >= l.first_day AND f.bucket < l.first_day + interval '1 day'
            AND   f.bucket >= $7 AND f.bucket < $8
            ORDER BY f.bucket LIMIT 1
        ) AS fh ON true
        LEFT JOIN LATERAL
        (
            SELECT f.bucket FROM {hourlyRelation}
            WHERE l.last_day IS NOT NULL AND NOT l.in_end
            AND   f.query_hash = $1 AND f.server_id = l.server_id AND f.database_name IS NOT DISTINCT FROM l.database_name
            AND   f.bucket >= l.last_day AND f.bucket < l.last_day + interval '1 day'
            AND   f.bucket >= $7 AND f.bucket < $8
            ORDER BY f.bucket DESC LIMIT 1
        ) AS lh ON true
        ORDER BY l.cpu_us DESC, l.server_name, l.database_name
        """;

    /// <summary>The label every row of the Query Store read carries.</summary>
    public const string QueryStoreSource = "query_store";

    /// <summary>#7609: the most hours the Query Store source reads. A longer window answers the plan cache in full and says the Query Store part was cut.</summary>
    public const int QueryStoreMaxHours = 168;

    /// <summary>#8570: the deduped raw arm and its per-pair sums, shared by the one-relation and the daily-mid Query Store statements so the two
    /// cannot drift. Ends with the comma that precedes the <c>pairs</c> arm. $1 query_hash, $2/$3 window (start inclusive, end exclusive: an interval belongs to the window its
    /// start falls in, so the interval that starts at $3 is the next window's, #9100), $4 the instant raw takes over.
    /// <para>#9223: the raw tier has no index led by <c>query_hash</c> alone, so the interval-placed arm, one filter over every server's rows, read the
    /// whole newest raw chunk (about 244k blocks on a busy store). With <paramref name="byServerIndex"/> the arm runs once per row of <c>servers</c>, with
    /// <c>server_id = sv.server_id</c>, which is the leading key of <see cref="PgTableTuning.QueryStoreServerHashIndexName"/>, so on every supported
    /// PostgreSQL the read is one index range per server and does not depend on PostgreSQL 18's index skip scan. The window function stays inside the
    /// lateral and partitions by <c>server_id</c> as before, so each server's rows are numbered exactly as the one-filter shape numbers them and the
    /// result is the same rows. Without the index (it is built at the next service start) the arm keeps its one-filter shape. The legacy arm below
    /// has its own partial index and is the same in both.</para></summary>
    private static string QueryStoreTailCtes(bool byServerIndex)
    {
        var open = byServerIndex ? "servers AS sv CROSS JOIN LATERAL (" : "(";
        var serverBound = byServerIndex ? "server_id = sv.server_id AND " : "";
        return $"""
        placed AS
        (
            SELECT identified.server_id, identified.database_name, identified.interval_start_time_utc AS point_time,
                   identified.execution_count, identified.avg_duration_us, identified.avg_cpu_time_us
            FROM {open}
                SELECT server_id, database_name, interval_start_time_utc, execution_count, avg_duration_us, avg_cpu_time_us,
                       ROW_NUMBER() OVER
                       (
                           PARTITION BY server_id, database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                           ORDER BY collection_time DESC, execution_count DESC
                       ) AS rn
                FROM query_store_stats
                WHERE {serverBound}query_hash = $1
                AND   interval_start_time_utc >= $2
                AND   interval_start_time_utc >= $4
                AND   interval_start_time_utc < $3
                AND   collection_time >= GREATEST($2, $4) - interval '1 hour'
                AND   collection_time <= $3 + interval '1 day'
                AND   interval_start_time_utc IS NOT NULL
            ) AS identified
            WHERE identified.rn = 1

            UNION ALL

            SELECT server_id, database_name, collection_time AS point_time, execution_count, avg_duration_us, avg_cpu_time_us
            FROM query_store_stats
            WHERE query_hash = $1
            AND   collection_time >= $2
            AND   collection_time >= $4
            AND   collection_time < $3
            AND   interval_start_time_utc IS NULL
        ),
        tail AS
        (
            SELECT server_id, database_name,
                   SUM(execution_count)::double precision AS executions,
                   SUM(execution_count * avg_cpu_time_us::double precision) AS cpu_us,
                   SUM(execution_count * avg_duration_us::double precision) AS elapsed_us,
                   MIN(date_trunc('hour', point_time)) AS first_hour, MAX(date_trunc('hour', point_time)) AS last_hour
            FROM placed
            GROUP BY server_id, database_name
        ),
        """;
    }

    /// <summary>#10415: the columns of the <c>tail</c> arm, in the order <see cref="BuildQueryStoreTailSql"/> returns them and the rest statement's
    /// <c>unnest</c> takes them back.</summary>
    private const string QueryStoreTailColumns = "server_id, database_name, executions, cpu_us, elapsed_us, first_hour, last_hour";

    /// <summary>#10415: the first parameter of the tail's seven arrays in the rest statement: after $1 to $6 in the one-relation statement, after $8 in the daily-mid one.</summary>
    private const int QueryStoreRestTailArrayFirst = 7;

    private const int QueryStoreMidRestTailArrayFirst = 9;

    /// <summary>#10415: the raw tail on its own: the <c>placed</c> and <c>tail</c> arms of <see cref="QueryStoreTailCtes"/> and their rows, one per
    /// server and database. $1 query_hash, $2/$3 window, $4 the instant raw takes over, as in the whole statement, and $5 the web server allowlist
    /// (NULL for none).
    /// <para>#10415: the one statement's outer filter on the allowlist ($6) pushes down into its tail arm. Split off, the tail has no outer query, so it takes
    /// the allowlist itself: a web user limited to a few servers reads only those servers' tail rows, not every server's rows for the rest statement to
    /// discard. The grouping and the window partitions lead with <c>server_id</c>, so the filter reaches the scan. <see cref="QueryStoreTailCtes"/> is shared
    /// with the one statement and stays as it is.</para></summary>
    internal static string BuildQueryStoreTailSql(bool byServerIndex)
    {
        var ctes = QueryStoreTailCtes(byServerIndex).TrimEnd();
        return $"""
        WITH {ctes[..^1]}
        SELECT {QueryStoreTailColumns} FROM tail
        WHERE ($5::integer[] IS NULL OR server_id = ANY($5))
        """;
    }

    /// <summary>#10415: binds $1 to $5 of <see cref="BuildQueryStoreTailSql"/>: the values and types <see cref="BindFleetParameters"/> binds for $1 to $4 and
    /// $6, with the allowlist (NULL when the read has none) as $5.</summary>
    internal static void BindQueryStoreTailParameters(
        NpgsqlCommand command, string hash, DateTime start, DateTime windowEnd, DateTime rawFrom, IReadOnlyList<int>? allowedServerIds)
    {
        DarlingMcpReadParameters.AddText(command, hash);
        DarlingMcpReadParameters.AddTimestamp(command, start);
        DarlingMcpReadParameters.AddTimestamp(command, windowEnd);
        DarlingMcpReadParameters.AddTimestamp(command, rawFrom);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, (object?)allowedServerIds?.ToArray() ?? DBNull.Value);
    }

    /// <summary>#10415: the seconds the rest statement of the split read may run: what is left of one <see cref="McpCommandDeadlines.ReadSeconds"/> after the
    /// setup and the tail took <paramref name="elapsed"/>, rounded up, never below 1 (a command timeout of 0 means no limit). The one statement had one
    /// deadline, so the split read does not get two.</summary>
    internal static int RestCommandTimeoutSeconds(TimeSpan elapsed, int readSeconds = McpCommandDeadlines.ReadSeconds) =>
        Math.Max(1, (int)Math.Ceiling(readSeconds - elapsed.TotalSeconds));

    /// <summary>#10415: the <c>tail</c> arm of the rest statement: the rows <see cref="BuildQueryStoreTailSql"/> returned, passed back as seven arrays
    /// from parameter <paramref name="first"/> on, typed as the tail arm types them.</summary>
    private static string QueryStoreTailFromArrays(int first) => $"""
        tail AS
        (
            SELECT t.server_id, t.database_name, t.executions, t.cpu_us, t.elapsed_us, t.first_hour, t.last_hour
            FROM unnest(${first}::integer[], ${first + 1}::text[], ${first + 2}::double precision[], ${first + 3}::double precision[], ${first + 4}::double precision[],
                        ${first + 5}::timestamp[], ${first + 6}::timestamp[]) AS t({QueryStoreTailColumns})
        ),
        """;

    /// <summary>#10415: the Query Store statement on a store with the rollup, without its raw tail: the same text as <see cref="BuildQueryStoreMidSql"/>
    /// (with <paramref name="mid"/>) or <see cref="BuildQueryStoreSql"/> with the rollup, with the <c>tail</c> arm read from the arrays
    /// <see cref="BuildQueryStoreTailSql"/>'s rows fill (<see cref="QueryStoreTailFromArrays"/>).</summary>
    internal static string BuildQueryStoreRestSql(bool mid) =>
        mid
            ? QueryStoreMidSqlWith(QueryStoreTailFromArrays(QueryStoreMidRestTailArrayFirst))
            : QueryStoreSqlWith(useRollup: true, QueryStoreTailFromArrays(QueryStoreRestTailArrayFirst));

    /// <summary>
    /// The Query Store fleet statement (#7609), same row shape as <see cref="BuildSql"/>: server_name, display_name, database_name, executions,
    /// cpu_us, elapsed_us, first_hour, last_hour, pairs. It reads <c>query_store_stats_corrected_hourly</c> (never <c>query_store_stats_hourly</c>,
    /// which counts one interval's work once per collection) for the buckets below the rollup's materialization boundary $4, and the
    /// interval-deduped raw rows at or above it, the split <see cref="QueryStoreTrendRouting.BuildRollupTrendSql"/> makes, so an hour is never
    /// counted twice. With <paramref name="useRollup"/> false the whole window is raw (a store with no rollup keeps its raw rows).
    /// $1 query_hash, $2/$3 window (naive UTC), $4 the instant raw takes over, $5 the row cap.
    /// <para>The deduped raw arm is a copy of the <c>placed</c> arm in <see cref="QueryStoreTrendRouting.BuildRollupTrendSql"/>, with <c>server_id</c> added
    /// to the dedup partition because this read has no server filter. That arm is welded to its own <c>server_id = $1</c> filter, optional database
    /// filter and column list, so sharing it would mean reshaping the statement <c>get_query_store_duration_trend</c> runs (#7667).</para>
    /// </summary>
    public static string BuildQueryStoreSql(bool useRollup, bool byServerIndex = false) => QueryStoreSqlWith(useRollup, QueryStoreTailCtes(byServerIndex));

    /// <summary><see cref="BuildQueryStoreSql"/> with <paramref name="tailCtes"/> as its <c>tail</c> arm: the raw arms of <see cref="QueryStoreTailCtes"/>, or the
    /// arrays of <see cref="QueryStoreTailFromArrays"/> (#10415).</summary>
    private static string QueryStoreSqlWith(bool useRollup, string tailCtes)
    {
        var hourly = useRollup
            ? $"""
            hourly AS
            (
                SELECT f.server_id, f.database_name,
                       SUM(f.execution_count_sum)::double precision AS executions, SUM(f.cpu_us_weighted_sum) AS cpu_us, SUM(f.duration_us_weighted_sum) AS elapsed_us,
                       MIN(f.bucket) AS first_hour, MAX(f.bucket) AS last_hour
                FROM {TimescaleSupport.QueryStoreStatsCorrectedHourlyView} AS f
                WHERE f.query_hash = $1
                AND   f.bucket >= $2
                AND   f.bucket < $3
                AND   f.bucket < $4
                GROUP BY f.server_id, f.database_name
            ),
            """
            : "";
        var union = useRollup ? "SELECT * FROM hourly UNION ALL " : "";

        return $"""
        WITH {hourly}
        {tailCtes}
        pairs AS
        (
            SELECT server_id, database_name,
                   COALESCE(SUM(executions), 0)::bigint AS executions, COALESCE(SUM(cpu_us), 0)::bigint AS cpu_us,
                   COALESCE(SUM(elapsed_us), 0)::bigint AS elapsed_us, MIN(first_hour) AS first_hour, MAX(last_hour) AS last_hour
            FROM ({union}SELECT * FROM tail) AS u
            GROUP BY server_id, database_name
        )
        SELECT s.server_name, s.display_name, p.database_name, p.executions, p.cpu_us, p.elapsed_us, p.first_hour, p.last_hour,
               COUNT(*) OVER () AS pairs
        FROM pairs AS p
        JOIN servers AS s ON s.server_id = p.server_id
        WHERE ($6::integer[] IS NULL OR p.server_id = ANY($6))
        ORDER BY p.cpu_us DESC, s.server_name, p.database_name
        LIMIT $5
        """;
    }

    /// <summary>
    /// #8570: where <c>query_store_stats_corrected_daily</c> can stand in for the corrected hourly rows of whole closed days. The corrected
    /// daily reads the same interval-deduped layer (<c>query_store_stats_interval_hourly</c>) as the corrected hourly and groups it by the same
    /// dimensions at a one-day bucket, so a day's daily row is the sum of that day's hourly rows. Null (read the corrected hourly alone, as
    /// before) unless the daily has a measured ceiling, at least <see cref="MinMidDays"/> whole days lie between the window's first midnight
    /// and the least of the window end, the hourly boundary <paramref name="rawFrom"/>, the daily's ceiling and the daily policy's re-read
    /// span before <paramref name="now"/> (a day inside it can still change and the hourly edge reads it, as <see cref="PlanDailyMid"/> does).
    /// The no-hole probe is <see cref="DailyHasNoHoleAsync"/>.
    /// </summary>
    internal static DailyMidPlan? PlanQueryStoreDailyMid(RollupCoverage coverage, DateTime start, DateTime windowEnd, DateTime rawFrom, DateTime now)
    {
        var dailyView = TimescaleSupport.QueryStoreStatsCorrectedDailyView;
        if (coverage.CeilingOf(dailyView) is not DateTime dailyEnd)
        {
            return null;
        }

        var dStart = start == start.Date ? start : start.Date.AddDays(1);
        var settled = (now - TimescaleSupport.DailyRefreshStartSpanFor(dailyView)).Date;
        var limit = new[] { windowEnd, rawFrom, dailyEnd, settled }.Min();
        var dEnd = DateTime.SpecifyKind(limit.Date, DateTimeKind.Unspecified);
        return (dEnd - dStart).TotalDays >= MinMidDays
            ? new DailyMidPlan($"{dailyView} AS d", dailyView, DateTime.SpecifyKind(dStart, DateTimeKind.Unspecified), dEnd)
            : null;
    }

    /// <summary>
    /// #8570: the Query Store fleet statement with the closed whole days read from <c>query_store_stats_corrected_daily</c>. Same
    /// parameters and rows as <see cref="BuildQueryStoreSql"/> (with the rollup) plus $7 (<see cref="DailyMidPlan.DStart"/>) and $8
    /// (<see cref="DailyMidPlan.DEnd"/>): <c>edge_start</c> is the corrected hourly rows in <c>[$2, $7)</c>, <c>mid</c> the daily rows in
    /// <c>[$7, $8)</c>, <c>edge_end</c> the hourly rows in <c>[$8, $3)</c> below the boundary $4. The raw tail is unchanged. A daily row
    /// carries no hour, so first_hour and last_hour of a pair that is only in the mid are the two ordered LIMIT 1 probes of the corrected
    /// hourly <see cref="BuildMidSql"/> makes. On a compressed store each hourly arm is a ColumnarScan that decompresses a chunk to keep the
    /// rows of one hash, the cost the daily rollup (24 times fewer rows) takes out of the days between the edges.
    /// <para>#10415: the sums, the server filter $6, the pair count, the order and the cap $5 need no hour, so the probes run after them, once
    /// for each row the reply lists and never for a pair the cap or the server filter drops. Each probe is also bounded to <c>[$7, $8)</c>, where every daily day lies, so the planner prunes the hourly chunks outside the mid.</para>
    /// </summary>
    public static string BuildQueryStoreMidSql(bool byServerIndex = false) => QueryStoreMidSqlWith(QueryStoreTailCtes(byServerIndex));

    /// <summary><see cref="BuildQueryStoreMidSql"/> with <paramref name="tailCtes"/> as its <c>tail</c> arm (#10415), as <see cref="QueryStoreSqlWith"/>.</summary>
    private static string QueryStoreMidSqlWith(string tailCtes)
    {
        var hourlyRelation = $"{TimescaleSupport.QueryStoreStatsCorrectedHourlyView} AS f";
        var dailyRelation = $"{TimescaleSupport.QueryStoreStatsCorrectedDailyView} AS d";
        return $"""
        WITH edge_start AS
        (
            SELECT f.server_id, f.database_name,
                   SUM(f.execution_count_sum)::double precision AS executions, SUM(f.cpu_us_weighted_sum) AS cpu_us, SUM(f.duration_us_weighted_sum) AS elapsed_us,
                   MIN(f.bucket) AS first_hour, MAX(f.bucket) AS last_hour
            FROM {hourlyRelation}
            WHERE f.query_hash = $1
            AND   f.bucket >= $2
            AND   f.bucket < $7
            GROUP BY f.server_id, f.database_name
        ),
        edge_end AS
        (
            SELECT f.server_id, f.database_name,
                   SUM(f.execution_count_sum)::double precision AS executions, SUM(f.cpu_us_weighted_sum) AS cpu_us, SUM(f.duration_us_weighted_sum) AS elapsed_us,
                   MIN(f.bucket) AS first_hour, MAX(f.bucket) AS last_hour
            FROM {hourlyRelation}
            WHERE f.query_hash = $1
            AND   f.bucket >= $8
            AND   f.bucket < $3
            AND   f.bucket < $4
            GROUP BY f.server_id, f.database_name
        ),
        mid AS
        (
            SELECT d.server_id, d.database_name,
                   SUM(d.execution_count_sum)::double precision AS executions, SUM(d.cpu_us_weighted_sum) AS cpu_us, SUM(d.duration_us_weighted_sum) AS elapsed_us,
                   MIN(d.bucket) AS first_day, MAX(d.bucket) AS last_day
            FROM {dailyRelation}
            WHERE d.query_hash = $1
            AND   d.bucket >= $7
            AND   d.bucket < $8
            GROUP BY d.server_id, d.database_name
        ),
        {tailCtes}
        pairs AS
        (
            SELECT server_id, database_name,
                   COALESCE(SUM(executions), 0)::bigint AS executions, COALESCE(SUM(cpu_us), 0)::bigint AS cpu_us,
                   COALESCE(SUM(elapsed_us), 0)::bigint AS elapsed_us, MIN(first_hour) AS first_hour, MAX(last_hour) AS last_hour,
                   MIN(first_day) AS first_day, MAX(last_day) AS last_day, bool_or(part = 's') AS in_start, bool_or(part = 'e') AS in_end
            FROM
            (
                SELECT 's' AS part, server_id, database_name, executions, cpu_us, elapsed_us, first_hour, last_hour, NULL::timestamp AS first_day, NULL::timestamp AS last_day FROM edge_start
                UNION ALL SELECT 'm', server_id, database_name, executions, cpu_us, elapsed_us, NULL::timestamp, NULL::timestamp, first_day, last_day FROM mid
                UNION ALL SELECT 'e', server_id, database_name, executions, cpu_us, elapsed_us, first_hour, last_hour, NULL::timestamp, NULL::timestamp FROM edge_end
                UNION ALL SELECT 't', server_id, database_name, executions, cpu_us, elapsed_us, first_hour, last_hour, NULL::timestamp, NULL::timestamp FROM tail
            ) AS u
            GROUP BY server_id, database_name
        ),
        listed AS
        (
            SELECT s.server_name, s.display_name, p.server_id, p.database_name, p.executions, p.cpu_us, p.elapsed_us, p.first_hour, p.last_hour,
                   p.first_day, p.last_day, p.in_start, p.in_end, COUNT(*) OVER () AS pairs
            FROM pairs AS p
            JOIN servers AS s ON s.server_id = p.server_id
            WHERE ($6::integer[] IS NULL OR p.server_id = ANY($6))
            ORDER BY p.cpu_us DESC, s.server_name, p.database_name
            LIMIT $5
        )
        SELECT l.server_name, l.display_name, l.database_name, l.executions, l.cpu_us, l.elapsed_us,
               LEAST(l.first_hour, fh.bucket) AS first_hour, GREATEST(l.last_hour, lh.bucket) AS last_hour, l.pairs
        FROM listed AS l
        LEFT JOIN LATERAL
        (
            SELECT f.bucket FROM {hourlyRelation}
            WHERE l.first_day IS NOT NULL AND NOT l.in_start
            AND   f.query_hash = $1 AND f.server_id = l.server_id AND f.database_name IS NOT DISTINCT FROM l.database_name
            AND   f.bucket >= l.first_day AND f.bucket < l.first_day + interval '1 day'
            AND   f.bucket >= $7 AND f.bucket < $8
            ORDER BY f.bucket LIMIT 1
        ) AS fh ON true
        LEFT JOIN LATERAL
        (
            SELECT f.bucket FROM {hourlyRelation}
            WHERE l.last_day IS NOT NULL AND NOT l.in_end
            AND   f.query_hash = $1 AND f.server_id = l.server_id AND f.database_name IS NOT DISTINCT FROM l.database_name
            AND   f.bucket >= l.last_day AND f.bucket < l.last_day + interval '1 day'
            AND   f.bucket >= $7 AND f.bucket < $8
            ORDER BY f.bucket DESC LIMIT 1
        ) AS lh ON true
        ORDER BY l.cpu_us DESC, l.server_name, l.database_name
        """;
    }

    internal sealed record FleetRow(string Server, string? Display, string Database, string Source, long Executions, long CpuUs, long ElapsedUs, DateTime First, DateTime Last);

    /// <summary>
    /// The plan-cache source: the hourly tier <paramref name="tier"/> names, with whole closed days from the daily tier when every guard
    /// holds (<see cref="PlanDailyMid"/>, <see cref="DailyHasNoHoleAsync"/>) and the newest hours the rollup has not built from the raw rows.
    /// When <paramref name="tier"/> is raw because the window starts inside the raw tier, the whole hours the rollup holds are read from it
    /// and the raw rows only around them (<see cref="PlanRawTierHourly"/>), unless the rollup lacks an hour in that range
    /// (<see cref="RawTierHourlyHasNoHoleAsync"/>), when the raw rows are read alone. <c>ReadHourly</c> says whether the rollup was read.
    /// </summary>
    private static async Task<(List<FleetRow> Rows, int Pairs, bool ReadHourly)> ReadPlanCacheSourceAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, RetentionTier tier, bool hourlyAvailable, string hash, DateTime start, DateTime windowEnd, int limit,
        CancellationToken cancellationToken)
    {
        /* The age rule and the daily tier's re-read guard measure against the real clock, not the as_of window end: retention and the
           refresh policies run on the real clock. */
        var now = TimeProvider.System.GetUtcNow().UtcDateTime;
        string? hourlyRelation = null;
        var ceilingClause = "";
        DailyMidPlan? mid = null;
        var rawFrom = start;
        if (tier == RetentionTier.Raw)
        {
            /* #10084: raw by age, on a store that has the rollup. A raw tier that is the answer for another reason (no rollup, or a window
               older than the raw tier that the rollup does not reach) keeps the raw-only read. */
            var hours = hourlyAvailable && DurationTrendRouting.ShouldUseRawTier(start, now) ? PlanRawTierHourly(coverage, start, windowEnd) : null;
            if (hours is not null && await RawTierHourlyHasNoHoleAsync(postgres, hours, cancellationToken))
            {
                var (hourRows, hourPairs) = await ReadFleetAsync(
                    postgres, BuildRawTierSql(hours.HourlyRelation), PlanCacheSource, hash, start, windowEnd, hours.HoursTo, limit, cancellationToken,
                    hoursFrom: hours.HoursFrom);
                return (hourRows, hourPairs, true);
            }
        }
        else
        {
            /* #10226: the io hourly where the interval hourly alone serves the window and the io view reaches it, the one relation whose ceiling bounds the read. */
            var servedHourly = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start);
            hourlyRelation = coverage.StitchedRelationSql(servedHourly, "f", start, RollupCoverage.StitchTier.Hourly);
            if (coverage.HourlyEndCeiling(servedHourly, start) is DateTime ceiling)
            {
                ceilingClause = RollupCoverage.HourlyCeilingClause(4);
                rawFrom = ceiling > start ? ceiling : start;

                /* #8570: whole closed days come from the daily tier. The hourly rollup reads one heap page per row on a cold cache
                   (and decompresses a day's batches on a compressed chunk), the daily rollup 24 times fewer rows. Any guard that
                   fails leaves the hourly read alone. The re-read guard measures against the real clock, not the as_of window end:
                   the daily refresh policy runs on the real clock, so a day is settled by when the policy last ran. */
                mid = PlanDailyMid(coverage, hourlyRelation, start, windowEnd, ceiling, now);
                if (mid is not null && !await DailyHasNoHoleAsync(postgres, mid, cancellationToken))
                {
                    mid = null;
                }
            }
            else
            {
                /* No measured ceiling means no bound on the rollup, so raw adds nothing. */
                rawFrom = windowEnd.AddHours(1);
            }
        }

        var (rows, pairs) = await ReadFleetAsync(
            postgres, mid is null ? BuildSql(hourlyRelation, ceilingClause) : BuildMidSql(hourlyRelation!, mid.DailyRelation),
            PlanCacheSource, hash, start, windowEnd, rawFrom, limit, cancellationToken, mid);
        return (rows, pairs, hourlyRelation is not null);
    }

    /// <summary>
    /// #7609: the Query Store source, over a window already capped at seven days. It reads the corrected hourly rollup below the rollup's
    /// boundary and the deduped raw rows from it up, the split get_query_store_duration_trend makes, and returns the route so the answer can
    /// say what history it could not serve.
    /// </summary>
    private static async Task<(QueryStoreTrendRouting.QueryStoreTrendRoute Route, List<FleetRow> Rows, int Pairs)> ReadQueryStoreSourceAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, string hash, DateTime qsStart, DateTime windowEnd, int limit,
        CancellationToken cancellationToken)
    {
        var qsRoute = await QueryStoreTrendRouting.ResolveAsync(coverage, postgres, cancellationToken);

        /* #8570: the Query Store source reads whole closed days from the corrected daily rollup, the way the plan-cache source does. Any
           guard that fails (no daily ceiling, fewer than two settled whole days, a day with no daily row) leaves the corrected hourly read alone. */
        DailyMidPlan? qsMid = null;
        if (qsRoute.UseRollup)
        {
            qsMid = PlanQueryStoreDailyMid(coverage, qsStart, windowEnd, qsRoute.RawStartUtc, TimeProvider.System.GetUtcNow().UtcDateTime);
            if (qsMid is not null && !await DailyHasNoHoleAsync(postgres, qsMid, cancellationToken))
            {
                qsMid = null;
            }
        }

        /* #10415: on a store with the rollup the raw tail is the rows past the rollup's boundary, and it runs as its own statement before the rest
           (ReadQueryStoreSplitAsync). A store with no rollup reads its whole window raw, which reaches the compressed raw chunks, and keeps the one statement. */
        var (rows, pairs) = qsRoute.UseRollup
            ? await ReadQueryStoreSplitAsync(
                postgres, await BuildQueryStoreTailStatementAsync(postgres, cancellationToken), BuildQueryStoreRestSql(qsMid is not null), hash, qsStart, windowEnd,
                qsRoute.RawStartUtc, limit, cancellationToken, qsMid)
            : await ReadFleetAsync(
                postgres, await BuildQueryStoreStatementAsync(postgres, useRollup: false, mid: false, cancellationToken), QueryStoreSource, hash, qsStart, windowEnd,
                qsStart, limit, cancellationToken);
        return (qsRoute, rows, pairs);
    }

    /// <summary>
    /// #10415: the raw tail statement the call runs on a store with the rollup (<see cref="BuildQueryStoreTailSql"/>), per server or in its one-filter shape
    /// as <see cref="BuildQueryStoreStatementAsync"/> chooses.
    /// </summary>
    internal static async Task<string> BuildQueryStoreTailStatementAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken) =>
        BuildQueryStoreTailSql(await QueryStoreHashIndexIsReadyAsync(postgres, cancellationToken));

    /// <summary>
    /// #9223: the Query Store statement as one statement: the daily-mid one when <paramref name="mid"/>, else the one-relation one, with the raw tail read per
    /// server through <see cref="PgTableTuning.QueryStoreServerHashIndexName"/> when the service's tuning pass has built it, and in its one-filter shape when not.
    /// The call runs it on a store with no rollup. With the rollup it runs the same read as two statements (<see cref="ReadQueryStoreSplitAsync"/>).
    /// </summary>
    internal static async Task<string> BuildQueryStoreStatementAsync(NpgsqlDataSource postgres, bool useRollup, bool mid, CancellationToken cancellationToken)
    {
        var byServerIndex = await QueryStoreHashIndexIsReadyAsync(postgres, cancellationToken);
        return mid ? BuildQueryStoreMidSql(byServerIndex) : BuildQueryStoreSql(useRollup, byServerIndex);
    }

    /// <summary>
    /// #9223: whether <see cref="PgTableTuning.QueryStoreServerHashIndexName"/> exists on <c>collect.query_store_stats</c> and is valid. The service builds it at a
    /// start (the large indexes share one build time budget per start, so a store whose builds use it up gets this one at a later start), and an interrupted build can leave an invalid
    /// one; until it is valid the tail keeps its one-filter shape, which is correct and only slower. One catalog row, read per call, so a build that finishes
    /// while the service runs is used by the next call.
    /// </summary>
    internal static async Task<bool> QueryStoreHashIndexIsReadyAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(
            "SELECT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_index i ON i.indexrelid = c.oid "
            + "WHERE n.nspname = 'collect' AND c.relname = $1 AND i.indisvalid)");
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddText(command, PgTableTuning.QueryStoreServerHashIndexName);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async Task<(List<FleetRow> Rows, int Pairs)> ReadFleetAsync(
        NpgsqlDataSource postgres, string sql, string source, string hash, DateTime start, DateTime windowEnd, DateTime rawFrom, int limit,
        CancellationToken cancellationToken, DailyMidPlan? mid = null, DateTime? hoursFrom = null)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        BindFleetParameters(command, hash, start, windowEnd, rawFrom, limit, mid, hoursFrom);
        return await ReadFleetRowsAsync(command, source, cancellationToken);
    }

    /// <summary>Test-only: when set, runs on the Query Store read's connection and transaction right before each of its two statements, with
    /// <see cref="QueryStoreTailStage"/> or <see cref="QueryStoreRestStage"/>, so a test can read the session's planner settings each statement runs
    /// under. Never set by product code.</summary>
    internal static readonly AsyncLocal<Func<NpgsqlConnection, NpgsqlTransaction, string, CancellationToken, Task>?> TestOnlyBeforeQueryStoreStatement = new();

    internal const string QueryStoreTailStage = "tail";

    internal const string QueryStoreRestStage = "rest";

    /// <summary>#10415: the planner settings the raw tail statement runs under, inside <see cref="QueryStoreTailSavepoint"/>.</summary>
    private const string QueryStoreTailPlannerSql = "SET LOCAL enable_indexscan = off; SET LOCAL enable_indexonlyscan = off";

    private const string QueryStoreTailSavepoint = "query_store_tail";

    /// <summary>
    /// #10415: the Query Store read on a store with the rollup, as two statements in one read-only repeatable-read transaction, so both read one snapshot
    /// as the single statement does. The raw tail (<paramref name="tailSql"/>, <see cref="BuildQueryStoreTailSql"/>) runs first, and the rest
    /// (<paramref name="restSql"/>, <see cref="BuildQueryStoreRestSql"/>) takes its rows as array parameters. Same rows as the one statement.
    /// <para>The tail is every raw row of one hash past the rollup's boundary, on every server, scattered over the newest raw chunks' heap. Read through
    /// its index one row at a time, each heap page is one synchronous read (about one page a row on a busy store). With index scans off the planner reads
    /// the same index into a bitmap and then the heap in block order, and PostgreSQL 18 reads those pages ahead. The rest keeps the planner's own choice:
    /// its rollup arms read covering indexes that a bitmap scan would make slower. So the tail's settings are SET LOCAL inside a savepoint, and the rollback
    /// to that savepoint restores the session's own values before the rest runs.</para>
    /// </summary>
    internal static async Task<(List<FleetRow> Rows, int Pairs)> ReadQueryStoreSplitAsync(
        NpgsqlDataSource postgres, string tailSql, string restSql, string hash, DateTime start, DateTime windowEnd, DateTime rawFrom, int limit,
        CancellationToken cancellationToken, DailyMidPlan? mid = null)
    {
        var readClock = Stopwatch.StartNew();
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        await using (var readOnly = new NpgsqlCommand(DarlingDataReader.SetTransactionReadOnlySql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
        {
            await readOnly.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.SaveAsync(QueryStoreTailSavepoint, cancellationToken);
        await using (var planner = new NpgsqlCommand(QueryStoreTailPlannerSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
        {
            await planner.ExecuteNonQueryAsync(cancellationToken);
        }

        if (TestOnlyBeforeQueryStoreStatement.Value is { } beforeTail)
        {
            await beforeTail(connection, transaction, QueryStoreTailStage, cancellationToken);
        }

        var serverIds = new List<int>();
        var databases = new List<string?>();
        var executions = new List<double?>();
        var cpuUs = new List<double?>();
        var elapsedUs = new List<double?>();
        var firstHours = new List<DateTime?>();
        var lastHours = new List<DateTime?>();
        await using (var tail = new NpgsqlCommand(tailSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
        {
            BindQueryStoreTailParameters(tail, hash, start, windowEnd, rawFrom, DarlingServerResolver.WebAllowedServerIds);
            await using var reader = await tail.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                serverIds.Add(reader.GetInt32(0));
                databases.Add(reader.IsDBNull(1) ? null : reader.GetString(1));
                executions.Add(reader.IsDBNull(2) ? null : reader.GetDouble(2));
                cpuUs.Add(reader.IsDBNull(3) ? null : reader.GetDouble(3));
                elapsedUs.Add(reader.IsDBNull(4) ? null : reader.GetDouble(4));
                firstHours.Add(reader.IsDBNull(5) ? null : reader.GetDateTime(5));
                lastHours.Add(reader.IsDBNull(6) ? null : reader.GetDateTime(6));
            }
        }

        await transaction.RollbackAsync(QueryStoreTailSavepoint, cancellationToken);
        if (TestOnlyBeforeQueryStoreStatement.Value is { } beforeRest)
        {
            await beforeRest(connection, transaction, QueryStoreRestStage, cancellationToken);
        }

        (List<FleetRow> Rows, int Pairs) result;
        await using (var rest = new NpgsqlCommand(restSql, connection) { Transaction = transaction, CommandTimeout = RestCommandTimeoutSeconds(readClock.Elapsed) })
        {
            BindFleetParameters(rest, hash, start, windowEnd, rawFrom, limit, mid, hoursFrom: null);
            rest.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, Value = serverIds.ToArray() });
            rest.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = databases.ToArray() });
            rest.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Double, Value = executions.ToArray() });
            rest.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Double, Value = cpuUs.ToArray() });
            rest.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Double, Value = elapsedUs.ToArray() });
            rest.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Timestamp, Value = firstHours.ToArray() });
            rest.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Timestamp, Value = lastHours.ToArray() });
            result = await ReadFleetRowsAsync(rest, QueryStoreSource, cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return result;
    }

    /// <summary>Binds $1 to $6 of every fleet statement, then $7 and $8 of the daily-mid one or $7 of the raw-tier one.</summary>
    private static void BindFleetParameters(
        NpgsqlCommand command, string hash, DateTime start, DateTime windowEnd, DateTime rawFrom, int limit, DailyMidPlan? mid, DateTime? hoursFrom)
    {
        DarlingMcpReadParameters.AddText(command, hash);
        DarlingMcpReadParameters.AddTimestamp(command, start);
        DarlingMcpReadParameters.AddTimestamp(command, windowEnd);
        DarlingMcpReadParameters.AddTimestamp(command, rawFrom);
        DarlingMcpReadParameters.AddInt(command, limit);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, (object?)DarlingServerResolver.WebAllowedServerIds?.ToArray() ?? DBNull.Value);
        if (mid is not null)
        {
            DarlingMcpReadParameters.AddTimestamp(command, mid.DStart);
            DarlingMcpReadParameters.AddTimestamp(command, mid.DEnd);
        }
        else if (hoursFrom is DateTime firstHour)
        {
            DarlingMcpReadParameters.AddTimestamp(command, firstHour);
        }
    }

    private static async Task<(List<FleetRow> Rows, int Pairs)> ReadFleetRowsAsync(NpgsqlCommand command, string source, CancellationToken cancellationToken)
    {
        var rows = new List<FleetRow>();
        var pairs = 0;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new FleetRow(reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? "" : reader.GetString(2), source,
                reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5),
                DateTime.SpecifyKind(reader.GetDateTime(6), DateTimeKind.Utc), DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc)));
            pairs = (int)reader.GetInt64(8);
        }

        return (rows, pairs);
    }

    /// <summary>
    /// Waits on both source reads. When one read is cancelled (the caller cancelled, or the deadline cut the call) and the
    /// other faulted, <see cref="Task.WhenAll(Task[])"/> surfaces the fault; this surfaces the cancellation instead, so a
    /// cut call reaches the caller as a cancellation and not as a tool error.
    /// </summary>
    internal static async Task AwaitBothReadsAsync(Task planRead, Task qsRead)
    {
        try
        {
            await Task.WhenAll(planRead, qsRead);
        }
        catch (Exception) when (planRead.IsCanceled || qsRead.IsCanceled)
        {
            await (planRead.IsCanceled ? planRead : qsRead);
        }
    }

    /// <summary>The limit's note: how many of the pairs the reply lists. The budget hook restates it for the rows it keeps, so the note never names a count the reply does not list.</summary>
    private static string LimitCutNote(int limit, int shown, int pairs) =>
        $"limit {limit} cut the list: {shown} of {pairs} server, database and source rows are shown, the heaviest by CPU. Raise limit (most {MaxLimit}) to see more.";

    /// <summary>#8942: said beside the engine status, and beside <c>empty</c> on a mixed store: PostgreSQL statements are not in this read, and get_pg_top_queries is where they are.</summary>
    internal const string FleetSqlServerOnlySentence =
        "A query_hash is a SQL Server statement, so a PostgreSQL statement is not in this answer. A PostgreSQL statement is read by its statement_fingerprint, a lowercase UUID, which get_pg_top_queries shows on each row.";

    /// <summary>The source word of a PostgreSQL arm entry: the table the rollup sums.</summary>
    internal const string PgStatementSource = "pg_statement_stats";

    /// <summary>
    /// The PostgreSQL arm (#12050): one fingerprint on every server and database, same entry shape as the SQL Server arm. PostgreSQL keeps one
    /// total execution time, so cpu_ms and elapsed_ms carry the same figure. Statements with no fingerprint never rank: they are totalled in
    /// <c>withheld</c>.
    /// </summary>
    private static async Task<string> GetPgFingerprintSummaryAsync(
        NpgsqlDataSource postgres, string fingerprint, int hoursBack, DateTime start, DateTime windowEnd, int limit, int? responseByteBudget,
        CancellationToken cancellationToken)
    {
        var read = await DarlingPgFingerprintFleetReader.ReadAsync(postgres, fingerprint, start, windowEnd, cancellationToken);
        var all = read.Rows;
        var withheld = new
        {
            execution_count = read.WithheldCalls,
            total_exec_time_ms = read.WithheldTotalExecTimeMs,
            note = "Statements with no fingerprint. The sensitive filter withholds the text of some, and the hourly text fetch has not stored the text of others yet, so a later read can have them. "
                 + "Some stay without a fingerprint for good: rows from before the fingerprint existed whose statement left pg_stat_statements before its first text fetch, "
                 + $"hours the rollup built more than {PgStatementFingerprintHourlyBuilder.RebuildHours} hours before their text arrived, and statements past the text fetch limit. They are in no entry.",
        };

        if (all.Count == 0)
        {
            var window = $"in the {hoursBack} hours ending {windowEnd:yyyy-MM-ddTHH:mm:ssZ}";
            var unbuiltSentence = read.UnbuiltServers > 0
                ? $" {read.UnbuiltServers} server(s) have not built the hourly rollup for the whole window yet: their hours older than the last {PgStatementFingerprintHourly.FleetTailHours} hours are left out until the first fill reaches them."
                : string.Empty;
            if (read.RollupFirstHour is null)
            {
                /* #12050: no hour is built on any server, so nothing was read from the rollup and the history it holds is missing: not a true negative. */
                return McpHelpers.Status(
                    "unavailable",
                    $"statement_fingerprint '{fingerprint}' was not found {window}, but the hourly rollup has built no hour yet, so the answer rests on the raw rows alone, and a statement older than their retention is not covered. Ask again once the rollup has built its first hour." + unbuiltSentence
                    + $" {read.WithheldCalls} execution(s) in the window have no fingerprint. Confirm the fingerprint with get_pg_top_queries.");
            }

            return McpHelpers.Status(
                "empty",
                $"statement_fingerprint '{fingerprint}' has no PostgreSQL history on any monitored server {window}. "
                + $"The hourly rollup starts at {read.RollupFirstHour:yyyy-MM-ddTHH:mm:ssZ}." + unbuiltSentence
                + $" {read.WithheldCalls} execution(s) in the window have no fingerprint. Confirm the fingerprint with get_pg_top_queries.");
        }

        var rows = all.Take(limit).ToList();
        var pairs = all.Count;
        /* The signal is taken over EVERY entry, not the ones the limit lists, so a cut cannot move the median. The entries are in the reader's
           order, so rows[i] is all[i]. */
        var signal = PgFingerprintSignal.Evaluate(all.Select(r => (r.Calls, r.TotalExecTimeMs)).ToList());
        var payload = JsonSerializer.SerializeToNode(new
        {
            statement_fingerprint = fingerprint,
            hours_back = hoursBack,
            as_of = windowEnd.ToString("o", CultureInfo.InvariantCulture),
            requested_start = start.ToString("o", CultureInfo.InvariantCulture),
            /* The rollup keeps whole hours, so the first partial hour is read whole. */
            window_start = McpHelpers.FormatUtcInstant(new DateTime(start.Year, start.Month, start.Day, start.Hour, 0, 0, DateTimeKind.Utc)),
            rollup_first_hour = McpHelpers.FormatUtcInstant(read.RollupFirstHour),
            /* #12050: servers whose rollup does not cover the whole window (the first fill builds newest hours first and is still on its way back). The read takes their built hours and
               the last few hours from the raw rows, and leaves the older hours out, so their entries can be low until the fill reaches the window start. */
            servers_rollup_not_built = read.UnbuiltServers,
            source = "hourly",
            sources = new[] { PgStatementSource },
            server_count = all.Select(r => r.ServerName).Distinct(StringComparer.Ordinal).Count(),
            database_count = pairs,
            server_database_pairs = pairs,
            servers_returned = rows.Select(r => r.ServerName).Distinct(StringComparer.Ordinal).Count(),
            rows_returned = rows.Count,
            limit,
            truncated = pairs > rows.Count,
            ordering = "cpu_ms descending",
            note = pairs > rows.Count ? LimitCutNote(limit, rows.Count, pairs) : null,
            withheld,
            /* #12050: the bars behind slower_than_median_x, so a caller reads a null as "not flagged" and not as "not compared". */
            slower_database_signal = new
            {
                min_calls = PgFingerprintSignal.MinCalls,
                min_ratio = PgFingerprintSignal.MinRatio,
                compared_entries = signal.ComparedEntries,
                median_mean_exec_time_ms = signal.MedianMeanMs is double median ? Math.Round(median, 3) : (double?)null,
                flagged_entries = signal.SlowerThanMedianX.Count(x => x is not null),
                note = $"slower_than_median_x is set on an entry whose mean_exec_time_ms is at least {PgFingerprintSignal.MinRatio:0.#} times the median mean over the entries that ran the statement at least "
                     + $"{PgFingerprintSignal.MinCalls} times in the window, and only when it ran that often itself. It points at stale statistics, a missing index or bloat in that one database.",
            },
            servers = rows.Select((r, i) => new
            {
                server_name = r.ServerName,
                display_name = r.DisplayName,
                database_name = r.DatabaseName,
                source = PgStatementSource,
                execution_count = r.Calls,
                cpu_ms = r.TotalExecTimeMs,
                elapsed_ms = r.TotalExecTimeMs,
                avg_cpu_ms = Math.Round(r.Calls > 0 ? (double)r.TotalExecTimeMs / r.Calls : 0, 2),
                avg_elapsed_ms = Math.Round(r.Calls > 0 ? (double)r.TotalExecTimeMs / r.Calls : 0, 2),
                /* #12050: the mean the signal compares, at 3 decimals (the 2 decimal averages above round a sub-10-microsecond statement to 0). */
                mean_exec_time_ms = Math.Round(r.Calls > 0 ? (double)r.TotalExecTimeMs / r.Calls : 0, 3),
                slower_than_median_x = signal.SlowerThanMedianX[i],
                first_hour = McpHelpers.FormatUtcInstant(DateTime.SpecifyKind(r.FirstHour, DateTimeKind.Utc)),
                last_hour = McpHelpers.FormatUtcInstant(DateTime.SpecifyKind(r.LastHour, DateTimeKind.Utc)),
            }),
        }, McpHelpers.JsonOptions)!.AsObject();

        return responseByteBudget is int byteBudget
            ? McpResponseBudget.CapArray(
                payload, "servers", "heaviest by execution time first", "server and database entries",
                _ => "Narrow hours_back to list only the servers that ran the statement in a shorter window.", byteBudget,
                "budget_truncated", "budget_note",
                (node, kept) =>
                {
                    node["rows_returned"] = kept;
                    if (node["note"] is not null)
                    {
                        node["note"] = LimitCutNote(limit, kept, pairs);
                    }

                    node["servers_returned"] = rows.Take(kept).Select(r => r.ServerName).Distinct(StringComparer.Ordinal).Count();
                })
            : payload.ToJsonString(McpHelpers.JsonOptions);
    }

    [FrontDoorClass(FrontDoorToolClass.FanOut)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_query_fleet_summary"), Description("Where one statement runs and what it costs on every monitored server, in one read: one entry per server, database and source (plan_cache or query_store) for a query_hash, ranked by CPU. Use it instead of calling get_query_trend or get_top_queries_by_cpu once per server. There is no server_name: it reads the whole fleet. A UUID-shaped PostgreSQL statement_fingerprint reads PostgreSQL instead. <<GUIDE>> Where one statement runs and what it costs on every monitored server, in one read: one entry per server, database and source (plan_cache or query_store) for a query_hash, ranked by CPU. Use it instead of calling get_query_trend or get_top_queries_by_cpu once per server. There is no server_name: it reads the whole fleet. A UUID-shaped PostgreSQL statement_fingerprint reads PostgreSQL instead. Give a query_hash (from get_top_queries_by_cpu, get_query_store_top or a plan). Each entry has source, execution_count, cpu_ms, elapsed_ms, avg_cpu_ms, avg_elapsed_ms and the first and last hour the statement was seen. hours_back reaches 2160 (90 days), default 168; a 42-target store answered in 4.3 s (7 days), 5.8 s (28 days) and 9.0 s (90 days) with a cold cache. Reads the plan cache's hourly rollup at every window age, with raw rows only where the rollup cannot answer: the newest hours it has not built yet and, on a window that starts inside the raw tier, the part of a first hour after a start that is not on the hour, so no hour is counted twice and none is left out. Inside the rollup's hours a server and database pair seen only as restart rows (a first sighting or a counter reset, which carry no executions) is not listed, and rows reach the rollup on its hourly refresh, so a late row can trail by up to the refresh interval. A store with no hourly rollup reads the raw rows. It also reads Query Store (the corrected hourly rollup plus the raw tail) for up to 7 days: each row has a source of plan_cache or query_store, and a longer window answers the plan cache in full and says the Query Store part was cut to 7 days. limit defaults to 50 and reaches 200: server_database_pairs counts every server, database and source entry in the window (a server and database present in both sources counts once per source), and truncated is true when limit cut entries. The answer is held to the 32,768-byte response budget: when entries were left off the end (the lightest by CPU), budget_truncated is true, budget_note says how many fit, and rows_returned and servers_returned count what is listed. A statement that ran nowhere in the window answers status empty. PostgreSQL arm: pass a statement_fingerprint (a lowercase UUID, the first 16 bytes of the sha256 of the statement text with comments removed and whitespace collapsed, not stable across PostgreSQL major versions) in query_hash and the entries are one per server and database, keyed by the fingerprint, so the same statement in every database and on every server groups into one answer even though its queryid differs. It reads the hourly rollup of pg_statement_stats by fingerprint and the raw rows of the hours it has not built, in whole hours from the hour that holds the start. Entries carry source pg_statement_stats, execution_count, cpu_ms and elapsed_ms (both the total execution time, PostgreSQL has no CPU time), the averages, mean_exec_time_ms, slower_than_median_x and the first and last hour, and the answer adds server_count and database_count. slower_than_median_x is set on an entry whose mean execution time is at least 2 times the median mean of the fingerprint's entries, when it and every entry in that median ran the statement at least 50 times in the window, so a database that runs the same statement many times slower than its siblings (stale statistics, a missing index, bloat) stands out: null means not flagged, and slower_database_signal holds the bars, the median and how many entries it covers. Statements with no fingerprint (the sensitive filter withholds their text, or the hourly text fetch has not stored it yet) are not entries: withheld totals their execution_count and execution time in the window.")]
    public static Task<string> GetQueryFleetSummary(
        NpgsqlDataSource postgres,
        [Description("The query_hash value from get_top_queries_by_cpu, get_query_store_top or a plan.")] string query_hash,
        [Description("Hours of history. Default 168.")] int hours_back = DefaultHoursBack,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Maximum server and database rows, ranked by CPU. Default 50, most 200.")] int limit = DefaultLimit,
        CancellationToken cancellationToken = default) =>
        GetQueryFleetSummary(postgres, query_hash, hours_back, as_of, limit, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>
    /// get_query_fleet_summary under an explicit <paramref name="responseByteBudget"/> (#8812): the MCP tool passes the shared 32 KB budget
    /// and answers cut to it with <c>budget_truncated</c> and <c>budget_note</c>, entry count and server count following the cut. The web
    /// viewer's <c>/api/read</c> mirror passes none and keeps every entry <c>limit</c> allows.
    /// </summary>
    internal static async Task<string> GetQueryFleetSummary(
        NpgsqlDataSource postgres, string query_hash, int hours_back, string? as_of, int limit, int? responseByteBudget,
        CancellationToken cancellationToken = default)
    {
        var hash = (query_hash ?? string.Empty).Trim();
        if (hash.Length == 0)
        {
            return McpHelpers.Refusal("query_hash", "query_hash is required: the hash of the statement to look for.");
        }

        if (limit < 1 || limit > MaxLimit)
        {
            return McpHelpers.Refusal("limit", $"Invalid limit value '{limit}'. Must be 1-{MaxLimit}.");
        }

        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_query_fleet_summary"), out var windowEnd);
        if (validation != null) return validation;

        /* Observe the token before the first store call, as the other converted reads do (WebReadCancellationPinTests). */
        cancellationToken.ThrowIfCancellationRequested();

        try
        {
            var start = windowEnd.AddHours(-hours_back);

            /* #12050: a UUID-shaped fingerprint is a PostgreSQL statement (a SQL Server query_hash is 0x and 16 digits), so it takes the
               PostgreSQL arm. a UUID is written in lowercase, so an upper-case paste is the same fingerprint. */
            var fingerprint = hash.ToLowerInvariant();
            if (DarlingPgFingerprintFleetReader.IsFingerprint(fingerprint))
            {
                return await GetPgFingerprintSummaryAsync(postgres, fingerprint, hours_back, start, windowEnd, limit, responseByteBudget, cancellationToken);
            }

            var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken);

            /* The tier decision get_query_trend makes, over the same legacy pair. */
            var tier = DarlingTrendReader.ResolveTierAtWallClock(
                start, rollups.QueryGrainHourly,
                coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView));

            /* #8570: the two sources share nothing but the window, so they run together, each its own commands on its own pooled
               connections, and the call waits on the slower of the two rather than their sum. Both are awaited before either is used, so a
               failed read never leaves the other running past the call. */
            var qsHours = hours_back > QueryStoreMaxHours ? QueryStoreMaxHours : hours_back;
            var qsStart = windowEnd.AddHours(-qsHours);
            var planRead = ReadPlanCacheSourceAsync(postgres, coverage, tier, rollups.QueryGrainHourly, hash, start, windowEnd, limit, cancellationToken);
            var qsRead = ReadQueryStoreSourceAsync(postgres, coverage, hash, qsStart, windowEnd, limit, cancellationToken);
            await AwaitBothReadsAsync(planRead, qsRead);
            var (planRows, planPairs, planReadHourly) = await planRead;
            var (qsRoute, qsRows, qsPairs) = await qsRead;
            var qsCut = hours_back > QueryStoreMaxHours;
            var qsUnservedBefore = QueryStoreTrendRouting.UnservedBefore(qsRoute, qsStart);

            var rows = planRows.Concat(qsRows).OrderByDescending(r => r.CpuUs).ThenBy(r => r.Server, StringComparer.Ordinal)
                .ThenBy(r => r.Database, StringComparer.Ordinal).ThenBy(r => r.Source, StringComparer.Ordinal).Take(limit).ToList();
            var pairs = planPairs + qsPairs;

            /* The tier the plan-cache source read: hourly when the rollup served any hour of the window, with its raw edges. */
            var sourceWord = planReadHourly ? "hourly" : "raw";
            var qsCutNote = qsCut
                ? $"The Query Store source was cut to {QueryStoreMaxHours} hours (7 days), not the {hours_back} asked for. The plan-cache source covers the whole window."
                : null;

            /* #10320: a Query Store window reaching below the floor of a rollup the service is refilling from raw says so, beside unserved_before. */
            var qsRebuildNote = qsUnservedBefore is DateTime qsFloor
                && await TimescaleSupport.RebuiltRollupRefillPendingAsync(postgres, TimescaleSupport.QueryStoreStatsCorrectedHourlyView, cancellationToken)
                ? TimescaleSupport.RebuiltRollupRefillNote(qsFloor)
                : null;
            var qsNote = qsCutNote is null ? qsRebuildNote : qsRebuildNote is null ? qsCutNote : qsCutNote + " " + qsRebuildNote;
            if (rows.Count == 0)
            {
                /* #8942: both sources read SQL Server tables. On a store with no SQL Server target the true negative would be false (a PostgreSQL
                   statement is not in them at all), so the answer is the engine status the other gated reads use, and it does not send the caller to a
                   SQL Server read. A mixed store keeps the true negative and says what it cannot see. */
                if (await DarlingEngineCapability.FleetNotCollectedMessageAsync(postgres, "query_stats", cancellationToken) is { } engineGap)
                {
                    return McpHelpers.Status("not_collected", $"{engineGap} {FleetSqlServerOnlySentence}");
                }

                var postgresNote = await DarlingEngineCapability.AnyPostgresTargetAsync(postgres, cancellationToken) ? " " + FleetSqlServerOnlySentence : "";
                return McpHelpers.Status(
                    "empty",
                    $"query_hash '{hash}' has no plan-cache or Query Store history on any monitored server in the {hours_back} hours ending {windowEnd:yyyy-MM-ddTHH:mm:ssZ} " +
                    $"(the plan-cache {sourceWord} tier was read; Query Store was read for {qsHours} hours). " +
                    "Confirm the hash with get_top_queries_by_cpu before concluding the statement did not run." + postgresNote + (qsNote is null ? "" : " " + qsNote));
            }

            var payload = JsonSerializer.SerializeToNode(new
            {
                query_hash = hash,
                hours_back,
                as_of = windowEnd.ToString("o", CultureInfo.InvariantCulture),
                /* The asked-for start, not the first row served: this read sends no window notice (tracked in #7010), so it must not claim coverage with an effective_start. */
                requested_start = start.ToString("o", CultureInfo.InvariantCulture),
                source = sourceWord,
                sources = new[] { PlanCacheSource, QueryStoreSource },
                query_store = new
                {
                    hours_read = qsHours,
                    cut_to_7_days = qsCut,
                    note = qsNote,
                    unserved_before = McpHelpers.FormatUtcInstant(qsUnservedBefore),
                    rows = qsRows.Count,
                },
                server_database_pairs = pairs,
                servers_returned = rows.Select(r => r.Server).Distinct(StringComparer.Ordinal).Count(),
                rows_returned = rows.Count,
                limit,
                truncated = pairs > rows.Count,
                ordering = "cpu_ms descending",
                note = pairs > rows.Count ? LimitCutNote(limit, rows.Count, pairs) : null,
                servers = rows.Select(r => new
                {
                    server_name = r.Server,
                    display_name = r.Display,
                    database_name = r.Database,
                    source = r.Source,
                    execution_count = r.Executions,
                    cpu_ms = Math.Round(r.CpuUs / 1000.0, 2),
                    elapsed_ms = Math.Round(r.ElapsedUs / 1000.0, 2),
                    avg_cpu_ms = Math.Round(r.Executions > 0 ? r.CpuUs / 1000.0 / r.Executions : 0, 2),
                    avg_elapsed_ms = Math.Round(r.Executions > 0 ? r.ElapsedUs / 1000.0 / r.Executions : 0, 2),
                    first_hour = McpHelpers.FormatUtcInstant(r.First),
                    last_hour = McpHelpers.FormatUtcInstant(r.Last),
                }),
            }, McpHelpers.JsonOptions)!.AsObject();

            /* #8812: an answer over the response budget ends at the last whole entry that fits it, heaviest CPU first, and says so
               under its own keys: truncated and note stay the limit's cut. The counts follow the entries listed. */
            return responseByteBudget is int byteBudget
                ? McpResponseBudget.CapArray(
                    payload, "servers", "heaviest by CPU first", "server and database entries",
                    _ => "Narrow hours_back to list only the servers that ran the statement in a shorter window.", byteBudget,
                    "budget_truncated", "budget_note",
                    (node, kept) =>
                    {
                        node["rows_returned"] = kept;
                        /* The limit's note counts the rows shown, so a budget cut under the limit restates it for the rows kept. */
                        if (node["note"] is not null)
                        {
                            node["note"] = LimitCutNote(limit, kept, pairs);
                        }
                        node["servers_returned"] = rows.Take(kept).Select(r => r.Server).Distinct(StringComparer.Ordinal).Count();
                    })
                : payload.ToJsonString(McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_fleet_summary", ex);
        }
    }
}
