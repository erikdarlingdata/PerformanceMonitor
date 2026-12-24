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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The fleet Query Store tag roll-up route (#6800): built hours from <c>collect.query_store_hash_hourly</c>, the rest
/// from <c>collect.query_store_interval_wide</c>. It matches <see cref="QueryTagRollupSql.QueryStoreSql"/> except for
/// a <c>first_execution_time</c> more than 12 hours past the window end (#5523, #6847), which hash tables keep.
/// <para>A table hour is a whole built hour with <c>hash_built_seq</c> equal to <c>late_seq</c>. Valid whole UTC days
/// (<see cref="QueryStoreHashDaily.ValidDaysSql"/>) are taken first. Each server's read starts on the hour
/// (<see cref="HourlyWindowEdges.StartNote"/>). This class only decides which source answers each instant.</para>
/// </summary>
public static class QueryTagRollupHashRoute
{
    /// <summary>How the section's source is named when the route read without a day: both tables.</summary>
    public const string RoutedSourceName = "collect.query_store_hash_hourly + collect.query_store_interval_wide";

    /// <summary>How the section's source is named when the route also read whole days from the day table.</summary>
    public const string RoutedSourceNameWithDays = "collect.query_store_hash_daily + " + RoutedSourceName;

    /// <summary>The table's existence, read on the same snapshot as the gate. A store below 221, or a Viewer on an older store, has none and reads today's statement.</summary>
    internal const string ProbeSql = "SELECT to_regclass('collect.query_store_hash_hourly') IS NOT NULL";

    /// <summary>
    /// Window validity facts: a NULL <c>server_id</c> row is a built hour, a server row is a pair not valid for the
    /// table. $1 first hour, $2 exclusive end, $3 allowed server ids. <c>late_write</c> and <c>failing</c> (#6865) mark
    /// stale rollup rows and recorded stamp failures. <c>blocked</c> marks an hour an open writer defers, so the read
    /// must not wait. Writers the reading role cannot see do not count (#6945).
    /// </summary>
    internal const string LedgerSql = @"
WITH cutoff AS
(
    " + QueryStoreComposeStamp.ReaderWriterCutoffSql + @"
)
SELECT h.hour, NULL::integer AS server_id, false AS late_write, false AS failing,
       (h.hour" + QueryStoreComposeStamp.BlockedByWriterTail + @") AS blocked
FROM collect.query_store_compose_stamp_hours AS h
CROSS JOIN cutoff
WHERE h.hour >= $1
AND   h.hour < $2
UNION ALL
SELECT b.hour, b.server_id, b.built_seq IS DISTINCT FROM b.late_seq AS late_write, false AS failing, false AS blocked
FROM collect.query_store_compose_stamp_built AS b
WHERE b.hour >= $1
AND   b.hour < $2
AND   b.server_id = ANY($3)
AND   b.hash_built_seq IS DISTINCT FROM b.late_seq
UNION ALL
SELECT f.hour, NULL::integer AS server_id, false AS late_write, true AS failing, false AS blocked
FROM collect.query_store_compose_stamp_failures AS f
WHERE f.hour >= $1
AND   f.hour < $2";

    /// <summary>Which source answers what: the (day, server) pairs read from the day table, the (hour, server) pairs read from the hourly table and the (server, from, to) ranges read from the wide table, each range <c>[from, to)</c> with the statement's window-end bound applied on top.
    /// <paramref name="Starts"/> is each server's snapped start (the first instant it reads) and <paramref name="RequestedStart"/> the latest read start before snapping, the start the section's note names.</summary>
    public sealed record Plan(
        List<(DateTime Hour, int ServerId)> TablePairs,
        List<(int ServerId, DateTime From, DateTime To)> WideRanges,
        Dictionary<int, DateTime> Starts,
        DateTime RequestedStart,
        List<(DateTime Day, int ServerId)> DayPairs,
        int BacklogHoursWaiting = 0,
        int BacklogHoursLeftOut = 0,
        bool ExactStarts = false)
    {
        /// <summary>Whether any whole day is read from the day table (the section's source and tier then say so).</summary>
        public bool UsesDays => DayPairs.Count > 0;

        /// <summary>
        /// Whether the plan reads any hour or day from the hash tables. False when the route answers only because backlog hours waiting for the builder
        /// were left out (#6865): the wide table's tail served it alone, so the section must not name the hash tables as a source.
        /// </summary>
        public bool ReadsHashTables => TablePairs.Count > 0 || DayPairs.Count > 0;

        /// <summary>The section's start-edge note: null when no server's start moved.</summary>
        /// <summary>#11774: null for a one-server read (<paramref name="ExactStarts"/>), which keeps its true start and drops nothing.</summary>
        public string? EdgesNote => ExactStarts ? null : HourlyWindowEdges.StartNote(RequestedStart, CeilHour(RequestedStart));
    }

    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);

    private static DateTime FloorHour(DateTime value) => new(value.Ticks - (value.Ticks % Hour.Ticks), DateTimeKind.Unspecified);

    internal static DateTime CeilHour(DateTime value) => value.Ticks % Hour.Ticks == 0 ? FloorHour(value) : FloorHour(value).Add(Hour);

    private static DateTime FloorDay(DateTime value) => new(value.Ticks - (value.Ticks % TimeSpan.TicksPerDay), DateTimeKind.Unspecified);

    private static DateTime CeilDay(DateTime value) => value.Ticks % TimeSpan.TicksPerDay == 0 ? FloorDay(value) : FloorDay(value).AddDays(1);

    /// <summary>
    /// Splits each server's <c>[snapped start, window end]</c> into table hours and wide ranges. Pure. Each instant is in
    /// exactly one source, and the last wide range runs through the window end's hour. <paramref name="validDays"/> are
    /// taken first, and their hours are in neither list.
    /// <para>#11774: with <paramref name="exactStarts"/> (one server) the partial first hour is a wide range too.</para>
    /// </summary>
    public static Plan Split(
        IReadOnlyDictionary<int, DateTime> readStarts, DateTime windowEnd, ISet<DateTime> builtHours, ISet<(DateTime Hour, int ServerId)> stalePairs,
        ISet<(DateTime Day, int ServerId)>? validDays = null, bool exactStarts = false)
    {
        var dayPairs = new List<(DateTime Day, int ServerId)>();
        var tablePairs = new List<(DateTime Hour, int ServerId)>();
        var wideRanges = new List<(int ServerId, DateTime From, DateTime To)>();
        var starts = new Dictionary<int, DateTime>();
        var wholeEnd = FloorHour(windowEnd);
        foreach (var (serverId, readStart) in readStarts.OrderBy(r => r.Key))
        {
            var start = CeilHour(readStart);
            starts[serverId] = exactStarts ? readStart : start;
            var firstRange = wideRanges.Count;
            var takenDays = new HashSet<DateTime>();
            if (validDays is { Count: > 0 })
            {
                for (var day = CeilDay(start); day.AddDays(1) <= wholeEnd; day = day.AddDays(1))
                {
                    if (validDays.Contains((day, serverId)))
                    {
                        takenDays.Add(day);
                        dayPairs.Add((day, serverId));
                    }
                }
            }

            DateTime? run = null;
            for (var hour = start; hour < wholeEnd; hour = hour.Add(Hour))
            {
                var inDay = takenDays.Contains(FloorDay(hour));
                if (inDay || (builtHours.Contains(hour) && !stalePairs.Contains((hour, serverId))))
                {
                    if (run is not null && run.Value < hour)
                    {
                        wideRanges.Add((serverId, run.Value, hour));
                    }

                    run = null;
                    if (!inDay)
                    {
                        tablePairs.Add((hour, serverId));
                    }
                }
                else
                {
                    run ??= hour;
                }
            }

            var tail = run ?? (start > wholeEnd ? start : wholeEnd);
            if (tail < wholeEnd.Add(Hour))
            {
                wideRanges.Add((serverId, tail, wholeEnd.Add(Hour)));
            }

            if (exactStarts && readStart < start)
            {
                if (wideRanges.Count > firstRange && wideRanges[firstRange].From == start)
                {
                    wideRanges[firstRange] = (serverId, readStart, wideRanges[firstRange].To);
                }
                else
                {
                    wideRanges.Insert(firstRange, (serverId, readStart, start));
                }
            }
        }

        return new Plan(tablePairs, wideRanges, starts, readStarts.Count == 0 ? windowEnd : DateTime.SpecifyKind(readStarts.Values.Max(), DateTimeKind.Unspecified), dayPairs, ExactStarts: exactStarts);
    }

    /// <summary>
    /// #6865: moves each start past the newest backlog hour (built, but stale only for the hash table), because reading
    /// one from the wide table is far too expensive. Pure. <c>HoursLeftOut</c> counts from the requested window's first
    /// whole hour, including hours the table's floor cut.
    /// </summary>
    public static (Dictionary<int, DateTime> Starts, int HoursWaiting, int HoursLeftOut) SpanPastBacklog(
        IReadOnlyDictionary<int, DateTime> readStarts, DateTime windowStart, DateTime windowEnd, ISet<DateTime> backlogHours)
    {
        ArgumentNullException.ThrowIfNull(readStarts);
        ArgumentNullException.ThrowIfNull(backlogHours);
        var moved = new Dictionary<int, DateTime>();
        if (readStarts.Count == 0)
        {
            return (moved, 0, 0);
        }

        var wholeEnd = FloorHour(windowEnd);
        var first = CeilHour(readStarts.Values.Min());
        var inSpan = backlogHours.Where(h => h >= first && h < wholeEnd).ToList();
        if (inSpan.Count == 0)
        {
            return (moved, 0, 0);
        }

        var cut = inSpan.Max().Add(Hour);
        foreach (var (serverId, readStart) in readStarts)
        {
            moved[serverId] = CeilHour(readStart) < cut ? cut : readStart;
        }

        /* The count runs to the instant every surface names as the start of the figures: the latest server's snapped start, which is the cut
           unless a server's own start (a server added later) is already past it. */
        var figuresStart = moved.Values.Select(CeilHour).Max();
        return (moved, inSpan.Count, (int)((figuresStart - CeilHour(windowStart)).TotalHours));
    }

    /// <summary>
    /// #6865: the sentence the MCP section, the Viewer and (as a copy in query-tag-usage.js) the web page give when the read leaves out the
    /// first hours of the window. <paramref name="hoursLeftOut"/> counts from the window's first whole hour, and
    /// <paramref name="hoursWaiting"/> is the backlog hours inside it. The text never gives the second as the first.
    /// </summary>
    public static string BacklogNote(string startText, int hoursLeftOut, int hoursWaiting) =>
        $"The figures start at {startText}, which leaves out the first {hoursLeftOut} {(hoursLeftOut == 1 ? "hour" : "hours")} of the window, because "
        + $"{hoursWaiting} {(hoursWaiting == 1 ? "hour" : "hours")} in that part {(hoursWaiting == 1 ? "is" : "are")} still being built into the hourly Query Store table. "
        + "The full window answers once they are built.";

    /// <summary>What the ledgers say about a span: built hours, stale (hour, server) pairs, the hours the backlog cut leaves alone, and valid whole days.</summary>
    private sealed record Validity(
        HashSet<DateTime> Built, HashSet<(DateTime Hour, int ServerId)> Stale, HashSet<DateTime> LateWriteHours, HashSet<DateTime> FailingHours,
        HashSet<DateTime> BlockedHours, HashSet<(DateTime Day, int ServerId)>? ValidDays);

    /// <summary>Reads <see cref="Validity"/> for the hours <c>[first, wholeEnd)</c>, or null on a store without the hash tables.
    /// <paramref name="timeLeft"/> is asked before each later statement, and false also gives null.</summary>
    private static async Task<Validity?> ReadValidityAsync(
        NpgsqlConnection connection, int[] servers, DateTime first, DateTime wholeEnd, int readSeconds, CancellationToken cancellationToken,
        Func<Task<bool>>? timeLeft = null, bool readDays = true)
    {
        await using (var probe = new NpgsqlCommand(ProbeSql, connection) { CommandTimeout = readSeconds })
        {
            if (!(bool)(await probe.ExecuteScalarAsync(cancellationToken))!)
            {
                return null;
            }
        }

        if (timeLeft is not null && !await timeLeft())
        {
            return null;
        }

        var built = new HashSet<DateTime>();
        var stale = new HashSet<(DateTime Hour, int ServerId)>();
        var lateWriteHours = new HashSet<DateTime>();
        var failingHours = new HashSet<DateTime>();
        var blockedHours = new HashSet<DateTime>();
        await using (var ledger = new NpgsqlCommand(LedgerSql, connection) { CommandTimeout = readSeconds })
        {
            ledger.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = first });
            ledger.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = wholeEnd });
            ledger.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = servers });
            await using var reader = await ledger.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var hour = reader.GetDateTime(0);
                if (reader.IsDBNull(1))
                {
                    if (reader.GetBoolean(3))
                    {
                        failingHours.Add(hour);
                    }
                    else
                    {
                        built.Add(hour);
                        if (reader.GetBoolean(4))
                        {
                            blockedHours.Add(hour);
                        }
                    }
                }
                else
                {
                    stale.Add((hour, reader.GetInt32(1)));
                    if (reader.GetBoolean(2))
                    {
                        lateWriteHours.Add(hour);
                    }
                }
            }
        }

        /* A server's valid days are asked for once, over the earliest snapped start. Split keeps, per server, the days inside its own range. */
        HashSet<(DateTime Day, int ServerId)>? validDays = null;
        if (readDays && CeilDay(first).AddDays(1) <= wholeEnd)
        {
            if (timeLeft is not null && !await timeLeft())
            {
                return null;
            }

            var days = await QueryStoreHashDaily.ReadValidDaysAsync(connection, servers, first, wholeEnd, cancellationToken, readSeconds);
            validDays = days.ToHashSet();
        }

        return new Validity(built, stale, lateWriteHours, failingHours, blockedHours, validDays);
    }

    /// <summary>
    /// #13108: which (day, server) and (hour, server) pairs of <c>[start, end)</c> the hash tables hold exactly, by the checks of
    /// <see cref="TryPlanAsync"/>. No backlog cut: the caller has another source for every other hour. Null when there is none, or when
    /// <paramref name="timeLeft"/>, asked between the statements, is false. Without <paramref name="readDays"/> a whole day is its hours.
    /// </summary>
    public static async Task<Plan?> ExactPairsAsync(
        NpgsqlConnection connection, IReadOnlyDictionary<int, DateTime> allowed, DateTime end, int readSeconds, CancellationToken cancellationToken,
        Func<Task<bool>>? timeLeft = null, bool readDays = true)
    {
        ArgumentNullException.ThrowIfNull(allowed);
        if (allowed.Count < 1)
        {
            return null;
        }

        var validity = await ReadValidityAsync(connection, allowed.Keys.ToArray(), CeilHour(allowed.Values.Min()), FloorHour(end), readSeconds, cancellationToken, timeLeft, readDays);
        var plan = validity is null ? null : Split(allowed, end, validity.Built, validity.Stale, validity.ValidDays);
        return plan is { ReadsHashTables: true } ? plan : null;
    }

    /// <summary>
    /// The routed plan, or null for the wide statement. Runs in the read's own transaction, day validity included: a day
    /// rebuild deletes invalid day rows, so another snapshot could return nothing (#6800). Do not move the day read out.
    /// <para>#11774: one server is routed with its true start and no backlog cut.</para>
    /// </summary>
    public static async Task<Plan?> TryPlanAsync(
        NpgsqlConnection connection, IReadOnlyDictionary<int, DateTime> allowed, DateTime windowStart, DateTime windowEnd, int readSeconds, CancellationToken cancellationToken)
    {
        if (allowed.Count < 1)
        {
            return null;
        }

        var validity = await ReadValidityAsync(connection, allowed.Keys.ToArray(), CeilHour(allowed.Values.Min()), FloorHour(windowEnd), readSeconds, cancellationToken);
        if (validity is null)
        {
            return null;
        }

        var (built, stale, lateWriteHours, failingHours, blockedHours, validDays) = validity;

        /* #6865: a built hour whose pairs are stale only for the hash table (and no pair of it is a late write) is backlog: the read starts after the
           newest one instead of reading it from the wide table. An hour the builder will not build soon is not: one with a failure record (in
           back-off, or retried by the normal selection, so it may not build for a day or more) and one an open writer of the wide table would
           defer (the planner drops it before it picks a build, so it never builds and never gets a failure record). A writer whose start this
           role cannot read is not counted (#6945, QueryStoreComposeStamp.ReaderWriterCutoffSql). An hour that stays stale must not pin the cut and take every older hour with it. Such an hour is read
           wide, as before, unless a backlog hour newer than it puts it before the cut. */
        var backlog = stale.Select(p => p.Hour)
            .Where(h => built.Contains(h) && !lateWriteHours.Contains(h) && !failingHours.Contains(h) && !blockedHours.Contains(h))
            .ToHashSet();
        var exact = allowed.Count == 1;
        var (moved, waiting, leftOut) = exact ? (new Dictionary<int, DateTime>(), 0, 0) : SpanPastBacklog(allowed, windowStart, windowEnd, backlog);
        var plan = Split(waiting == 0 ? allowed : moved, windowEnd, built, stale, validDays, exact) with { BacklogHoursWaiting = waiting, BacklogHoursLeftOut = leftOut };
        /* With hours left out the route answers even with no table hour in the span: today's statement would read the whole window wide. */
        return waiting == 0 && plan.TablePairs.Count == 0 && plan.DayPairs.Count == 0 ? null : plan;
    }

    /// <summary>
    /// The hourly arm's input (#7240): servers, hour ranges <c>[RangeFrom, RangeTo)</c> and gaps, as parallel arrays.
    /// Ranges keep the arm off days the day table answers, and every non-table hour in a range is a gap (anti-join).
    /// </summary>
    internal sealed record HourlyRead(int[] Servers, DateTime[] RangeFrom, DateTime[] RangeTo, int[] GapServers, DateTime[] GapFrom, DateTime[] GapTo);

    internal static HourlyRead HourlyReadFor(Plan plan, DateTime windowEnd)
    {
        if (plan.TablePairs.Count == 0)
        {
            return new HourlyRead([], [], [], [], [], []);
        }

        /* Runs of consecutive hours that any server reads from the table. */
        var runs = new List<(DateTime From, DateTime To)>();
        foreach (var hour in plan.TablePairs.Select(p => p.Hour).Distinct().Order())
        {
            if (runs.Count > 0 && runs[^1].To == hour)
            {
                runs[^1] = (runs[^1].From, hour.Add(Hour));
            }
            else
            {
                runs.Add((hour, hour.Add(Hour)));
            }
        }

        var servers = new List<int>();
        var gapServers = new List<int>();
        var gapFrom = new List<DateTime>();
        var gapTo = new List<DateTime>();
        foreach (var server in plan.TablePairs.GroupBy(p => p.ServerId).OrderBy(g => g.Key))
        {
            servers.Add(server.Key);
            var hours = server.Select(p => p.Hour).Distinct().Order().ToList();
            var next = 0;
            foreach (var run in runs)
            {
                var cursor = run.From;
                while (next < hours.Count && hours[next] < run.To)
                {
                    if (hours[next] > cursor)
                    {
                        gapServers.Add(server.Key);
                        gapFrom.Add(cursor);
                        gapTo.Add(hours[next]);
                    }

                    cursor = hours[next].Add(Hour);
                    next++;
                }

                if (cursor < run.To)
                {
                    gapServers.Add(server.Key);
                    gapFrom.Add(cursor);
                    gapTo.Add(run.To);
                }
            }
        }

        static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
        return new HourlyRead(
            servers.ToArray(), runs.Select(r => Unspecified(r.From)).ToArray(), runs.Select(r => Unspecified(r.To)).ToArray(),
            gapServers.ToArray(), gapFrom.Select(Unspecified).ToArray(), gapTo.Select(Unspecified).ToArray());
    }

    /// <summary>
    /// The routed statement's command. One arm per range lets the planner see each range's own bounds (#6800, #7365).
    /// <paramref name="edgeMarginSql"/> (#11774) is a one-server read's first-execution margin, null for the full one.
    /// </summary>
    public static NpgsqlCommand Command(NpgsqlConnection connection, Plan plan, DateTime windowEnd, int readSeconds, string? edgeMarginSql = null)
    {
        var groups = plan.WideRanges
            .GroupBy(r => (r.From, r.To))
            .OrderBy(g => g.Key.From)
            .ThenBy(g => g.Key.To)
            .Select(g => (g.Key.From, g.Key.To, Servers: g.Select(r => r.ServerId).OrderBy(s => s).ToArray()))
            .ToList();
        var hourly = HourlyReadFor(plan, windowEnd);
        var sql = QueryTagRollupSql.QueryStoreRoutedSqlFor(groups.Count, plan.UsesDays, hourly.RangeFrom.Length);
        var command = new NpgsqlCommand(edgeMarginSql is null ? sql : QueryStoreIntervalWide.WithEdgeMargin(sql, edgeMarginSql), connection) { CommandTimeout = readSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = hourly.Servers });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = hourly.GapServers });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = hourly.GapFrom });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = hourly.GapTo });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified) });
        if (plan.UsesDays)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = plan.DayPairs.Select(p => p.Day).ToArray() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = plan.DayPairs.Select(p => p.ServerId).ToArray() });
        }

        foreach (var group in groups)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = group.Servers });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(group.From, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(group.To, DateTimeKind.Unspecified) });
        }

        /* One hourly arm for each hour range, its plain bounds last (#7365). With no range the statement keeps one arm and the bounds are
           NULL, which match no row, the same as an empty range list did. */
        if (hourly.RangeFrom.Length == 0)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DBNull.Value });
        }

        for (var range = 0; range < hourly.RangeFrom.Length; range++)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourly.RangeFrom[range] });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourly.RangeTo[range] });
        }

        return command;
    }
}
