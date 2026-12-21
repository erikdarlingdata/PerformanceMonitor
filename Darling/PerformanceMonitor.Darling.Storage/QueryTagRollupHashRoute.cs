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
/// The route of the fleet Query Store tag roll-up (#6800). A fleet read (two or more allowed servers) takes the hours the hourly
/// builder has done from <c>collect.query_store_hash_hourly</c> and the rest from <c>collect.query_store_interval_wide</c>, so the
/// answer is what the wide statement (<see cref="QueryTagRollupSql.QueryStoreSql"/>) returns, with one exception: a row whose
/// <c>first_execution_time</c> is more than 12 hours after the window end. The wide statement bounds that column
/// (<c>first_execution_time &lt;= window end + FirstExecUpperSlack</c>, #5523, #6847) and drops such a row, while the hour and day
/// tables carry no <c>first_execution_time</c> and keep it. That needs a monitored server clock more than 12 hours fast, so the
/// bound is not added to the builds.
///
/// <para>The source of a (server, hour) is decided in C# from two small reads in the read's own snapshot. Each server's read starts
/// on the hour (its start snapped up, #6800), so the partial first hour is not read and the section says so
/// (<see cref="HourlyWindowEdges.StartNote"/>). A table hour is a whole hour the builder has done, for a pair whose
/// <c>hash_built_seq</c> equals its <c>late_seq</c>. Everything else is a wide range, merged where hours touch. A server's valid whole
/// UTC days (<see cref="QueryStoreHashDaily.ValidDaysSql"/>) go to <see cref="Plan.DayPairs"/> first. This class only decides which
/// instants each source answers.</para>
/// </summary>
public static class QueryTagRollupHashRoute
{
    /// <summary>The store schema version that has <c>collect.query_store_hash_hourly</c> (V221).</summary>
    public const int MinSchemaVersion = 221;

    /// <summary>How the section's source is named when the route read without a day: both tables.</summary>
    public const string RoutedSourceName = "collect.query_store_hash_hourly + collect.query_store_interval_wide";

    /// <summary>How the section's source is named when the route also read whole days from the day table.</summary>
    public const string RoutedSourceNameWithDays = "collect.query_store_hash_daily + " + RoutedSourceName;

    /// <summary>The table's existence, read on the same snapshot as the gate. A store below 221, or a Viewer on an older store, has none and reads today's statement.</summary>
    internal const string ProbeSql = "SELECT to_regclass('collect.query_store_hash_hourly') IS NOT NULL";

    /// <summary>
    /// The window's validity facts in one result. A row with a NULL <c>server_id</c> is an hour the builder has done, a row with a server
    /// is a pair whose table rows are not valid (<c>hash_built_seq</c> NULL or different from <c>late_seq</c>). $1 first hour, $2 end of
    /// the last whole hour (exclusive), $3 the allowed server ids. <c>late_write</c> (#6865) is true when the rollup rows are stale too
    /// (a late writer touched the hour). <c>failing</c> (#6865) on a NULL-server row marks an hour with a record in
    /// <c>collect.query_store_compose_stamp_failures</c>. <c>blocked</c> (#6865) marks a built hour an open writer of the wide table
    /// would defer, which never builds, so the read must not wait for it. It uses the planner's predicate
    /// (<see cref="QueryStoreComposeStamp.BlockedByWriterTail"/>) over the cutoff a reader can compute
    /// (<see cref="QueryStoreComposeStamp.ReaderWriterCutoffSql"/>, #6945): a writer the reading role cannot see (the <c>mcp</c> and
    /// <c>viewer</c> roles see none of the owner's sessions) counts for nothing.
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
    /// Splits each server's span <c>[snapped start, window end]</c> into table hours and wide ranges. Pure: no connection. A whole hour
    /// is <c>[H, H + 1 h)</c> within the span, so every row the table holds for it passes both of the wide statement's bounds. Each
    /// instant is in exactly one source. The last wide range runs through the window end's hour (the statement's own bound cuts it),
    /// which also keeps a window end that falls exactly on an hour start. A snapped start past the window end reads nothing.
    /// <para><paramref name="validDays"/> are the (day, server) pairs whose day rows may be read. A server takes each valid whole UTC day
    /// inside its span first, and the hours of a taken day are neither table hours nor wide hours.</para>
    /// <para>#11774: with <paramref name="exactStarts"/> (a one-server read) <c>[read start, snapped start)</c> is a wide range too, so
    /// <see cref="Plan.Starts"/> holds the true start.</para>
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
    /// #6865: the span a read answers when whole hours the builder has done wait for the hash table. A backlog hour is a built hour whose
    /// stale pairs are stale only for the hash table (<c>built_seq</c> equals <c>late_seq</c>, <c>hash_built_seq</c> NULL or different).
    /// Reading one from the wide table cost minutes of disk on a large store, so the read starts after the newest backlog hour.
    /// Pure. Returns each server's (snapped) start moved to the end of the newest backlog hour when that is later, how many distinct
    /// backlog hours lie in the span the read would otherwise cover (<c>HoursWaiting</c>), and how many whole hours the read leaves
    /// out, counted from the first whole hour of the requested window (<paramref name="windowStart"/>) to the latest server's start
    /// (<c>HoursLeftOut</c>, which includes hours the table's floor cut). An empty dictionary and 0, 0 when no backlog hour is in the span.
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

    /// <summary>
    /// Decides whether the read is routed and how: null means the wide statement (a store below <see cref="MinSchemaVersion"/> or
    /// without the table, or no hour the table can answer yet). Runs on the read's own connection and transaction so the facts are the
    /// snapshot's, valid days included: a day rebuild deletes an invalid server's day rows, so a validity answer from one snapshot and
    /// the read from another could return no rows for that server (#6800). Do not move the day read out of this transaction.
    /// <para>#11774: one allowed server is routed too, with its true start (<see cref="Split"/>'s <c>exactStarts</c>) and no backlog cut.
    /// A read no hash table answers (<see cref="Plan.ReadsHashTables"/> false) is null.</para>
    /// </summary>
    public static async Task<Plan?> TryPlanAsync(
        NpgsqlConnection connection, IReadOnlyDictionary<int, DateTime> allowed, DateTime windowStart, DateTime windowEnd, int readSeconds, CancellationToken cancellationToken)
    {
        if (allowed.Count < 1 || StorageVersion.SchemaVersion < MinSchemaVersion)
        {
            return null;
        }

        await using (var probe = new NpgsqlCommand(ProbeSql, connection) { CommandTimeout = readSeconds })
        {
            if (!(bool)(await probe.ExecuteScalarAsync(cancellationToken))!)
            {
                return null;
            }
        }

        var first = CeilHour(allowed.Values.Min());
        var wholeEnd = FloorHour(windowEnd);
        var built = new HashSet<DateTime>();
        var stale = new HashSet<(DateTime Hour, int ServerId)>();
        var lateWriteHours = new HashSet<DateTime>();
        var failingHours = new HashSet<DateTime>();
        var blockedHours = new HashSet<DateTime>();
        await using (var ledger = new NpgsqlCommand(LedgerSql, connection) { CommandTimeout = readSeconds })
        {
            ledger.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = first });
            ledger.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = wholeEnd });
            ledger.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = allowed.Keys.ToArray() });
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
        if (CeilDay(first).AddDays(1) <= wholeEnd)
        {
            var days = await QueryStoreHashDaily.ReadValidDaysAsync(connection, allowed.Keys.ToArray(), first, wholeEnd, cancellationToken, readSeconds);
            validDays = days.ToHashSet();
        }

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
    /// What the routed statement's hourly arm reads (#7240): the servers in scope, the hour ranges <c>[RangeFrom, RangeTo)</c> and the
    /// gaps inside them, as parallel arrays. A range is one contiguous run of hours some server reads from the hourly table, so the
    /// arm never scans the whole days the day table answers (their hourly rows stay until garbage collection). The arm removes the gaps
    /// with an anti-join. Derived from <see cref="Plan.TablePairs"/> alone: every hour of a range that is not a server's table pair is a
    /// gap for it. With no table pair the arm reads nothing.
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
    /// The routed statement's command (<see cref="QueryTagRollupSql.QueryStoreRoutedSqlFor"/>): the hourly arms' servers and gaps
    /// (<see cref="HourlyReadFor"/>, $1 to $4), the window end ($5), the day pairs when the plan has any ($6 and $7), one
    /// (servers, from, to) triple per distinct wide range, and one (from, to) pair per hour range. One arm per range lets the planner
    /// see each range's own bounds (#6800, #7365). <paramref name="edgeMarginSql"/> (#11774) is a one-server read's trusted
    /// first-execution margin (<see cref="QueryStoreIntervalWide.EdgeMarginSqlFor"/>) for the wide arms, null for the full one.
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
