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
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

public sealed partial class LocalDataService
{
    /// <summary>
    /// #13342: the window of finished intervals a Query Store comparison of a picked range covers (<see cref="QueryStoreFinishedIntervals.Resolve(DateTime, DateTime, DateTime?, IReadOnlyList{QueryStoreFinishedIntervals.Period}, IReadOnlyDictionary{string, DateTime?}, IReadOnlyCollection{string}?)"/>).
    /// The newest collection comes from the hot table, and from the archive only for a server with no hot row. <paramref name="shiftDays"/>: how many days
    /// before the range the baseline is (#13437), 0 for none.
    /// </summary>
    public async Task<QueryStoreFinishedIntervals.Window> ResolveFinishedQueryStoreWindowAsync(
        int serverId, DateTime start, DateTime end, IReadOnlyList<string>? databaseNames = null, int shiftDays = 0)
    {
        using var _q = TimeQuery("ResolveFinishedQueryStoreWindowAsync", "v_query_store_stats newest collection");
        using var connection = await OpenConnectionAsync();

        var (stored, newestSamples) = await ReadIntervalsAsync(connection, serverId, databaseNames, DateTime.UnixEpoch, DateTime.UnixEpoch.AddYears(1000));
        var floor = QueryStoreFinishedIntervals.RunFloor(start);
        var (newestRun, failed) = await ReadNewestGoodRunAsync(connection, serverId, floor);
        var newest = QueryStoreFinishedIntervals.NewestCollection(newestRun, stored);
        var lastReads = await ReadLastReadsAsync(connection, serverId, failed, floor, end);

        /* The lengths in force at both ends of a period. A period that reaches the newest collection has it at its end already. */
        async Task<QueryStoreFinishedIntervals.Period> PeriodAsync(DateTime from, DateTime to)
        {
            var samples = new List<QueryStoreFinishedIntervals.Sample>();
            if (stored is not null)
            {
                samples.AddRange(stored <= to
                    ? newestSamples
                    : (await ReadIntervalsAsync(connection, serverId, databaseNames, QueryStoreFinishedIntervals.RunFloor(from), to)).Samples);
                if (stored > from)
                {
                    samples.AddRange((await ReadIntervalsAsync(connection, serverId, databaseNames, QueryStoreFinishedIntervals.RunFloor(from), from)).Samples);
                }
            }

            return new(await ReadIntervalLengthsAsync(connection, serverId, databaseNames, to), samples);
        }

        var periods = new List<QueryStoreFinishedIntervals.Period> { await PeriodAsync(start, end) };
        if (shiftDays > 0)
        {
            var before = end.AddDays(-shiftDays);
            periods.Add(await PeriodAsync(start.AddDays(-shiftDays), before < start ? before : start));
        }

        var window = QueryStoreFinishedIntervals.Resolve(start, end, newest, periods, lastReads, databaseNames);
        if (!window.HasInterval)
        {
            return window;
        }

        var skipped = await ReadQueryStoreHolesAsync(connection, serverId, start.AddDays(-Math.Max(shiftDays, 0)), end, databaseNames);
        return window.WithSkipped(skipped.Select(hole => (hole.Database, hole.MarkFrom, hole.To)), shiftDays, databaseNames);
    }

    /// <summary>
    /// #13437: the comparison over a window of finished intervals. The databases that are not compared leave before the rows are ranked, and each group of
    /// <see cref="QueryStoreFinishedIntervals.Window.Late"/> is read over its own window. Every row carries the lengths of the windows it was read over.
    /// </summary>
    public async Task<List<QueryStatsComparisonItem>> GetFinishedQueryStoreComparisonAsync(
        int serverId, QueryStoreFinishedIntervals.Window window, Func<DateTime, DateTime, (DateTime From, DateTime To)> baselineOf, IReadOnlyList<string>? databaseNames = null,
        QueryTagReadScope? tags = null)
    {
        var items = new List<QueryStatsComparisonItem>();
        async Task ReadAsync(DateTime start, DateTime end, IReadOnlyList<string>? databases, IReadOnlyList<string>? excluded)
        {
            var (from, to) = baselineOf(start, end);
            var rows = await GetQueryStoreComparisonAsync(serverId, start, end, from, to, databases, excluded, tags);
            ComparisonItemBase.StampWindows(rows, start, end, from, to);
            items.AddRange(rows);
        }

        var excludedNames = window.Excluded;
        var named = databaseNames is { Count: > 0 };
        var kept = named ? databaseNames!.Where(name => !excludedNames.Contains(name)).ToList() : null;
        if (kept is not { Count: 0 })
        {
            await ReadAsync(window.Start, window.End, kept, named ? null : excludedNames);
        }

        foreach (var group in window.Late)
        {
            await ReadAsync(group.Start, group.End, group.Databases, null);
        }

        return items;
    }

    /// <summary>
    /// #13437: where the intervals counted in a baseline start, for a baseline whose first collection, at <paramref name="floor"/>, is inside it: that
    /// collection stored intervals that had already begun. Null when nothing starts later than the baseline. A server that was collected before the baseline
    /// keeps its floor, or none when that is too close to the baseline's start to report.
    /// </summary>
    public async Task<DateTime?> GetQueryStoreCountedFromAsync(
        int serverId, DateTime? floor, DateTime baselineStart, QueryStoreFinishedIntervals.Window window, IReadOnlyList<string>? databaseNames = null)
    {
        if (floor is not { } collected || collected <= baselineStart)
        {
            return null;
        }

        using var connection = await OpenConnectionAsync();
        using (var watched = connection.CreateCommand())
        {
            watched.CommandText = $@"
SELECT EXISTS (SELECT 1 FROM v_collection_log WHERE server_id = $1 AND collector_name = 'query_store' AND collection_time > $2 AND collection_time <= $3 AND {CollectorWatchRules.GoodRunPredicateSql})
    OR EXISTS (SELECT 1 FROM v_query_store_stats WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3)";
            watched.Parameters.Add(new DuckDBParameter { Value = serverId });
            watched.Parameters.Add(new DuckDBParameter { Value = QueryStoreFinishedIntervals.RunFloor(baselineStart) });
            watched.Parameters.Add(new DuckDBParameter { Value = baselineStart });
            if (await watched.ExecuteScalarAsync() is true)
            {
                return Mcp.McpQueryTools.IsWindowTruncated(collected, baselineStart) ? collected : null;
            }
        }

        using var command = connection.CreateCommand();
        /* The one-day intervals of a left-out database start before everything that counts. */
        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        dbClause += BuildDbExcludeClause(window.NotCompared, "database_name", 4 + dbValues.Count, out var excludedValues);
        command.CommandText = @"
SELECT MIN(COALESCE(interval_start_time_utc, collection_time))
FROM v_query_store_stats
WHERE server_id = $1
AND   collection_time = (SELECT MIN(collection_time) FROM v_query_store_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3)" + dbClause;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = collected });
        command.Parameters.Add(new DuckDBParameter { Value = collected.AddDays(1) });
        foreach (var db in dbValues.Concat(excludedValues))
        {
            command.Parameters.Add(new DuckDBParameter { Value = db });
        }

        /* A run that stored no row of them still proves its time: the interval open then is the first one it could see. */
        var first = await command.ExecuteScalarAsync() is DateTime begun && begun < collected ? window.NextStart(begun) : window.OpenStart(collected);
        return first > baselineStart ? first : null;
    }

    /// <summary>Each database's interval length from the newest health capture at or before <paramref name="at"/>, or the first one in the day after it.</summary>
    private static async Task<Dictionary<string, long>> ReadIntervalLengthsAsync(LockedConnection connection, int serverId, IReadOnlyList<string>? databaseNames, DateTime at)
    {
        var lengths = new Dictionary<string, long>(StringComparer.Ordinal);
        using var command = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        command.CommandText = @"
SELECT database_name, interval_length_minutes
FROM v_query_store_health
WHERE server_id = $1
AND   capture_time = COALESCE(
    (SELECT MAX(capture_time) FROM v_query_store_health WHERE server_id = $1 AND capture_time <= $2),
    (SELECT MIN(capture_time) FROM v_query_store_health WHERE server_id = $1 AND capture_time > $2 AND capture_time <= $3))
AND   interval_length_minutes > 0
AND   database_name IS NOT NULL
AND   COALESCE(actual_state, '') NOT IN ('OFF', 'READ_ONLY')" + dbClause;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = at });
        command.Parameters.Add(new DuckDBParameter { Value = at.AddDays(1) });
        foreach (var db in dbValues)
        {
            command.Parameters.Add(new DuckDBParameter { Value = db });
        }

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            lengths[reader.GetString(0)] = Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
        }

        return lengths;
    }

    /// <summary>
    /// #13895: how far the server's Query Store was read, for the duration trend: the start of the newest good run since a day before <paramref name="start"/>, and for
    /// each database that run failed to read, its own last read. A server with no such run left in the log is read through its newest stored collection, and
    /// with neither <c>Known</c> is false and an interval is over at its end.
    /// </summary>
    private static async Task<(DateTime Newest, bool Known, Dictionary<string, DateTime?> LastReads)> ReadQueryStoreReadThroughAsync(
        LockedConnection connection, int serverId, DateTime start, DateTime end)
    {
        var floor = QueryStoreFinishedIntervals.RunFloor(start);
        var (newest, failed) = await ReadNewestGoodRunAsync(connection, serverId, floor);
        newest ??= (await ReadIntervalsAsync(connection, serverId, databaseNames: null, floor, DateTime.UnixEpoch.AddYears(1000))).Newest;
        return (newest ?? DateTime.UtcNow, newest is not null, await ReadLastReadsAsync(connection, serverId, failed, floor, end));
    }

    /// <summary>The SQL for how far a row's <c>database_name</c> was read, with parameters from <paramref name="firstIndex"/>. A database with no known read is open.</summary>
    private static string ReadThroughSql((DateTime Newest, bool Known, Dictionary<string, DateTime?> LastReads) reads, int firstIndex, out List<object> values)
    {
        values = [reads.Newest];
        var newest = $"CAST(${firstIndex} AS TIMESTAMP)";
        if (reads.LastReads.Count == 0)
        {
            return newest;
        }

        var cases = new System.Text.StringBuilder("CASE database_name");
        foreach (var (name, read) in reads.LastReads)
        {
            values.Add(name);
            values.Add(read ?? DateTime.UnixEpoch);
            cases.Append(CultureInfo.InvariantCulture, $" WHEN ${firstIndex + values.Count - 2} THEN CAST(${firstIndex + values.Count - 1} AS TIMESTAMP)");
        }

        return cases.Append(CultureInfo.InvariantCulture, $" ELSE {newest} END").ToString();
    }

    /// <summary>
    /// #13927: per database, the ranges a run skipped after a pause and the backfill has not read yet. A hole starts at the database's last execution, and the runs
    /// before the pause read on from there, so a range starts at the last of them. Ranges that no interval of the answer can reach are left out, and those of
    /// databases that <paramref name="databaseNames"/> leaves out. The part from <c>From</c> on rates an interval. The part from <c>MarkFrom</c> on makes a point
    /// partial, and starts earlier when the log does not say whether a failed run tried the database. A part too short to be a pause is left out (#13997).
    /// </summary>
    private static async Task<List<(string Database, DateTime MarkFrom, DateTime From, DateTime To)>> ReadQueryStoreHolesAsync(
        LockedConnection connection, int serverId, DateTime start, DateTime end, IReadOnlyList<string>? databaseNames)
    {
        var holes = (await ReadStoredHolesAsync(connection, serverId))
            .Where(hole => hole.To > start.AddDays(-1) && hole.From < end.AddDays(1) && (databaseNames is not { Count: > 0 } || databaseNames.Contains(hole.Database)))
            .ToList();
        if (holes.Count == 0)
        {
            return [];
        }

        var runs = new List<(DateTime Start, bool Good, string? Note, bool Tells)>();
        using (var command = connection.CreateCommand())
        {
            command.CommandText = $@"
SELECT collection_time, COALESCE({CollectorWatchRules.GoodRunPredicateSql} AND {PartialDatabaseFailureNote.NamesAllSql}, false), error_message, status = 'SUCCESS' OR fanout_item_count IS NOT NULL
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = 'query_store'
AND   collection_time > $2
AND   collection_time <= $3
ORDER BY collection_time";
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = holes.Min(hole => hole.From) });
            command.Parameters.Add(new DuckDBParameter { Value = holes.Max(hole => hole.From) + WatermarkPolicy.MaxCatchup });
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                runs.Add((reader.GetDateTime(0), reader.GetBoolean(1), reader.IsDBNull(2) ? null : reader.GetString(2), reader.GetBoolean(3)));
            }
        }

        /* The more runs failed on the database directly before a run, the less far it reads back from its start, and one later than that made a hole itself. A run
           that failed before it reached a database does not count for that, and its row does not say so: From leaves it out. MarkFrom counts it, and ends at
           the first read that fell short, because the reads after that one start from its rows when it had any. */
        return holes.Select(hole =>
        {
            var (markFrom, from) = (hole.From, hole.From);
            var (failures, knownFailures) = (0, 0);
            var fellShort = false;
            foreach (var run in runs.SkipWhile(run => run.Start <= hole.From).TakeWhile(run => run.Start <= hole.From + WatermarkPolicy.MaxCatchup))
            {
                if (!run.Good || PartialDatabaseFailureNote.NamedDatabases(run.Note).Contains(hole.Database))
                {
                    failures++;
                    knownFailures += run.Tells ? 1 : 0;
                    continue;
                }

                from = ReadsOn(run.Start, knownFailures) ? run.Start : from;
                fellShort |= !ReadsOn(run.Start, failures);
                markFrom = fellShort ? markFrom : run.Start;
                (failures, knownFailures) = (0, 0);
            }

            return (hole.Database, MarkFrom: PauseFrom(markFrom), From: PauseFrom(from), hole.To);

            bool ReadsOn(DateTime runStart, int failed) => runStart <= hole.From + QueryStoreBackfillState.AdaptiveSpan(WatermarkPolicy.MaxCatchup, failed);

            DateTime PauseFrom(DateTime unreadFrom) => hole.To - unreadFrom < QueryStoreBackfillState.MinMarkedRest ? hole.To : unreadFrom;
        }).Where(hole => hole.MarkFrom < hole.To).ToList();
    }

    private static async Task<List<(string Database, DateTime From, DateTime To)>> ReadStoredHolesAsync(LockedConnection connection, int serverId)
    {
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT state_key, state_value
FROM collector_state
WHERE server_id = $1
AND   collector_name = $2
AND   (starts_with(state_key, $3) OR starts_with(state_key, $4))";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = QueryStoreBackfillState.StateCollectorName });
        command.Parameters.Add(new DuckDBParameter { Value = QueryStoreBackfillState.HoleKeyPrefix });
        command.Parameters.Add(new DuckDBParameter { Value = QueryStoreBackfillState.LostKeyPrefix });

        var holes = new List<(string, DateTime, DateTime)>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            if (QueryStoreBackfillState.TryDecodeHoles(reader.IsDBNull(1) ? null : reader.GetString(1), out var ranges))
            {
                var database = reader.GetString(0)[QueryStoreBackfillState.HoleKeyPrefix.Length..];
                holes.AddRange(ranges.Select(range => (database, DateTime.SpecifyKind(range.FromUtc, DateTimeKind.Unspecified), DateTime.SpecifyKind(range.ToUtc, DateTimeKind.Unspecified))));
            }
        }

        return holes;
    }

    /// <summary>The SELECT that gives <paramref name="holes"/> as rows, with parameters from <paramref name="firstIndex"/>.</summary>
    private static string HolesSql(List<(string Database, DateTime MarkFrom, DateTime From, DateTime To)> holes, int firstIndex, out List<object> values)
    {
        values = [];
        var rows = new List<string>();
        foreach (var (database, markFrom, from, to) in holes)
        {
            var index = firstIndex + values.Count;
            rows.Add(string.Create(CultureInfo.InvariantCulture, $"(${index}, CAST(${index + 1} AS TIMESTAMP), CAST(${index + 2} AS TIMESTAMP), CAST(${index + 3} AS TIMESTAMP))"));
            values.AddRange([database, markFrom, from, to]);
        }

        return rows.Count == 0
            ? "SELECT CAST(NULL AS VARCHAR) AS name, CAST(NULL AS TIMESTAMP) AS mark_from, CAST(NULL AS TIMESTAMP) AS from_time, CAST(NULL AS TIMESTAMP) AS to_time WHERE false"
            : $"SELECT * FROM (VALUES {string.Join(", ", rows)}) AS v(name, mark_from, from_time, to_time)";
    }

    /// <summary>
    /// When the newest good Query Store run after <paramref name="floor"/> began, which is the time Lite logs, and the databases its note says it failed to read.
    /// A run that found nothing new stores no row, and still shows that every interval that ended before it is whole.
    /// </summary>
    private static async Task<(DateTime? Start, IReadOnlyList<string> Failed)> ReadNewestGoodRunAsync(LockedConnection connection, int serverId, DateTime floor)
    {
        foreach (var relation in NewestFirstRelations("collection_log"))
        {
            using var command = connection.CreateCommand();
            command.CommandText = $@"
SELECT collection_time, error_message
FROM {relation}
WHERE server_id = $1
AND   collector_name = 'query_store'
AND   collection_time > $2
AND   {CollectorWatchRules.GoodRunPredicateSql}
ORDER BY collection_time DESC
LIMIT 1";
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = floor });
            using var reader = await command.ExecuteReaderAsync();
            if (await reader.ReadAsync())
            {
                return (reader.GetDateTime(0), PartialDatabaseFailureNote.NamedDatabases(reader.IsDBNull(1) ? null : reader.GetString(1)));
            }
        }

        return (null, []);
    }

    /// <summary>
    /// #13437: for each database that the newest run failed to read, the start of the newest good run that read it. The log can be shorter than the rows, so
    /// a database without such a run is looked for in the day of collections after <paramref name="end"/>, the picked end. Null when neither has it.
    /// </summary>
    private static async Task<Dictionary<string, DateTime?>> ReadLastReadsAsync(LockedConnection connection, int serverId, IReadOnlyList<string> failed, DateTime floor, DateTime end)
    {
        var reads = failed.Distinct(StringComparer.Ordinal).ToDictionary(name => name, _ => (DateTime?)null, StringComparer.Ordinal);
        var sources = NewestFirstRelations("collection_log")
            .Select(relation => (Sql: $@"
SELECT MAX(collection_time)
FROM {relation}
WHERE server_id = $1
AND   collector_name = 'query_store'
AND   collection_time > $3
AND   {CollectorWatchRules.GoodRunPredicateSql}
AND   {PartialDatabaseFailureNote.DoesNotNameSql("$2")}", Bounds: new[] { floor }))
            .Append((Sql: @"
SELECT MIN(collection_time)
FROM v_query_store_stats
WHERE server_id = $1
AND   database_name = $2
AND   collection_time > $3
AND   collection_time <= $4", Bounds: [end, end.AddDays(1)]))
            .ToList();
        foreach (var name in reads.Keys.ToList())
        {
            foreach (var (sql, bounds) in sources)
            {
                using var command = connection.CreateCommand();
                command.CommandText = sql;
                command.Parameters.Add(new DuckDBParameter { Value = serverId });
                command.Parameters.Add(new DuckDBParameter { Value = name });
                foreach (var bound in bounds)
                {
                    command.Parameters.Add(new DuckDBParameter { Value = bound });
                }

                if (await command.ExecuteScalarAsync() is DateTime read)
                {
                    reads[name] = read;
                    break;
                }
            }
        }

        return reads;
    }

    /// <summary>The newest collection in (<paramref name="after"/>, <paramref name="upTo"/>], hot first and then archived, and per compared database of it
    /// its newest interval start and longest interval.</summary>
    private static async Task<(DateTime? Newest, List<QueryStoreFinishedIntervals.Sample> Samples)> ReadIntervalsAsync(
        LockedConnection connection, int serverId, IReadOnlyList<string>? databaseNames, DateTime after, DateTime upTo)
    {
        var hot = await ReadNewestIntervalsAsync(connection, serverId, databaseNames, LiteTextDimensions.HotSource("query_store_stats"), after, upTo);
        return hot.Newest is null ? await ReadNewestIntervalsAsync(connection, serverId, databaseNames, "v_query_store_stats", after, upTo) : hot;
    }

    /// <summary>The server's newest collection time in (<paramref name="after"/>, <paramref name="upTo"/>], and per compared database of that collection its newest interval start and longest interval.</summary>
    private static async Task<(DateTime? Newest, List<QueryStoreFinishedIntervals.Sample> Samples)> ReadNewestIntervalsAsync(
        LockedConnection connection, int serverId, IReadOnlyList<string>? databaseNames, string relation, DateTime after, DateTime upTo)
    {
        DateTime? newest;
        using (var command = connection.CreateCommand())
        {
            command.CommandText = SwapArchiveView("SELECT MAX(collection_time) FROM v_query_store_stats WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3", "query_store_stats", relation);
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = after });
            command.Parameters.Add(new DuckDBParameter { Value = upTo });
            newest = await command.ExecuteScalarAsync() as DateTime?;
        }

        var samples = new List<QueryStoreFinishedIntervals.Sample>();
        if (newest is not { } collected)
        {
            return (null, samples);
        }

        using var sampled = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 3, out var dbValues);
        sampled.CommandText = SwapArchiveView(@"
SELECT database_name, MAX(interval_start_time_utc), MAX(date_diff('minute', interval_start_time_utc, interval_end_time_utc))
FROM v_query_store_stats
WHERE server_id = $1
AND   collection_time = $2" + dbClause + @"
GROUP BY database_name", "query_store_stats", relation);
        sampled.Parameters.Add(new DuckDBParameter { Value = serverId });
        sampled.Parameters.Add(new DuckDBParameter { Value = collected });
        foreach (var db in dbValues)
        {
            sampled.Parameters.Add(new DuckDBParameter { Value = db });
        }

        using var reader = await sampled.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            samples.Add(new(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                reader.IsDBNull(2) ? null : TimeSpan.FromMinutes(Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture))));
        }

        return (newest, samples);
    }
}
