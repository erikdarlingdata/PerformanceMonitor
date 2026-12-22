/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.ObjectReferences;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The executions and references reads of <c>get_object_usage</c> in slices of days (#12739), each slice its own read-lock hold with a
/// yield to a polling writer between slices. No cut falls between days that one interval has rows on, so the slices' sums add up to the one-statement read.
/// </summary>
public partial class LocalDataService
{
    /// <summary>The rows of a window's days that one slice of the statements and executions reads takes. A window under it is read whole, one hold each.</summary>
    internal const long DefaultObjectUsageSliceRows = 250_000;

    /// <summary>The slice size in rows of <see cref="PlanObjectUsageSlices"/>. A test sets a small one to slice a small seed.</summary>
    internal long ObjectUsageSliceRows { get; set; } = DefaultObjectUsageSliceRows;

    /// <summary>The most slices a plan without sums is cut into (#12779): each slice costs a connection, the file footers and three reads.</summary>
    internal const int DefaultObjectUsageMaxSlices = 8;

    /// <summary>The slice limit of a plan without sums. A test that wants one-day slices sets it large.</summary>
    internal int ObjectUsageMaxSlices { get; set; } = DefaultObjectUsageMaxSlices;

    /// <summary>The most statements one catch-up read of a slice takes by key.</summary>
    private const int ObjectUsageCatchUpKeys = 500;

    /// <summary>The note of an executions window, shared by the one-statement read and the slices.</summary>
    internal const string ObjectExecutionSourceNote = "Lite's stored Query Store rows, the newest snapshot of each interval summed.";

    /// <summary>
    /// <see cref="ObjectUsageStatementsSql"/> for one slice of days. A statement's text can mention the database in another slice, so
    /// the slice keeps each statement that mentions it or has no text, and each row says whether it matched (#12739). The client drops
    /// the rows of a statement that matched in no slice.
    /// </summary>
    internal static readonly string ObjectUsageStatementsSliceSql = ObjectUsageStatementsSql
        .Replace("/*WANTED_FILTER*/WHERE " + ObjectUsageMention, string.Empty, StringComparison.Ordinal)
        .Replace("/*WANTED_HAVING*/", "\n    HAVING COALESCE(bool_or(" + ObjectUsageMention + "), false) OR bool_and(query_text IS NULL)", StringComparison.Ordinal)
        .Replace(
            "MAX(query_text) AS query_text",
            "MAX(query_text) FILTER (WHERE " + ObjectUsageMention + ") AS query_text,\n        COALESCE(bool_or(" + ObjectUsageMention + "), false) AS matched",
            StringComparison.Ordinal)
        .Replace("w.query_text/*SLICE_COLUMNS*/", "w.query_text,\n    g.query_id,\n    w.matched", StringComparison.Ordinal);

    /// <summary>
    /// <see cref="ObjectUsageStatementsSql"/> for the statements of other databases named by <c>/*KEYS*/</c> rows, in the columns of the
    /// slice SQL. A statement dropped from a slice for texts that do not mention the database takes its rows there by key (#12739).
    /// </summary>
    internal static readonly string ObjectUsageStatementsCatchUpSql = ObjectUsageStatementsSql
        .Replace("/*WANTED_FROM*/texts", "(VALUES /*KEYS*/) AS k(database_name, query_id, query_text)", StringComparison.Ordinal)
        .Replace("/*WANTED_FILTER*/WHERE " + ObjectUsageMention, "WHERE database_name <> $2", StringComparison.Ordinal)
        .Replace("w.query_text/*SLICE_COLUMNS*/", "w.query_text,\n    g.query_id,\n    false AS matched", StringComparison.Ordinal);

    /// <summary>
    /// The days of a window with their rows and their first and last <c>collection_time</c>, for a plan without sums (#12759). A day is keyed
    /// as <see cref="ObjectUsageSlice"/> keys it. $1 server_id, $2 the window start.
    /// </summary>
    private const string ObjectUsageWindowDaysSql = @"
SELECT CAST(CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE) AS TIMESTAMP) AS day, COUNT(*), MIN(collection_time), MAX(collection_time)
FROM v_query_store_stats
WHERE server_id = $1
AND   COALESCE(interval_start_time_utc, collection_time) >= $2
AND   collection_time >= $2 - INTERVAL '1 day'
GROUP BY day
ORDER BY day";

    /// <summary>
    /// The intervals (by database and interval id) with rows on more than one of the plan's raw days. Every tied dedup group is in one of
    /// them, and it is far cheaper than grouping on the seven-column key. $1 server_id, $2 the window start.
    /// </summary>
    internal const string ObjectUsageStraddleGroupsSql = @"
    SELECT database_name, runtime_stats_interval_id
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   COALESCE(interval_start_time_utc, collection_time) >= $2
    AND   collection_time >= $2 - INTERVAL '1 day'
    AND   CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE) IN (/*DAYS*/)
    GROUP BY database_name, runtime_stats_interval_id
    HAVING MIN(CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE)) <> MAX(CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE))";

    /// <summary>
    /// The first and last day of each dedup group (the seven-column key the reads group on) with rows on more than one of the plan's raw
    /// days, over the rows of <see cref="ObjectUsageStraddleGroupsSql"/>. A summed day holds whole intervals by its build, so only raw days tie.
    /// </summary>
    internal const string ObjectUsageStraddleSql = @"
WITH straddling AS
(" + ObjectUsageStraddleGroupsSql + @"
)
SELECT DISTINCT CAST(first_day AS TIMESTAMP), CAST(last_day AS TIMESTAMP)
FROM
(
    SELECT MIN(day) AS first_day, MAX(day) AS last_day
    FROM
    (
        SELECT
            r.database_name, r.query_id, r.plan_id, r.runtime_stats_interval_id, r.first_execution_time, r.execution_type_desc, r.replica_role,
            CAST(COALESCE(r.interval_start_time_utc, r.collection_time) AS DATE) AS day
        FROM v_query_store_stats AS r
        JOIN straddling AS s
          ON  r.database_name IS NOT DISTINCT FROM s.database_name
          AND r.runtime_stats_interval_id IS NOT DISTINCT FROM s.runtime_stats_interval_id
        WHERE r.server_id = $1
        AND   COALESCE(r.interval_start_time_utc, r.collection_time) >= $2
        AND   r.collection_time >= $2 - INTERVAL '1 day'
        AND   CAST(COALESCE(r.interval_start_time_utc, r.collection_time) AS DATE) IN (/*DAYS*/)
    )
    GROUP BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
    HAVING MIN(day) <> MAX(day)
)";

    /// <summary>
    /// The slices of days a window's two reads run in, or null when one hold reads it whole (#12739). A slice takes consecutive days of the
    /// plan until their rows reach <paramref name="rowBudget"/>, and never fewer than one day. No cut falls inside a <paramref name="tied"/> run of days.
    /// A plan without sums gets at most <paramref name="maxSlices"/> slices, each bounded by its days' <c>collection_time</c> (#12779).
    /// </summary>
    internal static IReadOnlyList<ObjectUsageSlice>? PlanObjectUsageSlices(
        ObjectUsagePlanRead planned, long rowBudget, IReadOnlyList<(DateOnly First, DateOnly Last)>? tied = null,
        int maxSlices = DefaultObjectUsageMaxSlices)
    {
        if (planned.Days.Count < 2)
        {
            return null;
        }

        /* Without sums a slice closes once its rows reach the budget, so the count cannot pass maxSlices. With sums it closes before it would pass the budget. */
        var bounded = !planned.Plan.UsesSums;
        if (bounded)
        {
            var total = planned.Days.Sum(RowsOf);
            rowBudget = Math.Max(rowBudget, total / maxSlices + (total % maxSlices == 0 ? 0 : 1));
        }

        var slices = new List<ObjectUsageSlice>();
        DateOnly? from = null;
        DateTime? minCt = null, maxCt = null;
        long rows = 0;

        ObjectUsageSlice Slice(DateOnly? to) => bounded ? new ObjectUsageSlice(from, to, minCt, maxCt) : new ObjectUsageSlice(from, to);
        foreach (var day in planned.Days)
        {
            var date = DateOnly.FromDateTime(day.Day);
            var dayRows = RowsOf(day);
            var full = bounded ? rows >= rowBudget : rows + dayRows > rowBudget;
            if (rows > 0 && full && (tied is null || !tied.Any(t => t.First < date && date <= t.Last)))
            {
                slices.Add(Slice(date));
                from = date;
                rows = 0;
                minCt = maxCt = null;
            }

            rows += dayRows;
            minCt = minCt is null || day.MinCt < minCt ? day.MinCt : minCt;
            maxCt = Later(maxCt, day.MaxCt);
        }

        if (slices.Count == 0)
        {
            return null;
        }

        slices.Add(Slice(null));
        return slices;
    }

    /// <summary>
    /// <see cref="PlanObjectUsageSlices"/> over the days of a window (#12739). A plan without sums takes them from the rows (#12759), after
    /// the caller's write mark and bound, so a slice's <c>collection_time</c> range covers every row the read can count (#12779).
    /// A window that slices reads its tied runs of days first. Each read is its own short hold with a yield after it.
    /// </summary>
    internal async Task<IReadOnlyList<ObjectUsageSlice>?> PlanObjectUsageSlicesTiedAsync(
        int serverId, DateTime windowStartUtc, ObjectUsagePlanRead planned, ReadPhaseSplit? phases, CancellationToken token)
    {
        var start = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified);

        async Task<List<T>> ReadAsync<T>(string phase, string sql, Func<System.Data.Common.DbDataReader, T> row)
        {
            async Task<List<T>> RunAsync()
            {
                var rows = new List<T>();
                using var connection = await OpenConnectionAsync();
                using var command = connection.CreateCommand();
                command.CommandText = sql;
                command.Parameters.Add(new DuckDBParameter { Value = serverId });
                command.Parameters.Add(new DuckDBParameter { Value = start });
                using var reader = await command.ExecuteReaderAsync(token);
                while (await reader.ReadAsync(token))
                {
                    rows.Add(row(reader));
                }

                return rows;
            }

            var result = phases is null ? await RunAsync() : await phases.TimeAsync(phase, RunAsync);
            await _duckDb.YieldToPollingWriterAsync(token);
            return result;
        }

        /* The days a plan without sums carries were read before the mark, so they are read again. */
        if (!planned.Plan.UsesSums)
        {
            var days = await ReadAsync("window days", ObjectUsageWindowDaysSql, reader => new ObjectUsageDayFingerprint(
                reader.GetDateTime(0), Convert.ToString(reader.GetValue(1), CultureInfo.InvariantCulture)!, reader.GetDateTime(2), reader.GetDateTime(3), false));
            planned = planned with { Days = days };
        }

        var slices = PlanObjectUsageSlices(planned, ObjectUsageSliceRows, maxSlices: ObjectUsageMaxSlices);
        if (slices is null || planned.Days.Count(d => !d.Summed) < 2)
        {
            return slices;
        }

        var rawDays = string.Join(", ", planned.Days.Where(d => !d.Summed).Select(d => "DATE '" + d.Day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + "'"));
        var straddling = await ReadAsync(
            "interval straddle groups",
            "SELECT 1 FROM (" + ObjectUsageStraddleGroupsSql.Replace("/*DAYS*/", rawDays, StringComparison.Ordinal) + ") LIMIT 1",
            _ => true);
        if (straddling.Count == 0)
        {
            return slices;
        }

        var tied = await ReadAsync(
            "interval straddle",
            ObjectUsageStraddleSql.Replace("/*DAYS*/", rawDays, StringComparison.Ordinal),
            reader => (First: DateOnly.FromDateTime(reader.GetDateTime(0)), Last: DateOnly.FromDateTime(reader.GetDateTime(1))));
        return tied.Count == 0 ? slices : PlanObjectUsageSlices(planned, ObjectUsageSliceRows, tied, ObjectUsageMaxSlices);
    }

    /// <summary>The row count a day's fingerprint carries, the first of its counts.</summary>
    private static long RowsOf(ObjectUsageDayFingerprint day)
        => long.TryParse(day.Counts.Split('|')[0], NumberStyles.None, CultureInfo.InvariantCulture, out var rows) ? Math.Max(1, rows) : 1;

    private static DateTime? Later(DateTime? x, DateTime? y) => x is null ? y : y is null ? x : (y > x ? y : x);

    /// <summary>The order the engine gives two texts: byte by byte over their UTF-8 form.</summary>
    private static int CompareUtf8(string x, string y) => Encoding.UTF8.GetBytes(x).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(y));

    /// <summary>The <c>/*KEYS*/</c> rows of <see cref="ObjectUsageStatementsCatchUpSql"/>: a bound database name and query id from <c>$4</c> and a NULL text per key.</summary>
    internal static string ObjectUsageCatchUpKeyRows(int keyCount)
        => string.Join(
            ", ",
            Enumerable.Range(0, keyCount).Select(n => "(CAST($" + (4 + 2 * n).ToString(CultureInfo.InvariantCulture) + " AS VARCHAR), CAST($"
                + (5 + 2 * n).ToString(CultureInfo.InvariantCulture) + " AS BIGINT), CAST(NULL AS VARCHAR))"));

    /// <summary>
    /// <see cref="GetObjectExecutionsAsync"/> read slice by slice: the span and the modules of each slice's days under that slice's own
    /// hold, merged by module. <paramref name="beforeSlice"/> is a test seam called with <c>executions</c> and the slice number, holding no lock.
    /// </summary>
    internal async Task<ObjectExecutionWindow> GetObjectExecutionsInSlicesAsync(
        int serverId, string databaseName, DateTime windowStartUtc, ReadPhaseSplit? phases, ObjectUsageDayPlan plan,
        IReadOnlyList<ObjectUsageSlice> slices, DateTime? throughUtc, Func<string, int, Task>? beforeSlice, CancellationToken token)
    {
        var callStarted = Stopwatch.GetTimestamp();
        long executeTicks = 0, fetchTicks = 0;
        try
        {
            var start = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified);
            DateTime? from = null;
            DateTime? to = null;
            var daysWithData = 0;
            var modules = new List<ObjectExecutionTotals>();
            var moduleAt = new Dictionary<string, int>(StringComparer.Ordinal);
            string? captureMode = null;
            for (var i = 0; i < slices.Count; i++)
            {
                if (i > 0)
                {
                    await _duckDb.YieldToPollingWriterAsync(token);
                }

                if (beforeSlice is not null)
                {
                    await beforeSlice("executions", i);
                }

                using var connection = await OpenConnectionAsync();
                using (var span = connection.CreateCommand())
                {
                    span.CommandText = ObjectUsageThroughSqlFor(ObjectUsageExecutionSpanSql, throughUtc, slices[i]);
                    span.Parameters.Add(new DuckDBParameter { Value = serverId });
                    span.Parameters.Add(new DuckDBParameter { Value = databaseName });
                    span.Parameters.Add(new DuckDBParameter { Value = start });
                    using var reader = await span.ExecuteReaderAsync(token);
                    if (await reader.ReadAsync(token))
                    {
                        daysWithData += reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture);
                        if (!reader.IsDBNull(0))
                        {
                            var sliceFrom = reader.GetDateTime(0);
                            from = from is null || sliceFrom < from ? sliceFrom : from;
                            if (!reader.IsDBNull(1))
                            {
                                var sliceTo = reader.GetDateTime(1);
                                to = to is null || sliceTo > to ? sliceTo : to;
                            }
                        }
                    }
                }

                using (var command = connection.CreateCommand())
                {
                    command.CommandText = ObjectUsageExecutionsSqlFor(plan, throughUtc, slices[i]);
                    command.Parameters.Add(new DuckDBParameter { Value = serverId });
                    command.Parameters.Add(new DuckDBParameter { Value = databaseName });
                    command.Parameters.Add(new DuckDBParameter { Value = start });
                    var executeStarted = Stopwatch.GetTimestamp();
                    using var reader = await command.ExecuteProfiledReaderAsync("object_usage_executions", token);
                    var hasRow = await reader.ReadAsync(token);
                    var fetchStarted = Stopwatch.GetTimestamp();
                    executeTicks += fetchStarted - executeStarted;
                    while (hasRow)
                    {
                        var module = reader.GetString(0);
                        var executions = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
                        var last = reader.IsDBNull(2) ? (DateTime?)null : reader.GetDateTime(2);
                        if (moduleAt.TryGetValue(module, out var at))
                        {
                            modules[at] = new ObjectExecutionTotals(module, modules[at].Executions + executions, Later(modules[at].LastExecutionUtc, last));
                        }
                        else
                        {
                            moduleAt[module] = modules.Count;
                            modules.Add(new ObjectExecutionTotals(module, executions, last));
                        }

                        hasRow = await reader.ReadAsync(token);
                    }

                    fetchTicks += Stopwatch.GetTimestamp() - fetchStarted;
                }

                if (i == 0)
                {
                    using var mode = connection.CreateCommand();
                    mode.CommandText = ObjectUsageCaptureModeSql;
                    mode.Parameters.Add(new DuckDBParameter { Value = serverId });
                    mode.Parameters.Add(new DuckDBParameter { Value = databaseName });
                    mode.Parameters.Add(new DuckDBParameter { Value = start });
                    using var reader = await mode.ExecuteReaderAsync(token);
                    if (await reader.ReadAsync(token) && !reader.IsDBNull(0))
                    {
                        captureMode = reader.GetString(0);
                    }
                }
            }

            return new ObjectExecutionWindow(from, to, ObjectExecutionSourceNote, modules, daysWithData, captureMode, plan.SummedDays.Count, plan.WindowDays);
        }
        finally
        {
            if (phases is not null)
            {
                phases.Add("executions execute", executeTicks);
                phases.Add("executions fetch", fetchTicks);
                phases.Add("executions", Stopwatch.GetTimestamp() - callStarted - executeTicks - fetchTicks);
            }
        }
    }

    /// <summary>One statement of the references read across its slices.</summary>
    private sealed class StatementTotals
    {
        internal long Executions;
        internal DateTime? Last;
        internal string? Text;
        internal bool Matched;
    }

    /// <summary>
    /// <see cref="GetObjectReferencesAsync"/> read slice by slice (#12739): each slice's statements under that slice's own hold, merged by
    /// statement, and parsed once all slices are read. A statement is kept when it matched in any slice, and a slice that dropped it for
    /// texts without the mention is read again by key. <paramref name="beforeSlice"/> is a test seam called with <c>references</c> and the slice number.
    /// </summary>
    internal async Task<ObjectReferenceWindow> GetObjectReferencesInSlicesAsync(
        int serverId, string databaseName, DateTime windowStartUtc, ObjectExecutionWindow executions, ReadPhaseSplit? phases,
        QueryTextScanCache? scanCache, ObjectUsageDayPlan plan, IReadOnlyList<ObjectUsageSlice> slices, DateTime? throughUtc,
        Func<string, int, Task>? beforeSlice, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(databaseName);
        ArgumentNullException.ThrowIfNull(executions);
        var readStarted = Stopwatch.GetTimestamp();
        long parseTicks = 0, executeTicks = 0, fetchTicks = 0;
        var statements = new Dictionary<(string Database, long? QueryId), StatementTotals>();
        var returned = new List<HashSet<(string Database, long? QueryId)>>();

        /* One hold: the rows of sql merged into statements, and the keys it returned. A catch-up read binds its keys from $4. */
        async Task<HashSet<(string Database, long? QueryId)>> ReadStatementsAsync(string sql, IReadOnlyList<(string Database, long? QueryId)>? bound = null)
        {
            var keys = new HashSet<(string Database, long? QueryId)>();
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = databaseName });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified) });
            foreach (var (keyDatabase, keyQueryId) in bound ?? Array.Empty<(string Database, long? QueryId)>())
            {
                command.Parameters.Add(new DuckDBParameter { Value = keyDatabase });
                command.Parameters.Add(new DuckDBParameter { Value = (object?)keyQueryId ?? DBNull.Value });
            }

            var executeStarted = Stopwatch.GetTimestamp();
            using var reader = await command.ExecuteProfiledReaderAsync("object_usage_statements", token);
            var hasRow = await reader.ReadAsync(token);
            var fetchStarted = Stopwatch.GetTimestamp();
            executeTicks += fetchStarted - executeStarted;
            while (hasRow)
            {
                var key = (reader.GetString(0), reader.IsDBNull(4) ? (long?)null : Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture));
                keys.Add(key);
                if (!statements.TryGetValue(key, out var totals))
                {
                    statements[key] = totals = new StatementTotals();
                }

                totals.Executions += reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
                totals.Last = Later(totals.Last, reader.IsDBNull(2) ? null : reader.GetDateTime(2));
                if (!reader.IsDBNull(3))
                {
                    var text = reader.GetString(3);
                    if (totals.Text is null || (!string.Equals(text, totals.Text, StringComparison.Ordinal) && CompareUtf8(text, totals.Text) > 0))
                    {
                        totals.Text = text;
                    }
                }

                totals.Matched |= !reader.IsDBNull(5) && reader.GetBoolean(5);
                hasRow = await reader.ReadAsync(token);
            }

            fetchTicks += Stopwatch.GetTimestamp() - fetchStarted;
            return keys;
        }

        for (var i = 0; i < slices.Count; i++)
        {
            if (i > 0)
            {
                await _duckDb.YieldToPollingWriterAsync(token);
            }

            if (beforeSlice is not null)
            {
                await beforeSlice("references", i);
            }

            returned.Add(await ReadStatementsAsync(ObjectUsageStatementsSqlFor(plan, throughUtc, slices[i])));
        }

        /* A slice drops a statement of another database whose texts there do not mention the database. Its rows there count when it matched in another slice. */
        var matchedElsewhere = statements
            .Where(s => s.Value.Matched && !string.Equals(s.Key.Database, databaseName, StringComparison.Ordinal))
            .Select(s => s.Key)
            .ToList();
        for (var i = 0; matchedElsewhere.Count > 0 && i < slices.Count; i++)
        {
            var missing = matchedElsewhere.Where(k => !returned[i].Contains(k)).ToList();
            for (var at = 0; at < missing.Count; at += ObjectUsageCatchUpKeys)
            {
                await _duckDb.YieldToPollingWriterAsync(token);
                var batch = missing.Skip(at).Take(ObjectUsageCatchUpKeys).ToList();
                await ReadStatementsAsync(ObjectUsageStatementsSqlFor(plan, throughUtc, slices[i], batch.Count), batch);
            }
        }

        var aggregator = new ObjectReferenceAggregator(cache: scanCache ?? ObjectUsageScanCache);
        foreach (var ((database, _), totals) in statements)
        {
            if (!totals.Matched)
            {
                continue;
            }

            var parseStarted = Stopwatch.GetTimestamp();
            aggregator.Add(database, totals.Text, totals.Executions, totals.Last);
            parseTicks += Stopwatch.GetTimestamp() - parseStarted;
        }

        if (phases is not null)
        {
            phases.Add("statement open", Stopwatch.GetTimestamp() - readStarted - executeTicks - fetchTicks - parseTicks);
            phases.Add("statement execute", executeTicks);
            phases.Add("statement fetch", fetchTicks);
            phases.Add("statement parse", parseTicks);
        }

        return ToReferenceWindow(databaseName, aggregator, executions);
    }
}

/// <summary>
/// A run of days of a window (#12739): <see cref="From"/> inclusive and <see cref="To"/> exclusive, a null end open to the window's edge.
/// A day is the date of a row's interval start, or of its collection time when it has none, as the day sums key their days.
/// <see cref="MinCt"/> and <see cref="MaxCt"/>, when given, are the first and last <c>collection_time</c> of those days' rows.
/// </summary>
internal sealed record ObjectUsageSlice(DateOnly? From, DateOnly? To, DateTime? MinCt = null, DateTime? MaxCt = null)
{
    /// <summary>True when <paramref name="day"/> is in the slice.</summary>
    internal bool Contains(DateOnly day) => (From is null || day >= From.Value) && (To is null || day < To.Value);

    /// <summary>The rows of the slice as a predicate on the Query Store rows, with collection_time bounds that prune other rows.</summary>
    internal string Predicate
    {
        get
        {
            const string day = "CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE)";
            var parts = new List<string>();
            if (From is { } from)
            {
                parts.Add(day + " >= DATE '" + Format(from) + "'");
                if (MinCt is null)
                {
                    parts.Add("collection_time >= TIMESTAMP '" + Format(from) + " 00:00:00' - INTERVAL '1 day'");
                }
            }

            if (To is { } to)
            {
                parts.Add(day + " < DATE '" + Format(to) + "'");
            }

            if (MinCt is { } first && MaxCt is { } last)
            {
                parts.Add("collection_time >= TIMESTAMP '" + Stamp(first) + "'");
                parts.Add("collection_time <= TIMESTAMP '" + Stamp(last) + "'");
            }

            return string.Join("\n    AND   ", parts);
        }
    }

    /// <summary>The plan's summed days that are in the slice, as a list of DATE literals.</summary>
    internal string DayList(ObjectUsageDayPlan plan) => string.Join(", ", plan.SummedDays.Where(Contains).Select(d => "DATE '" + Format(d) + "'"));

    private static string Format(DateOnly day) => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    private static string Stamp(DateTime at) => at.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);
}
