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
/// yield to a polling writer between slices. A day holds whole intervals, so the slices' sums add up to the one-statement read.
/// </summary>
public partial class LocalDataService
{
    /// <summary>The rows of a window's days that one slice of the statements and executions reads takes. A window under it is read whole, one hold each.</summary>
    internal const long DefaultObjectUsageSliceRows = 250_000;

    /// <summary>The slice size in rows of <see cref="PlanObjectUsageSlices"/>. A test sets a small one to slice a small seed.</summary>
    internal long ObjectUsageSliceRows { get; set; } = DefaultObjectUsageSliceRows;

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
    /// The slices of days a window's two reads run in, or null when one hold reads it whole (#12739). A slice takes consecutive days of the
    /// plan until their rows reach <paramref name="rowBudget"/>, and never fewer than one day. A row with no interval start can tie its
    /// interval to another day, so a window with one is not sliced.
    /// </summary>
    internal static IReadOnlyList<ObjectUsageSlice>? PlanObjectUsageSlices(ObjectUsagePlanRead planned, long rowBudget)
    {
        if (planned.Days.Count < 2 || planned.AnyNoStart)
        {
            return null;
        }

        var slices = new List<ObjectUsageSlice>();
        DateOnly? from = null;
        long rows = 0;
        foreach (var day in planned.Days)
        {
            var date = DateOnly.FromDateTime(day.Day);
            var dayRows = RowsOf(day);
            if (rows > 0 && rows + dayRows > rowBudget)
            {
                slices.Add(new ObjectUsageSlice(from, date));
                from = date;
                rows = 0;
            }

            rows += dayRows;
        }

        if (slices.Count == 0)
        {
            return null;
        }

        slices.Add(new ObjectUsageSlice(from, null));
        return slices;
    }

    /// <summary>The row count a day's fingerprint carries, the first of its counts.</summary>
    private static long RowsOf(ObjectUsageDayFingerprint day)
        => long.TryParse(day.Counts.Split('|')[0], NumberStyles.None, CultureInfo.InvariantCulture, out var rows) ? Math.Max(1, rows) : 1;

    private static DateTime? Later(DateTime? x, DateTime? y) => x is null ? y : y is null ? x : (y > x ? y : x);

    /// <summary>The order the engine gives two texts: byte by byte over their UTF-8 form.</summary>
    private static int CompareUtf8(string x, string y) => Encoding.UTF8.GetBytes(x).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(y));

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
                    span.CommandText = ObjectUsageThroughSqlFor(ObjectUsageExecutionSpanSql, plan.UsesSums ? null : throughUtc, slices[i]);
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

            return new ObjectExecutionWindow(from, to, ObjectExecutionSourceNote, modules, daysWithData, captureMode, plan.SummedDays.Count);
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
    /// statement, and parsed once all slices are read. A statement is kept when it matched in any slice. <paramref name="beforeSlice"/>
    /// is a test seam called with <c>references</c> and the slice number, holding no lock.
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

            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = ObjectUsageStatementsSqlFor(plan, throughUtc, slices[i]);
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = databaseName });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified) });
            var executeStarted = Stopwatch.GetTimestamp();
            using var reader = await command.ExecuteProfiledReaderAsync("object_usage_statements", token);
            var hasRow = await reader.ReadAsync(token);
            var fetchStarted = Stopwatch.GetTimestamp();
            executeTicks += fetchStarted - executeStarted;
            while (hasRow)
            {
                var key = (reader.GetString(0), reader.IsDBNull(4) ? (long?)null : Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture));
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
/// </summary>
internal sealed record ObjectUsageSlice(DateOnly? From, DateOnly? To)
{
    /// <summary>True when <paramref name="day"/> is in the slice.</summary>
    internal bool Contains(DateOnly day) => (From is null || day >= From.Value) && (To is null || day < To.Value);

    /// <summary>The rows of the slice as a predicate on the Query Store rows, with a collection_time floor that prunes older rows.</summary>
    internal string Predicate
    {
        get
        {
            const string day = "CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE)";
            var parts = new List<string>();
            if (From is { } from)
            {
                parts.Add(day + " >= DATE '" + Format(from) + "'");
                parts.Add("collection_time >= TIMESTAMP '" + Format(from) + " 00:00:00' - INTERVAL '1 day'");
            }

            if (To is { } to)
            {
                parts.Add(day + " < DATE '" + Format(to) + "'");
            }

            return string.Join("\n    AND   ", parts);
        }
    }

    /// <summary>The plan's summed days that are in the slice, as a list of DATE literals.</summary>
    internal string DayList(ObjectUsageDayPlan plan) => string.Join(", ", plan.SummedDays.Where(Contains).Select(d => "DATE '" + Format(d) + "'"));

    private static string Format(DateOnly day) => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
}
