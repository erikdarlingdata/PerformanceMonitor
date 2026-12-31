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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>One table of a section: the headers and the cell text of each row, already formatted.</summary>
internal sealed record PgQueryDetailTable(IReadOnlyList<string> Headers, IReadOnlyList<IReadOnlyList<string>> Rows);

/// <summary>
/// One part of the query detail window. <see cref="Table"/> is set only when the part's status is <c>ok</c> and it has rows, so a part that is
/// anything else shows <see cref="Message"/> and never an empty grid (#12273). <see cref="Note"/> is a line under a grid, such as a cut list.
/// </summary>
internal sealed record PgQueryDetailSection(string Key, string Title, string Heading, string Status, string? Message, string? Note, PgQueryDetailTable? Table)
{
    public bool ShowsGrid => Table is not null;
}

/// <summary>
/// #12273: the text of each part of the PostgreSQL query detail window, built from <see cref="PgQueryDetail"/> with no WPF so it is testable alone.
/// The queryid is a string everywhere here: a 19-digit id is more than a double holds, and the window joins the id back to pg_stat_statements.
/// </summary>
internal static class PgQueryDetailSections
{
    /// <summary>The queryid as the window carries it: the text of a 64-bit integer (negative ids included), or null for an id that opens no window (0 is work with no statement).</summary>
    internal static string? KeyFor(string? queryId) =>
        long.TryParse(queryId?.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var id) && id != 0
            ? id.ToString(CultureInfo.InvariantCulture)
            : null;

    /// <summary>The same for a grid whose row carries the id as a number; null is a target that reports no id.</summary>
    internal static string? KeyFor(long? queryId) =>
        queryId is { } id && id != 0 ? id.ToString(CultureInfo.InvariantCulture) : null;

    internal static bool TryParseQueryId(string? queryId, out long id) =>
        long.TryParse(queryId?.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out id);

    internal static string Header(PgQueryDetail d) =>
        d.Database is { Length: > 0 } db
            ? $"Query {d.QueryId.ToString(CultureInfo.InvariantCulture)} in {db}"
            : $"Query {d.QueryId.ToString(CultureInfo.InvariantCulture)}";

    /// <summary>The line under the header: the totals over every database the read found, and how many of them the list shows.</summary>
    internal static string Summary(PgQueryDetail d)
    {
        if (d.Totals is not { } t || d.DatabasesTotal == 0)
        {
            return d.Status == PgQueryDetailStatus.Ok ? string.Empty : d.Message ?? DefaultMessage(d.Status);
        }

        return $"{PgDisplay.Count(t.Calls)} calls, {PgDisplay.Milliseconds(t.TotalExecTimeMs)} total, {DatabaseCount(d)}";
    }

    /// <summary>How many databases there are and how many of them are listed, in words that say which of the two is cut.</summary>
    internal static string DatabaseCount(PgQueryDetail d) =>
        d.DatabasesTruncated
            ? $"showing {d.Databases.Count.ToString(CultureInfo.CurrentCulture)} of {d.DatabasesTotal.ToString(CultureInfo.CurrentCulture)} databases"
            : d.DatabasesTotal == 1 ? "1 database" : $"{d.DatabasesTotal.ToString(CultureInfo.CurrentCulture)} databases";

    /// <summary>The sentence for a status that came with no message of its own.</summary>
    internal static string DefaultMessage(string status) => status switch
    {
        PgQueryDetailStatus.Empty => "The collector ran and has nothing for this statement in this window.",
        PgQueryDetailStatus.NotCollected => "This server does not collect this.",
        PgQueryDetailStatus.Precondition => "A setup step on the monitored server is in the way.",
        PgQueryDetailStatus.Unavailable => "The collector did not run in this window.",
        PgQueryDetailStatus.Unreadable => "The read failed.",
        PgQueryDetailStatus.Ok => "No rows.",
        _ => $"Status: {status}.",
    };

    private static string StatusLabel(string status) => status.Replace('_', ' ');

    private static PgQueryDetailSection Make<TRow>(
        string key, string title, string status, string? message, IReadOnlyList<TRow> rows, IReadOnlyList<string> headers, Func<TRow, IReadOnlyList<string>> cells,
        string? note = null)
    {
        if (status == PgQueryDetailStatus.Ok && rows.Count > 0)
        {
            return new(key, title, title, status, null, note, new PgQueryDetailTable(headers, rows.Select(cells).ToList()));
        }

        /* Anything else, an ok with no rows included, says why in words and shows no grid. */
        var text = status == PgQueryDetailStatus.Ok
            ? "No rows."
            : string.IsNullOrWhiteSpace(message) ? DefaultMessage(status) : message;
        return new(key, title, status == PgQueryDetailStatus.Ok ? title : $"{title} ({StatusLabel(status)})", status, text, null, null);
    }

    private static string One(double? value) =>
        value is { } v && double.IsFinite(v) ? v.ToString("N1", CultureInfo.CurrentCulture) : PgDisplay.NotApplicableText;

    private static string Two(double? value) =>
        value is { } v && double.IsFinite(v) ? v.ToString("N2", CultureInfo.CurrentCulture) : PgDisplay.NotApplicableText;

    private static string Text(string? value) => string.IsNullOrEmpty(value) ? PgDisplay.NotApplicableText : value;

    /// <summary>The two stored plans of each plan change (#12805). A change with a plan that is not stored, or a hash it lacks, is left out.</summary>
    internal static IReadOnlyList<(PgDisplay.CapturedPlanRow From, PgDisplay.CapturedPlanRow To)> ComparablePlans(
        IReadOnlyList<PgQueryDetailPlanChange> changes, IReadOnlyList<PgDisplay.CapturedPlanRow> plans)
    {
        var pairs = new List<(PgDisplay.CapturedPlanRow, PgDisplay.CapturedPlanRow)>();
        foreach (var change in changes)
        {
            var from = plans.FirstOrDefault(p => p.PlanHash == change.FromPlanHash && p.PlanJson.Length > 0);
            var to = plans.FirstOrDefault(p => p.PlanHash == change.ToPlanHash && p.PlanJson.Length > 0);
            if (from is not null && to is not null)
                pairs.Add((from, to));
        }

        return pairs;
    }

    /// <summary>Every part of the answer in the order the window lists them.</summary>
    internal static IReadOnlyList<PgQueryDetailSection> Build(PgQueryDetail d)
    {
        var sections = new List<PgQueryDetailSection>
        {
            Make("databases", "Databases", d.Status, d.Message, d.Databases,
                ["Database", "Calls", "Total", "Mean", "Max", "Rows returned", "Shared hit", "Shared read", "Temp read", "Temp written", "WAL"],
                r => [
                    r.DatabaseName ?? string.Create(CultureInfo.InvariantCulture, $"database {r.DatabaseId}"),
                    PgDisplay.Count(r.Calls), PgDisplay.Milliseconds(r.TotalExecTimeMs),
                    Two(r.MeanExecTimeMs ?? (r.Calls > 0 ? (double)r.TotalExecTimeMs / r.Calls : null)), Two(r.MaxExecTimeMs), PgDisplay.Count(r.RowsReturned),
                    PgDisplay.Blocks(r.SharedBlocksHit), PgDisplay.Blocks(r.SharedBlocksRead), PgDisplay.Blocks(r.TempBlocksRead),
                    PgDisplay.Blocks(r.TempBlocksWritten), r.WalBytes is { } wal ? PgDisplay.Bytes(wal) : PgDisplay.NotApplicableText],
                d.DatabasesTruncated ? $"Showing {d.Databases.Count.ToString(CultureInfo.CurrentCulture)} of {d.DatabasesTotal.ToString(CultureInfo.CurrentCulture)} databases. The totals above cover all of them." : null),
        };

        var (duration, resources) = d.Series.Value;
        sections.Add(Make("series", "Duration", d.Series.Status, d.Series.Message, duration,
            ["Time", "Calls", "Total (ms)", "Mean (ms)", "Peak mean (ms)", "Calls per second"],
            p => [PgDisplay.Timestamp(p.CollectionTimeUtc), PgDisplay.Count(p.Calls), One(p.TotalExecMs), Two(p.MeanExecMs), Two(p.PeakMeanExecMs), Two(p.CallsPerSecond)]));
        sections.Add(Make("resources", "Rows, temp and WAL", d.Series.Status, d.Series.Message, resources,
            ["Time", "Rows", "Temp read", "Temp written", "WAL", "Counter resets"],
            b => [PgDisplay.Timestamp(b.BucketStartUtc), PgDisplay.Count(b.Rows), PgDisplay.Blocks(b.TempBlksRead), PgDisplay.Blocks(b.TempBlksWritten),
                b.WalBytes is { } wal ? PgDisplay.Bytes(wal) : PgDisplay.NotApplicableText, PgDisplay.Count(b.CounterResets)]));

        var waits = d.Waits.Value;
        sections.Add(Make("waits", "Waits", d.Waits.Status, d.Waits.Message, waits?.Events ?? [],
            ["Event type", "Event", "Samples"],
            w => [Text(w.EventType), Text(w.Event), PgDisplay.Count(w.SampleCount)],
            waits is null ? null : $"{PgDisplay.Count(waits.Samples)} samples of this statement in the window."));

        /* #12055: the waits Performance Insights stored for this queryid, a source apart from the sampler's above. A detail built without the part says nothing. */
        if (d.InsightsWaits is { } insights)
        {
            var insightsWaits = insights.Value;
            sections.Add(Make("insights_waits", "Performance Insights waits", insights.Status, insights.Message, insightsWaits?.Events ?? [],
                ["Event type", "Event", "Session-seconds", "% of statement"],
                w => [Text(w.EventType), Text(w.Event), Two(w.SessionSeconds), One(insightsWaits is { SessionSeconds: > 0 } ? w.SessionSeconds / insightsWaits.SessionSeconds * 100 : null)],
                insightsWaits is null ? null : $"{Two(insightsWaits.SessionSeconds)} session-seconds of this statement in the window" + (insightsWaits.Truncated ? $", the busiest {PgDisplay.Count(insightsWaits.Events.Count)} events shown." : ".")));
        }

        var kcache = d.Kcache.Value is { } k ? new[] { k } : Array.Empty<PgQueryDetailKcache>();
        sections.Add(Make("kcache", "OS CPU and I/O", d.Kcache.Status, d.Kcache.Message, kcache,
            ["User CPU (ms)", "System CPU (ms)", "Read", "Written", "Databases"],
            r => [One(r.UserMs), One(r.SystemMs), PgDisplay.Bytes(r.ReadBytes), PgDisplay.Bytes(r.WriteBytes), r.Databases.ToString(CultureInfo.CurrentCulture)],
            d.Kcache.Message));

        sections.Add(Make("plans", "Plans", d.Plans.Status, d.Plans.Message, d.Plans.Value,
            ["Plan hash", "Top node", "Source", "Nodes", "Captures", "Total (ms)", "Max (ms)", "Avg (ms)", "First seen", "Last seen"],
            p => [Text(p.PlanHash), Text(p.TopNodeType), p.PlanSource == PgPlanCaptureSource.Generic ? "Estimated" : "Actual", p.NodeCount.ToString(CultureInfo.CurrentCulture), PgDisplay.Count(p.Captures), One(p.TotalDurationMs),
                One(p.MaxDurationMs), One(p.AvgDurationMs), PgDisplay.Timestamp(p.FirstSeen), PgDisplay.Timestamp(p.LastSeen)]));

        /* The plan changes carry no status of their own: they follow the plans part, and one shape is an empty answer rather than a gap. */
        var changesStatus = d.Plans.Status != PgQueryDetailStatus.Ok
            ? d.Plans.Status
            : d.PlanChanges.Count > 0 ? PgQueryDetailStatus.Ok : PgQueryDetailStatus.Empty;
        sections.Add(Make("plan_changes", "Plan changes", changesStatus,
            d.Plans.Status != PgQueryDetailStatus.Ok ? d.Plans.Message : "The statement kept one plan shape in this window.", d.PlanChanges,
            ["When", "From plan", "To plan"],
            c => [PgDisplay.Timestamp(c.At), Text(c.FromPlanHash), Text(c.ToPlanHash)]));

        var regression = d.Regression.Value is { } g ? new[] { g } : Array.Empty<PgQueryDetailRegression>();
        sections.Add(Make("regression", "Plan change effect", d.Regression.Status, d.Regression.Message, regression,
            ["Flip time", "Calls before", "Calls after", "Mean before (ms)", "Mean after (ms)", "Ratio", "Plan hashes"],
            r => [PgDisplay.Timestamp(r.FlipTimeUtc), PgDisplay.Count(r.CallsBefore), PgDisplay.Count(r.CallsAfter), Two(r.MeanBeforeMs), Two(r.MeanAfterMs), Two(r.Ratio),
                PgDisplay.Count(r.HashCount)]));

        sections.Add(Make("predicates", "Predicates", d.Predicates.Status, d.Predicates.Message, d.Predicates.Value,
            ["Database", "Table", "Column", "Operator", "Samples", "Rows evaluated", "Rows filtered", "Filtered %", "Worst estimate error"],
            r => [Text(r.DatabaseName), Text(string.Join('.', new[] { r.SchemaName, r.TableName }.Where(s => !string.IsNullOrEmpty(s)))), Text(r.ColumnName), Text(r.Operator),
                PgDisplay.Count(r.SampleCount), PgDisplay.Count(r.RowsEvaluated), PgDisplay.Count(r.RowsFiltered), One(r.FilteredPct), Two(r.WorstEstimateErrorRatio)],
            d.PredicatesTruncated ? $"Showing {d.Predicates.Value.Count.ToString(CultureInfo.CurrentCulture)} of {d.PredicatesTotal.ToString(CultureInfo.CurrentCulture)} predicates." : null));

        sections.Add(Make("findings", "Findings", d.Findings.Status, d.Findings.Message, d.Findings.Value,
            ["Analyzed", "Severity", "Confidence", "Category", "Finding"],
            f => [PgDisplay.Timestamp(f.AnalysisTime), Two(f.Severity), Two(f.Confidence), Text(f.Category), Text(FactAdvice.ReadableStoryText(f.StoryText))]));

        return sections;
    }
}
