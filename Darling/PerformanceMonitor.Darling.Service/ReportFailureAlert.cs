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
using System.IO;
using System.Linq;
using System.Xml;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The pure half of the "Report Failure" alert (#1119): which stored executions are news, how they group into reports, and the card. No store
/// and no clock, so it is tested directly. The evaluator half (the read, the mark, the cooldown, the mute) is
/// <c>DarlingSelfAlertEvaluator.ApplyReportFailuresAsync</c>.
///
/// <para><b>What fires.</b> An execution in <c>collect.ssrs_execution_log</c> whose status is not <c>rsSuccess</c>. The report server logs a
/// status code, not the error text: the text is only in its trace log files, which are not collected.</para>
///
/// <para><b>One problem is one report.</b> Failures group by the catalog database and the report's path, never by status: one slow report is
/// logged under several statuses, and one status covers both a broken query and a slow report, so the status would split one problem and
/// still not separate two. The card shows each report's statuses with their counts. Each report is its own incident (its own dedup key), so a
/// webhook consumer that opens a ticket per incident opens one per report, not one per server.</para>
/// </summary>
public static class ReportFailureAlert
{
    /// <summary>The metric name. A webhook automation key: a consumer routes on it.</summary>
    public const string Metric = "Report Failure";

    /// <summary>The shipped lookback, in minutes.</summary>
    public const int DefaultLookbackMinutes = ReportFailureLookback.DefaultMinutes;

    public const int MinLookbackMinutes = ReportFailureLookback.MinMinutes;

    public const int MaxLookbackMinutes = ReportFailureLookback.MaxMinutes;

    /// <summary>The lookback as the alert reads it: 1 to 1440 minutes.</summary>
    public static int ClampLookback(int minutes) => ReportFailureLookback.Clamp(minutes);

    /// <summary>The reports the card lists; the rest are counted in a trailing item.</summary>
    public const int MaxShownReports = 5;

    /// <summary>The most failed executions one pass reads for one server.</summary>
    public const int MaxRowsPerRead = 1000;

    /// <summary>The path <c>ExecutionLog3</c> gives an execution whose catalog item it could not resolve.</summary>
    public const string UnknownItemPath = "Unknown";

    /// <summary>The distinct user names a card item lists before it counts the rest.</summary>
    public const int MaxShownUsers = 3;

    /// <summary>The datasets a card item lists.</summary>
    public const int MaxShownDatasets = 5;

    /// <summary>The characters of the cleaned parameter list a card item keeps.</summary>
    public const int ParametersMaxLength = 500;

    /// <summary>The characters of a report path, user, instance, execution id or dataset name the alert text keeps (<see cref="Display"/>).</summary>
    public const int DisplayMaxLength = 200;

    /// <summary>
    /// A value the report server wrote, for the alert text (#1119): control characters (line breaks included) become spaces, so a path or a
    /// user name cannot start a line of its own in a message, and the text is cut to <paramref name="maxLength"/> with <c>...</c>, so one
    /// long path cannot push a channel past its field limit. A cut that would end on the high half of a surrogate pair ends one unit
    /// earlier, so the text never ends on a lone surrogate. The incident key and the mute pattern read the stored path, never this.
    /// </summary>
    public static string Display(string? text, int maxLength = DisplayMaxLength)
    {
        var folded = Fold(text);
        if (folded.Length <= maxLength)
        {
            return folded;
        }

        var cut = maxLength > 0 && char.IsHighSurrogate(folded[maxLength - 1]) ? maxLength - 1 : maxLength;
        return folded[..cut] + "...";
    }

    /// <summary>
    /// A value the report server wrote with its control characters (line breaks included) turned into spaces and its ends trimmed, whole:
    /// the text <see cref="Display"/> cuts. Two values are the same value when they fold to the same text, however long.
    /// </summary>
    private static string Fold(string? text)
    {
        if (string.IsNullOrEmpty(text))
        {
            return string.Empty;
        }

        return string.Create(text.Length, text, static (span, source) =>
        {
            for (var i = 0; i < source.Length; i++)
            {
                var c = source[i];
                span[i] = char.IsControl(c) || c == '\u2028' || c == '\u2029' ? ' ' : c;
            }
        }).Trim();
    }

    /// <summary>The threshold text of every fire.</summary>
    public const string ThresholdText = "Status other than " + SsrsExecutionLogCollector.SuccessStatus;

    /// <summary>One stored failed execution, as the evaluator's read returns it.</summary>
    public sealed record Failure(
        DateTime CollectedAtUtc,
        string DatabaseName,
        string? InstanceName,
        string? ItemPath,
        string? UserName,
        string? ExecutionId,
        string? RequestType,
        string? Format,
        string? ItemAction,
        DateTime TimeStart,
        DateTime TimeEnd,
        int? UtcOffsetMinutes,
        int? TimeDataRetrievalMs,
        int? TimeProcessingMs,
        int? TimeRenderingMs,
        string? Source,
        string Status,
        long? RowCount,
        string? Parameters,
        string? AdditionalInfo)
    {
        /// <summary>The end in UTC, or null when the row has no offset.</summary>
        public DateTime? EndUtc => AlertTimestamp.ToUtc(TimeEnd, UtcOffsetMinutes);

        /// <summary>The report's path, <see cref="UnknownItemPath"/> when the log has none.</summary>
        public string ReportPath => string.IsNullOrWhiteSpace(ItemPath) ? UnknownItemPath : ItemPath;
    }

    /// <summary>The failures of one report in one pass, newest first.</summary>
    public sealed record ReportGroup(string DatabaseName, string ReportPath, IReadOnlyList<Failure> Failures)
    {
        public Failure Newest => Failures[0];

        public Failure Oldest => Failures[^1];

        /// <summary>The report has an identity (an incident and a mute pattern): its path is not <see cref="UnknownItemPath"/>.</summary>
        public bool IsKnown => !string.Equals(ReportPath, UnknownItemPath, StringComparison.OrdinalIgnoreCase);

        /// <summary>Each status with its count, the most frequent first, then by name.</summary>
        public IReadOnlyList<(string Status, int Count)> Statuses =>
            Failures
                .GroupBy(f => f.Status, StringComparer.Ordinal)
                .Select(g => (Status: g.Key, Count: g.Count()))
                .OrderByDescending(s => s.Count)
                .ThenBy(s => s.Status, StringComparer.Ordinal)
                .ToList();
    }

    /// <summary>Whether a status is a failure. The whole value is compared: <c>rrRenderingError</c> has another prefix.</summary>
    public static bool Qualifies(string? status) =>
        !string.IsNullOrEmpty(status) && !string.Equals(status, SsrsExecutionLogCollector.SuccessStatus, StringComparison.Ordinal);

    /// <summary>
    /// Whether a failure is news: it ended no longer than <paramref name="lookbackMinutes"/> before the store first had it. The collector's first
    /// pass stores up to a day of log, and turning the alert on must not page for yesterday. Judged against the collection time, not the
    /// clock, so a failure held through a cooldown stays news. A row with no offset cannot be placed in UTC and is news.
    /// </summary>
    public static bool IsNews(Failure failure, int lookbackMinutes)
    {
        ArgumentNullException.ThrowIfNull(failure);

        return failure.EndUtc is not DateTime endUtc
            || failure.CollectedAtUtc - endUtc <= TimeSpan.FromMinutes(ClampLookback(lookbackMinutes));
    }

    /// <summary>
    /// The failures once each. One execution can be stored twice when a watermark is discarded and the log read again; the stored row's identity
    /// is the catalog, the execution id, both times, the action and the format, because one execution id repeats inside a session.
    /// </summary>
    public static IReadOnlyList<Failure> Distinct(IEnumerable<Failure> failures)
    {
        ArgumentNullException.ThrowIfNull(failures);

        var seen = new HashSet<(string, string?, DateTime, DateTime, string?, string?)>();
        var result = new List<Failure>();
        foreach (var f in failures)
        {
            if (seen.Add((f.DatabaseName.ToUpperInvariant(), f.ExecutionId, f.TimeStart, f.TimeEnd, f.ItemAction, f.Format)))
            {
                result.Add(f);
            }
        }

        return result;
    }

    /// <summary>
    /// The failures by report (catalog database and path, compared without case like the catalog), each report's failures newest first. Reports
    /// are ranked by their count of failures, then by their newest failure, then by path.
    /// </summary>
    public static IReadOnlyList<ReportGroup> GroupByReport(IEnumerable<Failure> failures)
    {
        ArgumentNullException.ThrowIfNull(failures);

        return failures
            .GroupBy(f => (Database: f.DatabaseName.ToUpperInvariant(), Path: f.ReportPath.ToUpperInvariant()))
            .Select(g =>
            {
                var ordered = g.OrderByDescending(f => f.TimeEnd).ThenByDescending(f => f.CollectedAtUtc).ToList();
                return new ReportGroup(ordered[0].DatabaseName, ordered[0].ReportPath, ordered);
            })
            .OrderByDescending(g => g.Failures.Count)
            .ThenByDescending(g => g.Newest.TimeEnd)
            .ThenBy(g => g.ReportPath, StringComparer.OrdinalIgnoreCase)
            .ToList();
    }

    /// <summary>
    /// The report's incident: one per report, keyed on the server, the catalog database and the report's path (two catalogs on one instance can
    /// hold the same path). Not the status, the report server node, the user, the parameters or any time: they change from run to run. Null for
    /// an <see cref="UnknownItemPath"/> report, as for an unknown query hash: one key for every such failure would merge unrelated reports.
    /// </summary>
    public static AlertIncident? Incident(string serverName, ReportGroup group)
    {
        ArgumentNullException.ThrowIfNull(group);

        return group.IsKnown
            ? AlertFingerprint.ForKey(
                serverName, AlertFingerprint.Report, group.DatabaseName + ":" + group.ReportPath,
                new[] { group.ReportPath }, occurrenceCount: group.Failures.Count, database: group.DatabaseName)
            : null;
    }

    /// <summary>The mute context of one report: the rule's statement pattern is matched against the report's path.</summary>
    public static AlertMuteContext MuteContext(string serverName, int? serverId, ReportGroup group)
    {
        ArgumentNullException.ThrowIfNull(group);

        return new AlertMuteContext
        {
            ServerName = serverName,
            ServerId = serverId,
            MetricName = Metric,
            DatabaseName = group.DatabaseName,
            QueryText = group.ReportPath,
        };
    }

    /// <summary>The fire's current value: <c>3 report failures in 2 reports: /Sales/Daily, /HR/Headcount</c>.</summary>
    public static string CurrentValue(IReadOnlyList<ReportGroup> groups)
    {
        ArgumentNullException.ThrowIfNull(groups);

        var failures = groups.Sum(g => g.Failures.Count);
        var names = string.Join(", ", groups.Take(MaxShownReports).Select(g => Display(g.ReportPath)));
        var more = groups.Count > MaxShownReports ? $" and {groups.Count - MaxShownReports} more" : string.Empty;
        return string.Create(CultureInfo.InvariantCulture,
            $"{failures} report {(failures == 1 ? "failure" : "failures")} in {groups.Count} {(groups.Count == 1 ? "report" : "reports")}: {names}{more}");
    }

    /// <summary>The fire's short message: the leading report and its newest status, then the totals.</summary>
    public static string ShortMessage(IReadOnlyList<ReportGroup> groups)
    {
        ArgumentNullException.ThrowIfNull(groups);

        var lead = groups[0];
        var failures = groups.Sum(g => g.Failures.Count);
        var others = failures - lead.Failures.Count;
        var tail = others > 0 ? string.Create(CultureInfo.InvariantCulture, $" (+{others} more in {groups.Count - 1} other {(groups.Count == 2 ? "report" : "reports")})") : string.Empty;
        return string.Create(CultureInfo.InvariantCulture,
            $"{Display(lead.ReportPath)} failed {lead.Failures.Count}x ({Display(lead.Newest.Status, 60)}){tail}");
    }

    /// <summary>
    /// The card: one item per report (at most <see cref="MaxShownReports"/>), then a "+N more reports" item, then the incidents of the reports
    /// shown. Every value of an item comes from the report's newest failure, except the counts, the statuses, the window and the users.
    /// </summary>
    /// <param name="judge">The statement filter for each parameter value (<see cref="SensitiveStatements.Text"/> in the service).</param>
    public static AlertContext BuildContext(string serverName, IReadOnlyList<ReportGroup> groups, Func<string?, string?> judge)
    {
        ArgumentNullException.ThrowIfNull(groups);
        ArgumentNullException.ThrowIfNull(judge);

        var context = new AlertContext();
        var shown = groups.Take(MaxShownReports).ToList();
        foreach (var g in shown)
        {
            context.Details.Add(BuildItem(serverName, g, judge));
        }

        if (groups.Count > MaxShownReports)
        {
            var rest = groups.Count - MaxShownReports;
            context.Details.Add(new AlertDetailItem
            {
                Heading = string.Create(CultureInfo.InvariantCulture, $"+{rest} more {(rest == 1 ? "report" : "reports")}"),
                Fields = new(),
            });
        }

        AlertIncidentRenderer.Apply(context, shown.Select(g => Incident(serverName, g)).Where(i => i is not null).Select(i => i!).ToList());
        return context;
    }

    /// <summary>One report's card item. The labels <c>User Name</c> and <c>Parameters</c> are the ones the agent data masker classes.</summary>
    public static AlertDetailItem BuildItem(string serverName, ReportGroup group, Func<string?, string?> judge)
    {
        ArgumentNullException.ThrowIfNull(group);
        ArgumentNullException.ThrowIfNull(judge);

        var newest = group.Newest;
        var item = new AlertDetailItem
        {
            Heading = Display(group.ReportPath),
            Fields = new(),
            OwnerDedupKey = Incident(serverName, group)?.DedupKey, /* #10433 */
        };

        item.Fields.Add(("Report", Display(group.ReportPath)));
        item.Fields.Add(("Status", string.Join(", ", group.Statuses.Select(s =>
            group.Statuses.Count == 1 ? Display(s.Status, 60) : string.Create(CultureInfo.InvariantCulture, $"{Display(s.Status, 60)} {s.Count}")))));
        item.Fields.Add(("Failures", group.Failures.Count == 1
            ? string.Create(CultureInfo.InvariantCulture, $"1, at {Instant(newest)}")
            : string.Create(CultureInfo.InvariantCulture, $"{group.Failures.Count}, first {Instant(group.Oldest)}, last {Instant(newest)}")));

        /* the names are told apart whole, then cut for the text: two names that share their first DisplayMaxLength characters are two users */
        var users = group.Failures.Select(f => Fold(f.UserName)).Where(u => u.Length > 0).Distinct(StringComparer.OrdinalIgnoreCase).ToList();
        if (users.Count > 0)
        {
            var listed = string.Join(", ", users.Take(MaxShownUsers).Select(u => Display(u)));
            item.Fields.Add(("User Name", users.Count > MaxShownUsers
                ? string.Create(CultureInfo.InvariantCulture, $"{listed} +{users.Count - MaxShownUsers}")
                : listed));
        }

        var request = string.Join(", ", new[] { newest.RequestType, newest.ItemAction, newest.Format, newest.Source }.Select(v => Display(v, 60)).Where(v => v.Length > 0));
        if (request.Length > 0)
        {
            item.Fields.Add(("Request", request));
        }

        item.Fields.Add(("Duration", Duration(newest)));
        if (newest.RowCount is long rows)
        {
            item.Fields.Add(("Rows", rows.ToString("N0", CultureInfo.InvariantCulture)));
        }

        var info = ParseAdditionalInfo(newest.AdditionalInfo);
        if (info.Datasets.Count > 0)
        {
            item.Fields.Add(("Datasets", string.Join("; ", info.Datasets.Take(MaxShownDatasets).Select(d =>
                string.Create(CultureInfo.InvariantCulture,
                    $"{Display(d.Name)}: {(d.RowsRead is long r ? r.ToString("N0", CultureInfo.InvariantCulture) : "?")} rows, {(d.RetrievalMs is long ms ? ms.ToString("N0", CultureInfo.InvariantCulture) : "?")} ms")))));
        }

        if (info.ProcessingMemoryKb is long kb and > 0)
        {
            item.Fields.Add(("Memory Estimate", string.Create(CultureInfo.InvariantCulture, $"processing {kb:N0} KB")));
        }

        if (CleanParameters(newest.Parameters, judge) is string parameters)
        {
            item.Fields.Add(("Parameters", parameters));
        }

        var execution = new List<string>();
        if (!string.IsNullOrWhiteSpace(newest.ExecutionId))
        {
            execution.Add("ID " + Display(newest.ExecutionId, 60));
        }

        if (!string.IsNullOrWhiteSpace(newest.InstanceName))
        {
            execution.Add("report server " + Display(newest.InstanceName));
        }

        execution.Add("catalog " + Display(group.DatabaseName));
        item.Fields.Add(("Execution", string.Join(", ", execution)));
        return item;
    }

    /// <summary>
    /// The parameters for the card: the log's URL-encoded <c>name=value&amp;...</c> list with the null ones (<c>name:isnull=true</c>) and the
    /// empty ones left out, decoded, each <c>name=value</c> pair judged on its own by <paramref name="judge"/> so one credential-like pair does
    /// not hide the others, joined as <c>name=value; name=value</c> and cut to <see cref="ParametersMaxLength"/> after the judging. Null when nothing is left.
    /// </summary>
    public static string? CleanParameters(string? raw, Func<string?, string?> judge)
    {
        ArgumentNullException.ThrowIfNull(judge);

        if (string.IsNullOrWhiteSpace(raw))
        {
            return null;
        }

        var parts = new List<string>();
        foreach (var pair in raw.Split('&', StringSplitOptions.RemoveEmptyEntries))
        {
            var equals = pair.IndexOf('=', StringComparison.Ordinal);
            var name = SsrsExecutionLogCollector.Decode(equals < 0 ? pair : pair[..equals]).Trim();
            var value = equals < 0 ? string.Empty : SsrsExecutionLogCollector.Decode(pair[(equals + 1)..]);
            if (name.Length == 0 || value.Length == 0 || name.EndsWith(":isnull", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            // a credential-like name withholds its value, then the whole pair is judged, as the collector judges it
            if (SsrsExecutionLogCollector.IsSensitiveParameterName(name))
            {
                parts.Add(name + "=" + SsrsExecutionLogCollector.WithheldValue);
                continue;
            }

            var shown = name + "=" + value;
            var judged = judge(shown);
            parts.Add(string.Equals(judged, shown, StringComparison.Ordinal) ? shown : name + "=" + SsrsExecutionLogCollector.WithheldValue);
        }

        return parts.Count == 0 ? null : AlertContextBuilders.TruncateText(string.Join("; ", parts), ParametersMaxLength);
    }

    /// <summary>One dataset of the execution, as <c>AdditionalInfo</c> reports it.</summary>
    public sealed record DatasetInfo(string Name, long? RowsRead, long? RetrievalMs);

    /// <summary>What the card takes from <c>AdditionalInfo</c>.</summary>
    public sealed record AdditionalInfoFacts(IReadOnlyList<DatasetInfo> Datasets, long? ProcessingMemoryKb)
    {
        public static AdditionalInfoFacts None { get; } = new(Array.Empty<DatasetInfo>(), null);
    }

    /// <summary>
    /// The datasets (name, rows read, data retrieval time) and the processing memory estimate from the execution's <c>AdditionalInfo</c> XML.
    /// Tolerant: the text can be cut at the collector's cap, so a broken document gives what was read before the break, and anything else
    /// unreadable gives nothing. Never throws.
    /// </summary>
    public static AdditionalInfoFacts ParseAdditionalInfo(string? xml)
    {
        if (string.IsNullOrWhiteSpace(xml))
        {
            return AdditionalInfoFacts.None;
        }

        var datasets = new List<DatasetInfo>();
        long? memoryKb = null;
        var path = new List<string>();
        string? name = null;
        long? rowsRead = null;
        long? retrievalMs = null;
        var settings = new XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit, XmlResolver = null, IgnoreComments = true, IgnoreWhitespace = true };
        try
        {
            using var reader = XmlReader.Create(new StringReader(xml), settings);
            while (reader.Read())
            {
                if (reader.NodeType == XmlNodeType.Element)
                {
                    if (reader.LocalName == "DataSet")
                    {
                        name = null;
                        rowsRead = null;
                        retrievalMs = null;
                    }

                    if (!reader.IsEmptyElement)
                    {
                        path.Add(reader.LocalName);
                    }
                }
                else if (reader.NodeType == XmlNodeType.Text && path.Count > 0)
                {
                    var leaf = path[^1];
                    var parent = path.Count > 1 ? path[^2] : string.Empty;
                    if (parent == "DataSet")
                    {
                        switch (leaf)
                        {
                            case "Name":
                                name = reader.Value.Trim();
                                break;
                            case "RowsRead":
                                rowsRead = ParseLong(reader.Value);
                                break;
                            case "TotalTimeDataRetrieval":
                                retrievalMs = ParseLong(reader.Value);
                                break;
                        }
                    }
                    else if (parent == "EstimatedMemoryUsageKB" && leaf == "Processing")
                    {
                        memoryKb = ParseLong(reader.Value);
                    }
                }
                else if (reader.NodeType == XmlNodeType.EndElement && path.Count > 0)
                {
                    if (path[^1] == "DataSet" && !string.IsNullOrEmpty(name))
                    {
                        datasets.Add(new DatasetInfo(name, rowsRead, retrievalMs));
                    }

                    path.RemoveAt(path.Count - 1);
                }
            }
        }
        catch (XmlException)
        {
            /* A cut or malformed document: keep what was read before the break. */
        }

        return new AdditionalInfoFacts(datasets, memoryKb);
    }

    private static long? ParseLong(string text) =>
        long.TryParse(text.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var value) ? value : null;

    /// <summary>The failure's end, in UTC when the offset is known, else in the server's own clock, marked.</summary>
    private static string Instant(Failure failure) => AlertTimestamp.ForServerInstant(failure.TimeEnd, failure.UtcOffsetMinutes);

    /// <summary><c>4 min 12 s (data retrieval 250,100 ms, processing 1,900 ms, rendering 0 ms)</c>.</summary>
    private static string Duration(Failure failure)
    {
        var elapsed = failure.TimeEnd - failure.TimeStart;
        if (elapsed < TimeSpan.Zero)
        {
            elapsed = TimeSpan.Zero;
        }

        var total = (long)elapsed.TotalSeconds;
        var text = total >= 60
            ? string.Create(CultureInfo.InvariantCulture, $"{total / 60} min {total % 60} s")
            : string.Create(CultureInfo.InvariantCulture, $"{elapsed.TotalSeconds:0.###} s");
        var phases = new List<string>();
        if (failure.TimeDataRetrievalMs is int retrieval)
        {
            phases.Add(string.Create(CultureInfo.InvariantCulture, $"data retrieval {retrieval:N0} ms"));
        }

        if (failure.TimeProcessingMs is int processing)
        {
            phases.Add(string.Create(CultureInfo.InvariantCulture, $"processing {processing:N0} ms"));
        }

        if (failure.TimeRenderingMs is int rendering)
        {
            phases.Add(string.Create(CultureInfo.InvariantCulture, $"rendering {rendering:N0} ms"));
        }

        return phases.Count == 0 ? text : text + " (" + string.Join(", ", phases) + ")";
    }
}
