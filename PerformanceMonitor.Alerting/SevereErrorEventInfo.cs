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
using System.Text.RegularExpressions;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Alerting;

/// <summary>Where the Severe Error alert reads an error from (#14009). A set of these says which of the two reads cover a server.</summary>
[Flags]
public enum SevereErrorSources
{
    None = 0,

    /// <summary>The <c>system_health</c> session: severity 20 or higher, 823 and 824.</summary>
    SystemHealth = 1,

    /// <summary>The default trace: severity 19, which <c>system_health</c> does not capture.</summary>
    DefaultTrace = 2,
}

/// <summary>
/// One stored default trace row of the ErrorLog event class (#14009). <paramref name="EventTimeLocal"/> is the monitored server's own clock.
/// A row stored twice repeats its <paramref name="EventSequence"/>.
/// </summary>
public sealed record SevereErrorTraceRow(
    DateTime EventTimeLocal,
    int ErrorNumber,
    int Severity,
    int? State,
    string? Text,
    string? DatabaseName,
    long? EventSequence,
    DateTime CollectedAtUtc);

/// <summary>
/// One severe engine error the Severe Error alert judges (#8890): an <c>error_reported</c> event from the <c>system_health</c>
/// session, shredded by <see cref="SystemHealthParser.ParseSevereError"/>, or a default trace row (#14009). <see cref="EventTimeUtc"/> is the event's own time,
/// <see cref="CollectedAtUtc"/> when the collector stored it. <see cref="DatabaseName"/> is empty when the error has no database context.
/// </summary>
public sealed record SevereErrorEventInfo(
    DateTime EventTimeUtc,
    int ErrorNumber,
    int Severity,
    int? State,
    string? Message,
    string DatabaseName,
    DateTime CollectedAtUtc,
    SevereErrorSources Source = SevereErrorSources.SystemHealth);

/// <summary>
/// The read-side rule of the Severe Error alert (#8890), shared by both read adapters so Lite and Darling page on the same errors.
/// </summary>
public static partial class SevereErrorAlertRule
{
    /// <summary>The lowest severity that pages from <c>system_health</c>, which captures every error at severity 20 or higher.</summary>
    public const int MinimumSeverity = 20;

    /// <summary>The severity that pages from the default trace (#14009). Higher ones are left to <c>system_health</c>, so no error pages twice.</summary>
    public const int DefaultTraceSeverity = 19;

    /// <summary>The default trace's ErrorLog event class.</summary>
    public const int ErrorLogEventClass = 22;

    /// <summary>How long before the read's start a trace event may have happened and still page. A collector's first run stores the trace's whole
    /// history at once, so without this bound a new server would page for errors that are weeks old.</summary>
    public static readonly TimeSpan TraceEventReach = TimeSpan.FromDays(1);

    /// <summary>Error numbers that page whatever their severity: 823 (an operating system I/O error) and 824 (a logical consistency error on a page read).
    /// Both are logged at severity 24, so the severity bar already covers them; they are named so a change to the bar cannot drop them.</summary>
    public static IReadOnlySet<int> AlwaysPagedErrorNumbers { get; } = new HashSet<int> { 823, 824 };

    /// <summary>Severity at and above which the alert is Critical. 22 to 25 are table, database and hardware integrity errors.</summary>
    public const int CriticalSeverity = 22;

    /// <summary>True when the shredded event pages. The parser already drops severity below 16 and the benign connection-reset numbers.</summary>
    public static bool Qualifies(SevereErrorRecord record) =>
        record.EventTime is not null
        && record.ErrorNumber is { } number
        && record.Severity is { } severity
        && (severity >= MinimumSeverity || AlwaysPagedErrorNumbers.Contains(number));

    /// <summary>True when the error makes the alert Critical: 823, 824, or a severity of <see cref="CriticalSeverity"/> or higher.</summary>
    public static bool IsCritical(int errorNumber, int severity) =>
        AlwaysPagedErrorNumbers.Contains(errorNumber) || severity >= CriticalSeverity;

    /// <summary>
    /// The qualifying errors in a set of stored <c>error_reported</c> events, each once. The collector can store the same
    /// ring-buffer event more than once, so the first stored of each (event time, error number, state, message) is kept.
    /// <paramref name="resolveDatabase"/> names the database id at the error time, and null leaves the name empty.
    /// </summary>
    public static List<SevereErrorEventInfo> FromStoredEvents(
        IEnumerable<(string EventXml, DateTime CollectedAtUtc)> storedEvents,
        Func<int?, DateTime?, string>? resolveDatabase = null)
    {
        var seen = new HashSet<(DateTime, int, int?, string?)>();
        var result = new List<SevereErrorEventInfo>();
        foreach (var (eventXml, collectedAtUtc) in storedEvents.OrderBy(e => e.CollectedAtUtc))
        {
            var record = SystemHealthParser.ParseSevereError(eventXml);
            if (record is null || !Qualifies(record))
            {
                continue;
            }

            var eventTime = DateTime.SpecifyKind(record.EventTime!.Value, DateTimeKind.Utc);
            var number = record.ErrorNumber!.Value;
            if (!seen.Add((eventTime, number, record.State, record.Message)))
            {
                continue;
            }

            result.Add(new SevereErrorEventInfo(
                eventTime,
                number,
                record.Severity!.Value,
                record.State,
                record.Message,
                resolveDatabase?.Invoke(record.DatabaseId, record.EventTime) ?? string.Empty,
                DateTime.SpecifyKind(collectedAtUtc, DateTimeKind.Utc)));
        }

        return result;
    }

    /// <summary>
    /// The errors that page from stored default trace rows (#14009), each once, as its first stored copy. An error first stored before
    /// <paramref name="collectedSinceUtc"/> is left out, so <paramref name="rows"/> must reach back <see cref="TraceEventReach"/> before it for a
    /// later copy to be known as one. <paramref name="toUtc"/> converts the monitored server's own clock.
    /// </summary>
    public static List<SevereErrorEventInfo> FromTraceRows(
        IEnumerable<SevereErrorTraceRow> rows, Func<DateTime, DateTime> toUtc, DateTime collectedSinceUtc)
    {
        ArgumentNullException.ThrowIfNull(rows);
        ArgumentNullException.ThrowIfNull(toUtc);
        var seen = new HashSet<(DateTime, long?, int, int?, string?)>();
        var result = new List<SevereErrorEventInfo>();
        foreach (var row in rows.OrderBy(r => r.CollectedAtUtc))
        {
            if (row.Severity != DefaultTraceSeverity
                || AlwaysPagedErrorNumbers.Contains(row.ErrorNumber)
                || !seen.Add((row.EventTimeLocal, row.EventSequence, row.ErrorNumber, row.State, row.Text))
                || row.CollectedAtUtc < collectedSinceUtc)
            {
                continue;
            }

            var eventTime = DateTime.SpecifyKind(toUtc(row.EventTimeLocal), DateTimeKind.Utc);
            if (eventTime < collectedSinceUtc - TraceEventReach)
            {
                continue;
            }

            result.Add(new SevereErrorEventInfo(
                eventTime,
                row.ErrorNumber,
                row.Severity,
                row.State,
                TraceMessage(row.Text, row.ErrorNumber, row.Severity),
                row.DatabaseName ?? string.Empty,
                DateTime.SpecifyKind(row.CollectedAtUtc, DateTimeKind.Utc),
                SevereErrorSources.DefaultTrace));
        }

        return result;
    }

    /// <summary>
    /// The message in a trace row's text. The text is the error log's lines, each with a date and session in front, and the first line repeats the
    /// number, severity and state. That line is known by its numbers, since its words are in the server's language.
    /// </summary>
    private static string? TraceMessage(string? text, int errorNumber, int severity)
    {
        if (text is null)
        {
            return null;
        }

        var lines = text.Split('\n')
            .Select(line => ErrorLogLinePrefix().Replace(line, string.Empty).Trim())
            .Where(line => line.Length > 0)
            .ToList();
        if (lines.Count > 1
            && lines[0].Contains(errorNumber.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal)
            && lines[0].Contains(severity.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal))
        {
            lines.RemoveAt(0);
        }

        return string.Join(" ", lines);
    }

    [GeneratedRegex(@"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{2} \S+\s+", RegexOptions.CultureInvariant)]
    private static partial Regex ErrorLogLinePrefix();
}
