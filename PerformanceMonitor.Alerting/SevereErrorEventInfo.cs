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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// One severe engine error the Severe Error alert judges (#8890): an <c>error_reported</c> event from the <c>system_health</c> session, stored by the
/// system_health collector and shredded by <see cref="SystemHealthParser.ParseSevereError"/>. <see cref="EventTimeUtc"/> is the event's own time (XE timestamps
/// are UTC), <see cref="CollectedAtUtc"/> when the collector stored it. <see cref="DatabaseName"/> is the name the event's database id carried at the error's
/// time, empty when the error has no database context.
/// </summary>
public sealed record SevereErrorEventInfo(
    DateTime EventTimeUtc,
    int ErrorNumber,
    int Severity,
    int? State,
    string? Message,
    string DatabaseName,
    DateTime CollectedAtUtc);

/// <summary>
/// The read-side rule of the Severe Error alert (#8890), shared by both read adapters so Lite and Darling page on the same errors.
/// </summary>
public static class SevereErrorAlertRule
{
    /// <summary>The lowest severity that pages. <c>system_health</c> captures every error at severity 20 or higher.</summary>
    public const int MinimumSeverity = 20;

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
    /// The qualifying errors in a set of stored <c>error_reported</c> events, each event once. The collector can store the same ring-buffer event more than
    /// once, so an event is kept once per (event time, error number, state, message), the copy stored first. <paramref name="resolveDatabase"/> names the
    /// database id at the error's time; null leaves the name empty.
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
}
