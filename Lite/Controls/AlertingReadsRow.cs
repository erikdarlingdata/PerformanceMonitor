/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>The web's Alerting Reads tiles as one grid row, from this process's counter (#12805).</summary>
internal sealed record AlertingReadsRow(
    string ServerFailures, string Passes, string ServiceFailures, string? Read, string? RanFor, string? Newest,
    string FleetFailures, string? FleetRead, string? FleetRanFor, string? FleetNewest,
    string? ServiceRead, string? ServiceRanFor, string? ServiceNewest, string Retried, string ServiceRetried, string CountingSince)
{
    public DateTime? NewestUtc { get; init; }
    public DateTime? FleetNewestUtc { get; init; }
    public DateTime? ServiceNewestUtc { get; init; }
    public DateTime CountingSinceUtc { get; init; }

    internal static AlertingReadsRow From(AlertReadFailureCounter.Reading r, ServerClock? clock)
    {
        string? When(DateTime? utc) => utc is null ? null : CollectionHealthTime.Format(utc.Value, clock);
        static string? Ms(long? ms) => ms is null ? null : SweepPressurePanel.FormatMs(ms.Value);
        static string Int(long value) => SweepPressurePanel.FormatInteger(value);

        return new AlertingReadsRow(
            Int(r.ServerReadFailures), Int(r.ServerAlertPasses), Int(r.InstanceReadFailures),
            r.LastFailureRead, Ms(r.LastFailureElapsedMs), When(r.LastFailureAtUtc),
            Int(r.FleetReadFailures), r.FleetLastFailureRead, Ms(r.FleetLastFailureElapsedMs), When(r.FleetLastFailureAtUtc),
            r.InstanceLastFailureRead, Ms(r.InstanceLastFailureElapsedMs), When(r.InstanceLastFailureAtUtc),
            Int(r.ServerRetriedReads), Int(r.InstanceRetriedReads), CollectionHealthTime.Format(r.CountingSinceUtc, clock))
        {
            NewestUtc = r.LastFailureAtUtc,
            FleetNewestUtc = r.FleetLastFailureAtUtc,
            ServiceNewestUtc = r.InstanceLastFailureAtUtc,
            CountingSinceUtc = r.CountingSinceUtc,
        };
    }
}
