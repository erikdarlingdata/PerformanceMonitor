/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Common;

/// <summary>
/// The optional <c>as_of</c> of a read that answers with one snapshot (#13582): the newest at or before that time, never a newer one.
/// The search goes back a fixed time, so the store reads a few chunks or archive files and not the whole history.
/// </summary>
public static class AsOfSnapshot
{
    /// <summary>For the hourly collectors (<c>database_size_stats</c>, <c>pvs_stats</c>).</summary>
    public static readonly TimeSpan HourlyLookback = TimeSpan.FromHours(48);

    /// <summary>For <c>file_io_stats</c>, whose interval cannot be set above 30 minutes.</summary>
    public static readonly TimeSpan FileIoLookback = TimeSpan.FromHours(2);

    /// <summary>For the newest memory snapshot and the newest collection in <c>get_server_summary</c>, whose collectors run every few minutes.</summary>
    public static readonly TimeSpan ServerSummaryLookback = TimeSpan.FromHours(48);

    /// <summary>For the availability group and distributed availability group collectors, which run every few minutes.</summary>
    public static readonly TimeSpan AvailabilityGroupLookback = TimeSpan.FromHours(48);

    /// <summary>Reads <paramref name="asOf"/>: null in <paramref name="atUtc"/> when nothing was sent. Returns the refusal, or null.</summary>
    public static string? Resolve(string? asOf, out DateTime? atUtc)
    {
        var refusal = McpHelpers.ResolveAsOf(asOf, out var endUtc);
        atUtc = refusal is null && !string.IsNullOrWhiteSpace(asOf) ? endUtc : null;
        return refusal;
    }

    /// <summary>The end of a trend beside the snapshot: the time sent, or now.</summary>
    public static DateTime EndOrNow(DateTime? atUtc) => atUtc ?? DateTime.UtcNow;

    /// <summary>The <c>unavailable</c> sentence when <paramref name="lookback"/> before <paramref name="atUtc"/> holds no snapshot.</summary>
    public static string NoneMessage(string what, TimeSpan lookback, DateTime atUtc) =>
        string.Create(CultureInfo.InvariantCulture,
            $"No {what} snapshot was collected in the {lookback.TotalMinutes / 60:0.##} hours up to {McpHelpers.FormatUtcInstant(atUtc)}.");
}
