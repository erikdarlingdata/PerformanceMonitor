/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One delivered fire row of an open alert (#5825): its time, stored value, detail text and context (whose
/// <c>Route</c> record says which channels delivered and which route supplied each).</summary>
public sealed record DeliveredFireRow(DateTime AlertTimeUtc, double? CurrentValue, string? DetailText, string? ContextJson);

/// <summary>An open alert's delivered fire rows, newest first, and the time of its first delivered fire (#5825).</summary>
public sealed record DeliveredFireHistory(DateTime FirstFiredAtUtc, IReadOnlyList<DeliveredFireRow> Rows);

/// <summary>
/// Reads an open alert's delivered fires from alert history (#5825), so a clear handled after a service restart still
/// goes where its fire went. <see cref="PgAlertHistoryStore"/> is the implementation.
/// </summary>
public interface IDeliveredFireReader
{
    /// <summary>The delivered, unmuted fire rows of <paramref name="metricName"/> on <paramref name="serverKey"/> written
    /// after the alert's last resolution row (stored under <paramref name="resolutionTitle"/>), newest first and at most
    /// <see cref="PgAlertHistoryStore.OpenDeliveredFireRowCap"/>; null when there are none or the key does not
    /// identify its rows (a store-wide alert is found by its metric or its <c>alert_key</c>).
    /// With a <paramref name="subject"/> only that subject's fires and the fires that name none count, and another
    /// subject's resolution row does not close them (#13440). With <paramref name="firedBeforeUtc"/> only the fires before
    /// that time count, toward the cap and the first fire alike (#13586). Throws on a read failure.</summary>
    Task<DeliveredFireHistory?> GetOpenDeliveredFiresAsync(
        string serverKey, string metricName, string resolutionTitle, string? subject = null,
        DateTime? firedBeforeUtc = null, CancellationToken cancellationToken = default);
}

/// <summary>
/// The titles an alert's episode closes under: a fire is open when no row under any of them is newer. Capture Down closes as
/// "Capture Restored" or "Capture Cleared", so both readers take the pair from here.
/// </summary>
public static class AlertClosingTitles
{
    /// <summary>The two titles a Capture Down episode closes under.</summary>
    public static readonly string[] CaptureDown = { "Capture Restored", "Capture Cleared" };

    /// <summary>Every title the metric's episodes close under, given the one being written now.</summary>
    public static string[] For(string metricName, string resolutionTitle) =>
        string.Equals(metricName, "Capture Down", StringComparison.Ordinal) && Array.IndexOf(CaptureDown, resolutionTitle) >= 0
            ? CaptureDown
            : new[] { resolutionTitle };
}
