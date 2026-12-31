/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common.KnownPatterns;

/// <summary>
/// #6334: one operator-written known pattern, such as a nightly backup pushing High CPU. It is context beside matching alerts and never
/// mutes, pages or changes an alert.
/// <para>NULL <paramref name="ServerId"/>, <paramref name="MetricName"/> or <paramref name="TimeOfDay"/> means "any". The writes allow
/// an entry with no scope on purpose.</para>
/// <para><paramref name="TimeOfDay"/> is wall-clock time in <paramref name="TimeZone"/> (IANA id, NULL is UTC),
/// <paramref name="WindowMinutes"/> either side, because a local 02:00 job moves in UTC across daylight saving. <paramref name="ExpiresAtUtc"/> is naive UTC like a mute
/// rule's, NULL never expires. <paramref name="Note"/> (at most <see cref="KnownPatternMatcher.MaxNoteLength"/>
/// characters) is shown as context, never as an instruction. <paramref name="UpdatedBy"/> and
/// <paramref name="UpdatedAtUtc"/> are NULL until edited.</para>
/// </summary>
public sealed record KnownPattern(
    long Id,
    int? ServerId,
    string? MetricName,
    TimeOnly? TimeOfDay,
    string? TimeZone,
    int WindowMinutes,
    string Note,
    string? CreatedBy,
    DateTime CreatedAtUtc,
    DateTime? ExpiresAtUtc,
    string? UpdatedBy = null,
    DateTime? UpdatedAtUtc = null)
{
    /// <summary>What an edit sends back to say which version it opened: the time of the last edit, or of the add when there was none.</summary>
    public DateTime Version => UpdatedAtUtc ?? CreatedAtUtc;
}

/// <summary>How an edit of an entry ended. Only <see cref="Saved"/> wrote anything.</summary>
public enum KnownPatternEditResult
{
    Saved,
    Changed,
    Gone,
}
