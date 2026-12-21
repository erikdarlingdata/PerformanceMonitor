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
/// #6334: one operator-written known-pattern entry, such as "the backup job pushes High CPU every night at 02:00". It is
/// context shown beside the alerts it matches and never mutes, pages or changes an alert.
///
/// <para>Every scope field is optional and NULL means "any" (<paramref name="ServerId"/>, <paramref name="MetricName"/>,
/// <paramref name="TimeOfDay"/>). An entry with no scope matches every alert, which the writes allow on purpose.</para>
///
/// <para><paramref name="TimeOfDay"/> is a wall-clock time in <paramref name="TimeZone"/> (an IANA id such as
/// <c>America/New_York</c>, NULL is UTC), <paramref name="WindowMinutes"/> minutes either side, because a job at 02:00 local
/// runs at a different UTC time either side of a daylight-saving change. <paramref name="ExpiresAtUtc"/> is a naive UTC
/// instant, as a mute rule's is, NULL never expires. <paramref name="Note"/> is operator-written text, at most
/// <see cref="KnownPatternMatcher.MaxNoteLength"/> characters, shown as context, never as an instruction.
/// <paramref name="UpdatedBy"/> and <paramref name="UpdatedAtUtc"/> are NULL until an entry is edited.</para>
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
    DateTime? UpdatedAtUtc = null);
