/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// One limit a PerfCast projection is judged against (#10523): CPU, a storage volume, a SQL Server limit or an edition
/// cap. The value is in the unit the projection uses for that resource, and <paramref name="Basis"/> says where it comes
/// from in a plain sentence, so every resource states its limit the same way.
/// </summary>
/// <param name="Resource">What is limited, for example "cpu" or "storage".</param>
/// <param name="Value">The limit in <paramref name="Unit"/>.</param>
/// <param name="Unit">The unit of <paramref name="Value"/>, for example "percent of today's CPUs" or "MB".</param>
/// <param name="Basis">Where the limit comes from, for example "80% of today's 8 CPUs".</param>
public sealed record PerfCastLimit(string Resource, double Value, string Unit, string Basis);

/// <summary>
/// How much growth fits before a limit is reached (#10523). <paramref name="ReachedAtMultiplier"/> is the growth at
/// which the projection reaches the limit, null when it is not reached at any growth offered. A value at or below 1
/// means the limit is reached by today's workload carried forward. <paramref name="ReachedAtUtc"/> agrees with
/// <paramref name="State"/>: on ReachedAtToday it is the first projected hour at or over the limit at today's workload,
/// on ReachedWithGrowth the first such hour at the growth the projection applies (the requested growth clamped to the
/// highest offered) and null while that growth stays under the limit, and null on every other state. A SQL Server limit
/// carries its finding's own date on any state (#10526): an identity column's projected run-out date, and none for the rest.
/// </summary>
/// <param name="State">The headroom as a state a reader can branch on without parsing the sentence.</param>
/// <param name="GrowthUnit">What the multiplier multiplies, for example "queries" or "data".</param>
/// <param name="ReachedAtMultiplier">The growth at which the limit is reached, or null.</param>
/// <param name="HighestMultiplierOffered">The highest growth the projection supports. 1 when no growth is offered.</param>
/// <param name="ReachedAtUtc">The first projected hour at or over the limit, as the summary says, or null.</param>
/// <param name="Sentence">The headroom in a plain sentence.</param>
public sealed record PerfCastHeadroom(
    PerfCastHeadroomState State,
    string GrowthUnit,
    double? ReachedAtMultiplier,
    double HighestMultiplierOffered,
    DateTime? ReachedAtUtc,
    string Sentence);

/// <summary>One assumption a projection rests on, stated in a plain sentence (#10523).</summary>
/// <param name="Key">A stable short name for the assumption, so a reader can find it.</param>
/// <param name="Sentence">The assumption in words.</param>
public sealed record PerfCastAssumption(string Key, string Sentence);

/// <summary>The headroom of a PerfCast projection as a state (#10523).</summary>
public enum PerfCastHeadroomState
{
    /// <summary>The history holds nothing to project from.</summary>
    NoData = 0,

    /// <summary>The limit is reached at today's workload carried forward.</summary>
    ReachedAtToday = 1,

    /// <summary>The limit is reached only with growth, at <see cref="PerfCastHeadroom.ReachedAtMultiplier"/>.</summary>
    ReachedWithGrowth = 2,

    /// <summary>The limit is not reached at any growth offered, which is 1 when no growth is offered.</summary>
    NotReached = 3,

    /// <summary>Far under the limit at the highest growth offered, so the answer is the quiet sentence alone.</summary>
    Quiet = 4,

    /// <summary>
    /// The projection gives no date, for example when two trend lines disagree. On a SQL Server or edition limit, the use was measured
    /// but the limit may not be the subject's own (<see cref="SqlLimitFinding.Unverified"/>), so no verdict is given (#10888).
    /// </summary>
    NoDate = 5,

    /// <summary>The resource is not projected yet and is labeled untested.</summary>
    Untested = 6,
}

/// <summary>What a PerfCast summary is about (#10523).</summary>
/// <param name="Kind">"server", "file", "volume", "database" (a database's size against its edition or tier cap) or "column" (an
/// identity column against its type's range).</param>
/// <param name="Name">The subject's name as the caller gives it, empty when the caller gives none.</param>
public sealed record PerfCastSubject(string Kind, string Name);

/// <summary>
/// The answer every PerfCast resource gives: its subject, today's use, its limit, its headroom, the assumptions and
/// whether the projection is low confidence, plus a plain sentence for a quiet answer (#10523). Each resource's own
/// result carries one, including a result with no projection. A projection on too little history for a band is low
/// confidence and gives no quiet answer.
/// </summary>
/// <param name="Subject">What the summary is about.</param>
/// <param name="TodayUse">Today's use in the unit of <paramref name="Limit"/>, as the resource defines it, or null when
/// nothing was measured.</param>
/// <param name="Limit">The limit the projection is judged against.</param>
/// <param name="Headroom">The headroom before the limit.</param>
/// <param name="Assumptions">The assumptions the projection rests on.</param>
/// <param name="LowConfidence">True while the projection is low confidence.</param>
/// <param name="QuietSentence">The quiet answer, or null.</param>
public sealed record PerfCastSummary(
    PerfCastSubject Subject,
    double? TodayUse,
    PerfCastLimit Limit,
    PerfCastHeadroom Headroom,
    IReadOnlyList<PerfCastAssumption> Assumptions,
    bool LowConfidence,
    string? QuietSentence);
