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
/// means the limit is reached by today's workload carried forward. <paramref name="ReachedAtUtc"/> is the first
/// projected hour at or over the limit at the growth the projection applies (the requested multiplier when it is offered,
/// else 1), for a resource that has a date, and null when no projected hour reaches the limit.
/// </summary>
/// <param name="GrowthUnit">What the multiplier multiplies, for example "queries" or "data".</param>
/// <param name="ReachedAtMultiplier">The growth at which the limit is reached, or null.</param>
/// <param name="HighestMultiplierOffered">The highest growth the projection supports. 1 when no growth is offered.</param>
/// <param name="ReachedAtUtc">The first projected hour at or over the limit at the growth applied, or null.</param>
/// <param name="Sentence">The headroom in a plain sentence.</param>
public sealed record PerfCastHeadroom(
    string GrowthUnit,
    double? ReachedAtMultiplier,
    double HighestMultiplierOffered,
    DateTime? ReachedAtUtc,
    string Sentence);

/// <summary>One assumption a projection rests on, stated in a plain sentence (#10523).</summary>
/// <param name="Key">A stable short name for the assumption, so a reader can find it.</param>
/// <param name="Sentence">The assumption in words.</param>
public sealed record PerfCastAssumption(string Key, string Sentence);

/// <summary>
/// One projected point with its inner (80%) and outer (95%) band (#10523). A resource with no band for a point carries
/// the projected value in all four band fields.
/// </summary>
public sealed record PerfCastBandPoint(
    DateTime TimeUtc,
    double Projected,
    double Lower80,
    double Upper80,
    double Lower95,
    double Upper95);

/// <summary>
/// The answer every PerfCast resource gives: its limit, its headroom, the assumptions and whether the projection is low
/// confidence, plus a plain sentence for a quiet answer (#10523). Each resource's own result carries one. A projection
/// on too little history for a band is low confidence and gives no quiet answer.
/// </summary>
public sealed record PerfCastSummary(
    PerfCastLimit Limit,
    PerfCastHeadroom Headroom,
    IReadOnlyList<PerfCastAssumption> Assumptions,
    bool LowConfidence,
    string? QuietSentence);
