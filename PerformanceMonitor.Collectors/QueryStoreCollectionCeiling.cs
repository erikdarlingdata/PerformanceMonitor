/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The longest a stored Query Store row's <c>collection_time</c> can trail its interval's start (#8570): one interval at
/// the longest <c>INTERVAL_LENGTH_MINUTES</c> (a day), plus <see cref="WatermarkPolicy.MaxCatchup"/>, plus
/// <see cref="QueryStoreReplicaRouting.MaxLookBack"/>, rounded up to whole hours.
/// <para>The live read keeps intervals with <c>end_time &gt; @cutoff_time</c> (<see cref="WatermarkPolicy.ClampCatchup"/>,
/// or W - L when looking back, <see cref="QueryStoreReplicaRouting.ComputeCutoff"/>). A backfill slice spans at most
/// <see cref="QueryStoreBackfillState.MaxSliceSpan"/> and stamps its ceiling as <c>collection_time</c>. An outage does not
/// widen the bound, and clock skew adds nothing because both compared values are stored ones.</para>
/// </summary>
public static class QueryStoreCollectionCeiling
{
    /// <summary>The ceiling in whole hours, as text, so SQL built from constant strings can interpolate it.</summary>
    public const string Hours = "27";

    /// <summary>The ceiling as a span.</summary>
    public static readonly TimeSpan Span = TimeSpan.FromHours(int.Parse(Hours, CultureInfo.InvariantCulture));
}
