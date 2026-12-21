/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Analysis.Baselines;

/// <summary>
/// #4731: the metadata of the two SQL Server COUNT families, <c>ANOMALY_BLOCKING_SPIKE</c> and <c>ANOMALY_DEADLOCK_SPIKE</c>, assembled once for both
/// products (Lite <c>AnomalyDetector</c>, Darling <c>PgAnomalyDetector</c>).
/// <para>
/// The count families skip <see cref="AnomalyGate"/> (a count floor plus a rate multiple, not a z-score), so the gate's zero-history handling never
/// reached them. A bucket that <see cref="BaselineBucket.IsZeroHistory"/> is never <see cref="BaselineBucket.IsTrustworthy"/>, so without
/// <c>baseline_zero_history</c> its fact read "first occurrence, no baseline yet" about a baseline measured as empty.
/// <c>FactAdvice.ComposeAnomalyRatio</c> reads the stamp BEFORE <c>is_new</c>.
/// </para>
/// <para>
/// The firing rule stays in the detectors. <c>ratio</c> and <c>is_new</c> are computed here: an untrustworthy bucket is <c>is_new = 1</c> at the
/// <see cref="AnomalyThresholds.NoBaselineRatio"/> sentinel, a trustworthy one carries the real per-hour multiple.
/// </para>
/// <para>
/// Both products' event baselines divide events by the hours the event's own collector covered, so a covered hour with no events is a bucket with
/// mean 0 and an hour no covered day reaches is no row (stamp 0): silence from a collector that was not running is not a zero.
/// </para>
/// </summary>
public static class CountFamilyMetadata
{
    /// <summary>
    /// #7537: the metadata key ANOMALY_BLOCKING_SPIKE carries (1) when its count came from the DMV blocking snapshots, the arm the detector falls back
    /// to when the window holds no blocked process reports (RDS, Azure).
    /// </summary>
    public const string FromDmvSnapshotsKey = "from_dmv_snapshots";

    /// <summary>
    /// The count-family keys for one fired fact: <c>current_count</c>, <c>baseline_rate</c>, <c>ratio</c>, <c>is_new</c>, <c>baseline_zero_history</c>
    /// and <c>baseline_samples</c>. The caller adds the shared baseline context with its own <c>AddBaselineContext</c>.
    /// </summary>
    /// <param name="currentCount">The raw event count over the whole analysis window.</param>
    /// <param name="currentPerHour"><paramref name="currentCount"/> divided by the window's length in hours.</param>
    /// <param name="baselineRate">The bucket's mean events per hour, or 0 when the bucket holds no samples.</param>
    /// <param name="baseline">The bucket the fact was judged against.</param>
    /// <param name="fromDmvSnapshots">#7537: the blocking count came from the DMV snapshot arm. Stamps <see cref="FromDmvSnapshotsKey"/> = 1 and nothing else.</param>
    public static Dictionary<string, double> Build(long currentCount, double currentPerHour, double baselineRate, BaselineBucket baseline, bool fromDmvSnapshots = false)
    {
        var isNew = !baseline.IsTrustworthy;
        var metadata = new Dictionary<string, double>
        {
            ["current_count"] = currentCount,
            ["baseline_rate"] = baselineRate,
            ["ratio"] = isNew ? AnomalyThresholds.NoBaselineRatio : currentPerHour / baselineRate,
            ["is_new"] = isNew ? 1 : 0,
            /* #4731: the gate families' stamp, beside the sample count the zero-history wording rests on. The
               distinct-day count rides in with the caller's AddBaselineContext, as it does for every family. */
            ["baseline_zero_history"] = baseline.IsZeroHistory ? 1 : 0,
            ["baseline_samples"] = baseline.SampleCount
        };
        if (fromDmvSnapshots)
            metadata[FromDmvSnapshotsKey] = 1;
        return metadata;
    }
}
