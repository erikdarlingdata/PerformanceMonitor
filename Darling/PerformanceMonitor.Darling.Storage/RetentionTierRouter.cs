/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>Which physical tier answers a window: the raw hypertable, the hourly CAGG, or the daily CAGG.</summary>
public enum RetentionTier
{
    /// <summary>The raw hypertable — full per-sweep rows, including query text and plan XML.</summary>
    Raw,

    /// <summary>The hourly continuous aggregate — pre-summed per hour, no per-row text.</summary>
    Hourly,

    /// <summary>The daily continuous aggregate — pre-summed per day, kept indefinitely, no per-row text.</summary>
    Daily,
}

/// <summary>
/// Picks the retention tier that can answer a window, by the age of its oldest point against a caller-supplied
/// <c>nowUtc</c>, since retention drops chunks by wall clock. In Storage because the service and the viewer both need
/// it (#1661).
/// <para>A rollup has no <c>query_text</c> or <c>query_plan</c> (#1767), so a reader projecting either is limited to
/// <see cref="RawTextHorizon"/>.</para>
/// </summary>
public static class RetentionTierRouter
{
    /// <summary>
    /// How far inside a tier's retention horizon its route threshold sits, so a window never routes to a chunk about to drop.
    ///
    /// <para>Declared FIRST: static initializers run in textual order, so a margin declared below the fields that subtract it
    /// would read <c>TimeSpan.Zero</c>.</para>
    /// </summary>
    private static readonly TimeSpan RouteMargin = TimeSpan.FromDays(1);

    /// <summary>
    /// Raw answers windows whose oldest point is within this age — a day inside
    /// <see cref="TimescaleSupport.RawRetentionSpan"/>, so raw never routes to an about-to-drop chunk.
    /// </summary>
    public static readonly TimeSpan RawMaxAge = TimescaleSupport.RawRetentionSpan - RouteMargin;

    /// <summary>
    /// The hourly CAGG answers up to this age, a day inside <see cref="TimescaleSupport.HourlyRetentionSpan"/>.
    /// Older windows fall to the daily CAGG, which has no retention policy.
    ///
    /// <para>Derived from the horizon, not a literal, so raising retention moves the route with it (#1937).</para>
    /// </summary>
    public static readonly TimeSpan HourlyMaxAge = TimescaleSupport.HourlyRetentionSpan - RouteMargin;

    /// <summary>
    /// How far back per-row text (<c>query_text</c>, <c>query_plan</c>) exists. Equal to <see cref="RawMaxAge"/> because text is
    /// reachable only from raw (#1767), but named separately: it bounds how much of a requested window can be answered.
    /// </summary>
    public static TimeSpan RawTextHorizon => RawMaxAge;

    /// <summary>
    /// The tier that can answer a window whose oldest point is <paramref name="windowStartUtc"/>, as of
    /// <paramref name="nowUtc"/>. A window starting in the future (or now) is Raw.
    /// </summary>
    public static RetentionTier Resolve(DateTime nowUtc, DateTime windowStartUtc)
    {
        var age = nowUtc - windowStartUtc;

        if (age <= RawMaxAge)
        {
            return RetentionTier.Raw;
        }

        return age <= HourlyMaxAge ? RetentionTier.Hourly : RetentionTier.Daily;
    }

    /// <summary>
    /// The availability-gated form (#1664): the age decision of <see cref="Resolve(DateTime, DateTime)"/> degraded to what the store has.
    /// A plain-PostgreSQL store has no rollups and keeps all raw, and a partly built TimescaleDB store may have one tier only.
    /// A daily-age window with no daily view falls to hourly (capped at its horizon), and a missing resolved view falls to raw.
    /// Callers get the flags from <see cref="TimescaleSupport.DetectRollupsAsync"/>.
    /// </summary>
    public static RetentionTier Resolve(DateTime nowUtc, DateTime windowStartUtc, bool hourlyAvailable, bool dailyAvailable)
    {
#pragma warning disable RS0030 // the ladder itself builds on the evidence-free overloads
        var tier = Resolve(nowUtc, windowStartUtc);
#pragma warning restore RS0030

        if (tier == RetentionTier.Daily && !dailyAvailable)
        {
            tier = RetentionTier.Hourly;
        }

        if (tier == RetentionTier.Hourly && !hourlyAvailable)
        {
            tier = RetentionTier.Raw;
        }

        return tier;
    }

    /// <summary>
    /// The coverage-gated form (#1759): a tier is abandoned only when a lower tier is measured to reach further back
    /// (<see cref="TierCoverage.ReachesFurtherBack"/>), because a <c>WITH NO DATA</c> rollup serves only its materialized
    /// span. Unknown coverage never moves a window. Daily degrades to hourly before either degrades to raw.
    /// <para>Coverage is depth, not completeness. A mid-window hole is invisible: after an outage longer than
    /// <see cref="TimescaleSupport.HourlyRefreshStartOffset"/> the skipped interval is missing until
    /// <see cref="TimescaleSupport.RepairMaterializationHolesAsync"/> runs at the next start (#3731, #3653 A6). A window
    /// straddling the floor is served partially with no signal from here. See <see cref="DailySummarySql"/>.</para>
    /// </summary>
    public static RetentionTier Resolve(
        DateTime nowUtc,
        DateTime windowStartUtc,
        bool hourlyAvailable,
        bool dailyAvailable,
        TierCoverage coverage)
    {
#pragma warning disable RS0030 // the ladder itself builds on the evidence-free overloads
        var tier = Resolve(nowUtc, windowStartUtc, hourlyAvailable, dailyAvailable);
#pragma warning restore RS0030

        /* Raw is the floor of the ladder: it is the fallback, so it is never itself degraded. */
        if (tier == RetentionTier.Raw)
        {
            return tier;
        }

        var floor = tier == RetentionTier.Daily ? coverage.DailyFloorUtc : coverage.HourlyFloorUtc;
        if (TierCoverage.Covers(floor, windowStartUtc))
        {
            return tier;
        }

        /* The chosen rollup cannot answer the oldest part of the window. Prefer the deepest tier that can. */
        if (tier == RetentionTier.Daily
            && hourlyAvailable
            && TierCoverage.ReachesFurtherBack(coverage.HourlyFloorUtc, floor))
        {
            tier = RetentionTier.Hourly;
            floor = coverage.HourlyFloorUtc;

            if (TierCoverage.Covers(floor, windowStartUtc))
            {
                return tier;
            }
        }

        /* #1939: everything above escalates toward FINER grain, so a window past the hourly floor used to be
           served PARTIALLY at hourly — silently missing its oldest part — even when the daily tier held the
           COMPLETE window. Complete beats partial: a month view missing its older weeks is the #1937 complaint
           wearing routing clothes, and the field case is every store upgraded across a horizon raise, whose
           hourly tier spends weeks regrowing while HourlyMaxAge already points far past its floor. The arm
           self-limits on the degraded path: when HOURLY was reached by falling from an age-picked DAILY, the
           daily floor has already failed Covers above, so this cannot bounce back and forth. */
        if (tier == RetentionTier.Hourly
            && dailyAvailable
            && TierCoverage.Covers(coverage.DailyFloorUtc, windowStartUtc))
        {
            return RetentionTier.Daily;
        }

        return TierCoverage.ReachesFurtherBack(coverage.RawOldestUtc, floor) ? RetentionTier.Raw : tier;
    }

    /// <summary>
    /// The earliest instant a reader that projects per-row text can honestly cover, as of
    /// <paramref name="nowUtc"/>. Callers clamp their window start to this and surface the clamp.
    /// </summary>
    public static DateTime OldestTextInstant(DateTime nowUtc) => nowUtc - RawTextHorizon;

    /// <summary>
    /// Clamps <paramref name="windowStartUtc"/> to the text horizon. <c>clamped</c> is true when more history was asked for
    /// than text exists for, so the caller tells the user.
    /// </summary>
    public static (DateTime EffectiveStartUtc, bool Clamped) ClampToTextHorizon(DateTime nowUtc, DateTime windowStartUtc)
    {
        var oldest = OldestTextInstant(nowUtc);
        return windowStartUtc < oldest ? (oldest, true) : (windowStartUtc, false);
    }
}
