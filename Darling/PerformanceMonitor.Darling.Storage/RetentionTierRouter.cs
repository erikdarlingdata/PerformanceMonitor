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
/// Picks the retention tier that can answer a window, by the age of the window's oldest point.
///
/// <para>Lives in Storage because the service's composer (<c>ComposeSourceRouter</c>) and the viewer's built-in tabs both need
/// it and neither references the other (#1661).</para>
///
/// <para>Age is measured from a caller-supplied <c>nowUtc</c>, not the window's end, because retention drops chunks by wall-clock
/// now. Thresholds sit inside the retention horizon so a route never lands on an about-to-drop chunk.</para>
///
/// <para>A rollup carries no <c>query_text</c> or <c>query_plan</c> (the text lives in <c>query_text_dim</c> and
/// <c>query_plan_dim</c> since #1767, pinned to the fact tables' horizon). A reader that projects either is limited to the raw
/// horizon: see <see cref="RawTextHorizon"/>.</para>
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
    /// The coverage-gated form (#1759): the availability decision degraded again to what each tier has materialized.
    /// A rollup created <c>WITH NO DATA</c> over existing history serves only its materialized span, because the watermark is a hard
    /// partition (materialized below, raw at-or-above), so age alone routed windows onto rollups that returned empty.
    ///
    /// <para>A tier is abandoned only when a LOWER tier is measured to reach further back (<see cref="TierCoverage.ReachesFurtherBack"/>).
    /// Unknown coverage never moves a window: a failed probe, a plain store and a partly built one all produce nulls.</para>
    ///
    /// <para>Daily degrades to hourly before either degrades to raw, so a daily still empty while its hourly has materialized
    /// does not push a 30-day window onto 4-day raw.</para>
    ///
    /// <para>The floor is a depth measure, not a completeness guarantee. Do not infer "the coverage gate passed, so the result is
    /// complete". Two shapes slip through:</para>
    ///
    /// <para>A mid-window HOLE is invisible, because coverage is one number (the oldest materialized bucket). A service down longer
    /// than the refresh policy's <c>start_offset</c> (<see cref="TimescaleSupport.HourlyRefreshStartOffset"/>) resumes at now minus
    /// that offset and never backfills the skipped interval. What goes missing is the raw between the last pre-outage refresh's
    /// window end (<c>end_offset</c> behind the clock) and the moment collection stopped, about two hours at the hourly cadence
    /// (#3653 A6). <see cref="TimescaleSupport.RepairMaterializationHolesAsync"/> repairs it at the next service start, capped at one
    /// policy window per aggregate (#3731). The daily summary's <c>unique_queries</c> prints NULL with the day in <c>days_missing[]</c>
    /// instead of 0 (<see cref="DailySummarySql"/>).</para>
    ///
    /// <para>A window STRADDLING the floor is served partially with no signal from here. The daily summary's not-carried probe
    /// lists the straddled days (#3653 A6). The other routed readers still carry this gap.</para>
    ///
    /// <para>Both gaps are accepted because age-only routing served the entire window as empty. Closing them needs a coverage probe
    /// that detects gaps and a partial-coverage notice, tracked separately.</para>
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
