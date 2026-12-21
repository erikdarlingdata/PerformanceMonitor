/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;

namespace PerformanceMonitor.Common
{
    /// <summary>
    /// The composite health tier for a single day, which colors a Performance Calendar day cell. It folds deadlocks,
    /// collection failures, CPU, blocking, memory pressure and alerts into one verdict, not any single metric.
    /// </summary>
    public enum DailyHealthBand
    {
        /// <summary>No collection happened that day — rendered neutral grey (the muted theme tier).</summary>
        NoData = 0,

        /// <summary>Collected, nothing elevated — green.</summary>
        Healthy = 1,

        /// <summary>Elevated but not critical (moderate CPU, some blocking, memory pressure, a fifth of the
        /// day's collection failing, or alerts) — amber.</summary>
        Warning = 2,

        /// <summary>A serious day (a critical deadlock or blocking rate, a 60-second block, sustained high
        /// CPU, or severe memory pressure) — red.</summary>
        Critical = 3,
    }

    /// <summary>
    /// The drill targets a Performance Calendar day-detail panel can offer. <see cref="DailyHealthBandCalculator.AvailableDrills"/>
    /// decides which show for a day. Each host (Lite's <c>ServerTab</c>, the Darling <c>ViewerServerTab</c>) handles the
    /// navigation, reusing the per-chart "Show Active Queries at This Time" tab-switch and time-window mechanism.
    /// </summary>
    public enum DayDrillTarget
    {
        /// <summary>Jump to the Deadlocks grid scoped to the day — offered only when the day had deadlocks.</summary>
        Deadlocks,

        /// <summary>Jump to the Blocked Process Reports grid scoped to the day — offered only when the day had blocking.</summary>
        Blocking,

        /// <summary>Jump to the Top Queries grid scoped to the day — offered on any collected day.</summary>
        TopQueries,
    }

    /// <summary>
    /// The per-day signal counts that feed <see cref="DailyHealthBandCalculator.Classify"/>, each a whole-day roll-up over
    /// the source views the Daily Summary aggregates. A day with no collection sets <see cref="HasData"/> = false and the
    /// other fields are ignored (<see cref="DailyHealthBand.NoData"/>).
    /// </summary>
    public readonly record struct DailyHealthSignals
    {
        /// <summary>True when any collection ran that day. When false the band is always <see cref="DailyHealthBand.NoData"/>.</summary>
        public bool HasData { get; init; }

        /// <summary>Deadlocks captured in the window. Banded as a RATE over <see cref="Window"/> through the
        /// card band's own tiers (#3525) — see <see cref="DailyHealthBandCalculator.Classify"/>.</summary>
        public long Deadlocks { get; init; }

        /// <summary>
        /// How long the window these counts cover (#3525), the denominator of the deadlock rate. A calendar day is 24 hours,
        /// a fleet-sweep span is previous-sweep-to-now.
        ///
        /// <para>The <c>default</c> must be unusable (the <see cref="ServerHealthMetrics.DeadlockWindow"/> discipline):
        /// <see cref="TimeSpan.Zero"/> means no window was declared, and the deadlock band then declines to compute a rate.
        /// An undeclared or sub-hour window fails away from Healthy, never into Critical: a non-zero count reads Warning
        /// and a zero count stays out of the trigger.</para>
        /// </summary>
        public TimeSpan Window { get; init; }

        /// <summary>Collector runs that ended in ERROR in the window. Banded as a SHARE of
        /// <see cref="CollectionRuns"/> (#3539 A2): past the collector-health classifier's own 20% bar the
        /// window is Warning; below it the errors are disclosed but do not band — see
        /// <see cref="DailyHealthBandCalculator.CollectionErrorSeverity"/>.</summary>
        public long CollectionErrors { get; init; }

        /// <summary>
        /// Collector runs of EVERY status in the window (#3539), the denominator of the collection error share. Zero means
        /// no denominator was declared: a non-zero error count then bands Warning on presence and a zero error count stays
        /// out of the trigger.
        /// </summary>
        public long CollectionRuns { get; init; }

        /// <summary>CPU samples where total host CPU (SQL + other-process) was at or above
        /// <see cref="ServerHealthThresholds.CpuWarningPercent"/>. Banded against a bar that SCALES with
        /// <see cref="Window"/> (#3539 A2): the greater of an excursion-scale minimum and a sustained-heat
        /// rate — see <see cref="DailyHealthThresholds.HighCpuCriticalSamplesFor"/>.</summary>
        public long HighCpuEvents { get; init; }

        /// <summary>Blocking events in the window, counted as WAITS (#5644): one per blocked session, blocker and wait
        /// start, from blocked-process reports and falling back to DMV blocking snapshots. The figure every surface
        /// DISPLAYS. Darling bands on it (#7028): its producers leave <see cref="BlockingReports"/> unset. The band
        /// does not read it when <see cref="BlockingReports"/> is set (Lite).</summary>
        public long BlockingEvents { get; init; }

        /// <summary>The blocked-process REPORT rows (DMV snapshot rows on the fallback) behind
        /// <see cref="BlockingEvents"/> (#5644), or <c>null</c> when the producer does not carry the report count, in which
        /// case <see cref="BlockingEvents"/> is banded. One one-minute wait writes about eleven reports and
        /// <see cref="ServerHealthThresholds.BlockingWarnPerHour"/> and
        /// <see cref="ServerHealthThresholds.BlockingCriticalPerHour"/> are in reports per server-hour, so the band reads this
        /// count as a RATE over <see cref="Window"/> through <see cref="ServerHealthClassifier.BlockingSeverity"/>, together
        /// with <see cref="PeakBlockWaitMs"/>.</summary>
        public long? BlockingReports { get; init; }

        /// <summary>The longest single block in the window, in milliseconds (#3539 A2) — the blocking
        /// band's rate-independent wait arm: a 60-second block is Critical and a 10-second one Warning
        /// whatever the window. Zero when no blocking, or when the blocking source carries no wait time,
        /// which leaves the count arm alone to decide.</summary>
        public long PeakBlockWaitMs { get; init; }

        /// <summary>#7028: the blocking band's snapshot arm value, in milliseconds, or <c>null</c> when the producer
        /// carries none (Lite never does). The largest total blocked wait of one DMV snapshot in the window, after
        /// the Blocking Wait Time alert's persistence gate (<see cref="BlockingWaits.GatedSnapshotWaitSql"/>), the
        /// alert's own measure. The arm reads it only when a snapshot tier is above 0.</summary>
        public long? PeakSnapshotWaitMs { get; init; }

        /// <summary>Memory-pressure events (a process or system indicator ≥ 2) that were not severe. Any is Warning.</summary>
        public long MemoryPressureEvents { get; init; }

        /// <summary>Severe memory-pressure events (a process indicator ≥ 3) that day. Any (&gt; 0) is Critical.</summary>
        public long MemoryCriticalEvents { get; init; }

        /// <summary>Actionable (non-resolution) alerts raised that day. At/over
        /// <see cref="DailyHealthThresholds.AlertWarningCount"/> is Warning.</summary>
        public long AlertCount { get; init; }
    }

    /// <summary>
    /// The day-banding thresholds of the Performance Calendar, and of every window the composite band is applied to
    /// (the same classifier scores fleet-sweep spans of 15 minutes to a day).
    ///
    /// <para>The count triggers are window-scaled (#3539): the Daily Summary's single-day rules (<c>high_cpu_events &gt; 5</c>,
    /// <c>blocking_events &gt; 10</c>) over-trigger on a span far shorter than a day. The blocking trigger is the card
    /// band's rate (constants on <see cref="ServerHealthThresholds"/>), the CPU trigger scales as documented on its
    /// members, and the collection-error trigger is a share of runs.</para>
    /// </summary>
    public sealed record DailyHealthThresholds
    {
        /// <summary>
        /// The sustained-heat RATE of the CPU Critical arm: high-CPU samples per hour of window. The rate is chosen so a
        /// day reaches Critical only after roughly half an hour hot (#3539), which is sustained heat rather than two
        /// routine excursions.
        /// </summary>
        public double HighCpuCriticalSamplesPerHour { get; init; } = 1.25;

        /// <summary>
        /// The excursion-scale MINIMUM of the CPU Critical arm: the count a window must reach before the rate above is a
        /// claim about sustained heat rather than one excursion. Short windows band on this count and long ones on the rate,
        /// <see cref="HighCpuCriticalSamplesFor"/> takes the greater. Six hot samples exceeds the length of almost every
        /// excursion (#3282, #3539), so fewer than six holds at most a routine excursion or two.
        /// </summary>
        public int HighCpuCriticalSamplesMinimum { get; init; } = 6;

        /// <summary>The Warning arm's rate: 0.25 samples per hour is six over a day — the count the day used
        /// to redden on becomes the count it turns amber on (5.9% of measured server-days), and the 1–5
        /// hot-sample days that made 19.2% of server-days amber (two routine excursions, on the excursion
        /// measurement above) now band Healthy.</summary>
        public double HighCpuWarningSamplesPerHour { get; init; } = 0.25;

        /// <summary>The Warning arm's minimum: one hot sample. On any window under four hours a single
        /// 80%+ moment is still worth a second look — exactly the pre-#3539 Warning rule for the sweep.</summary>
        public int HighCpuWarningSamplesMinimum { get; init; } = 1;

        /// <summary>Actionable alerts at or above which the day is at least Warning. Default 1 (any alert).
        ///
        /// <para>The signal stays (#3539): alert rows are written once at fire time under the configuration then in force,
        /// so retuning an alert never recolours days already recorded. An alert is a condition the operator asked to be told
        /// about, so a day that held one is not quiet. It is Warning-only, so it never reddens a cell alone, and the count
        /// is disclosed on the cell.</para></summary>
        public int AlertWarningCount { get; init; } = 1;

        /// <summary>
        /// The deadlock RATE tiers the day bands with (#3525), the SAME store-backed pair the Overview card's deadlock dot
        /// reads (#3368), so a day cell and the card agree. A Darling caller with a store passes the
        /// <c>config_alert_settings</c> pair. Lite has no such knobs and bands on
        /// <see cref="DeadlockRateThresholds.Default"/>.
        /// </summary>
        public DeadlockRateThresholds DeadlockRates { get; init; } = DeadlockRateThresholds.Default;

        /// <summary>
        /// The blocking band's tiers the day bands with (#6927), the SAME store-backed values the Overview card's blocking
        /// dot reads, so a day cell and the card agree. Lite has no such knobs and bands on the defaults.
        /// </summary>
        public BlockingBandThresholds BlockingBands { get; init; } = BlockingBandThresholds.Default;

        /// <summary>The high-CPU sample count at or above which <paramref name="window"/> is Critical: the greater of
        /// <see cref="HighCpuCriticalSamplesMinimum"/> and <see cref="HighCpuCriticalSamplesPerHour"/> x the window's hours.
        /// An undeclared window (<see cref="TimeSpan.Zero"/>) yields the minimum, so a producer that declares no window
        /// bands on the minimum rather than on a rate it never supplied.</summary>
        public double HighCpuCriticalSamplesFor(TimeSpan window) =>
            ScaledSamples(HighCpuCriticalSamplesMinimum, HighCpuCriticalSamplesPerHour, window);

        /// <summary>The Warning arm's bar for <paramref name="window"/> — see <see cref="HighCpuCriticalSamplesFor"/>.</summary>
        public double HighCpuWarningSamplesFor(TimeSpan window) =>
            ScaledSamples(HighCpuWarningSamplesMinimum, HighCpuWarningSamplesPerHour, window);

        private static double ScaledSamples(int minimum, double perHour, TimeSpan window) =>
            window > TimeSpan.Zero ? Math.Max(minimum, perHour * window.TotalHours) : minimum;

        /// <summary>The shipped defaults. Use this everywhere unless a caller has an explicit reason to override.</summary>
        public static DailyHealthThresholds Default { get; } = new();
    }

    /// <summary>
    /// The app-agnostic source of truth for the Performance Calendar's per-day composite health band. Lite (DuckDB) and the
    /// Darling viewer (Postgres) roll each day's signals into <see cref="DailyHealthSignals"/> and call
    /// <see cref="Classify"/>, so the month heatmap bands identically whichever store fed it.
    /// </summary>
    public static class DailyHealthBandCalculator
    {
        /// <summary>
        /// Folds a day's signals into a single <see cref="DailyHealthBand"/>, first match wins:
        /// no-data, critical checks, warning checks, healthy.
        /// </summary>
        /// <param name="signals">The day's rolled-up signal counts.</param>
        /// <param name="thresholds">Banding thresholds; <see cref="DailyHealthThresholds.Default"/> when null.</param>
        public static DailyHealthBand Classify(in DailyHealthSignals signals, DailyHealthThresholds? thresholds = null)
        {
            if (!signals.HasData)
                return DailyHealthBand.NoData;

            var t = thresholds ?? DailyHealthThresholds.Default;

            /* Deadlocks band as a RATE over the window, through the SAME band the Overview card's deadlock
               dot reads (#3525) — not the "any deadlock is Critical" count trigger this replaced, #3368's
               un-fixed twin. Measured on the same 43-server fleet: count > 0 read 13.4% of 1-hour windows
               Critical and 87.9% of 24-hour windows Critical, and the calendar IS a 24-hour window, so ~7 of
               8 day cells painted red from deadlocks alone and the label stopped discriminating. Delegating
               to DeadlockSeverity (rather than re-stating its ladder) is what keeps the day cell, the card
               dot and the fleet sweep one banding: Critical/Warning fold into the day's matching tier, and
               its unrateable-window arm (a sub-hour or undeclared span) is exactly the fallback this
               classifier wants — a non-zero count reads Warning, a zero count (Unknown) stays out of the
               deadlock trigger entirely. */
            var deadlockSeverity = ServerHealthClassifier.DeadlockSeverity(
                signals.Deadlocks, signals.Window, t.DeadlockRates);

            /* Blocking bands the same way (#3539 A2/A3): through the card band's own BlockingSeverity, over
               the same window, with the day's peak block as the wait arm. The count trigger this replaced
               (BlockingCriticalEvents = 11, the Daily Summary's original "> 10") reddened 5.1% of measured
               server-days and meant something else on every sweep span; the rate tiers and the 60 s wait
               arm are documented on ServerHealthThresholds. Delegating rather than restating is what keeps
               the day cell, the card dot and the sweep one banding, and its unrateable arm (a sub-hour or
               undeclared span) is the fallback this classifier wants: a non-zero count reads Warning, a zero
               count (Unknown) stays out of the blocking trigger. */
            var blockingSeverity = ServerHealthClassifier.BlockingSeverity(
                signals.BlockingReports ?? signals.BlockingEvents, signals.PeakBlockWaitMs / 1000.0, signals.Window, t.BlockingBands,
                signals.PeakSnapshotWaitMs.HasValue ? signals.PeakSnapshotWaitMs.Value / 1000.0 : null);

            var cpuSeverity = HighCpuSeverity(signals.HighCpuEvents, signals.Window, t);
            var collectionSeverity = CollectionErrorSeverity(signals.CollectionErrors, signals.CollectionRuns);

            // Critical: anything that makes the window genuinely serious. A critical deadlock or blocking
            // rate (or a 60-second block), severe memory pressure, or sustained high CPU. Collection
            // errors are deliberately NOT here any more — see CollectionErrorSeverity.
            if (deadlockSeverity == HealthSeverity.Critical
                || blockingSeverity == HealthSeverity.Critical
                || signals.MemoryCriticalEvents > 0
                || cpuSeverity == HealthSeverity.Critical)
            {
                return DailyHealthBand.Critical;
            }

            // Warning: elevated but not critical — an elevated deadlock or blocking rate, moderate CPU,
            // (non-severe) memory pressure, a fifth of the window's collection failing, or any actionable
            // alert fired in the window.
            if (deadlockSeverity == HealthSeverity.Warning
                || blockingSeverity == HealthSeverity.Warning
                || cpuSeverity == HealthSeverity.Warning
                || signals.MemoryPressureEvents > 0
                || collectionSeverity == HealthSeverity.Warning
                || signals.AlertCount >= t.AlertWarningCount)
            {
                return DailyHealthBand.Warning;
            }

            return DailyHealthBand.Healthy;
        }

        /// <summary>
        /// The high-CPU arm of the composite band (#3539): the hot-sample count against a bar that scales with the window,
        /// <see cref="DailyHealthThresholds.HighCpuCriticalSamplesFor"/> / <see cref="DailyHealthThresholds.HighCpuWarningSamplesFor"/>,
        /// each the greater of an excursion-scale minimum and a sustained-heat rate. Public so the fleet sweep's
        /// would-have-paged ledger fires on exactly the arm the verdict banded with.
        ///
        /// <para>It is not a pure rate because hot CPU samples arrive in short excursions: the day rate divided down to an
        /// hour is 1.25 samples, so a pure rate would band one routine two-sample excursion Critical at the hourly sweep. A
        /// rate that refused sub-hour windows would leave a 15-minute sweep unable to band a pinned server Critical. The
        /// greater-of shape keeps the count on short windows and the rate on long ones.</para>
        /// </summary>
        public static HealthSeverity HighCpuSeverity(long highCpuEvents, TimeSpan window, DailyHealthThresholds? thresholds = null)
        {
            var t = thresholds ?? DailyHealthThresholds.Default;

            if (highCpuEvents >= t.HighCpuCriticalSamplesFor(window))
                return HealthSeverity.Critical;

            if (highCpuEvents >= t.HighCpuWarningSamplesFor(window))
                return HealthSeverity.Warning;

            return HealthSeverity.Healthy;
        }

        /// <summary>
        /// The collection-error share, in percent of <paramref name="collectionRuns"/>, or <c>null</c> with
        /// no declared denominator. Public because the day's tooltip and reasons name it beside the count.
        /// </summary>
        public static double? CollectionErrorSharePercent(long collectionErrors, long collectionRuns) =>
            collectionRuns > 0 ? collectionErrors * 100.0 / collectionRuns : null;

        /// <summary>
        /// The collection-error arm of the composite band (#3539): Warning when the ERROR share of the window's collector
        /// runs exceeds <see cref="CollectorHealthClassifier.WarningFailureRatePercent"/>, otherwise Healthy, never Critical.
        ///
        /// <para>It uses the same bar and tier as the collector-health surface, which bands a collector on a RATE because an
        /// error may be transient and is retried. A single transient ERROR row among tens of thousands of runs must not
        /// paint a whole day red (#1805). Below the bar the errors still show on the cell with their share. The loud
        /// verdicts for dark collection (FAILING and STOPPED rows, Collection Stopped alerts, the fleet card's collector
        /// dot, #3539) belong to the surfaces that measure collection.</para>
        ///
        /// <para>With no denominator declared a non-zero error count fails away from Healthy into Warning, and a zero count
        /// bands Healthy whatever the denominator.</para>
        /// </summary>
        public static HealthSeverity CollectionErrorSeverity(long collectionErrors, long collectionRuns)
        {
            if (collectionErrors <= 0)
                return HealthSeverity.Healthy;

            var share = CollectionErrorSharePercent(collectionErrors, collectionRuns);
            if (!share.HasValue)
                return HealthSeverity.Warning;

            return share.Value > CollectorHealthClassifier.WarningFailureRatePercent
                ? HealthSeverity.Warning
                : HealthSeverity.Healthy;
        }

        /// <summary>
        /// The window a CALENDAR-DAY cell bands its counts over: a finished day is its full 24 hours, but the still-forming
        /// day is only the portion elapsed, otherwise an active storm dilutes against hours that have not happened (60
        /// deadlocks in the last hour over 24h reads 2.5/hr and Healthy). The reference clock is the CALLER's: an anchored
        /// (as_of) read hands its window end, live calendars hand the wall clock. An elapsed portion under an hour lands in
        /// <see cref="ServerHealthClassifier.DeadlockSeverity"/>'s unrateable-window arm (Warning, not rate), and a
        /// reference before the day starts returns zero for the same reason.
        /// </summary>
        public static TimeSpan CalendarDayWindow(DateTime summaryDate, DateTime referenceUtc)
        {
            var dayStart = summaryDate.Date;
            if (referenceUtc >= dayStart.AddDays(1))
                return TimeSpan.FromDays(1);

            var elapsed = referenceUtc - dayStart;
            return elapsed > TimeSpan.Zero ? elapsed : TimeSpan.Zero;
        }

        /// <summary>A short human label for the band ("No Data" / "Healthy" / "Warning" / "Critical").</summary>
        public static string Label(DailyHealthBand band) => band switch
        {
            DailyHealthBand.Healthy => "Healthy",
            DailyHealthBand.Warning => "Warning",
            DailyHealthBand.Critical => "Critical",
            _ => "No Data",
        };

        /// <summary>
        /// The theme resource key for the band's fill brush, resolved by each app's theme via <c>DynamicResource</c>. The
        /// muted tier (<c>ForegroundMutedBrush</c>) is the neutral grey for days with no collection.
        /// </summary>
        public static string BrushKey(DailyHealthBand band) => band switch
        {
            DailyHealthBand.Healthy => "SuccessBrush",
            DailyHealthBand.Warning => "WarningBrush",
            DailyHealthBand.Critical => "ErrorBrush",
            _ => "ForegroundMutedBrush",
        };

        /// <summary>
        /// Builds a multi-line tooltip summarizing the day's signals — one line per non-zero signal, or a
        /// terse "No data collected." / "No issues detected." when appropriate. Suitable for a cell ToolTip.
        /// </summary>
        public static string Describe(in DailyHealthSignals signals)
        {
            if (!signals.HasData)
                return "No data collected.";

            var lines = BuildSignalLines(signals, peakBlockMs: 0);
            return lines.Count == 0 ? "No issues detected." : string.Join(Environment.NewLine, lines);
        }

        /// <summary>
        /// <see cref="Describe(in DailyHealthSignals)"/> for a day judged against the store's retention horizon (#3541,
        /// #3653): the same signal lines, with the day's <see cref="DailySummaryDataState"/> spoken in ONE sentence a calendar
        /// cell can carry. "No data collected." is false for a purged day, which WAS collected until retention took it. Each
        /// state uses the vocabulary of <see cref="DailySummaryRetention.Note"/> (the MCP payload's sentence), shortened to a
        /// hover.
        /// </summary>
        /// <param name="signals">The day's signals, with <see cref="DailyHealthSignals.HasData"/> already folded
        /// through the state (false for purged / past-horizon).</param>
        /// <param name="state">The reader's verdict on the row's counts.</param>
        /// <param name="retentionHorizon">The horizon the state was judged against, named in the two past-horizon
        /// sentences; null falls back to the sentence without a date.</param>
        /// <param name="signalSourcesPresent">How many of the <see cref="DailySummaryRetention.SignalSourceCount"/>
        /// signal sources still hold rows for the day, the past-horizon sentence's count.</param>
        public static string Describe(
            in DailyHealthSignals signals, DailySummaryDataState state, DateTime? retentionHorizon, int signalSourcesPresent = 0)
        {
            var horizon = retentionHorizon is DateTime h
                ? " (" + h.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + ")"
                : "";

            switch (state)
            {
                case DailySummaryDataState.Purged:
                    return "No verdict: this day is before the store's retention horizon" + horizon
                        + " and its signal rows have been purged. The zeros are absences, not measurements.";
                case DailySummaryDataState.PastHorizon:
                    return "No verdict: this day is before the store's retention horizon" + horizon + ", but "
                        + signalSourcesPresent.ToString(CultureInfo.InvariantCulture) + " of "
                        + DailySummaryRetention.SignalSourceCount.ToString(CultureInfo.InvariantCulture)
                        + " signal sources still hold rows for it. Non-zero counts are real; a zero may be an absence.";
                case DailySummaryDataState.NoRunRecord when signals.HasData:
                    /* Inside retention the band stands (every zero is a measurement), so the signal lines are the
                       tooltip and the missing run record is a trailing disclosure, not a replacement. */
                    return Describe(signals) + Environment.NewLine
                        + "No collector run is recorded for this day; the counts are as read, but nothing records that the day was fully collected.";
                default:
                    return Describe(signals);
            }
        }

        /// <summary>
        /// The day-detail "Why this day is &lt;band&gt;" reasons: one line per non-zero signal that drove the band, in the
        /// same wording as the calendar tooltip (<see cref="Describe"/>), with the day's peak block duration appended to the
        /// blocking line when <paramref name="peakBlockMs"/> is &gt; 0. A quiet day returns "No issues detected." and a day
        /// with no collection "No collection this day.".
        /// </summary>
        /// <param name="signals">The day's rolled-up signal counts.</param>
        /// <param name="peakBlockMs">The day's peak/max block wait in ms (0 = unknown / not carried), shown on the blocking line.</param>
        public static IReadOnlyList<string> BuildReasons(in DailyHealthSignals signals, long peakBlockMs = 0)
        {
            if (!signals.HasData)
                return new[] { "No collection this day." };

            var lines = BuildSignalLines(signals, peakBlockMs);
            return lines.Count == 0 ? new List<string> { "No issues detected." } : lines;
        }

        /// <summary>
        /// Which day-detail drill buttons to offer, in panel order. A day with no collection offers none. Otherwise Top
        /// Queries is always offered, Deadlocks only when the day had a deadlock, and Blocking only when it had a blocking
        /// event. Shared by both hosts and the tests.
        /// </summary>
        public static IReadOnlyList<DayDrillTarget> AvailableDrills(in DailyHealthSignals signals)
        {
            var drills = new List<DayDrillTarget>();
            if (!signals.HasData)
                return drills;

            if (signals.Deadlocks > 0)
                drills.Add(DayDrillTarget.Deadlocks);
            if (signals.BlockingEvents > 0)
                drills.Add(DayDrillTarget.Blocking);
            drills.Add(DayDrillTarget.TopQueries);
            return drills;
        }

        /// <summary>
        /// The [start, next-day-start) window for a clicked calendar day as naive-UTC bounds. The calendar buckets days in
        /// UTC day-space (<c>date_trunc('day', collection_time)</c> over naive-UTC times). Each host converts the bounds to
        /// its own time space (Lite adds the server offset, the viewer reads naive UTC directly).
        /// </summary>
        public static (DateTime StartUtc, DateTime EndUtc) DayWindowUtc(DateTime date)
        {
            var start = date.Date;
            return (start, start.AddDays(1));
        }

        /// <summary>
        /// The day-detail key-metrics one-liner from a day's roll-up: top wait type, high-CPU sample count, total wait time
        /// and stored query count. Shared by both apps so the hosts render it identically.
        ///
        /// <para>#3653: <paramref name="uniqueQueries"/> is <c>null</c> when the store's rollup tier never carried the day
        /// for this server (Darling's routed calendar), and the line says <see cref="UniqueQueriesNotMaterialized"/> rather
        /// than printing 0, because a skipped day is not a quiet one.</para>
        /// </summary>
        public static string BuildKeyMetricsLine(string? topWaitType, long highCpuEvents, decimal totalWaitSeconds, long? uniqueQueries)
        {
            var wait = string.IsNullOrWhiteSpace(topWaitType) ? "none" : topWaitType;
            var totalWait = totalWaitSeconds < 1000
                ? totalWaitSeconds.ToString("N1", CultureInfo.InvariantCulture) + " s"
                : (totalWaitSeconds / 60).ToString("N1", CultureInfo.InvariantCulture) + " min";
            var queries = uniqueQueries is { } count
                ? count.ToString("N0", CultureInfo.InvariantCulture)
                : UniqueQueriesNotMaterialized;
            return string.Format(
                CultureInfo.InvariantCulture,
                "Top wait: {0}     High-CPU samples: {1:N0}     Total wait: {2}     Queries stored: {3}",
                wait, highCpuEvents, totalWait, queries);
        }

        /// <summary>What the key-metrics line prints for a day whose query count the rollup tier did not carry
        /// (#3653 A6) — the desktop twin of the wire's <c>unique_queries: null</c> + <c>days_missing</c>. Not
        /// "0" and not a dash: the dash is the grids' "there was none of this", which is the opposite claim.</summary>
        public const string UniqueQueriesNotMaterialized = "not materialized at this tier";

        /// <summary>The non-empty per-signal lines for a collected day (no terminal "quiet"/"no-data" handling —
        /// callers add their own). The order matches the tooltip; the blocking line carries the peak block
        /// duration when one is supplied.</summary>
        private static List<string> BuildSignalLines(in DailyHealthSignals signals, long peakBlockMs)
        {
            var lines = new List<string>();
            AppendDeadlocks(lines, signals);
            AppendCollectionErrors(lines, signals);
            AppendCount(lines, signals.HighCpuEvents, "high-CPU sample", "high-CPU samples");
            /* The peak handed in by the caller wins when it has one (the sweep and the day-detail panel
               carry it beside the signals); otherwise the signal's own, which the band itself read. */
            AppendBlocking(lines, signals, peakBlockMs > 0 ? peakBlockMs : signals.PeakBlockWaitMs);
            AppendCount(lines, signals.MemoryCriticalEvents, "severe memory-pressure event", "severe memory-pressure events");
            // MemoryPressureEvents is the full count (medium + severe); severe is a subset already listed
            // above, so only the non-severe remainder is shown here to avoid double-counting.
            var nonSevereMemory = Math.Max(0, signals.MemoryPressureEvents - signals.MemoryCriticalEvents);
            AppendCount(lines, nonSevereMemory, "memory-pressure event", "memory-pressure events");
            AppendCount(lines, signals.AlertCount, "alert", "alerts");
            return lines;
        }

        private static void AppendCount(List<string> lines, long count, string singular, string plural)
        {
            if (count <= 0)
                return;

            var noun = count == 1 ? singular : plural;
            lines.Add(count.ToString("N0", CultureInfo.InvariantCulture) + " " + noun);
        }

        /// <summary>The deadlock line: like <see cref="AppendCount"/> but with the per-hour rate the band evaluated when the
        /// window is rateable, e.g. "120 deadlocks (5.0/hr)" (#3368, #3525). The count is the countable fact and the rate is
        /// the banded one. <see cref="RatePerHourText"/> writes the rate, so one deadlock in a day reads
        /// "1 deadlock (&lt;0.1/hr)". An unrateable window prints the count alone.</summary>
        private static void AppendDeadlocks(List<string> lines, in DailyHealthSignals signals)
        {
            if (signals.Deadlocks <= 0)
                return;

            var noun = signals.Deadlocks == 1 ? "deadlock" : "deadlocks";
            var line = signals.Deadlocks.ToString("N0", CultureInfo.InvariantCulture) + " " + noun;
            var rate = ServerHealthClassifier.DeadlockRatePerHour(signals.Deadlocks, signals.Window);
            if (rate.HasValue)
                line += " (" + RatePerHourText(rate.Value) + "/hr)";
            lines.Add(line);
        }

        /// <summary>The collection-error line — the count plus the share of the window's runs the band read
        /// (#3539 A2), e.g. "12 collection errors (0.1% of 9,800 runs)"; the count alone when no denominator
        /// was declared, which is exactly what the band had to go on.</summary>
        private static void AppendCollectionErrors(List<string> lines, in DailyHealthSignals signals)
        {
            if (signals.CollectionErrors <= 0)
                return;

            var noun = signals.CollectionErrors == 1 ? "collection error" : "collection errors";
            var line = signals.CollectionErrors.ToString("N0", CultureInfo.InvariantCulture) + " " + noun;
            var share = CollectionErrorSharePercent(signals.CollectionErrors, signals.CollectionRuns);
            if (share.HasValue)
            {
                line += " (" + share.Value.ToString("0.0", CultureInfo.InvariantCulture) + "% of "
                    + signals.CollectionRuns.ToString("N0", CultureInfo.InvariantCulture) + " runs)";
            }

            lines.Add(line);
        }

        /// <summary>The blocking line: the count (of WAITS, #5644), then the per-hour rate the band evaluated when the
        /// window is rateable (#3539), then the peak block duration when known, e.g.
        /// "42 blocking events (1.8/hr, peak block 12.5 s)". Darling bands on waits per hour (#7028). Lite bands on report
        /// rows and carries <see cref="DailyHealthSignals.BlockingReports"/>, so its rate is that count's and says so
        /// ("19.8 reports/hr"). An unrateable window prints no rate.</summary>
        private static void AppendBlocking(List<string> lines, in DailyHealthSignals signals, long peakBlockMs)
        {
            var count = signals.BlockingEvents;
            if (count <= 0)
                return;

            var noun = count == 1 ? "blocking event" : "blocking events";
            var line = count.ToString("N0", CultureInfo.InvariantCulture) + " " + noun;

            var qualifiers = new List<string>(2);
            var rate = ServerHealthClassifier.BlockingRatePerHour(signals.BlockingReports ?? count, signals.Window);
            if (rate.HasValue)
                qualifiers.Add(RatePerHourText(rate.Value)
                    + (signals.BlockingReports.HasValue ? " reports/hr" : " waits/hr"));
            if (peakBlockMs > 0)
                qualifiers.Add("peak block " + FormatDurationMs(peakBlockMs));
            /* #7028: the snapshot arm's value, when the producer carries one. */
            if (signals.PeakSnapshotWaitMs is > 0)
                qualifiers.Add("peak snapshot " + FormatDurationMs(signals.PeakSnapshotWaitMs.Value));
            if (qualifiers.Count > 0)
                line += " (" + string.Join(", ", qualifiers) + ")";

            lines.Add(line);
        }

        /// <summary>A per-hour rate to one decimal place, in the invariant convention. A positive rate too small for one
        /// decimal place prints "&lt;0.1" (#8532), because "0.0" would say nothing happened. A sentence that drops a whole
        /// rate's ".0" passes its own <paramref name="format"/> ("0.#") and gets the same rule.</summary>
        public static string RatePerHourText(double ratePerHour, string format = "0.0")
        {
            var text = ratePerHour.ToString(format, CultureInfo.InvariantCulture);
            return ratePerHour > 0 && text == 0d.ToString(format, CultureInfo.InvariantCulture) ? "<0.1" : text;
        }

        /// <summary>Formats a millisecond duration compactly ("800 ms" / "12.5 s" / "3.2 min").</summary>
        internal static string FormatDurationMs(long ms)
        {
            if (ms < 1000)
                return ms.ToString("N0", CultureInfo.InvariantCulture) + " ms";

            var seconds = ms / 1000.0;
            return seconds < 60
                ? seconds.ToString("N1", CultureInfo.InvariantCulture) + " s"
                : (seconds / 60).ToString("N1", CultureInfo.InvariantCulture) + " min";
        }
    }
}
