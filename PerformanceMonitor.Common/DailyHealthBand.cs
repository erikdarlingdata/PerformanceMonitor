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
    /// The composite health tier for one day, which colors a Performance Calendar day cell. It folds deadlocks, collection
    /// failures, CPU, blocking, memory pressure and alerts into one verdict.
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
    /// decides which show for a day. Each host (Lite's <c>ServerTab</c>, the Darling <c>ViewerServerTab</c>) handles navigation.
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
    /// The per-day signal counts that feed <see cref="DailyHealthBandCalculator.Classify"/>, whole-day roll-ups over the
    /// Daily Summary's source views. A day with no collection sets <see cref="HasData"/> = false and the other fields are ignored.
    /// </summary>
    public readonly record struct DailyHealthSignals
    {
        /// <summary>True when any collection ran that day. When false the band is always <see cref="DailyHealthBand.NoData"/>.</summary>
        public bool HasData { get; init; }

        /// <summary>True when too little of the window was watched for a Healthy band (#13018,
        /// <see cref="DailySummaryWatch.TooShortForVerdict"/>). What was counted is real, so Warning and Critical stand.</summary>
        public bool TooLittleWatched { get; init; }

        /// <summary>Deadlocks captured in the window. Banded as a RATE over <see cref="Window"/> through the
        /// card band's own tiers (#3525) — see <see cref="DailyHealthBandCalculator.Classify"/>.</summary>
        public long Deadlocks { get; init; }

        /// <summary>
        /// The window these counts cover (#3525), the denominator of the deadlock rate. A calendar day is 24 hours, a fleet-sweep
        /// span is previous-sweep-to-now. <see cref="TimeSpan.Zero"/> means no window was declared, and the deadlock band then
        /// computes no rate rather than dividing by zero: a non-zero count reads Warning, a zero count stays out of the trigger
        /// (see <see cref="ServerHealthMetrics.DeadlockWindow"/>).
        /// </summary>
        public TimeSpan Window { get; init; }

        /// <summary>The watched time the blocking count covers (#13018, <see cref="DailySummaryWatch.BlockingWatched"/>), or null for all of
        /// <see cref="Window"/>.</summary>
        public TimeSpan? BlockingWatched { get; init; }

        /// <summary><see cref="BlockingWatched"/> for the deadlock count.</summary>
        public TimeSpan? DeadlocksWatched { get; init; }

        /// <summary>The denominator of the blocking rate, for the band and its text.</summary>
        internal TimeSpan BlockingRateWindow => BlockingWatched is { } watched && watched < Window ? watched : Window;

        /// <summary>The denominator of the deadlock rate, for the band and its text.</summary>
        internal TimeSpan DeadlockRateWindow => DeadlocksWatched is { } watched && watched < Window ? watched : Window;

        /// <summary>Collector runs that ended in ERROR in the window. Banded as a SHARE of
        /// <see cref="CollectionRuns"/> (#3539 A2): past the collector-health classifier's own 20% bar the
        /// window is Warning; below it the errors are disclosed but do not band — see
        /// <see cref="DailyHealthBandCalculator.CollectionErrorSeverity"/>.</summary>
        public long CollectionErrors { get; init; }

        /// <summary>
        /// Collector runs of EVERY status in the window (#3539 A2), the denominator of the collection error share. Zero means none
        /// was declared: a non-zero error count then bands Warning on presence, and a zero error count stays out of the trigger.
        /// </summary>
        public long CollectionRuns { get; init; }

        /// <summary>CPU samples where total host CPU (SQL + other-process) was at or above
        /// <see cref="ServerHealthThresholds.CpuWarningPercent"/>. Banded against a bar that SCALES with
        /// <see cref="Window"/> (#3539 A2): the greater of an excursion-scale minimum and a sustained-heat
        /// rate — see <see cref="DailyHealthThresholds.HighCpuCriticalSamplesFor"/>.</summary>
        public long HighCpuEvents { get; init; }

        /// <summary>Blocking events in the window, counted as WAITS (#5644): one per blocked session and wait
        /// start, from blocked-process reports and falling back to DMV blocking snapshots. The figure every surface
        /// DISPLAYS. Darling bands on it (#7028): its producers leave <see cref="BlockingReports"/> unset. The band
        /// does not read it when <see cref="BlockingReports"/> is set (Lite).</summary>
        public long BlockingEvents { get; init; }

        /// <summary>The blocked-process REPORTS (DMV snapshots on the fallback), each once per blocked session, behind
        /// <see cref="BlockingEvents"/> (#5644), or <c>null</c> when the producer does not carry the report count, in which case
        /// <see cref="BlockingEvents"/> is banded. SQL Server writes about eleven reports for one one-minute wait, and
        /// <see cref="ServerHealthThresholds.BlockingWarnPerHour"/> and <see cref="ServerHealthThresholds.BlockingCriticalPerHour"/>
        /// are in reports per server-hour, so the band reads this count as a RATE over <see cref="Window"/> through
        /// <see cref="ServerHealthClassifier.BlockingSeverity"/> (#3539 A2/A3), together with <see cref="PeakBlockWaitMs"/>.</summary>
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
    /// The Performance Calendar's day-banding thresholds, also applied to fleet-sweep spans of 15 minutes to a day. The count
    /// triggers scale with the window (#3539 A2): a fixed day-sized count (six high-CPU samples, eleven blocking events) reddened
    /// too many server-days and meant something else on a 15-minute span. The blocking trigger is the card band's rate (constants on
    /// <see cref="ServerHealthThresholds"/>), and the collection-error trigger is a share of runs.
    /// </summary>
    public sealed record DailyHealthThresholds
    {
        /// <summary>
        /// The sustained-heat RATE of the CPU Critical arm: high-CPU samples per hour of window. 1.25 per hour is 30 samples over a
        /// 24-hour day, about half an hour hot, which is sustained heat rather than two routine excursions (#3539 A2).
        /// </summary>
        public double HighCpuCriticalSamplesPerHour { get; init; } = 1.25;

        /// <summary>
        /// The excursion-scale MINIMUM of the CPU Critical arm: the count a window needs before the rate is a claim about
        /// sustained heat. <see cref="HighCpuCriticalSamplesFor"/> takes the greater of the two, so short windows band on this
        /// count and long ones on the rate (the crossover is a 4.8-hour window). Six samples exceeds the 97.8th percentile of
        /// excursion length (#3282, #3539 A2).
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

        /// <summary>Actionable alerts at or above which the day is at least Warning. Default 1 (any alert). An alert is a
        /// condition the operator asked to be told about, so a day that held one is not quiet. Alert rows are written at fire time, so
        /// a retune changes only future days. It is Warning-only, and the count is disclosed on the cell (#3539 A2).</summary>
        public int AlertWarningCount { get; init; } = 1;

        /// <summary>
        /// The deadlock RATE tiers the day bands with (#3525): the same store-backed pair the Overview card's deadlock dot reads
        /// (#3368, V120), so a day cell and the card agree. Defaults to <see cref="DeadlockRateThresholds.Default"/>. A Darling
        /// caller hands in the <c>config_alert_settings</c> pair, and Lite bands on the default.
        /// </summary>
        public DeadlockRateThresholds DeadlockRates { get; init; } = DeadlockRateThresholds.Default;

        /// <summary>
        /// The blocking band's tiers the day bands with (#6927): the same store-backed values the Overview card's blocking dot
        /// reads, so a day cell and the card agree. Lite has no such knobs and bands on the defaults.
        /// </summary>
        public BlockingBandThresholds BlockingBands { get; init; } = BlockingBandThresholds.Default;

        /// <summary>The high-CPU sample count at or above which <paramref name="window"/> is Critical: the greater of
        /// <see cref="HighCpuCriticalSamplesMinimum"/> and <see cref="HighCpuCriticalSamplesPerHour"/> × the window's hours. An
        /// undeclared window (<see cref="TimeSpan.Zero"/>) yields the minimum.</summary>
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
    /// Darling viewer (Postgres) roll each day's signals into a <see cref="DailyHealthSignals"/> and call <see cref="Classify"/>,
    /// so the month heatmap bands identically whichever store fed it.
    /// </summary>
    public static class DailyHealthBandCalculator
    {
        /// <summary>
        /// Folds a day's signals into one <see cref="DailyHealthBand"/>, first match wins: no-data, critical checks, warning
        /// checks, healthy.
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
            var deadlockSeverity = Worse(
                ServerHealthClassifier.DeadlockSeverity(signals.Deadlocks, signals.DeadlockRateWindow, t.DeadlockRates),
                ServerHealthClassifier.DeadlockSeverity(signals.Deadlocks, signals.Window, t.DeadlockRates));

            /* Blocking bands the same way (#3539 A2/A3): through the card band's own BlockingSeverity, over
               the same window, with the day's peak block as the wait arm. The count trigger this replaced
               (BlockingCriticalEvents = 11, the Daily Summary's original "> 10") reddened 5.1% of measured
               server-days and meant something else on every sweep span; the rate tiers and the 60 s wait
               arm are documented on ServerHealthThresholds. Delegating rather than restating is what keeps
               the day cell, the card dot and the sweep one banding, and its unrateable arm (a sub-hour or
               undeclared span) is the fallback this classifier wants: a non-zero count reads Warning, a zero
               count (Unknown) stays out of the blocking trigger. */
            var blockingReports = signals.BlockingReports ?? signals.BlockingEvents;
            var peakBlockSeconds = signals.PeakBlockWaitMs / 1000.0;
            double? peakSnapshotSeconds = signals.PeakSnapshotWaitMs.HasValue ? signals.PeakSnapshotWaitMs.Value / 1000.0 : null;
            HealthSeverity Blocking(TimeSpan window) => ServerHealthClassifier.BlockingSeverity(
                blockingReports, peakBlockSeconds, window, t.BlockingBands, peakSnapshotSeconds);
            var blockingSeverity = Worse(Blocking(signals.BlockingRateWindow), Blocking(signals.Window));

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

            return signals.TooLittleWatched ? DailyHealthBand.NoData : DailyHealthBand.Healthy;
        }

        /// <summary>A watched span under an hour gives no rate, so it reads Warning at most. A count that is Critical over the whole window
        /// stays Critical (#13018).</summary>
        private static HealthSeverity Worse(HealthSeverity a, HealthSeverity b) => a > b ? a : b;

        /// <summary>
        /// The high-CPU arm of the composite band (#3539 A2): hot samples against a bar that is the greater of an
        /// excursion-scale minimum and a sustained-heat rate, so one short excursion is not Critical and a short sweep can still be.
        /// Public so the fleet sweep's would-have-paged ledger fires on the arm the verdict banded with.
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
        /// The collection-error arm of the composite band (#3539 A2): Warning when the ERROR share of collector runs exceeds
        /// <see cref="CollectorHealthClassifier.WarningFailureRatePercent"/>, else Healthy, never Critical, as collector health
        /// does short of total silence (#1805). Dark collection is judged elsewhere (#3539 A8d).
        /// With no denominator declared a non-zero error count bands Warning, and a zero count bands Healthy.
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
        /// The window a CALENDAR-DAY cell bands its counts over: a finished day is 24 hours, the still-forming day is only the
        /// elapsed portion, so an active storm does not dilute against hours that have not happened (#3525). The reference clock is the
        /// caller's: an anchored (as_of) read passes its window end. An elapsed portion under an hour lands in
        /// <see cref="ServerHealthClassifier.DeadlockSeverity"/>'s unrateable-window arm, and a reference before the day starts returns zero.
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
        /// The theme resource key for the band's fill brush, resolved by each app's theme via <c>DynamicResource</c>. The muted tier
        /// (<c>ForegroundMutedBrush</c>) is the neutral grey for days with no collection.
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
            return lines.Count == 0 ? QuietText(signals) : string.Join(Environment.NewLine, lines);
        }

        /// <summary>
        /// <see cref="Describe(in DailyHealthSignals)"/> for a day judged against the retention horizon (#3541 A9, #3653): adds the
        /// day's <see cref="DailySummaryDataState"/> in one sentence, because a purged day was collected.
        /// The wording follows <see cref="DailySummaryRetention.Note"/>, shortened.
        /// </summary>
        /// <param name="signals">The day's signals, with <see cref="DailyHealthSignals.HasData"/> already folded
        /// through the state (false for purged / past-horizon).</param>
        /// <param name="state">The reader's verdict on the row's counts.</param>
        /// <param name="retentionHorizon">The horizon the state was judged against, named in the past-horizon sentences,
        /// null for the sentence without a date.</param>
        /// <param name="signalSourcesPresent">How many of the <see cref="DailySummaryRetention.SignalSourceCount"/>
        /// signal sources still hold rows for the day, used in the past-horizon sentence.</param>
        /// <param name="watch">What was watched of the day, whose sentence follows the signals of a partly watched one.</param>
        public static string Describe(
            in DailyHealthSignals signals, DailySummaryDataState state, DateTime? retentionHorizon, int signalSourcesPresent = 0,
            DailySummaryWatch? watch = null)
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
                case DailySummaryDataState.PartlyWatched when watch?.Sentence is { } sentence:
                    return Describe(signals) + Environment.NewLine + sentence;
                default:
                    return Describe(signals);
            }
        }

        /// <summary>
        /// The day-detail "Why this day is &lt;band&gt;" reasons: one line per non-zero signal, worded as the calendar tooltip
        /// (<see cref="Describe"/>). A quiet day and a day with no collection each get their own sentence.
        /// </summary>
        /// <param name="signals">The day's rolled-up signal counts.</param>
        /// <param name="peakBlockMs">The day's peak/max block wait in ms (0 = unknown / not carried), shown on the blocking line.</param>
        public static IReadOnlyList<string> BuildReasons(in DailyHealthSignals signals, long peakBlockMs = 0)
        {
            if (!signals.HasData)
                return new[] { "No collection this day." };

            var lines = BuildSignalLines(signals, peakBlockMs);
            return lines.Count == 0 ? new List<string> { QuietText(signals) } : lines;
        }

        private static string QuietText(in DailyHealthSignals signals) =>
            signals.TooLittleWatched ? "Too little of this day was watched to call it healthy." : "No issues detected.";

        /// <summary>
        /// Which day-detail drill buttons to offer, in panel order. A day with no collection offers none. Top Queries is always
        /// offered, Deadlocks only when the day had a deadlock, Blocking only when it had a blocking event.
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
        /// The [start, next-day-start) window for a clicked calendar day as naive-UTC bounds. The calendar buckets days in UTC
        /// (<c>date_trunc('day', collection_time)</c>). Each host converts the bounds to its own time space (Lite adds the server
        /// offset, the viewer reads naive UTC).
        /// </summary>
        public static (DateTime StartUtc, DateTime EndUtc) DayWindowUtc(DateTime date)
        {
            var start = date.Date;
            return (start, start.AddDays(1));
        }

        /// <summary>
        /// The day-detail key-metrics one-liner: top wait type, high-CPU sample count, total wait time and stored query count.
        /// <paramref name="uniqueQueries"/> is <c>null</c> when the rollup tier never carried the day for this server (#3653 A6), and
        /// the line says <see cref="UniqueQueriesNotMaterialized"/> rather than 0, because a skipped day is not a quiet one.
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

        /// <summary>The deadlock line: like <see cref="AppendCount"/> but appends the per-hour rate the band evaluated when the
        /// window is rateable, e.g. "120 deadlocks (5.0/hr)" (#3368, #3525). The rate comes from <see cref="RatePerHourText"/>.
        /// An unrateable window prints the count alone.</summary>
        private static void AppendDeadlocks(List<string> lines, in DailyHealthSignals signals)
        {
            if (signals.Deadlocks <= 0)
                return;

            var noun = signals.Deadlocks == 1 ? "deadlock" : "deadlocks";
            var line = signals.Deadlocks.ToString("N0", CultureInfo.InvariantCulture) + " " + noun;
            var rate = ServerHealthClassifier.DeadlockRatePerHour(signals.Deadlocks, signals.DeadlockRateWindow);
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

        /// <summary>The blocking line: the count of WAITS (#5644), the per-hour rate the band evaluated when the window is
        /// rateable (#3539 A3), then the peak block duration when known, e.g. "42 blocking events (1.8/hr, peak block 12.5 s)".
        /// Darling bands on waits per hour (#7028). Lite bands on report rows
        /// (<see cref="DailyHealthSignals.BlockingReports"/>), so its rate says "reports/hr". An unrateable window prints no rate.</summary>
        private static void AppendBlocking(List<string> lines, in DailyHealthSignals signals, long peakBlockMs)
        {
            var count = signals.BlockingEvents;
            if (count <= 0)
                return;

            var noun = count == 1 ? "blocking event" : "blocking events";
            var line = count.ToString("N0", CultureInfo.InvariantCulture) + " " + noun;

            var qualifiers = new List<string>(2);
            var rate = ServerHealthClassifier.BlockingRatePerHour(signals.BlockingReports ?? count, signals.BlockingRateWindow);
            if (rate.HasValue)
                qualifiers.Add(RatePerHourText(rate.Value)
                    + (signals.BlockingReports.HasValue ? " reports/hr" : " waits/hr"));
            if (peakBlockMs > 0)
                qualifiers.Add("peak block " + FormatDurationMs(peakBlockMs));
            /* #7028: the snapshot arm's value, when the producer carries one. The alert's gate counts a lone snapshot as a third of its
               waits, so the text names the gate (#13898). */
            if (signals.PeakSnapshotWaitMs is > 0)
                qualifiers.Add(PeakSnapshotText(signals.PeakSnapshotWaitMs.Value));
            if (qualifiers.Count > 0)
                line += " (" + string.Join(", ", qualifiers) + ")";

            lines.Add(line);
        }

        /// <summary>A per-hour rate to one decimal place, invariant culture. A positive rate too small for one decimal prints
        /// "&lt;0.1" (#8532), because "0.0" would say nothing happened. A caller that drops a whole rate's ".0" passes its own
        /// <paramref name="format"/> ("0.#") and gets the same rule.</summary>
        public static string RatePerHourText(double ratePerHour, string format = "0.0")
        {
            var text = ratePerHour.ToString(format, CultureInfo.InvariantCulture);
            return ratePerHour > 0 && text == 0d.ToString(format, CultureInfo.InvariantCulture) ? "<0.1" : text;
        }

        /// <summary>The snapshot arm's value in words, for the day's blocking line and the fleet card's reason.</summary>
        internal static string PeakSnapshotText(long gatedWaitMs) =>
            "peak snapshot " + FormatDurationMs(gatedWaitMs) + " by the alert's gate";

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
