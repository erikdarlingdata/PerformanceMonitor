/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Common
{
    /// <summary>
    /// Whether a daily-summary row's counts measure that day or are what retention left behind (#3541).
    /// <para>The aggregate's sources are <c>LEFT JOIN</c>ed and <c>COALESCE</c>d to zero and age out at different horizons, so a
    /// purged day still in the collection or alert log would read as measured zeros and band Healthy.</para>
    /// <para>Shared by both SKUs and their MCP tools and calendars.</para>
    /// </summary>
    public enum DailySummaryDataState
    {
        /// <summary>The day is inside every signal's retention and the collection log recorded runs for
        /// it: the counts are measurements and the band is a verdict.</summary>
        Collected = 0,

        /// <summary>The day is BEFORE the store's retention horizon — the oldest day the shortest-lived
        /// signal source can still answer for — and NO signal source holds a row for it: the spine has the
        /// day from a longer-lived source alone (a run record, an alert). The signals the band reads are
        /// gone, so its zeros are absences and its band is <see cref="DailyHealthBand.NoData"/>.</summary>
        Purged = 1,

        /// <summary>Inside retention but no collector run is recorded for the day: the spine has it from a signal row or
        /// an alert alone. Zeros are still measurements, so the band stands. The state discloses that the
        /// collection-error share has no denominator.</summary>
        NoRunRecord = 2,

        /// <summary>Before the retention horizon, yet some signal source still holds rows for the day (the purge has not
        /// reached it, or the sources age out unevenly). The rows are real and the zeros may be absences, so the band is
        /// <see cref="DailyHealthBand.NoData"/>.</summary>
        PastHorizon = 3,
    }

    /// <summary>
    /// The one decision both SKUs' daily-summary readers make about a returned day (#3541 A9), plus the
    /// payload vocabulary for it.
    /// </summary>
    public static class DailySummaryRetention
    {
        /// <summary>The per-signal sources the daily aggregate reads. The collection log and alert log are spine
        /// members, not signals.</summary>
        public const int SignalSourceCount = 7;

        /// <summary>
        /// The state of one returned day. Only the two past-horizon states withhold the band.
        /// <para>The horizon test comes first because the collection log outlives the signals. A day past the horizon with signal
        /// rows is <see cref="DailySummaryDataState.PastHorizon"/>: the purge may not have run yet.</para>
        /// </summary>
        /// <param name="summaryDate">The day the row describes (UTC date).</param>
        /// <param name="collectionRuns">Collector runs of every status the collection log holds for the day.</param>
        /// <param name="signalSourcesPresent">How many of the <see cref="SignalSourceCount"/> signal sources hold a row for the
        /// day.</param>
        /// <param name="retentionHorizon">The oldest UTC day the shortest-lived source still holds, see <see cref="HorizonFor"/>.</param>
        public static DailySummaryDataState StateFor(DateTime summaryDate, long collectionRuns, int signalSourcesPresent, DateTime retentionHorizon)
        {
            if (summaryDate.Date < retentionHorizon.Date)
                return signalSourcesPresent > 0 ? DailySummaryDataState.PastHorizon : DailySummaryDataState.Purged;

            return collectionRuns > 0 ? DailySummaryDataState.Collected : DailySummaryDataState.NoRunRecord;
        }

        /// <summary>
        /// The oldest UTC day every signal the band reads is still present: the DATE of the shortest retention's cutoff, at most a
        /// partial day generous on the DELETE path, so a day with rows is never called purged.
        /// <para>The clock is the reader's wall clock, never <c>as_of</c>: a backdated anchor must not un-purge a table.</para>
        /// </summary>
        public static DateTime HorizonFor(DateTime utcNow, int shortestRetentionDays)
        {
            if (shortestRetentionDays < 1)
                throw new ArgumentOutOfRangeException(nameof(shortestRetentionDays), shortestRetentionDays, "A retention horizon needs at least one day.");

            return utcNow.AddDays(-shortestRetentionDays).Date;
        }

        /// <summary>The payload spelling of a state — one vocabulary on both SKUs.</summary>
        public static string Label(DailySummaryDataState state) => state switch
        {
            DailySummaryDataState.Collected => "collected",
            DailySummaryDataState.Purged => "purged",
            DailySummaryDataState.PastHorizon => "past_horizon",
            _ => "no_run_record",
        };

        /// <summary>#12805: what a single day before the horizon says in place of a verdict: <c>get_daily_summary</c>'s message and both
        /// calendars' day detail.</summary>
        public static string PurgedDayMessage(DateTime summaryDate, string serverName, DateTime? retentionHorizon) => string.Create(
            CultureInfo.InvariantCulture,
            $"{summaryDate:yyyy-MM-dd} is before {serverName}'s retention_horizon ({retentionHorizon:yyyy-MM-dd}): the per-signal tables the health band reads (deadlocks, blocking, CPU, memory, waits) have been purged for that day, so no health verdict is possible and the counts would be zeros by construction, not by measurement. Longer-lived sources may still record the day: collection_runs and alert_count below are real where non-zero.");

        /// <summary>#12805: what a calendar's day detail shows for a day that is not <see cref="DailySummaryDataState.Collected"/>. The full
        /// text (<see cref="PurgedDayMessage"/> or <see cref="Note"/>) goes in its tooltip.</summary>
        public static string? ShortNote(DailySummaryDataState state) => state switch
        {
            DailySummaryDataState.Purged => "This day's data is older than the store keeps, so it has no health verdict.",
            DailySummaryDataState.PastHorizon => "Some of this day's data is older than the store keeps, so it has no health verdict.",
            DailySummaryDataState.NoRunRecord => "No collector run is recorded for this day, so its counts may be incomplete.",
            _ => null,
        };

        /// <summary>The one-sentence reason a non-collected day carries on its row, <c>null</c> for a collected day.
        /// It says what the zeros are, so a reader seeing <c>deadlock_count: 0</c> beside <c>health_band: NoData</c>
        /// need not guess which to believe.</summary>
        public static string? Note(DailySummaryDataState state, DateTime retentionHorizon, int signalSourcesPresent = 0) => state switch
        {
            DailySummaryDataState.Purged =>
                "PURGED: this day is before the store's retention_horizon (" + retentionHorizon.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)
                + ") and none of the per-signal tables the band reads (waits, queries, deadlocks, blocking, CPU, memory) holds a row for it; their zeros are absences, not measurements. "
                + "The day is listed because a longer-lived source (the collection log or the alert log) still records it. collection_runs and alert_count are real where non-zero. No health verdict is possible.",
            DailySummaryDataState.PastHorizon =>
                "PAST HORIZON: this day is before the store's retention_horizon (" + retentionHorizon.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)
                + ") but " + signalSourcesPresent.ToString(CultureInfo.InvariantCulture) + " of " + SignalSourceCount.ToString(CultureInfo.InvariantCulture)
                + " signal sources still hold rows for it. The purge has not reached it, or the sources' retentions differ. Non-zero counts are real; a zero may be a measurement or an absence, and the band cannot tell which, so no health verdict is given.",
            DailySummaryDataState.NoRunRecord =>
                "NO RUN RECORD: no collector run is recorded for this day, so the collection-error share has no denominator and nothing records that the day was fully collected; the day appears because a signal table or the alert log holds rows for it. Inside retention its zeros are measurements, so the band stands on the counts as read.",
            _ => null,
        };
    }
}
