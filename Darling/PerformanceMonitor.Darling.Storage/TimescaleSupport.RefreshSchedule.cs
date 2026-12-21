/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

public static partial class TimescaleSupport
{
    /// <summary>
    /// The hourly refresh window: each hourly continuous aggregate re-materializes <c>[now - 1 day, now - 1 hour]</c> on every run.
    /// <para>1 day rather than 3 (#3012). A refresh's cost is set by the window it re-scans, not the rows that arrived, so a 3-day
    /// window against <see cref="RawRetentionInterval"/> re-materialized about three quarters of the hypertable every hour and the
    /// heaviest refresh (<see cref="QueryStoreStatsIntervalHourlyView"/>) outran its cadence. The ceiling after narrowing is
    /// <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/>.</para>
    /// <para>A job that outruns its cadence cannot recover: a refresh holds <c>AccessShareLock</c>, the compression policy queues an
    /// <c>AccessExclusiveLock</c> behind it, and a queued exclusive request blocks every later shared request, so collector writes and
    /// readers pile up. Past 100% of cadence the next run starts into the previous one's tail and the convoy sustains itself. The
    /// phase grid (<see cref="LightRefreshStepMinutes"/>) keeps the rest out of the heavy refresh's way.</para>
    /// <para>Live collectors append current-time rows. The one writer of backdated rows is <c>QueryStoreBackfill</c>, whose reach is
    /// derived from this span (minus one <see cref="HourlyRefreshScheduleInterval"/>, since the window slides), not from the raw
    /// retention horizon.</para>
    /// </summary>
    public const string HourlyRefreshStartOffset = "1 day";

    /// <summary>The hourly refresh cadence, and also the hourly <c>end_offset</c> — the still-filling current
    /// bucket is left unmaterialized so no run reworks it.</summary>
    public const string HourlyRefreshScheduleInterval = "1 hour";

    /// <summary>
    /// The <c>end_offset</c> of <see cref="QueryStatsIoHourlyView"/>'s refresh policy and its sample-count child
    /// (<see cref="IoHourlySampleCounts.QueryStatsView"/>): 15 minutes, where every other hourly policy carries one hour
    /// (<see cref="HourlyRefreshEndOffsetFor"/>) (#11477).
    /// <para>A refresh materializes whole buckets that end at or before <c>now - end_offset</c>. With a one hour offset and a fixed
    /// refresh minute, bucket B lands at (B+2):minute, so a read reaches an hour of raw rows past the rollup's ceiling. With 15 minutes
    /// and a refresh minute of 15 or later (<see cref="QueryStatsIoHourlyRefreshMinute"/>) B lands at (B+1):minute. The refresh minute
    /// must stay at or after this offset's minutes, or the run stops an hour early.</para>
    /// <para>Not less than 15: the collector commits each batch seconds after its stamp. A batch committed after the run is not in the
    /// rollup, so the hour's sample count stops matching the hour ledger and the count guard sends that cell to raw until the next
    /// refresh.</para>
    /// </summary>
    public const string QueryStatsIoHourlyEndOffset = "15 minutes";

    /// <summary>
    /// The <c>end_offset</c> text of <paramref name="view"/>'s hourly refresh policy: <see cref="QueryStatsIoHourlyEndOffset"/> for
    /// <see cref="QueryStatsIoHourlyView"/> and its query_stats sample-count child, <see cref="HourlyRefreshScheduleInterval"/> for every
    /// other hourly aggregate, which leaves only the still-filling current bucket unmaterialized.
    /// </summary>
    public static string HourlyRefreshEndOffsetFor(string view)
        => HasOwnRefreshEndOffset(view) ? QueryStatsIoHourlyEndOffset : HourlyRefreshScheduleInterval;

    /// <summary><see cref="TimeSpan"/> twin of <see cref="HourlyRefreshEndOffsetFor"/>.</summary>
    public static TimeSpan HourlyRefreshEndSpanFor(string view)
        => HasOwnRefreshEndOffset(view) ? QueryStatsIoHourlyEndSpan : HourlyRefreshScheduleSpan;

    /// <summary>Whether <paramref name="view"/>'s refresh policy carries an <c>end_offset</c> of its own rather than its
    /// <c>schedule_interval</c>: the query_stats io hourly and its sample-count child.</summary>
    public static bool HasOwnRefreshEndOffset(string? view)
        => string.Equals(view, QueryStatsIoHourlyView, StringComparison.Ordinal)
            || string.Equals(view, IoHourlySampleCounts.QueryStatsView, StringComparison.Ordinal);

    /// <summary>
    /// The daily refresh window: 4 days.
    /// <para>Do not "make it consistent" with the hourly window (#3012). A daily job runs once a day, so 4 days of scan is nowhere near
    /// its schedule interval and never joined the convoy. The window is the buffer <see cref="HourlyRetentionInterval"/> leans on:
    /// hourly rollups drop at 90 days, and a daily refresh reaching 4 days back guarantees a drop never outruns the aggregate
    /// preserving that history.</para>
    /// <para>4 and not 3 (#8302). The scheduler refreshes only whole daily buckets inside <c>[now - start_offset, now - 1 day]</c> and a
    /// daily job runs at some minute of the day, so a 3-day window holds exactly one whole bucket per run, and a store down across that
    /// run (PostgreSQL stopped, a job in backoff, a service outage) loses the day for good. A 4-day window holds two, so every day is
    /// inside the window on two consecutive runs and a store down up to about a day fills the missed day.</para>
    /// </summary>
    public const string DailyRefreshStartOffset = "4 days";

    /// <summary>
    /// The refresh window of a daily whose parent is another daily (#6070): one bucket wider than <see cref="DailyRefreshStartOffset"/>.
    /// Only <see cref="QueryStoreStatsDayGrainDailyView"/> qualifies, and <see cref="IsDailyParentedDaily"/> derives the set from the
    /// parent relation.
    /// <para>A daily policy's window <c>[now - start, now - 1 day]</c> holds <c>start - 2</c> whole buckets off a bucket boundary, and
    /// the daily tier is on finish-to-start scheduling, so two daily jobs have no fixed order. When the child runs before its parent it
    /// refreshes a day the parent has not written, and by the next run the parent's invalidation is outside its window, so the day is
    /// never refreshed. Finish-to-start keeps that order for good (the parent's longer run drifts later). One more bucket refreshes
    /// every day once more on the day after its parent wrote it. An hourly-parented daily needs none, its parent refreshes every
    /// hour.</para>
    /// <para>Not an <c>initial_start</c> or fixed schedule: the daily tier keeps finish-to-start (see
    /// <see cref="AddDailyRefreshPolicySql"/>). The window stays below <see cref="HourlyRetentionSpan"/>, and the view's compress_after
    /// follows it (<see cref="AggregateCompressAfterSpanFor"/>).</para>
    /// </summary>
    public const string DailyChildRefreshStartOffset = "5 days";

    /// <summary>Whether <paramref name="view"/> is a daily whose parent (the relation its CREATE selects FROM,
    /// per <see cref="RollupViews"/>) is itself a daily. Derived from the parent relation, never by name.</summary>
    public static bool IsDailyParentedDaily(string view)
        => RollupViews.Any(r => string.Equals(r.View, view, StringComparison.Ordinal)
            && r.BucketWidth == DailyBucket
            && RollupViews.Any(p => string.Equals(p.View, r.Source, StringComparison.Ordinal) && p.BucketWidth == DailyBucket));

    /// <summary>The <c>start_offset</c> text a daily's refresh policy carries: <see cref="DailyChildRefreshStartOffset"/>
    /// for a daily-parented daily, <see cref="DailyRefreshStartOffset"/> for every other.</summary>
    public static string DailyRefreshStartOffsetFor(string view)
        => IsDailyParentedDaily(view) ? DailyChildRefreshStartOffset : DailyRefreshStartOffset;

    /// <summary><see cref="TimeSpan"/> twin of <see cref="DailyRefreshStartOffsetFor"/>.</summary>
    public static TimeSpan DailyRefreshStartSpanFor(string view)
        => IsDailyParentedDaily(view) ? DailyChildRefreshStartSpan : DailyRefreshStartSpan;

    /// <summary>The daily refresh cadence, and also the daily <c>end_offset</c>.</summary>
    public const string DailyRefreshScheduleInterval = "1 day";

    /// <summary>
    /// One bucket per transaction for the daily refreshes (#3745). TimescaleDB re-materializes every daily bucket in the window in one
    /// transaction, so one run wrote millions of rows and overran <c>max_wal_size</c> into a forced checkpoint. With
    /// <c>buckets_per_batch</c> set each batch is its own transaction, so peak WAL is one bucket however large the store gets. Daily
    /// only: the hourly window is already one bucket per run (#3012).
    /// </summary>
    public const int DailyRefreshBucketsPerBatch = 1;

    /// <summary>
    /// The hourly refresh grid width in minutes, from <see cref="HourlyRefreshScheduleSpan"/> so the grid and
    /// the cadence it tiles cannot disagree.
    /// </summary>
    public static int MinutesInHourlyCadence => (int)HourlyRefreshScheduleSpan.TotalMinutes;

    /// <summary>
    /// The hourly refresh grid (#3012, #3174). Bands across the hour: the light refreshes, one per <see cref="LightRefreshStepMinutes"/>.
    /// Then <see cref="CompressionPhaseGuardMinutes"/> of clear. Then the heaviest refresh's window,
    /// <see cref="HeaviestRefreshWindowMinutes"/> wide, which no other refresh starts inside until its recorded run ends
    /// (<see cref="QueryStatsIoHourlyRefreshMinute"/>, #11477). Then the compression band, <see cref="CompressionPhaseBandMinutes"/>
    /// wide. Then the tail (#8053): hourly refreshes built from another hourly refresh, one per minute in the last
    /// <see cref="HierarchicalHourlyRefreshCount"/> minutes.
    /// <para>Every start minute is distinct whatever the list order, so refreshes never start together. The convoy (#3012) formed on a
    /// compression policy's queued <c>AccessExclusiveLock</c> arriving while a refresh held <c>AccessShareLock</c>, and refreshes hold
    /// compatible locks. Runs can still overlap.</para>
    /// <para>Widening the step is not an option: <see cref="HeaviestRefreshWindowMinutes"/> must keep the watch line under
    /// <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/> (#3185, see <see cref="WidestFeasibleLightRefreshStepMinutes"/>). A
    /// wider gap goes between the members that need it inside the band: see
    /// <see cref="UnboundedLightRefreshSeparationMinutes"/>, <see cref="IsUnboundedCardinalityRefresh"/> and
    /// <see cref="RefreshPhaseMinutesFor(IReadOnlyList{string}, string)"/>.</para>
    /// </summary>
    public const int LightRefreshStepMinutes = 1;

    /// <summary>
    /// The hourly refresh policies sharing the light band: all but <see cref="HeaviestHourlyRefreshView"/> and the tail
    /// (<see cref="HierarchicalHourlyRefreshCount"/>, #8053).
    /// </summary>
    public static int LightHourlyRefreshCount => HourlyRefreshPhaseOrder.Count - 1 - HierarchicalHourlyRefreshCount;

    /// <summary>
    /// How many minutes the light band spans: the first light refresh's minute to the last one's. The guard sits after it, shared by
    /// <see cref="HeaviestRefreshStartMinute"/>, <see cref="GuardAndWindowSharedMinutes"/> and the watch line's feasibility walk.
    /// </summary>
    public static int LightBandSpanMinutes =>
        (LightHourlyRefreshCount - 1) * LightRefreshStepMinutes;

    /// <summary>
    /// The minute <see cref="HeaviestHourlyRefreshView"/>'s refresh starts on: past the last light refresh,
    /// by <see cref="CompressionPhaseGuardMinutes"/>. The compression guard is one-sided, so a compression policy
    /// on the hour's last minute still holds its <c>AccessExclusiveLock</c> when the next grid opens. Opening
    /// with the light band puts that wait on a light policy, not the heaviest one.
    /// </summary>
    public static int HeaviestRefreshStartMinute =>
        LightBandSpanMinutes + CompressionPhaseGuardMinutes;

    /// <summary>
    /// The heaviest hourly refresh's window: what the hour has left after the light band, its guard, the
    /// compression band and the tail. The spare minutes go here because every minute is 50 s of
    /// <see cref="RefreshSlotWarningSeconds"/> lead time on the one figure with a measured growth series.
    /// The window is not sized to the ceiling: <c>HeaviestHourlyRefreshObservedCeilingSeconds &lt;
    /// RefreshSlotWarningSeconds</c> is asserted in TimescaleSupportTests. When it fails, shrink the compression
    /// band, make the refresh cheaper, or lengthen this aggregate's cadence.
    /// </summary>
    public static int HeaviestRefreshWindowMinutes =>
        MinutesInHourlyCadence - HeaviestRefreshStartMinute - CompressionPhaseBandMinutes - HierarchicalHourlyRefreshCount;

    /// <summary>
    /// The minute <see cref="QueryStatsIoHourlyView"/>'s refresh starts on (#11477): the first whole minute at or
    /// past the end of <see cref="HeaviestHourlyRefreshView"/>'s recorded run,
    /// <see cref="HeaviestRefreshStartMinute"/> plus <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/>
    /// rounded up to minutes. A start inside that run would put two long aggregations on one CPU and disk (#3185).
    /// The recorded run is 896 s against a 900 s offset (<see cref="QueryStatsIoHourlyStartOffsetSeconds"/>), so
    /// <see cref="HeaviestRefreshWatchLineSeconds"/> is that offset and a run at or past it logs a Warning naming
    /// the io hourly. The light band is laid out as if the io hourly were a member, leaving one hole
    /// (<see cref="LightBandHoleMinutes"/>).
    /// </summary>
    public static int QueryStatsIoHourlyRefreshMinute =>
        HeaviestRefreshStartMinute + (int)Math.Ceiling(HeaviestHourlyRefreshObservedCeilingSeconds / 60.0);

    /// <summary>The minute of the light band the io hourly's slot left unused (#11477): where
    /// <see cref="RefreshPhaseMinutesFor(IReadOnlyList{string}, string)"/> would have put it were it a light member.</summary>
    public static IReadOnlyList<int> LightBandHoleMinutes =>
        HourlyRefreshPhaseOrder.Contains(QueryStatsIoHourlyView)
            ? new[] { LightBandMinuteOf(HourlyRefreshPhaseOrder, QueryStatsIoHourlyView) }
            : Array.Empty<int>();

    /// <summary>
    /// One refresh slot as a percent of the hourly cadence: the default for #2136's Store Job Over Cadence
    /// warning knob (<c>AlertsConfig.StoreJobCadenceWarnPercent</c>).
    ///
    /// <para>Fixed at 25 because V57 added <c>config.config_alert_settings.store_job_cadence_warn_percent</c> with
    /// <c>DEFAULT 25</c> on every live store and the store column wins on a fresh one, so changing it needs a new
    /// rung. DarlingSelfAlertTests holds the seed and the V57 text equal. It cannot be derived from slot
    /// count because the grid's bands differ in width (see <see cref="LightRefreshStepMinutes"/>).</para>
    ///
    /// <para>At 25% of a 3,600 s cadence the knob lands on 900 s, inside <see cref="RefreshPhaseSlotSeconds"/>, so
    /// it speaks before the grid's precondition fails. TimescaleContinuousAggregateTests asserts that ordering in
    /// seconds. The knob stays clamped [5, 100] and a higher value fires later. The heaviest refresh's window is
    /// watched separately by #3044's <see cref="HeaviestRefreshWatchLineSeconds"/>.</para>
    /// </summary>
    public const int RefreshSlotPercentOfHourlyCadence = 25;

    /// <summary>
    /// The GROUP BY terms of one aggregate's CREATE, recovered from the shipped text for
    /// <see cref="IsUnboundedCardinalityRefresh"/> and for tests that check the parse.
    ///
    /// <para>Split at parenthesis depth zero, so <c>time_bucket('1 hour', bucket)</c> stays one term and its
    /// second half cannot match a real column name.</para>
    ///
    /// <para>Takes the LAST <c>GROUP BY</c>, which holds because every registered aggregate has exactly one. A
    /// CREATE that grouped inside a subquery would need a real parse.
    /// <c>EveryGroupingTerm_IsClassified_AndTheParseIsControlledPerView</c> catches inner terms that do not
    /// resolve to classified columns.</para>
    ///
    /// <para>Keywords match case-insensitively: a missed clause yields no terms, which classifies the view as
    /// deployment-bounded, the label that gives it less room. A test asserts every shipped definition yields a
    /// term.</para>
    /// </summary>
    internal static IReadOnlyList<string> RefreshGroupingTermsFor(string createSql)
    {
        if (createSql is null)
        {
            throw new ArgumentNullException(nameof(createSql));
        }

        var start = createSql.LastIndexOf("GROUP BY", StringComparison.OrdinalIgnoreCase);
        if (start < 0)
        {
            return Array.Empty<string>();
        }

        start += "GROUP BY".Length;
        var end = createSql.IndexOf("WITH NO DATA", start, StringComparison.OrdinalIgnoreCase);
        var clause = end < 0 ? createSql[start..] : createSql[start..end];

        var terms = new List<string>();
        var depth = 0;
        var termStart = 0;

        for (var index = 0; index <= clause.Length; index++)
        {
            if (index == clause.Length || (clause[index] == ',' && depth == 0))
            {
                var term = string.Join(
                    " ",
                    clause[termStart..index].Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries));

                if (term.Length > 0)
                {
                    terms.Add(term);
                }

                termStart = index + 1;
                continue;
            }

            if (clause[index] == '(')
            {
                depth++;
            }
            else if (clause[index] == ')')
            {
                depth--;
            }
        }

        return terms;
    }

    /// <summary>
    /// The relation a continuous aggregate's CREATE selects <c>FROM</c>, as the bare name inside the
    /// <c>collect</c> schema, or null when the text names none. Reads the FIRST <c>FROM collect.</c>, the
    /// aggregate's own source in every shipped definition.
    /// </summary>
    internal static string? RefreshSourceRelationFor(string createSql)
    {
        if (createSql is null)
        {
            throw new ArgumentNullException(nameof(createSql));
        }

        const string marker = "FROM collect.";
        var start = createSql.IndexOf(marker, StringComparison.OrdinalIgnoreCase);
        if (start < 0)
        {
            return null;
        }

        start += marker.Length;
        var end = start;
        while (end < createSql.Length && (char.IsLetterOrDigit(createSql[end]) || createSql[end] == '_'))
        {
            end++;
        }

        return end > start ? createSql[start..end] : null;
    }

    /// <summary>
    /// Whether <paramref name="view"/> is an hourly aggregate built from another hourly aggregate on this grid
    /// (#8053). Throws for an unregistered view, for <see cref="IsUnboundedCardinalityRefresh"/>'s reason.
    /// </summary>
    public static bool IsHierarchicalHourlyRefresh(string view)
    {
        if (!HourlyRefreshDefinitions.Any(definition =>
                string.Equals(definition.View, view, StringComparison.Ordinal)))
        {
            throw new ArgumentOutOfRangeException(
                nameof(view),
                view,
                "not a registered hourly continuous aggregate — whether it is built from another hourly aggregate cannot be recovered from a CREATE that TimescaleSupport.HourlyRefreshDefinitions does not hold");
        }

        return HierarchicalHourlyRefreshViews.Contains(view);
    }

    /// <summary>How many hourly refreshes take the hour's tail (#8053) — the width of that band, counted from
    /// the definitions rather than written down.</summary>
    public static int HierarchicalHourlyRefreshCount => HierarchicalHourlyRefreshViews.Count;

    /// <summary>
    /// The first minute of the hour's tail band (#8053): the hierarchical hourly refreshes take the last
    /// <see cref="HierarchicalHourlyRefreshCount"/> minutes of the hour, one per minute in registry order.
    /// 60 when there is none, which no view is then given.
    /// </summary>
    public static int HierarchicalRefreshTailStartMinute => MinutesInHourlyCadence - HierarchicalHourlyRefreshCount;

    /// <summary>
    /// The light-band position the first unbounded-cardinality member takes (#8053). Zero with no tail. With a
    /// tail, its last member's guard reaches <see cref="UnboundedLightRefreshSeparationIndexes"/> minus one
    /// positions into the band, so unbounded members start past that: the separation applied across the hour
    /// boundary.
    /// </summary>
    public static int UnboundedLightBandOffset =>
        HierarchicalHourlyRefreshCount == 0 ? 0 : UnboundedLightRefreshSeparationIndexes - 1;

    /// <summary>
    /// Whether one CREATE's group key reaches a <see cref="PerStatementGroupingColumns"/> column.
    ///
    /// <para>A CREATE whose GROUP BY cannot be recovered answers TRUE, the label that asks for more of the
    /// band, and <see cref="LightBandHoldsUnboundedRefreshCount"/> then reports that the hour cannot hold them.
    /// It is its own function so a test can hand it a CREATE with no GROUP BY. No shipped definition is
    /// unparseable, so inside the field initializer that arm would be unreachable.</para>
    /// </summary>
    internal static bool GroupKeyIsUnboundedCardinality(string createSql)
    {
        var terms = RefreshGroupingTermsFor(createSql);

        return terms.Count == 0
            || terms.Any(term => PerStatementGroupingColumns.Contains(term, StringComparer.Ordinal));
    }

    /// <summary>
    /// Whether <paramref name="view"/>'s refresh cost grows with the distinct statement population rather than the
    /// deployment's size. Throws for an unregistered view, for <see cref="RefreshPhaseMinutesFor(string)"/>'s reason.
    /// </summary>
    public static bool IsUnboundedCardinalityRefresh(string view)
    {
        if (!HourlyRefreshDefinitions.Any(definition =>
                string.Equals(definition.View, view, StringComparison.Ordinal)))
        {
            throw new ArgumentOutOfRangeException(
                nameof(view),
                view,
                "not a registered hourly continuous aggregate — its refresh cost class cannot be recovered from a CREATE that TimescaleSupport.HourlyRefreshDefinitions does not hold");
        }

        return UnboundedCardinalityRefreshViews.Contains(view);
    }

    /// <summary>
    /// The minutes between two consecutive unbounded-cardinality light refreshes. Same expression as
    /// <see cref="CompressionPhaseGuardMinutes"/>: how long after a refresh starts may something else start.
    ///
    /// <para>A bound against <see cref="OtherHourlyRefreshObservedCeilingSeconds"/>, so two unbounded refreshes cannot
    /// overlap while that constant is still a maximum. <see cref="LogRefreshCeilingStaleness"/> reports a stale one
    /// (#3182). It is not re-derived from #3185's overlapping runs, which would size it from the defect it removes.</para>
    /// </summary>
    public static int UnboundedLightRefreshSeparationMinutes => CompressionPhaseGuardMinutes;

    /// <summary>
    /// <see cref="UnboundedLightRefreshSeparationMinutes"/> in band POSITIONS, rounded UP so a separation that does
    /// not divide the step still clears it. At least one: zero would put every unbounded member on position zero
    /// (#3012's adjacency) while <see cref="LightBandHoldsUnboundedRefreshCount(int, int)"/> still answered true.
    /// </summary>
    public static int UnboundedLightRefreshSeparationIndexes =>
        (int)Math.Ceiling(UnboundedLightRefreshSeparationMinutes / (double)LightRefreshStepMinutes);

    /// <summary>
    /// The light-band position of the <paramref name="ordinal"/>-th unbounded-cardinality refresh, counting from zero,
    /// starting <see cref="UnboundedLightBandOffset"/> positions in (#8053).
    /// </summary>
    public static int LightBandIndexForUnboundedRefresh(int ordinal) =>
        UnboundedLightBandOffset + (ordinal * UnboundedLightRefreshSeparationIndexes);

    /// <summary>
    /// Whether the light band holds <paramref name="count"/> unbounded-cardinality members once each is
    /// <see cref="UnboundedLightRefreshSeparationMinutes"/> clear of the last. The last member landing inside the band
    /// is the same inequality as it finishing before <see cref="HeaviestRefreshStartMinute"/> opens.
    ///
    /// <para>False means the registry outgrew the band, which cannot widen
    /// (<see cref="WidestFeasibleLightRefreshStepMinutes"/>): use a cheaper aggregate, a longer cadence or fewer
    /// compression minutes. The map then falls back to consecutive positions instead of throwing, because
    /// <see cref="CompressionPhaseMinutes"/> is a static field initializer and a throw there raises
    /// <c>TypeInitializationException</c> for the whole type. <see cref="LogLightRefreshSpacingBreach"/> covers a view
    /// slow for a reason its group key does not show.</para>
    /// </summary>
    public static bool LightBandHoldsUnboundedRefreshCount(int count) =>
        LightBandHoldsUnboundedRefreshCount(count, LightHourlyRefreshCount);

    /// <summary>
    /// <see cref="LightBandHoldsUnboundedRefreshCount(int)"/> for an explicit band size, since the
    /// <see cref="RefreshPhaseMinutesFor(IReadOnlyList{string}, string)"/> overload answers for the order it is handed.
    /// </summary>
    internal static bool LightBandHoldsUnboundedRefreshCount(int count, int lightBandPositions) =>
        count <= 0
        || LightBandIndexForUnboundedRefresh(count - 1) <= lightBandPositions - 1;

    /// <summary>
    /// Which minute of the hour <paramref name="view"/>'s hourly refresh policy starts on. Injective, with no modulus:
    /// <see cref="HeaviestHourlyRefreshView"/> gets <see cref="HeaviestRefreshStartMinute"/> alone, every hourly built
    /// from another hourly gets its own tail minute (<see cref="HierarchicalRefreshTailStartMinute"/>, #8053), and every
    /// other view its own light-band minute.
    ///
    /// <para>Distinct minutes are a lock guarantee, not a cost guarantee (#3185): refreshes still contend for CPU and
    /// I/O, so the band separates the long-running members (<see cref="IsUnboundedCardinalityRefresh"/>).</para>
    ///
    /// <para>Throws for a view not on <see cref="HourlyRefreshPhaseOrder"/>, including every daily view, because a
    /// silent default of minute 0 would coincide with the first light refresh (#3012).
    /// <see cref="EnsureContinuousAggregatesAsync"/> builds each policy in its own try, so an unregistered view costs
    /// that one aggregate and names itself in the warning.</para>
    /// </summary>
    public static int RefreshPhaseMinutesFor(string view)
        => RefreshPhaseMinutesFor(HourlyRefreshPhaseOrder, view);

    /// <summary>
    /// The minute an existing hourly refresh policy converges onto (#11477): the grid minute, or
    /// <see cref="IoHourlySampleCounts.QueryStatsRefreshMinute"/> for the off-grid query_stats io sample-count child
    /// (<see cref="OffGridAggregates"/>).
    /// </summary>
    public static int RefreshPhaseMinuteOf(string view)
        => string.Equals(view, IoHourlySampleCounts.QueryStatsView, StringComparison.Ordinal)
            ? IoHourlySampleCounts.QueryStatsRefreshMinute
            : RefreshPhaseMinutesFor(view);

    /// <summary>
    /// The phase map over an explicit order, so injectivity can be tested at every order. Only the order is a
    /// parameter: the geometry comes from the shipped registry.
    ///
    /// <para>Light band layout (#3185): unbounded-cardinality members take every
    /// <see cref="UnboundedLightRefreshSeparationIndexes"/>-th position (<see cref="LightBandIndexForUnboundedRefresh"/>)
    /// and bounded members fill the rest in registry order, so <see cref="LightBandSpanMinutes"/> does not widen.
    /// Positions come from one pool, so none is issued twice, including the degraded case
    /// (<see cref="LightBandHoldsUnboundedRefreshCount(int)"/>).</para>
    ///
    /// <para><see cref="QueryStatsIoHourlyView"/> is answered by identity at
    /// <see cref="QueryStatsIoHourlyRefreshMinute"/> (#11477) and laid out as a light member
    /// (<see cref="LightBandMinuteOf"/>) so every other member keeps its minute.</para>
    ///
    /// <para><c>internal</c> so the product reaches the map only through the overload that supplies its own list.</para>
    /// </summary>
    internal static int RefreshPhaseMinutesFor(IReadOnlyList<string> order, string view)
    {
        var layoutMinute = LightBandMinuteOf(order, view);

        return string.Equals(view, QueryStatsIoHourlyView, StringComparison.Ordinal)
            ? QueryStatsIoHourlyRefreshMinute
            : layoutMinute;
    }

    /// <summary>
    /// The minute <paramref name="view"/> takes in the layout of <paramref name="order"/>: its light-band position,
    /// the heaviest refresh's start or its tail minute. <see cref="QueryStatsIoHourlyView"/> is laid out as a light
    /// member here and <see cref="RefreshPhaseMinutesFor(IReadOnlyList{string}, string)"/> moves it.
    /// </summary>
    private static int LightBandMinuteOf(IReadOnlyList<string> order, string view)
    {
        if (order is null)
        {
            throw new ArgumentNullException(nameof(order));
        }

        /* #8053: a hierarchical hourly (built from another hourly on the grid) is answered by identity like the
           heaviest refresh, with a minute on the hour's tail, so it is neither a light member nor one of the
           unbounded members the band separates. */
        var lightCount = order.Count(candidate =>
            !string.Equals(candidate, HeaviestHourlyRefreshView, StringComparison.Ordinal)
            && !HierarchicalHourlyRefreshViews.Contains(candidate));

        var unboundedCount = order.Count(candidate =>
            !string.Equals(candidate, HeaviestHourlyRefreshView, StringComparison.Ordinal)
            && !HierarchicalHourlyRefreshViews.Contains(candidate)
            && UnboundedCardinalityRefreshViews.Contains(candidate));

        /* When the band cannot hold them separated, every light member takes a consecutive position —
           #3174's grid, which still gives distinct starts. Degrading rather than throwing because this
           condition is reachable from CompressionPhaseMinutes' static initializer; see
           LightBandHoldsUnboundedRefreshCount for what a throw there costs. */
        var separates = LightBandHoldsUnboundedRefreshCount(unboundedCount, lightCount);

        var unboundedIndexes = separates
            ? Enumerable
                .Range(0, unboundedCount)
                .Select(LightBandIndexForUnboundedRefresh)
                .ToArray()
            : Array.Empty<int>();

        var taken = new HashSet<int>(unboundedIndexes);
        var boundedIndexes = Enumerable
            .Range(0, lightCount)
            .Where(index => !taken.Contains(index))
            .ToArray();

        var unboundedOrdinal = 0;
        var boundedOrdinal = 0;
        var hierarchicalOrdinal = 0;

        foreach (var candidate in order)
        {
            var heaviest = string.Equals(candidate, HeaviestHourlyRefreshView, StringComparison.Ordinal);
            var hierarchical = !heaviest && HierarchicalHourlyRefreshViews.Contains(candidate);
            var unbounded = separates
                && !heaviest
                && !hierarchical
                && UnboundedCardinalityRefreshViews.Contains(candidate);

            if (string.Equals(candidate, view, StringComparison.Ordinal))
            {
                if (heaviest)
                {
                    return HeaviestRefreshStartMinute;
                }

                if (hierarchical)
                {
                    return HierarchicalRefreshTailStartMinute + hierarchicalOrdinal;
                }

                var index = unbounded
                    ? unboundedIndexes[unboundedOrdinal]
                    : boundedIndexes[boundedOrdinal];

                return index * LightRefreshStepMinutes;
            }

            if (hierarchical)
            {
                hierarchicalOrdinal++;
            }
            else if (unbounded)
            {
                unboundedOrdinal++;
            }
            else if (!heaviest)
            {
                boundedOrdinal++;
            }
        }

        throw new ArgumentOutOfRangeException(
            nameof(view),
            view,
            "not an hourly continuous aggregate — register it in TimescaleSupport.HourlyRefreshPhaseOrder before giving it an hourly refresh policy");
    }

    /* ─────────────────────── the compression phase grid (#3035) ─────────────────────── */

    /// <summary>
    /// The hourly refresh the compression grid is placed against: no other background work may be scheduled inside its
    /// slot. See <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/> for the sizing number.
    ///
    /// <para>Every other hourly refresh's ceiling (<see cref="OtherHourlyRefreshObservedCeilingSeconds"/>) fits inside
    /// <see cref="CompressionPhaseGuardMinutes"/> and this one's does not (#3174), so no compression minute may enter
    /// this window and the rest are occupied only for the guard band after their start.</para>
    /// </summary>
    public const string HeaviestHourlyRefreshView = QueryStoreStatsIntervalHourlyView;

    /// <summary>
    /// The runtime the compression grid is sized against for <see cref="HeaviestHourlyRefreshView"/>: the largest run
    /// of this job's refresh policy after the narrowing boundary (#3182). A maximum, not a percentile, because the
    /// grid claims the job finishes inside its slot on every run (#3188). No margin is added: the clearance is
    /// <see cref="RefreshPhaseSlotSeconds"/> minus this value. <see cref="ClassifyRefreshCeilingFreshness"/> reports
    /// the run that overtakes it (#3183).
    ///
    /// <para>Do not compare it with <see cref="OtherHourlyRefreshObservedCeilingSeconds"/> or with a maximum swept over
    /// the whole job history, which includes pre-boundary runs that did more work.</para>
    ///
    /// <para>The read is <c>timescaledb_information.job_history</c>. It records only while
    /// <c>timescaledb.enable_job_execution_logging</c> is ON (default OFF), so a store without it returns zero rows,
    /// which reads as no run exceeding the line (#3175, #3177). Only the job's owner or the database owner sees rows.
    /// No shipped read takes a duration from it (see <see cref="CompressionActivitySql"/>).</para>
    ///
    /// <para>Never set it from the hourly self-metrics snapshot (<see cref="StoreSelfMetrics.BackgroundJobInsertSql"/>):
    /// it has no status column, so it can carry an aborted run's duration, while
    /// <see cref="HeaviestRefreshRuntimeSql"/> and <see cref="JobCadenceReadSql"/> filter
    /// <c>last_run_status = 'Success'</c>.</para>
    ///
    /// <para>Envelope (#3012): a refresh that started D seconds ago still holds its lock while compression evaluates a
    /// <c>now</c> D later, so the chunks both in the refresh window and eligible on <see cref="CompressAfterDays"/> are D
    /// wide, and D is this maximum. It holds while the runtime stays under <see cref="RefreshPhaseSlotSeconds"/>
    /// (<see cref="ClassifyRefreshSlotHeadroom"/>). At or past the slot an assertion fails and the grid needs
    /// redesigning.</para>
    ///
    /// <para>Repair when the ceiling outgrows the window: fewer compression minutes, a cheaper refresh, a longer cadence
    /// or a daily tier of its own for the legacy trio (<see cref="SupersededHourlyRollups"/>). A step change is
    /// unavailable: a slot above 896 s needs 18 whole minutes, 60 does not divide 18, and every step that divides 60
    /// collapses the <c>collect.query_stats</c> trio onto one minute and moves
    /// <see cref="RefreshSlotPercentOfHourlyCadence"/> off V57's default (#3166, #3174, #3653).</para>
    /// </summary>
    public const int HeaviestHourlyRefreshObservedCeilingSeconds = 896;

    /// <summary>
    /// The heaviest hourly refresh's window in seconds, derived from <see cref="HeaviestRefreshWindowMinutes"/> so the
    /// build-time assertion and the runtime watch agree.
    /// </summary>
    public static int RefreshPhaseSlotSeconds => HeaviestRefreshWindowMinutes * 60;

    /// <summary>
    /// The fraction of a window at which a runtime watch speaks, as a numerator over
    /// <see cref="WindowWatchLeadDenominator"/>: five sixths.
    ///
    /// <para><see cref="RefreshSlotWarningSeconds"/> and <see cref="CompressionClearanceWatchSeconds"/> both derive from
    /// this pair so the two lead times cannot drift apart (see <see cref="CompressScheduleSpan"/>). A compression
    /// minute at the tail of the band has one light-refresh step of clearance
    /// (<see cref="CompressionMinuteClearanceMinutes"/>), so a tighter lead needs a wider band, not a different
    /// fraction.</para>
    /// </summary>
    public const int WindowWatchLeadNumerator = 5;

    /// <summary>The denominator of <see cref="WindowWatchLeadNumerator"/>'s fraction.</summary>
    public const int WindowWatchLeadDenominator = 6;

    /// <summary>
    /// The lead-time line of the heaviest hourly refresh's slot: five sixths of <see cref="RefreshPhaseSlotSeconds"/>.
    ///
    /// <para>The live watch speaks at <see cref="HeaviestRefreshWatchLineSeconds"/>, the smaller of this line and
    /// <see cref="QueryStatsIoHourlyStartOffsetSeconds"/> (#11477). This stays the five-sixths expression because
    /// <see cref="RefreshSlotWarningSecondsForGuardMinutes"/> and
    /// <see cref="RefreshSlotWarningSecondsForLightBandAndGuard"/> evaluate it at a hypothetical guard or band, and the
    /// compression watch shares its fraction (<see cref="WindowWatchLeadNumerator"/>).</para>
    ///
    /// <para>#3044: the assertion on <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/> bounds a constant, and
    /// the runtime it stands for moves with data volume, so the hourly sweep applies the same bound to the live figure.
    /// The remaining sixth is lead time before the walk that carries the job through the hour (see
    /// <see cref="SetCompressionSchedulePhaseSql"/>) pushes it out of its slot.</para>
    ///
    /// <para>It is not the slot less one <see cref="CompressionPhaseGuardMinutes"/> band, which would move this line
    /// whenever the width declared for the other refresh policies changes.</para>
    /// </summary>
    public static int RefreshSlotWarningSeconds =>
        RefreshPhaseSlotSeconds * WindowWatchLeadNumerator / WindowWatchLeadDenominator;

    /// <summary>
    /// Seconds from <see cref="HeaviestRefreshStartMinute"/> to <see cref="QueryStatsIoHourlyRefreshMinute"/>
    /// (#11477): how long the heaviest refresh can run before <see cref="QueryStatsIoHourlyView"/>'s refresh starts
    /// beside it, <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/> rounded up to a whole minute. A run at or
    /// past it overlaps the io hourly (#3185).
    /// </summary>
    public static int QueryStatsIoHourlyStartOffsetSeconds =>
        (QueryStatsIoHourlyRefreshMinute - HeaviestRefreshStartMinute) * 60;

    /// <summary>
    /// The line at which the heaviest hourly refresh's live runtime is worth a warning (#3044): the smaller of
    /// <see cref="RefreshSlotWarningSeconds"/> and <see cref="QueryStatsIoHourlyStartOffsetSeconds"/>. The wall
    /// (<see cref="RefreshPhaseSlotSeconds"/>) stays where the grid's precondition is false.
    /// </summary>
    public static int HeaviestRefreshWatchLineSeconds =>
        Math.Min(RefreshSlotWarningSeconds, QueryStatsIoHourlyStartOffsetSeconds);

    /// <summary>
    /// Where one live reading of <see cref="HeaviestHourlyRefreshView"/>'s runtime sits against the slot it has
    /// to fit inside, as produced by <see cref="ClassifyRefreshSlotHeadroom"/>.
    /// </summary>
    public enum RefreshSlotHeadroom
    {
        /// <summary>Under <see cref="HeaviestRefreshWatchLineSeconds"/> — the routine band, and therefore inside
        /// the slot the refresh has to fit in and finished before the io hourly's refresh starts. Not worth a
        /// line above Debug.</summary>
        InsideSlot,

        /// <summary>At or past <see cref="HeaviestRefreshWatchLineSeconds"/> but still inside
        /// <see cref="RefreshPhaseSlotSeconds"/>: the grid's precondition still holds and there is time to re-derive it
        /// deliberately.</summary>
        ApproachingSlot,

        /// <summary>At or past <see cref="RefreshPhaseSlotSeconds"/>. The refresh does not fit inside its own slot, so the
        /// compression grid's precondition is false and #3035 has to be re-derived, not renumbered.
        ///
        /// <para>The precondition is a universal over runs, so one run at or past the width settles it (#3188), where
        /// <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/> can only be evidence. The Error line does not name the
        /// constant, because RefreshCeilingStalenessTests holds the two findings' subjects apart.</para></summary>
        SlotExceeded,
    }

    /// <summary>
    /// Classifies one observed runtime of <see cref="HeaviestHourlyRefreshView"/> against its slot.
    ///
    /// <para>Both boundaries are inclusive. The build-time assertion is
    /// <c>HeaviestHourlyRefreshObservedCeilingSeconds &lt; RefreshPhaseSlotSeconds</c>, so
    /// <see cref="RefreshSlotHeadroom.SlotExceeded"/> starts at <c>&gt;=</c> the same width. The watch line is
    /// <see cref="HeaviestRefreshWatchLineSeconds"/> (#11477).</para>
    ///
    /// <para>Negative and NaN readings classify as <see cref="RefreshSlotHeadroom.InsideSlot"/> instead of throwing: a
    /// bad catalog value must cost the log line, never the sweep.</para>
    /// </summary>
    public static RefreshSlotHeadroom ClassifyRefreshSlotHeadroom(double observedSeconds)
    {
        if (observedSeconds >= RefreshPhaseSlotSeconds)
        {
            return RefreshSlotHeadroom.SlotExceeded;
        }

        return observedSeconds >= HeaviestRefreshWatchLineSeconds
            ? RefreshSlotHeadroom.ApproachingSlot
            : RefreshSlotHeadroom.InsideSlot;
    }

    /// <summary>
    /// Whether a live reading has falsified a recorded ceiling (#3182). Unlike <see cref="RefreshSlotHeadroom"/>, whose
    /// remedy is re-deriving the grid, the remedy here is re-deriving the number the grid was derived from. A run can
    /// falsify the ceiling from inside the routine band, where the slot watch logs at Debug.
    /// </summary>
    public enum RefreshCeilingFreshness
    {
        /// <summary>The reading is at or under the recorded ceiling, so the constant is still a bound on
        /// what has been seen.</summary>
        CeilingHolds,

        /// <summary>The reading is ABOVE the recorded ceiling. The constant is not the maximum of the job's
        /// behaviour any more — whatever population it was derived from has been overtaken, and the value
        /// has to be re-derived rather than the grid re-dimensioned.</summary>
        CeilingFalsified,
    }

    /// <summary>
    /// Classifies one observed runtime against a constant that claims to be a MAXIMUM.
    ///
    /// <para>Strictly greater, the opposite inclusivity from <see cref="ClassifyRefreshSlotHeadroom"/>: a reading equal
    /// to the maximum is the one it was derived from and confirms it.</para>
    ///
    /// <para>No guard for an impossible reading: a negative reading is not greater and <c>NaN &gt; x</c> is false, so
    /// both answer <see cref="RefreshCeilingFreshness.CeilingHolds"/>. A non-finite reading does damage in the rate
    /// limiter's mark, held by <see cref="RefreshCeilingStalenessWatch.ShouldReport"/>.</para>
    /// </summary>
    public static RefreshCeilingFreshness ClassifyRefreshCeilingFreshness(
        double observedSeconds, double recordedCeilingSeconds) =>
        observedSeconds > recordedCeilingSeconds
            ? RefreshCeilingFreshness.CeilingFalsified
            : RefreshCeilingFreshness.CeilingHolds;

    /// <summary>
    /// The name <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/> is reported under by
    /// <see cref="LogRefreshCeilingStaleness"/>, from <c>nameof</c> so an operator can grep the constant.
    /// </summary>
    public const string HeaviestRefreshCeilingConstantName =
        nameof(HeaviestHourlyRefreshObservedCeilingSeconds);

    /// <summary>
    /// The name <see cref="OtherHourlyRefreshObservedCeilingSeconds"/> is reported under, for the reason
    /// <see cref="HeaviestRefreshCeilingConstantName"/> exists.
    /// </summary>
    public const string OtherRefreshCeilingConstantName =
        nameof(OtherHourlyRefreshObservedCeilingSeconds);

    /// <summary>
    /// Reports that a live reading has overtaken a ceiling constant (#3182). It is separate from
    /// <see cref="LogHeaviestRefreshSlotHeadroom"/> so it is reachable from every slot band, since the overtaking runs
    /// were <see cref="RefreshSlotHeadroom.InsideSlot"/> and logged at Debug.
    ///
    /// <para>Warning, because Error is reserved by <see cref="LogHeaviestRefreshSlotHeadroom"/> for a false grid
    /// precondition (#3188).</para>
    ///
    /// <para>Rate-limited by a high-water mark (see <see cref="LogCompressionActivity"/>):
    /// <see cref="RefreshCeilingStalenessWatch"/> reports the first falsifying reading and then only one above the
    /// largest already reported, since the fix is a constant at least the largest run on record.</para>
    /// </summary>
    public static void LogRefreshCeilingStaleness(
        string constantName,
        double recordedCeilingSeconds,
        string view,
        double observedSeconds,
        RefreshCeilingStalenessWatch watch,
        ILogger? logger)
    {
        if (watch is null)
        {
            throw new ArgumentNullException(nameof(watch));
        }

        if (logger is null)
        {
            return;
        }

        if (ClassifyRefreshCeilingFreshness(observedSeconds, recordedCeilingSeconds)
            != RefreshCeilingFreshness.CeilingFalsified)
        {
            return;
        }

        if (!watch.ShouldReport(constantName, observedSeconds))
        {
            return;
        }

        logger.LogWarning(
            "TimescaleDB: {View}'s refresh policy last ran {Seconds:F1}s, which is {Over:F1}s ABOVE {Constant} = {Ceiling:F1}s — a constant recorded as a PREFIX MAXIMUM: the largest run its regime had been recorded to make when it was read, which is no bound on the job, so a later run of the same regime joins that population and can exceed it. This run did, which makes the constant stale rather than wrong (#3188): it has to be RE-DERIVED over a population that includes this run (#3182), which is a different repair from re-deriving the compression phase grid (#3035) and is needed whatever band the slot watch puts this reading in. Its per-run history is timescaledb_information.job_history, one row per run, but only where timescaledb.enable_job_execution_logging is on — it is off by default, and with it off only FAILED runs are written (a failure is logged regardless of the GUC; a success needs it) — so a store provisioned before that GUC gained its own conf marker shows this job's successes there only once it heals, and a result holding no successful runs is that gap and not a quiet hour (#3175/#3177). Reported once per constant and then only for a larger run, because what the re-derivation needs is the LARGEST reading and a repeat of one already reported adds nothing.",
            view, observedSeconds, observedSeconds - recordedCeilingSeconds, constantName,
            recordedCeilingSeconds);
    }

    /// <summary>
    /// The minutes the light band guarantees between <paramref name="view"/>'s start and the next start of a view in
    /// its own class: <see cref="UnboundedLightRefreshSeparationMinutes"/> for an unbounded-cardinality member and
    /// <see cref="LightRefreshStepMinutes"/> for a deployment-bounded one.
    ///
    /// <para>It does not consult <see cref="LightBandHoldsUnboundedRefreshCount(int)"/>: that predicate is asserted at
    /// build time over compile-time constants, so a degraded band never ships.</para>
    /// </summary>
    public static int LightRefreshSpacingMinutesFor(string view) =>
        IsUnboundedCardinalityRefresh(view)
            ? UnboundedLightRefreshSeparationMinutes
            : LightRefreshStepMinutes;

    /// <summary>
    /// The name <see cref="LogLightRefreshSpacingBreach"/> reports <paramref name="view"/>'s breach under: the constant
    /// the reading falsified.
    ///
    /// <para>Two names because the repairs differ: a bounded member past its step means the classification is wrong
    /// (<see cref="IsUnboundedCardinalityRefresh"/> predicted a short run), an unbounded one past its separation means
    /// <see cref="OtherHourlyRefreshObservedCeilingSeconds"/> is stale. One shared key would let the larger breach
    /// suppress the other in the rate limiter's high-water mark.</para>
    /// </summary>
    public static string LightRefreshSpacingConstantNameFor(string view) =>
        IsUnboundedCardinalityRefresh(view)
            ? nameof(UnboundedLightRefreshSeparationMinutes)
            : nameof(LightRefreshStepMinutes);

    /// <summary>
    /// Whether one observed light-refresh runtime is longer than the minutes its class was given on the band. Strictly
    /// greater, matching <see cref="ClassifyRefreshCeilingFreshness"/>: a run of exactly the spacing finished as the
    /// next start began.
    /// </summary>
    public static bool LightRefreshRunExceedsItsSpacing(string view, double observedSeconds) =>
        observedSeconds > LightRefreshSpacingMinutesFor(view) * 60;

    /// <summary>
    /// Reports that a light refresh ran past the minutes its class was given on the band and so overlapped the next
    /// start in its class (#3185). It is the live half of a build-time prediction: a view can be slow for a reason its
    /// group key does not show.
    ///
    /// <para>Distinct from <see cref="LogRefreshCeilingStaleness"/>, whose remedy is re-deriving a constant. This one
    /// asks for the view to be separated or the separation widened, and a bounded member at 100 s breaches its 60 s
    /// step while far under <see cref="OtherHourlyRefreshObservedCeilingSeconds"/>.</para>
    ///
    /// <para>Warning, for <see cref="LogRefreshCeilingStaleness"/>'s reason. Rate-limited through
    /// <see cref="RefreshCeilingStalenessWatch"/> keyed on <see cref="LightRefreshSpacingConstantNameFor"/>, one key
    /// per class, and the repair wants the largest overrun.</para>
    /// </summary>
    public static void LogLightRefreshSpacingBreach(
        string view,
        double observedSeconds,
        RefreshCeilingStalenessWatch watch,
        ILogger? logger)
    {
        if (watch is null)
        {
            throw new ArgumentNullException(nameof(watch));
        }

        if (logger is null)
        {
            return;
        }

        if (!LightRefreshRunExceedsItsSpacing(view, observedSeconds))
        {
            return;
        }

        var spacingMinutes = LightRefreshSpacingMinutesFor(view);
        var constantName = LightRefreshSpacingConstantNameFor(view);

        if (!watch.ShouldReport(constantName, observedSeconds))
        {
            return;
        }

        logger.LogWarning(
            "TimescaleDB: {View}'s refresh policy last ran {Seconds:F1}s against the {Minutes}-minute gap the phase grid gives its cost class ({Constant}), so it overlapped the next refresh in that class for {Over:F1}s. Two refreshes hold mutually compatible AccessShareLocks and cannot convoy, so this is not #3012 — it is CPU and I/O contention, measured at 5.4x the per-output-group cost when two ~265s aggregations were placed two minutes apart (#3185). The repair depends on which constant is named: LightRefreshStepMinutes means TimescaleSupport.IsUnboundedCardinalityRefresh read this view's GROUP BY and predicted a short run, so the CLASSIFICATION is wrong for it; UnboundedLightRefreshSeparationMinutes means the separation itself is too narrow, which is OtherHourlyRefreshObservedCeilingSeconds being stale (#3182). Reported once per class and then only for a larger run, because what the repair needs is the largest overrun.",
            view, observedSeconds, spacingMinutes, constantName, observedSeconds - (spacingMinutes * 60));
    }

    /// <summary>
    /// The longest run recorded for any hourly refresh other than <see cref="HeaviestHourlyRefreshView"/>, which
    /// <see cref="CompressionPhaseGuardMinutes"/>' declared width is checked against (#3188). Deriving the width from it
    /// would make the grid's shape a function of a measurement the shape produced.
    ///
    /// <para>A maximum over the other hourly views' refresh policies after the narrowing boundary, one number for all of
    /// them, so a live run of any above it falsifies it. The estimator is the one stated on
    /// <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/> (#3182, #3188), but the population is not that
    /// constant's, so do not compare the two or a sweep over the whole job history.</para>
    ///
    /// <para>Loop (#3188): <see cref="UnboundedLightRefreshSeparationMinutes"/> is
    /// <see cref="CompressionPhaseGuardMinutes"/>. A ceiling read while two of these refreshes overlapped would size
    /// the separation from the defect it removes, and one read after the separation worked would allow a two-minute
    /// guard that re-creates the cost <see cref="LogLightRefreshSpacingBreach"/> reports (#3185). So the guard width is
    /// declared and this value is checked against it. Moving this value is a scheduling decision, not a
    /// renumbering.</para>
    ///
    /// <para><see cref="LogRefreshCeilingStaleness"/> reports a live run that falsifies it (#3182).
    /// <see cref="OtherHourlyRefreshRuntimesSql"/> attributes runs to a view, which <see cref="JobCadenceReadSql"/>
    /// (#2136) cannot because it keys on <c>proc_name || hypertable_name</c> and a refresh policy's
    /// <c>hypertable_name</c> is the materialization hypertable. A light refresh past this value means the guard cannot
    /// cover it, so a compression policy can start while it holds <c>AccessShareLock</c> (#3012's convoy), and
    /// TimescaleSupportTests fails in that direction.</para>
    ///
    /// <para>Read from <c>timescaledb_information.job_history</c>, which needs
    /// <c>timescaledb.enable_job_execution_logging</c> (#3175, #3177). The largest runs are
    /// <see cref="QueryStoreStatsHourlyView"/> at <c>00:30</c>, from #3112's midnight band (the daily chunk-close burst
    /// meeting the refresh grid). That regime stays in, since a margin readout must include the runs that consumed it.</para>
    ///
    /// <para>The read predates the two io hourlies (#5329), whose cost is argued, not measured, to sit far below this
    /// value. A newer, smaller population exists and is not adopted until the prose stated against this value is re-read
    /// for it.</para>
    /// </summary>
    public const double OtherHourlyRefreshObservedCeilingSeconds = 226.8;

    /// <summary>
    /// How long after a light refresh starts a compression policy may be scheduled. The width is declared, not derived
    /// from a measurement, and <c>CompressionPhaseGuardMinutes * 60 &gt;= OtherHourlyRefreshObservedCeilingSeconds</c>
    /// is held by TimescaleSupportTests (#3188).
    ///
    /// <para>This member IS <see cref="UnboundedLightRefreshSeparationMinutes"/>. Deriving the width from the light
    /// refreshes' runtimes would make the grid's shape depend on a measurement the shape produced (#3188).</para>
    ///
    /// <para>The upper bound is <see cref="WidestFeasibleCompressionPhaseGuardMinutes"/>. Every minute here comes off
    /// <see cref="HeaviestRefreshWindowMinutes"/>. <see cref="LogRefreshCeilingStaleness"/> reports a reading past the
    /// coverage bound.</para>
    ///
    /// <para>One-sided: a compression <c>AccessExclusiveLock</c> request that arrives while a refresh holds
    /// <c>AccessShareLock</c> queues and blocks every later shared request, so collector writes pile up behind it
    /// (#3012). The reverse order has no convoy. See <see cref="HeaviestRefreshStartMinute"/>.</para>
    /// </summary>
    public const int CompressionPhaseGuardMinutes = 4;

    /// <summary>
    /// The minutes <see cref="CompressionPhaseGuardMinutes"/> and <see cref="HeaviestRefreshWindowMinutes"/> share:
    /// what the hour has left after the light and compression bands. Widening the guard shrinks the window.
    /// </summary>
    public static int GuardAndWindowSharedMinutes =>
        MinutesInHourlyCadence
        - LightBandSpanMinutes
        - CompressionPhaseBandMinutes
        - HierarchicalHourlyRefreshCount;

    /// <summary>
    /// The watch line a guard of <paramref name="guardMinutes"/> would leave: <see cref="RefreshSlotWarningSeconds"/>
    /// evaluated at a hypothetical guard. Integer division matches <see cref="RefreshSlotWarningSeconds"/>, so
    /// feasibility agrees at the boundary.
    /// </summary>
    public static int RefreshSlotWarningSecondsForGuardMinutes(int guardMinutes) =>
        RefreshSlotWarningSecondsForLightBandAndGuard(LightBandSpanMinutes, guardMinutes);

    /// <summary>
    /// The watch line a light band spanning <paramref name="lightBandSpanMinutes"/> and a guard of
    /// <paramref name="guardMinutes"/> would leave (#3185), so <see cref="WidestFeasibleLightRefreshStepMinutes"/> can
    /// ask what a wider step costs.
    /// </summary>
    public static int RefreshSlotWarningSecondsForLightBandAndGuard(
        int lightBandSpanMinutes, int guardMinutes) =>
        (MinutesInHourlyCadence - lightBandSpanMinutes - CompressionPhaseBandMinutes - HierarchicalHourlyRefreshCount - guardMinutes) * 60
        * WindowWatchLeadNumerator / WindowWatchLeadDenominator;

    /// <summary>
    /// The widest <see cref="CompressionPhaseGuardMinutes"/> the hour can carry while
    /// <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/> stays under <see cref="RefreshSlotWarningSeconds"/>.
    /// Negative when no guard leaves a wide enough window (#3182): the repair is a cheaper refresh or a longer cadence
    /// for that aggregate.
    ///
    /// <para>Searched downward, because the precondition is an integer-divided fraction of an integer window and a
    /// closed form could disagree with the build at the boundary.</para>
    /// </summary>
    public static int WidestFeasibleCompressionPhaseGuardMinutes
    {
        get
        {
            for (var guard = GuardAndWindowSharedMinutes; guard >= 0; guard--)
            {
                if (HeaviestHourlyRefreshObservedCeilingSeconds
                    < RefreshSlotWarningSecondsForGuardMinutes(guard))
                {
                    return guard;
                }
            }

            return -1;
        }
    }

    /// <summary>
    /// <see cref="WidestFeasibleCompressionPhaseGuardMinutes"/> in the unit
    /// <see cref="OtherHourlyRefreshObservedCeilingSeconds"/> is measured in (#3188). Zero when no guard is feasible,
    /// because a negative ceiling reads as a wider allowance than it is.
    /// </summary>
    public static int WidestFeasibleOtherRefreshCeilingSeconds =>
        Math.Max(0, WidestFeasibleCompressionPhaseGuardMinutes) * 60;

    /// <summary>
    /// The widest <see cref="LightRefreshStepMinutes"/> the hour can carry while
    /// <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/> stays under the watch line. Zero when even a one-minute
    /// step leaves too narrow a window. A wider step cannot fit, so a duration-derived step is red (#3185). Searched
    /// downward at the shipped guard, for the reason on <see cref="WidestFeasibleCompressionPhaseGuardMinutes"/>.
    /// </summary>
    public static int WidestFeasibleLightRefreshStepMinutes
    {
        get
        {
            for (var step = MinutesInHourlyCadence; step >= 1; step--)
            {
                if (HeaviestHourlyRefreshObservedCeilingSeconds
                    < RefreshSlotWarningSecondsForLightBandAndGuard(
                        (LightHourlyRefreshCount - 1) * step, CompressionPhaseGuardMinutes))
                {
                    return step;
                }
            }

            return 0;
        }
    }

    /// <summary>
    /// The most compression policies the grid puts on one minute. The compression band's width derives from it (#3174).
    /// Every hypertable's newest chunk becomes eligible at a shared UTC boundary (see
    /// <see cref="CompressionPhaseMinutes"/>), so the count sharing a minute is the count of simultaneous chunk
    /// rewrites. A catalog past <c>CompressionPhaseMaxPerMinute * CompressionPhaseBandMinutes</c> is red: widen the band,
    /// paid for out of <see cref="HeaviestRefreshWindowMinutes"/>.
    /// </summary>
    public const int CompressionPhaseMaxPerMinute = 3;

    /// <summary>
    /// The compression band's width in minutes: enough for every hypertable to start at no more than
    /// <see cref="CompressionPhaseMaxPerMinute"/> per minute, taken from <see cref="HypertableCount"/>.
    /// </summary>
    public static int CompressionPhaseBandMinutes =>
        (HypertableCount + CompressionPhaseMaxPerMinute - 1) / CompressionPhaseMaxPerMinute;

    private static int[] BuildCompressionPhaseMinutes()
    {
        var cadence = MinutesInHourlyCadence;
        var minutes = new List<int>(cadence);

        for (var minute = 0; minute < cadence; minute++)
        {
            var clear = true;

            foreach (var view in HourlyRefreshPhaseOrder)
            {
                var band = string.Equals(view, HeaviestHourlyRefreshView, StringComparison.Ordinal)
                    ? HeaviestRefreshWindowMinutes
                    : CompressionPhaseGuardMinutes;

                if ((minute - RefreshPhaseMinutesFor(view) + cadence) % cadence < band)
                {
                    clear = false;
                    break;
                }
            }

            if (clear)
            {
                minutes.Add(minute);
            }
        }

        return minutes.ToArray();
    }

    private static Dictionary<string, int> BuildCompressionPhaseSlots()
    {
        var slots = CompressionPhaseMinutes.Count;
        var assigned = new Dictionary<string, int>(CompressionPhaseOrder.Count, StringComparer.Ordinal);

        if (slots <= 0)
        {
            return assigned;
        }

        var seats = new int[slots];

        for (var slot = 0; slot < slots; slot++)
        {
            seats[slot] = CompressionPhaseMaxPerMinute;
        }

        /* The heaviest set first, at its evenly spaced slots, so the ordinary fill below sees their seats
           already taken. A member that is not on the phase order — a misspelling, or a collector that left
           the catalog — leaves its slot to the fill and is reported by test rather than thrown for. */
        for (var index = 0; index < HeaviestCompressionTables.Count; index++)
        {
            var table = HeaviestCompressionTables[index];
            var slot = index * slots / HeaviestCompressionTables.Count;

            if (slot >= slots
                || seats[slot] <= 0
                || assigned.ContainsKey(table)
                || !CompressionPhaseOrder.Contains(table, StringComparer.Ordinal))
            {
                continue;
            }

            assigned[table] = slot;
            seats[slot]--;
        }

        var cursor = 0;

        for (var index = 0; index < CompressionPhaseOrder.Count; index++)
        {
            var table = CompressionPhaseOrder[index];

            if (assigned.ContainsKey(table))
            {
                continue;
            }

            var placed = false;

            for (var probe = 0; probe < slots; probe++)
            {
                var slot = (cursor + probe) % slots;

                if (seats[slot] <= 0)
                {
                    continue;
                }

                assigned[table] = slot;
                seats[slot]--;
                cursor = slot + 1;
                placed = true;
                break;
            }

            if (!placed)
            {
                assigned[table] = index % slots;
            }
        }

        return assigned;
    }

    /// <summary>
    /// Which minute of the hour <paramref name="table"/>'s compression policy starts on. <c>false</c> when this product
    /// does not own the hypertable. Accepts a bare or <c>collect.</c>-qualified name, because the raw-name overload of
    /// <see cref="AddCompressionPolicySql(string)"/> is reachable with a qualified one.
    /// </summary>
    public static bool TryCompressionPhaseMinutesFor(string table, out int minutes)
    {
        minutes = 0;

        if (string.IsNullOrEmpty(table))
        {
            return false;
        }

        var dot = table.LastIndexOf('.');
        var bare = dot >= 0 ? table[(dot + 1)..] : table;

        /* The slot map, not the registry position: what a table's index used to decide, a measured-weight
           aware assignment decides now (see s_compressionPhaseSlots). Unknown name is still FOREIGN. */
        if (s_compressionPhaseSlots.TryGetValue(bare, out var slot) && slot < CompressionPhaseMinutes.Count)
        {
            minutes = CompressionPhaseMinutes[slot];
            return true;
        }

        return false;
    }

    /// <summary>
    /// How many minutes a compression policy starting on <paramref name="minute"/> has before the next hourly refresh
    /// starts, measured forward round the hour (#3112). This is the wall a compression run faces: #2136's Store Job Over
    /// Cadence judges a job against its own <c>schedule_interval</c> (<see cref="CompressScheduleInterval"/>), which sits
    /// far above the clearance of the tightest minute.
    ///
    /// <para>The minimum is over every refresh start, not only a refresh reading the same hypertable (#3012's adjacency
    /// is per relation), so it is a lower bound and the watch speaks earlier, never later. Recovering each view's
    /// relation would mean parsing <see cref="HourlyRefreshDefinitions"/>' CREATE text, which only tests can do.</para>
    ///
    /// <para>Clearance falls one minute per minute across the band down to one <see cref="LightRefreshStepMinutes"/>
    /// step on its last minute, which is always occupied because the band holds the whole catalog. That is the
    /// one-sidedness <see cref="HeaviestRefreshStartMinute"/> accepted by decision.</para>
    ///
    /// <para>Modular in <paramref name="minute"/> instead of range-checked, because an impossible value must cost the
    /// observability line, never the sweep.</para>
    /// </summary>
    public static int CompressionMinuteClearanceMinutes(int minute)
    {
        var cadence = MinutesInHourlyCadence;
        var start = ((minute % cadence) + cadence) % cadence;
        var clearance = cadence;

        foreach (var view in HourlyRefreshPhaseOrder)
        {
            var distance = (RefreshPhaseMinutesFor(view) - start + cadence) % cadence;

            if (distance < clearance)
            {
                clearance = distance;
            }
        }

        return clearance;
    }

    /// <summary><see cref="CompressionMinuteClearanceMinutes"/> in seconds — the wall a compression run
    /// starting on that minute has to finish inside, named once so the watch line and the band boundary
    /// cannot disagree about where it is (the same reason <see cref="RefreshPhaseSlotSeconds"/>
    /// exists).</summary>
    public static int CompressionMinuteClearanceSeconds(int minute) =>
        CompressionMinuteClearanceMinutes(minute) * 60;

    /// <summary>
    /// The line at which a compression run on <paramref name="minute"/> is worth saying something about:
    /// <see cref="WindowWatchLeadNumerator"/>/<see cref="WindowWatchLeadDenominator"/> of that minute's clearance, the
    /// lead-time fraction #3044 chose. Integer division keeps the line from rising above the fraction.
    /// </summary>
    public static int CompressionClearanceWatchSeconds(int minute) =>
        CompressionMinuteClearanceSeconds(minute) * WindowWatchLeadNumerator / WindowWatchLeadDenominator;

    /// <summary>
    /// Where one observed compression run sits against the clearance its start minute had. Produced by
    /// <see cref="ClassifyCompressionClearance"/>, which reads no clock or catalog.
    /// </summary>
    public enum CompressionClearanceBand
    {
        /// <summary>Under <see cref="CompressionClearanceWatchSeconds"/> — the routine band. This is where
        /// every hour but the daily chunk close sits, by a wide margin: an ordinary tick finds nothing
        /// eligible and finishes in well under a second.</summary>
        InsideClearance,

        /// <summary>At or past <see cref="CompressionClearanceWatchSeconds"/> but still inside
        /// <see cref="CompressionMinuteClearanceSeconds"/>: the run still finished before the next refresh
        /// started, with less than the watch's lead fraction to spare.</summary>
        ApproachingRefresh,

        /// <summary>At or past <see cref="CompressionMinuteClearanceSeconds"/>. The run was still holding its
        /// <c>AccessExclusiveLock</c> when at least one hourly refresh started. A long run passes several refresh
        /// starts in sequence, so this does not mean one refresh waited. <see cref="CompressionActivity.ClearOfRefreshSeconds"/>
        /// reports how far past the first start the run went.</summary>
        RefreshOverrun,
    }

    /// <summary>
    /// Classifies one observed compression runtime against the clearance of the minute it started on. Both boundaries
    /// are inclusive, as in <see cref="ClassifyRefreshSlotHeadroom"/>. Negative and NaN readings classify
    /// <see cref="CompressionClearanceBand.InsideClearance"/> instead of throwing, so a bad catalog value costs the
    /// line and never the sweep.
    /// </summary>
    public static CompressionClearanceBand ClassifyCompressionClearance(double observedSeconds, int startMinute)
    {
        if (double.IsNaN(observedSeconds) || observedSeconds < 0d)
        {
            return CompressionClearanceBand.InsideClearance;
        }

        if (observedSeconds >= CompressionMinuteClearanceSeconds(startMinute))
        {
            return CompressionClearanceBand.RefreshOverrun;
        }

        return observedSeconds >= CompressionClearanceWatchSeconds(startMinute)
            ? CompressionClearanceBand.ApproachingRefresh
            : CompressionClearanceBand.InsideClearance;
    }

    /// <summary>
    /// An HOURLY continuous aggregate's refresh policy: <see cref="HourlyRefreshStartOffset"/> of window, an
    /// <see cref="HourlyRefreshScheduleInterval"/> cadence, this view's own <c>end_offset</c>
    /// (<see cref="HourlyRefreshEndOffsetFor"/>) and its own slot on the phase grid.
    /// </summary>
    public static string AddHourlyRefreshPolicySql(string view)
        => AddContinuousAggregatePolicySql(
            view,
            HourlyRefreshStartOffset,
            HourlyRefreshEndOffsetFor(view),
            HourlyRefreshScheduleInterval,
            RefreshPhaseMinutesFor(view));

    /// <summary>
    /// A DAILY continuous aggregate's refresh policy: <see cref="DailyRefreshStartOffset"/> of window on a daily cadence
    /// and no <c>initial_start</c>, so the daily tier keeps TimescaleDB's finish-to-start scheduling. A daily whose
    /// parent is another daily takes the one-bucket-wider <see cref="DailyChildRefreshStartOffset"/> (#6070,
    /// <see cref="DailyRefreshStartOffsetFor"/>).
    /// </summary>
    public static string AddDailyRefreshPolicySql(string view)
        => AddContinuousAggregatePolicySql(
            view,
            DailyRefreshStartOffsetFor(view),
            DailyRefreshScheduleInterval,
            DailyRefreshScheduleInterval,
            phaseMinutes: null,
            bucketsPerBatch: DailyRefreshBucketsPerBatch);

    /// <summary>The TimescaleDB policy proc behind a continuous-aggregate refresh job — what
    /// <c>timescaledb_information.jobs.proc_name</c> reports, and the leading token of the job label both
    /// <see cref="JobCadenceReadSql"/> and <see cref="StoreSelfMetrics.BackgroundJobInsertSql"/>
    /// build.</summary>
    public const string RefreshPolicyProcName = "policy_refresh_continuous_aggregate";

    /// <summary>
    /// Whether a background job's <c>schedule_interval</c> is also its <c>end_offset</c>, decided from the job label the
    /// store telemetry names it by. The view is the second token of the label (<see cref="JobCadenceReadSql"/> builds it
    /// as <c>proc_name</c> then <c>hypertable_name</c>).
    ///
    /// <para>True for every refresh policy this product creates except the query_stats io hourly and its sample-count
    /// child (<see cref="HasOwnRefreshEndOffset"/>), whose <c>end_offset</c> is <see cref="QueryStatsIoHourlyEndOffset"/>
    /// whatever the interval is.</para>
    ///
    /// <para>Widening the interval on the hourly tier changes collection: the refresh materializes a narrower window and
    /// <c>QueryStoreBackfill.RollupStoreHorizon</c> (<see cref="HourlyRefreshStartSpan"/> minus that interval) shortens
    /// with it (#3060).</para>
    ///
    /// <para>Keyed on <c>proc_name</c> because job ids are per deployment. The match is exact or prefixed-token, never a
    /// substring, which would also match a hypertable named after a policy.</para>
    /// </summary>
    public static bool ScheduleIntervalDoublesAsEndOffset(string? jobLabel)
        => IsRefreshPolicyLabel(jobLabel) && !HasOwnRefreshEndOffset(ViewOfRefreshPolicyLabel(jobLabel));

    /// <summary>Whether <paramref name="jobLabel"/> is a continuous-aggregate refresh policy's label: the policy proc,
    /// alone or followed by a space and the view.</summary>
    public static bool IsRefreshPolicyLabel(string? jobLabel)
        => jobLabel is not null
            && (jobLabel.Equals(RefreshPolicyProcName, StringComparison.Ordinal)
                || jobLabel.StartsWith(RefreshPolicyProcName + " ", StringComparison.Ordinal));

    /// <summary>The view a refresh policy's label names (its second token: a telemetry label's <c>[job_id]</c> suffix is not part of it), or null when <paramref name="jobLabel"/> is not a refresh label or names none.</summary>
    public static string? ViewOfRefreshPolicyLabel(string? jobLabel)
    {
        if (!IsRefreshPolicyLabel(jobLabel) || jobLabel!.Length <= RefreshPolicyProcName.Length + 1)
        {
            return null;
        }

        var view = jobLabel[(RefreshPolicyProcName.Length + 1)..].Trim();
        var end = view.IndexOf(' ', StringComparison.Ordinal);
        if (end >= 0)
        {
            view = view[..end];
        }

        return view.Length == 0 ? null : view;
    }

    /// <summary>The <c>end_offset</c> text of the refresh policy <paramref name="jobLabel"/> names when that policy has one of its own
    /// (<see cref="HasOwnRefreshEndOffset"/>), otherwise null: the label of every other policy, and of a policy that names no view.</summary>
    public static string? OwnRefreshEndOffsetOfLabel(string? jobLabel)
    {
        var view = ViewOfRefreshPolicyLabel(jobLabel);
        return view is not null && HasOwnRefreshEndOffset(view) ? HourlyRefreshEndOffsetFor(view) : null;
    }

    /// <summary>
    /// The refresh policy for a continuous aggregate: materialize <c>[now - startOffset, now - endOffset]</c> every
    /// <c>scheduleInterval</c>. <c>endOffset</c> leaves the still-filling current bucket unmaterialized and
    /// <c>if_not_exists</c> lets a restart re-converge. Prefer <see cref="AddHourlyRefreshPolicySql"/> and
    /// <see cref="AddDailyRefreshPolicySql"/>, which carry the per-tier decisions.
    ///
    /// <para><paramref name="phaseMinutes"/> sets the minute of the hour and also switches the job to a fixed schedule:
    /// TimescaleDB computes the next start from the previous finish when <c>initial_start</c> is absent and from the
    /// previous start when it is present, and finish-to-start let one convoy phase-lock a whole family (#3012). The
    /// anchor is the next whole hour plus the phase, in UTC, because <c>date_trunc('hour', now())</c> truncates in the
    /// session time zone and lands off-grid on half-hour and quarter-hour zones.</para>
    ///
    /// <para><paramref name="bucketsPerBatch"/> slices the run into one transaction per bucket. See
    /// <see cref="DailyRefreshBucketsPerBatch"/>.</para>
    /// </summary>
    public static string AddContinuousAggregatePolicySql(
        string view,
        string startOffset,
        string endOffset,
        string scheduleInterval,
        int? phaseMinutes,
        int? bucketsPerBatch = null)
    {
        var initialStart = phaseMinutes is int phase
            ? $", initial_start => date_trunc('hour', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' + INTERVAL '1 hour' + INTERVAL '{phase.ToString(CultureInfo.InvariantCulture)} minutes'"
            : string.Empty;

        /* Named BEFORE if_not_exists rather than after, so the idempotence flag stays the last argument it has
           always been and the statement a store without batching emits is byte-identical to the one it emitted
           before #3745 — an unbatched tier's rendered SQL must not move just because a batched one gained an
           argument. Omitted entirely when null: add_continuous_aggregate_policy's own default (10) is the
           behaviour every hourly policy already has, and naming it would only invite a reader to tune it. */
        var batching = bucketsPerBatch is int buckets
            ? $", buckets_per_batch => {buckets.ToString(CultureInfo.InvariantCulture)}"
            : string.Empty;

        return $"SELECT add_continuous_aggregate_policy('collect.{view}', start_offset => INTERVAL '{startOffset}', end_offset => INTERVAL '{endOffset}', schedule_interval => INTERVAL '{scheduleInterval}'{batching}, if_not_exists => true{initialStart})";
    }

    /// <summary>
    /// Drops a continuous aggregate built on an older shape: the QS hourly CAGG with a <c>query_id</c> column and a
    /// procedure_stats CAGG lacking <c>schema_name</c>. <c>CREATE ... IF NOT EXISTS</c> cannot alter an existing CAGG,
    /// so <see cref="EnsureContinuousAggregatesAsync"/> recreates it after. Detection is structural, so this is a no-op
    /// once reshaped. A failed drop is logged and never kills startup. CASCADE drops the dependent daily CAGG, which
    /// the ensure sweep also recreates.
    /// </summary>
    public static Task<int> DropStaleContinuousAggregatesAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
        => DropStaleContinuousAggregatesAsync(connection, logger, AggregateJobQuiesceOptions.Default, cancellationToken);

    /// <summary>
    /// The same reshape with the wait for a running job worker (#5551) set by the caller, see
    /// <see cref="DropRetiredBaselineAggregatesAsync(NpgsqlConnection, ILogger?, DateTime, AggregateJobQuiesceOptions, CancellationToken)"/>.
    /// Jobs of an aggregate built on the one being dropped are stopped with it, because the CASCADE takes both.
    /// </summary>
    public static async Task<int> DropStaleContinuousAggregatesAsync(
        NpgsqlConnection connection, ILogger? logger, AggregateJobQuiesceOptions quiesce, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        if (quiesce is null)
        {
            throw new ArgumentNullException(nameof(quiesce));
        }

        var reshapes = new[]
        {
            /* OLD query_store_stats_hourly grouped by query_id/plan_id → stale iff it still has a query_id column. */
            (View: "query_store_stats_hourly",
             StaleCheck: "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'query_store_stats_hourly' AND column_name = 'query_id')"),
            /* OLD procedure_stats_hourly lacked schema_name → stale iff the view EXISTS but has no schema_name
               column. CASCADE also drops procedure_stats_daily, which the ensure sweep recreates. */
            (View: "procedure_stats_hourly",
             StaleCheck: "SELECT (EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'procedure_stats_hourly') AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'procedure_stats_hourly' AND column_name = 'schema_name'))"),
            /* query_stats_hourly / _daily gained sql_handle (object_name routing) → stale iff the view EXISTS but
               has no sql_handle column. CASCADE drops query_stats_daily, which the ensure sweep recreates. */
            (View: "query_stats_hourly",
             StaleCheck: "SELECT (EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'query_stats_hourly') AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'query_stats_hourly' AND column_name = 'sql_handle'))"),
            /* collection_health_hourly gained latest_run_note (#4812) → stale iff the view EXISTS but has no
               latest_run_note column. Nothing is built on it (no daily tier), so the CASCADE drops only the view.
               The ensure sweep recreates it WITH NO DATA and the eight-day refresh window re-materializes it from
               raw collection_log, which keeps the notes for its own (longer) retention. Until then the fleet reads
               answer from raw, exactly; WarmCollectionHealthHourlyAsync closes that window with one refresh. */
            (View: CollectionHealthHourlyView,
             StaleCheck: "SELECT (EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'collection_health_hourly') AND NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'collection_health_hourly' AND column_name = 'latest_run_note'))"),
            /* blocked_process_baseline gained the self-wait filter (#6690) -> stale iff the aggregate EXISTS but its
               definition does not mention blocking_spid (the filter's column; the old text had no WHERE at all).
               Nothing is built on it, so the CASCADE drops only the view; the ensure sweep recreates it WITH NO DATA
               and the start path's coverage-gated BackfillBaselineAggregatesAsync (its materialization is empty, so
               its gate fires on this very start) re-materializes it from raw. NULL view_definition is not stale. */
            (View: BlockedProcessBaselineView,
             StaleCheck: "SELECT EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = 'blocked_process_baseline' AND position('blocking_spid' IN view_definition) = 0)"),
        };

        var dropped = 0;
        foreach (var (view, staleCheck) in reshapes)
        {
            var hold = AggregateJobHold.None;
            try
            {
                bool stale;
                using (var check = new NpgsqlCommand(staleCheck, connection) { CommandTimeout = SetupTimeoutSeconds })
                {
                    stale = await check.ExecuteScalarAsync(cancellationToken) is true;
                }

                if (!stale)
                {
                    continue;
                }

                /* #5551: stop the aggregate's jobs (and those of any aggregate built on it, which the CASCADE below
                   takes too), and wait out a refresh already running, BEFORE the drop. */
                hold = await QuiesceContinuousAggregateJobsAsync(connection, view, logger, quiesce, cancellationToken);
                if (hold.Skip)
                {
                    continue;
                }

                using (var drop = new NpgsqlCommand($"DROP MATERIALIZED VIEW IF EXISTS collect.{view} CASCADE", connection) { CommandTimeout = SetupTimeoutSeconds })
                {
                    await drop.ExecuteNonQueryAsync(cancellationToken);
                }

                hold = AggregateJobHold.None;
                dropped++;
                logger?.LogInformation(
                    "TimescaleDB: dropped stale continuous aggregate {View} (reshape) — recreated in the new shape this cycle.",
                    view);
            }
            catch (OperationCanceledException) when (hold.Unscheduled.Count > 0)
            {
                await ResumeContinuousAggregateJobsAsync(connection, hold.Unscheduled, view, logger);
                throw;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Reshape drop of {View} failed — it stays in the OLD shape until the next restart retries: {Message}",
                    view, ex.Message);

                /* #5551: a drop that lost to a running refresh (XX000) closes the connection (#5416), and this loop
                   had no reopen, so the NEXT view's stale check threw "Connection is not open" and logged a second,
                   misleading failure. Reopened here the way the retired-baseline sweep does, and the stopped jobs
                   start again so the aggregate that stays keeps refreshing. */
                if (!await ReopenAndResumeAfterFailedDropAsync(
                        connection, hold, view, logger,
                        "The stale-aggregate reshape's connection broke and could not be reopened, so the rest of the reshape is skipped until the next pass retries it: {Message}", cancellationToken))
                {
                    return dropped;
                }
            }
        }

        return dropped;
    }

    /// <summary>The view of every continuous aggregate <see cref="EnsureContinuousAggregatesAsync"/> builds, frozen rollups included, in its order.
    /// Read on demand: <see cref="OffGridAggregates"/> is declared further down the file than any static initializer that could hold this list.</summary>
    public static IReadOnlyList<string> DeclaredContinuousAggregateViews => HourlyAggregates.Select(a => a.View)
        .Concat(DailyAggregates.Select(a => a.View))
        .Concat(BaselineAggregates.Select(a => a.View))
        .Concat(OffGridAggregates.Select(a => a.View))
        .Concat(FrozenRollupAggregates.Select(a => a.View))
        .ToArray();

    /// <summary>
    /// Creates the continuous aggregates and attaches each one's refresh policy
    /// (<see cref="AddContinuousAggregatePolicySql"/>). The daily tier is hierarchical, so the ordered sweep creates the
    /// hourly aggregates first. The CREATE and the policy are separate commands per aggregate because a CAGG CREATE
    /// cannot run inside a transaction. Failure-isolated per aggregate: one failure warns and the composer keeps
    /// querying raw. Idempotent. Returns the number ready.
    ///
    /// <para>Must run after <see cref="ConvergeContinuousAggregateRefreshAsync"/> (#3012):
    /// <c>add_continuous_aggregate_policy</c> with <c>if_not_exists =&gt; true</c> returns -1 for an identical policy
    /// but raises <c>22023 refresh interval overlaps with an existing continuous aggregate policy</c> for one whose
    /// window differs, unlike <c>add_compression_policy</c> and <c>add_retention_policy</c>.</para>
    ///
    /// <para>Does not backfill history (#1759). The aggregates are born WITH NO DATA, and reads stay correct because
    /// <see cref="RetentionTierRouter"/> routes windows below a rollup's floor to raw. Materializing older history is an
    /// operator op (<c>--backfill-rollups</c>), which preflights the disk cost.</para>
    /// </summary>
    public static async Task<int> EnsureContinuousAggregatesAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        // Hourly CAGGs FIRST (the two delta tables + query_store_stats), THEN the daily tier — the daily CAGGs are
        // hierarchical (sourced from the hourly CAGGs), so the hourly ones must be created earlier in this ordered
        // sweep. Daily policies use the 1-day end-offset/schedule; the hourly ones take the helper's defaults.
        /* The hourly tier comes from HourlyAggregates rather than being restated here (#3012): the phase grid
           and its collision guard derive from that same list, and a second copy could drift from it. The
           corrected Query Store rollups' ordering requirement lives with the list — L1 is raw-sourced and must
           precede the corrected view, which is hierarchical from it. (The corrected DAILY is L1's SIBLING, not
           the hourly's child: an identity-width hierarchical CAGG is a leaf — see
           CreateQueryStoreStatsCorrectedDailySql.) */
        /* The daily tier comes from DailyAggregates for the same reason (#3581): the aggregate-compression
           ensure decides each materialization's compress_after by tier, and it must read the same seven
           names this sweep creates rather than a second copy of them. The list carries its own ordering
           requirement — L2 before the day-grain daily it feeds — on its declaration. */
        /* Named so every branch below produces the exact same nominal type: a tuple literal cast per branch
           left two of the four Concat calls warning CS8620 (nullability mismatch) despite each branch's
           element being individually nullable-annotated correctly — a Roslyn tuple/LINQ inference rough edge,
           not a real mismatch. Routing every branch through one local function's declared return type removes
           the ambiguity instead of suppressing the warning. */
        static (string CreateSql, string View, Func<string>? Policy) Staged(string createSql, string view, Func<string>? policy)
            => (createSql, view, policy);

        var aggregates = HourlyAggregates
            .Select(a => Staged(a.CreateSql, a.View, () => AddHourlyRefreshPolicySql(a.View)))
            .Concat(DailyAggregates.Select(a => Staged(a.CreateSql, a.View, () => AddDailyRefreshPolicySql(a.View))))
        /* The seven baseline-tier aggregates (#1757; nine until #2007) ride the HOURLY tier: they are sourced from
           raw like the hourly tier, not hierarchically from another CAGG, so they carry no ordering
           requirement against the daily tier. Appended from the single BaselineAggregates list so this sweep
           and the retention list cannot drift apart. HourlyRefreshPhaseOrder appends them from the same list,
           so every view here has a slot on the phase grid. */
        .Concat(BaselineAggregates.Select(a => Staged(a.CreateSql, a.View, () => AddHourlyRefreshPolicySql(a.View))))
        /* #3893: the off-grid aggregates, LAST, each with its own policy builder rather than a tier flag, because
           they take neither tier's policy (no derived grid minute, no daily window). Most are raw-sourced; the two
           hourly sample-count children (#9960) are hierarchical from interval hourlies created above, which LAST
           satisfies. See OffGridAggregates. */
        .Concat(OffGridAggregates.Select(a => Staged(a.CreateSql, a.View, a.PolicySql)))
        /* #3653 LC: the six FROZEN legacy rollups, LAST like the off-grid ones — raw- or hourly-sourced, so no
           ordering requirement against anything above. A NULL policy rather than a builder: the loop below
           reads that as "create it if missing and detach whatever refresh policy it has", never as "attach
           one". See FrozenRollupAggregates. */
        .Concat(FrozenRollupAggregates.Select(a => Staged(a.CreateSql, a.View, null)))
        .ToArray();

        /* A store that ran WITHOUT TimescaleDB and has now gained it is carrying the plain fallback views
           under the exact names the baseline aggregates need (#1757). CREATE MATERIALIZED VIEW IF NOT EXISTS
           would quietly do nothing against them, leaving the store permanently on raw scans, so the stale
           fallback is dropped first. Guarded to never touch a real continuous aggregate, and isolated per
           view — this is a transition path, and failing it must not stop the sweep. */
        foreach (var view in BaselineAggregates.Select(a => a.View).Append(WaitStatsDailyView).Append(WaitStatsHourlyView).Append(JobHistoryOldestDailyView)
            .Append(CpuHourlyRollup.SqlServerView).Append(CpuHourlyRollup.PostgresView))
        {
            try
            {
                using var drop = new NpgsqlCommand(DropBaselineFallbackViewSql(view), connection) { CommandTimeout = SetupTimeoutSeconds };
                await drop.ExecuteNonQueryAsync(cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Could not drop the plain-PostgreSQL fallback view {View} — its continuous aggregate cannot be created while it stands: {Message}",
                    view, ex.Message);
            }
        }

        var ready = 0;
        foreach (var (createSql, view, policyFor) in aggregates)
        {
            bool? createsBlockedBaseline = null;
            bool? createsRefillTarget = null;
            var connectionLost = false;
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    /* #6705: was the blocking baseline absent before this CREATE? The plain fallback view was dropped above, so
                       a relation that exists here is a real aggregate. Read before the CREATE, as IF NOT EXISTS says nothing. */
                    if (createsBlockedBaseline is null)
                    {
                        /* Assigned after the read, so a read that throws leaves it null for the second try to read again. */
                        var absent = false;
                        if (view == BlockedProcessBaselineView)
                        {
                            using var exists = new NpgsqlCommand(BaselineRelationExistsSql(view), connection) { CommandTimeout = SetupTimeoutSeconds };
                            absent = await exists.ExecuteScalarAsync(cancellationToken) is false;
                        }

                        createsBlockedBaseline = absent;
                    }

                    /* #10320: is a backfill target absent before this CREATE? The sweep then builds it WITH NO DATA, and a raw table that
                       still holds rows gets a refill marker the housekeeping pass works off (RefillRebuiltRollupsAsync). */
                    var refillTarget = RebuiltRollupRefillTargetFor(view);
                    /* #11885: both answers are read once and kept across the second try below. The first try may have created the view
                       before it failed, so a second read would say "already there" and drop the marker and the floor. */
                    if (createsRefillTarget is null)
                    {
                        var absent = false;
                        if (refillTarget is not null)
                        {
                            using var exists = new NpgsqlCommand(BaselineRelationExistsSql(view), connection) { CommandTimeout = SetupTimeoutSeconds };
                            absent = await exists.ExecuteScalarAsync(cancellationToken) is false;
                        }

                        createsRefillTarget = absent;
                    }

                    using (var create = new NpgsqlCommand(createSql, connection) { CommandTimeout = SetupTimeoutSeconds })
                    {
                        await create.ExecuteNonQueryAsync(cancellationToken);
                    }

                    /* Isolated from the policy attach below: a failed marker write leaves the refill to --backfill-rollups, never the rollup without its policy. */
                    try
                    {
                        /* #10335: a legacy Query Store hourly this store froze (#10227) is not refreshed, so it gets no marker. Read after the
                           CREATE: the recreated view has no policy, so a store whose copy is whole reads Frozen. */
                        if (createsRefillTarget == true && await RawHoldsRowsAsync(connection, refillTarget!.RawTable, cancellationToken)
                            && !(IsLegacyQueryStoreHourly(view)
                                && await ReadLegacyQueryStoreHourlyFreezeAsync(connection, DateTime.UtcNow, cancellationToken) == LegacyQueryStoreFreeze.Frozen))
                        {
                            await MarkRebuiltRollupAsync(connection, view, cancellationToken);
                            logger?.LogInformation(
                                "TimescaleDB: {View} was built WITH NO DATA while {RawTable} holds rows; the housekeeping pass refills it from its source.",
                                view, refillTarget.RawTable);
                        }

                        /* The marker is written once: a second try after a later step failed must not write it again. */
                        createsRefillTarget = false;
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        logger?.LogWarning(
                            "Could not write the refill marker for {View}; its older days wait for --backfill-rollups: {Message}",
                            view, ex.Message);

                        /* #11885: the same failure can have closed the connection, and the steps below still have to attach the policy. */
                        await ReopenBrokenConnectionAsync(connection, logger, cancellationToken, AggregateSweepReopenFailedTemplate);
                    }

                    /* #6705: the floor is written on the pass that CREATES the baseline, before its refresh policy can materialize
                       anything. Written only at backfill time, a service that stopped between this CREATE and the backfill left the
                       policy to materialize the last day first, so the backfill saw a non-empty materialization and recorded
                       nothing. A fresh store (raw empty) records nothing: its aggregate will hold everything raw ever gets. */
                    if (createsBlockedBaseline == true && await RawHoldsRowsAsync(connection, SourceTableFor(view), cancellationToken))
                    {
                        await TryRecordBlockedBaselineSupplyFloorAsync(connection, logger, cancellationToken);
                    }

                    createsBlockedBaseline = false;

                    /* #3893: an off-grid aggregate's materialization width is set HERE, after its CREATE and BEFORE
                       its policy exists, because nothing later would be early enough. #3620's width ensure runs in
                       the aggregate-compression step, a later convergence stage, and walks the compression targets
                       only; the policy's first run is the seven-day backfill and creates the materialization's first
                       chunks at whatever width the hypertable has at that moment. Catalog-gated, so a settled start
                       calls nothing. See SetOffGridMaterializationChunkIntervalSql. */
                    await EnsureOffGridMaterializationChunkIntervalAsync(connection, view, cancellationToken);

                    /* #4503: a fresh migrate gets the SAME kept-index shape an upgraded store reaches through
                       V152's DO block — the CREATE INDEX statements ride right after this view's own CREATE,
                       idempotent by a catalog read rather than IF NOT EXISTS (an unnamed CREATE INDEX has no
                       name to guard with one), so every start after the first is a read with no write. */
                    if (QueryStoreRollupKeptIndexesSql.TryGetValue(view, out var keptIndexesSql))
                    {
                        /* #9343: these blocks open with SET LOCAL lock_timeout (shared with V246, V284, V291 and V292, which run them
                           inside their own migration transaction). On this plain connection that statement is outside any transaction,
                           PostgreSQL warns "SET LOCAL can only be used in transaction blocks" for it: a fresh-store setup on PostgreSQL 17.12 raised it
                           three times, once per block. Measured on 17.12 and 18.7: the lock timeout still held for the later statements of the SAME command,
                           so a build did give up at the set value, but the setting is gone for the next command. The transaction gives the blocks the scope
                           they were written for and ends the warning. */
                        await ExecuteInTransactionAsync(connection, keptIndexesSql, cancellationToken);
                    }

                    /* #9149: the plan cache hourly rollups' covering hash indexes, a catalog read when they are there. */
                    if (QueryStatsHourlyCoveringIndexSql.TryGetValue(view, out var coveringIndexSql))
                    {
                        using var coveringIndex = new NpgsqlCommand(coveringIndexSql, connection) { CommandTimeout = SetupTimeoutSeconds };
                        await coveringIndex.ExecuteNonQueryAsync(cancellationToken);
                    }

                    if (policyFor is null)
                    {
                        /* #3653 LC: FrozenRollupAggregates carries no policy builder for this view. Detach
                           whatever refresh policy an existing store still has on it from before the freeze —
                           if_exists, so a store that never had one, or has already lost it, changes nothing — and
                           never attach one. */
                        using var removePolicy = new NpgsqlCommand(RemoveFrozenRollupRefreshPolicySql(view), connection) { CommandTimeout = SetupTimeoutSeconds };
                        await removePolicy.ExecuteNonQueryAsync(cancellationToken);
                    }
                    else if (IsLegacyQueryStoreHourly(view)
                        && !AttachesLegacyQueryStoreHourlyPolicy(await FreezeLegacyQueryStoreHourlyAsync(connection, logger, DateTime.UtcNow, cancellationToken)))
                    {
                        /* #10227: this store is at the legacy Query Store hourly's freeze point, and the call above detached its
                           refresh policy, or the call could not read the store and left the policy as it is. Nothing attaches one
                           either way. A store that has not reached the freeze point falls through to the policy below, unchanged. */
                    }
                    else
                    {
                        /* Built HERE, not in the array above, so RefreshPhaseMinutesFor's throw for an hourly view
                           missing from HourlyRefreshPhaseOrder costs that one aggregate and names it in the warning
                           below, instead of taking the whole sweep down before the first CREATE runs. */
                        var policySql = policyFor();
                        using var policy = new NpgsqlCommand(policySql, connection) { CommandTimeout = SetupTimeoutSeconds };
                        await policy.ExecuteNonQueryAsync(cancellationToken);
                    }

                    ready++;
                    if (attempt > 1)
                    {
                        logger?.LogInformation(
                            "TimescaleDB: {View} setup failed on the first try and worked on the second (#11885).",
                            view);
                    }

                    break;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    /* #11885: a statement that fails with SQLSTATE class XX or 53 makes Npgsql close the connection, and every later view
                       then failed with "Connection is not open" until the next service start. The connection is reopened before anything
                       else runs, and a class XX error (an internal TimescaleDB error such as the invalidation watermark one) gets one more
                       try on the open connection: every step above is idempotent, and the two "creates" answers are kept from the first try. */
                    var reopened = await ReopenBrokenConnectionAsync(
                        connection, logger, cancellationToken, AggregateSweepReopenFailedTemplate);
                    if (reopened && attempt == 1 && ex is PostgresException { SqlState: { } sqlState } && sqlState.StartsWith("XX", StringComparison.Ordinal))
                    {
                        continue;
                    }

                    connectionLost = !reopened;

                    /* A frozen rollup (policyFor is null) has no raw-scan fallback to name: on an existing store its
                       CREATE is a no-op and the throw is the policy detach, so the view keeps serving composer
                       queries on its pre-freeze refresh schedule until a later start's retry detaches it. The same
                       catch also sees a failed CREATE (a fresh store) or width step, so the line names both steps
                       rather than claiming the view exists. */
                    if (IsFrozenRollupAggregate(view))
                    {
                        logger?.LogWarning(
                            "Could not create frozen rollup {View} or detach its refresh policy; a later start retries it, and until then it keeps any refresh policy it had: {Message}",
                            view, ex.Message);
                    }
                    else
                    {
                        logger?.LogWarning(
                            "Continuous aggregate {View} setup failed — composer queries fall back to raw scans: {Message}",
                            view, ex.Message);
                    }

                    break;
                }
            }
            if (connectionLost)
            {
                break;
            }
        }

        /* The names are DERIVED from the array above, never restated (#1746). The previous line spelled out
           "3 hourly ... 3 daily" by hand, so when #1664 added the db-grain pair the counts said 8 and the
           text still said 6 — and an operator mid-upgrade spent real time reconciling the two before
           concluding it was not a bug. A summary that quotes its own source cannot drift from it. */
        logger?.LogInformation(
            "TimescaleDB: {Ready}/{Total} continuous aggregate(s) ready ({Views})",
            ready, aggregates.Length, string.Join(", ", aggregates.Select(a => a.View)));
        return ready;
    }

    /// <summary>
    /// Every continuous-aggregate refresh job in <c>collect</c>: the window it re-materializes, whether it is on a
    /// fixed schedule, and which minute of the hour it starts on (#3012).
    ///
    /// <para>Keyed on the view, and the join matches either identity. <c>timescaledb_information.jobs</c> resolves a
    /// continuous-aggregate job back to its user view (<c>collect</c> / <c>&lt;view&gt;</c>), so a join on
    /// <c>materialization_hypertable_schema/name</c> finds nothing. A user view lives in <c>collect</c> and a
    /// materialization hypertable in <c>_timescaledb_internal</c>, so at most one row matches per job.</para>
    ///
    /// <para>Offsets come back as seconds so a C# comparison cannot be fooled by <c>1 day</c> / <c>24:00:00</c>. The
    /// phase is converted to UTC because a bare <c>EXTRACT(MINUTE FROM initial_start)</c> reads the session time zone.
    /// A NULL <c>start_offset</c> yields NULL and is treated as stale.</para>
    /// </summary>
    public const string ContinuousAggregateRefreshStateSql = @"
SELECT
    j.job_id,
    ca.view_name,
    EXTRACT(EPOCH FROM (j.config->>'start_offset')::interval)::bigint AS start_offset_seconds,
    j.fixed_schedule,
    CASE
        WHEN j.initial_start IS NULL THEN NULL
        ELSE EXTRACT(MINUTE FROM j.initial_start AT TIME ZONE 'UTC')::int
    END AS phase_minutes,
    EXTRACT(EPOCH FROM (j.config->>'end_offset')::interval)::bigint AS end_offset_seconds
FROM timescaledb_information.jobs AS j
JOIN timescaledb_information.continuous_aggregates AS ca
  ON  (ca.view_schema = j.hypertable_schema AND ca.view_name = j.hypertable_name)
  OR  (ca.materialization_hypertable_schema = j.hypertable_schema AND ca.materialization_hypertable_name = j.hypertable_name)
WHERE j.proc_name = 'policy_refresh_continuous_aggregate'
AND   ca.view_schema = 'collect'";

    /// <summary>
    /// Moves one existing hourly refresh policy onto the shipped window and phase. <c>$1</c> the job id
    /// (<c>::integer</c>, because <c>alter_job</c> takes <c>job_id INTEGER</c> and PostgreSQL does not down-cast bigint
    /// during function resolution, #1586), <c>$2</c> the <c>start_offset</c> text, <c>$3</c> the minute of the hour,
    /// <c>$4</c> the <c>end_offset</c> text (#11477) or NULL to leave the job's own <c>end_offset</c>.
    ///
    /// <para><see cref="EnsureContinuousAggregatesAsync"/> must run after this, because
    /// <c>add_continuous_aggregate_policy</c> raises <c>22023</c> against a policy whose window differs.</para>
    ///
    /// <para><c>config</c> is updated with <c>jsonb_set</c> against the job's own config so other keys
    /// (<c>mat_hypertable_id</c>, and <c>end_offset</c> when <c>$4</c> is NULL) survive. <c>scheduled</c> is not named,
    /// because an un-named <c>alter_job</c> parameter leaves it unchanged, so this cannot arm a paused job.</para>
    /// </summary>
    public const string SetContinuousAggregateRefreshSql = @"
SELECT alter_job(
    j.job_id,
    config => jsonb_set(jsonb_set(j.config, '{start_offset}', to_jsonb($2::text)), '{end_offset}', COALESCE(to_jsonb($4::text), j.config->'end_offset')),
    fixed_schedule => true,
    initial_start => date_trunc('hour', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' + INTERVAL '1 hour' + ($3::int * INTERVAL '1 minute'))
FROM timescaledb_information.jobs AS j
WHERE j.job_id = $1::integer";

    /// <summary>
    /// Converges existing hourly continuous-aggregate refresh policies onto the narrowed
    /// <see cref="HourlyRefreshStartOffset"/> window and the <see cref="RefreshPhaseMinutesFor"/> phase grid (#3012).
    ///
    /// <para>Code deliberately wins over a hand-applied value: a policy is re-phased when its job is off a fixed
    /// schedule or off this grid, because without a fixed schedule the next start comes off the previous finish and a
    /// hand-applied stagger decays back into coincidence within hours.</para>
    ///
    /// <para>Daily refresh policies are skipped by membership: a view not on <see cref="HourlyRefreshPhaseOrder"/> is
    /// left untouched, so the daily tier keeps <see cref="DailyRefreshStartOffset"/> and its finish-to-start
    /// scheduling.</para>
    ///
    /// <para>The io hourly (#11477): <see cref="QueryStatsIoHourlyView"/> and its sample-count child
    /// (<see cref="IoHourlySampleCounts.QueryStatsView"/>, off the grid) are also stale when their <c>end_offset</c> is
    /// not <see cref="QueryStatsIoHourlyEndOffset"/>, and are rewritten with their minute in one <c>alter_job</c>. No
    /// other view's <c>end_offset</c> is compared or written.</para>
    ///
    /// <para>Failure-isolated per job (#1775): an <c>alter_job</c> that fails, usually because a least-privilege
    /// bring-your-own store's login does not own the job, leaves that policy on its old window. Returns how many it
    /// moved.</para>
    /// </summary>
    public static async Task<int> ConvergeContinuousAggregateRefreshAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var hourly = new HashSet<string>(HourlyRefreshPhaseOrder, StringComparer.Ordinal);
        var desiredSeconds = (long)HourlyRefreshStartSpan.TotalSeconds;

        var stale = new List<(int JobId, string View, long? WasSeconds, bool WasFixed, int? WasPhase, long? WasEndSeconds)>();
        try
        {
            using var probe = new NpgsqlCommand(ContinuousAggregateRefreshStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var view = reader.GetString(1);
                if (!hourly.Contains(view) && !HasOwnRefreshEndOffset(view))
                {
                    continue;
                }

                var seconds = reader.IsDBNull(2) ? (long?)null : reader.GetInt64(2);
                var fixedSchedule = !reader.IsDBNull(3) && reader.GetBoolean(3);
                var phase = reader.IsDBNull(4) ? (int?)null : reader.GetInt32(4);
                var endSeconds = reader.IsDBNull(5) ? (long?)null : reader.GetInt64(5);

                /* A view with its own end offset (#11477) is also stale on that offset; every other view's end offset is not read. */
                var endOffsetCurrent = !HasOwnRefreshEndOffset(view) || endSeconds == (long)HourlyRefreshEndSpanFor(view).TotalSeconds;

                if (seconds == desiredSeconds && fixedSchedule && phase == RefreshPhaseMinuteOf(view) && endOffsetCurrent)
                {
                    continue;
                }

                stale.Add((Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture), view, seconds, fixedSchedule, phase, endSeconds));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A plain-PostgreSQL store (the views do not exist) or a TimescaleDB too old to expose
               initial_start. The caller already gates on the extension; nothing to converge either way. */
            logger?.LogDebug("Continuous-aggregate refresh converge: could not read policy jobs: {Message}", ex.Message);
            return 0;
        }

        var converged = 0;
        foreach (var (jobId, view, wasSeconds, wasFixed, wasPhase, wasEndSeconds) in stale)
        {
            var phase = RefreshPhaseMinuteOf(view);
            try
            {
                using var alter = new NpgsqlCommand(SetContinuousAggregateRefreshSql, connection) { CommandTimeout = SetupTimeoutSeconds };
                alter.Parameters.AddWithValue(jobId);
                alter.Parameters.AddWithValue(HourlyRefreshStartOffset);
                alter.Parameters.AddWithValue(phase);
                alter.Parameters.AddWithValue(HasOwnRefreshEndOffset(view) ? (object)HourlyRefreshEndOffsetFor(view) : DBNull.Value);
                await alter.ExecuteNonQueryAsync(cancellationToken);
                converged++;

                logger?.LogInformation(
                    "TimescaleDB: moved {View}'s refresh policy to a {Now} window on a fixed :{Phase} schedule (was {WasSeconds}s of window, fixed_schedule={WasFixed}, phase {WasPhase}, end offset {WasEndSeconds}s) — a refresh window wider than its own cadence is what turns a shared lock into a convoy (#3012).",
                    view, HourlyRefreshStartOffset, phase.ToString("00", CultureInfo.InvariantCulture), wasSeconds, wasFixed, wasPhase, wasEndSeconds);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Could not move {View}'s refresh policy (job {JobId}) to a {Interval} window on a fixed :{Phase} schedule — it keeps re-materializing its old window every run (often a permission issue: the store login must own the job): {Message}",
                    view, jobId, HourlyRefreshStartOffset, phase.ToString("00", CultureInfo.InvariantCulture), ex.Message);
            }
        }

        if (converged > 0)
        {
            logger?.LogInformation(
                "TimescaleDB: {Converged}/{Total} hourly refresh policies moved onto the {Interval} window and their own minute on the phase grid ({Minutes} distinct minutes, #3012/#3174).",
                converged, stale.Count, HourlyRefreshStartOffset, HourlyRefreshPhaseOrder.Count);
        }

        return converged;
    }

    /// <summary>
    /// What every continuous-aggregate refresh policy on this store currently batches at: the read half of
    /// <see cref="ConvergeContinuousAggregateBatchingAsync"/> (#3745).
    ///
    /// <para>A separate statement from <see cref="ContinuousAggregateRefreshStateSql"/> because the two converges touch
    /// different policies: this one reaches only the daily tier. The join matches both identities for the reason on
    /// that statement.</para>
    ///
    /// <para>The value is read from the job's <c>config</c> JSONB (<c>"buckets_per_batch": 1</c> on 2.28.1). A policy
    /// without the key yields NULL, treated as needing converge, because absent means TimescaleDB's default of ten
    /// buckets a batch, the single transaction behind #3745.</para>
    /// </summary>
    public const string ContinuousAggregateBatchingStateSql = @"
SELECT
    j.job_id,
    ca.view_name,
    (j.config->>'buckets_per_batch')::int AS buckets_per_batch
FROM timescaledb_information.jobs AS j
JOIN timescaledb_information.continuous_aggregates AS ca
  ON  (ca.view_schema = j.hypertable_schema AND ca.view_name = j.hypertable_name)
  OR  (ca.materialization_hypertable_schema = j.hypertable_schema AND ca.materialization_hypertable_name = j.hypertable_name)
WHERE j.proc_name = 'policy_refresh_continuous_aggregate'
AND   ca.view_schema = 'collect'";

    /// <summary>
    /// Sets <c>buckets_per_batch</c> on one existing refresh policy and touches nothing else. <c>$1</c> the job id
    /// (<c>::integer</c>, the #1586 trap), <c>$2</c> the bucket count.
    ///
    /// <para>Narrower than <see cref="SetContinuousAggregateRefreshSql"/>: naming <c>initial_start</c> would put the
    /// daily jobs on a fixed schedule, but the daily tier keeps finish-to-start. Only the one key is written with
    /// <c>jsonb_set</c> so the other config keys survive, and an un-named <c>alter_job</c> parameter is left unchanged,
    /// so a paused job stays paused.</para>
    /// </summary>
    public const string SetContinuousAggregateBatchingSql = "SELECT alter_job(j.job_id, config => jsonb_set(j.config, '{buckets_per_batch}', to_jsonb($2::int))) FROM timescaledb_information.jobs AS j WHERE j.job_id = $1::integer";

    /// <summary>
    /// Converges the daily refresh policies of an existing store onto <see cref="DailyRefreshBucketsPerBatch"/> (#3745),
    /// without moving a schedule. <c>add_continuous_aggregate_policy(... if_not_exists => true)</c> returns -1 for an
    /// existing policy whose window matches and does not reconcile the rest of the config, so the batching argument on
    /// the create statement reaches new stores only (the gap of #3012's window converge).
    ///
    /// <para>Daily only, by membership in <see cref="DailyAggregates"/>, since an hourly policy already refreshes one
    /// bucket per run.</para>
    ///
    /// <para>Selects only rows that differ (NULL counts as different), so a converged store issues no
    /// <c>alter_job</c>. Failure-isolated per job (#1775): a failing <c>alter_job</c> leaves that policy unsliced, and a
    /// failing read on a plain-PostgreSQL store is a debug line and a zero. Returns how many it set.</para>
    /// </summary>
    public static async Task<int> ConvergeContinuousAggregateBatchingAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var daily = new HashSet<string>(DailyAggregates.Select(a => a.View), StringComparer.Ordinal);

        var stale = new List<(int JobId, string View, int? Was)>();
        var already = 0;
        try
        {
            using var probe = new NpgsqlCommand(ContinuousAggregateBatchingStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var view = reader.GetString(1);
                if (!daily.Contains(view))
                {
                    continue;
                }

                var buckets = reader.IsDBNull(2) ? (int?)null : reader.GetInt32(2);
                if (buckets == DailyRefreshBucketsPerBatch)
                {
                    already++;
                    continue;
                }

                stale.Add((Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture), view, buckets));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A plain-PostgreSQL store (no such catalog) or a TimescaleDB too old to accept the key. The caller
               already gates on the extension; nothing to converge either way. */
            logger?.LogDebug("Continuous-aggregate batching converge: could not read policy jobs: {Message}", ex.Message);
            return 0;
        }

        var converged = 0;
        foreach (var (jobId, view, was) in stale)
        {
            try
            {
                using var alter = new NpgsqlCommand(SetContinuousAggregateBatchingSql, connection) { CommandTimeout = SetupTimeoutSeconds };
                alter.Parameters.AddWithValue(jobId);
                alter.Parameters.AddWithValue(DailyRefreshBucketsPerBatch);
                await alter.ExecuteNonQueryAsync(cancellationToken);
                converged++;

                logger?.LogDebug(
                    "TimescaleDB: {View}'s daily refresh policy (job {JobId}) now refreshes {Buckets} bucket(s) per batch (was {Was}) — each batch is its own transaction, so a {Window} window is that many commits instead of one (#3745).",
                    view, jobId, DailyRefreshBucketsPerBatch, was, DailyRefreshStartOffset);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Could not set {View}'s daily refresh policy (job {JobId}) to {Buckets} bucket(s) per batch — it keeps re-materializing its whole {Window} window in ONE transaction, which is the WAL burst reads stall behind (often a permission issue: the store login must own the job): {Message}",
                    view, jobId, DailyRefreshBucketsPerBatch, DailyRefreshStartOffset, ex.Message);
            }
        }

        if (converged > 0)
        {
            logger?.LogInformation(
                "Continuous-aggregate batching: {Converged} daily policies set to {Buckets} bucket(s) per batch, {Already} already converged",
                converged, DailyRefreshBucketsPerBatch, already);
        }

        return converged;
    }

    /// <summary>
    /// Sets <c>start_offset</c> on ONE existing refresh policy and touches nothing else (#6070). <c>$1</c> the job id
    /// (<c>::integer</c>, the #1586 trap), <c>$2</c> the interval text. Like
    /// <see cref="SetContinuousAggregateBatchingSql"/> it writes only the one key inside <c>config</c>, and names no
    /// <c>initial_start</c>, <c>fixed_schedule</c> or <c>scheduled</c>, so the daily tier keeps finish-to-start and a
    /// paused job stays paused.
    /// </summary>
    public const string SetDailyRefreshWindowSql = "SELECT alter_job(j.job_id, config => jsonb_set(j.config, '{start_offset}', to_jsonb($2::text))) FROM timescaledb_information.jobs AS j WHERE j.job_id = $1::integer";

    /// <summary>
    /// Converges the refresh window of every daily onto <see cref="DailyRefreshStartOffsetFor"/> (#6070, #8302):
    /// <see cref="DailyRefreshStartOffset"/> for an hourly-parented daily, <see cref="DailyChildRefreshStartOffset"/>
    /// for a daily whose parent is a daily (<see cref="IsDailyParentedDaily"/>). It runs BEFORE the aggregate ensure,
    /// like <see cref="ConvergeContinuousAggregateRefreshAsync"/>, because
    /// <c>add_continuous_aggregate_policy(... if_not_exists)</c> does not reconcile an existing policy and raises 22023
    /// against a different window.
    ///
    /// <para>One catalog read per pass (<see cref="ContinuousAggregateRefreshStateSql"/>), and a converged store issues
    /// no <c>alter_job</c>. Failure-isolated per job: one that fails logs a warning and leaves the rest. Never arms,
    /// pauses or re-schedules a job (<see cref="SetDailyRefreshWindowSql"/>). Returns how many it changed.</para>
    /// </summary>
    public static async Task<int> ConvergeDailyChildRefreshWindowAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var stale = new List<(int JobId, string View, long? WasSeconds)>();
        try
        {
            using var probe = new NpgsqlCommand(ContinuousAggregateRefreshStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var view = reader.GetString(1);
                if (!DailyAggregates.Any(a => string.Equals(a.View, view, StringComparison.Ordinal)))
                {
                    continue;
                }

                var seconds = reader.IsDBNull(2) ? (long?)null : reader.GetInt64(2);
                if (seconds == (long)DailyRefreshStartSpanFor(view).TotalSeconds)
                {
                    continue;
                }

                stale.Add((Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture), view, seconds));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Daily child refresh-window converge: could not read policy jobs: {Message}", ex.Message);
            return 0;
        }

        var converged = 0;
        foreach (var (jobId, view, wasSeconds) in stale)
        {
            try
            {
                using var alter = new NpgsqlCommand(SetDailyRefreshWindowSql, connection) { CommandTimeout = SetupTimeoutSeconds };
                alter.Parameters.AddWithValue(jobId);
                alter.Parameters.AddWithValue(DailyRefreshStartOffsetFor(view));
                await alter.ExecuteNonQueryAsync(cancellationToken);
                converged++;

                logger?.LogInformation(
                    "TimescaleDB: {View}'s daily refresh policy (job {JobId}) now refreshes a {Window} window (was {WasSeconds}s) - every day is inside the window on two consecutive daily runs, so a run the store misses loses no day, and a daily-parented daily keeps one bucket more for the day its parent writes after it (#6070, #8302).",
                    view, jobId, DailyRefreshStartOffsetFor(view), wasSeconds);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Could not widen {View}'s daily refresh policy (job {JobId}) to a {Window} window - it keeps a window in which a missed daily run loses a day for good (often a permission issue: the store login must own the job): {Message}",
                    view, jobId, DailyRefreshStartOffsetFor(view), ex.Message);
            }
        }

        return converged;
    }

    /// <summary>
    /// The <c>retry_period</c> every scheduled job this product creates carries (#8302): the refresh policies and the
    /// compression policies on the raw tables, <c>collection_log</c> and the aggregates.
    ///
    /// <para>It must stay well under an hour. After a crashed run the scheduler recomputes the start in memory as
    /// <c>max(5 minutes, retry_period × consecutive_crashes)</c> from its last job-list reload, and it reloads on every
    /// <c>alter_job</c>, <c>add_job</c> or <c>delete_job</c> on the store. <see cref="SetRawLastPurgeOutcomeSql"/> is an
    /// <c>alter_job</c> once an hour, so a retry period at or over the hour is never reached, and a daily refresh policy
    /// (default retry period a day) never runs again until a person starts it. 15 minutes stays above the scheduler's
    /// five-minute floor and lets three crashes fit inside the hour.</para>
    ///
    /// <para>So nothing may call <c>alter_job</c>, <c>add_job</c> or <c>delete_job</c> more often than every
    /// <see cref="PolicyJobListReloadFloorSpan"/>. Every converge in this file alters only a job whose stored value
    /// differs, and the hourly purge record is the one frequent caller.</para>
    /// </summary>
    public const string PolicyJobRetryPeriod = "15 minutes";

    /// <summary>
    /// Every scheduled policy job this product creates whose <c>retry_period</c> is not <see cref="PolicyJobRetryPeriod"/>:
    /// the <c>collect</c> refresh policies and the compression policies (unscoped like <see cref="StuckPolicyJobsSql"/>'s
    /// compression arm). Retention policies are left out because this product never schedules them (#4299).
    /// </summary>
    public static string PolicyJobRetryStateSql =>
        $@"SELECT j.job_id, j.proc_name, j.hypertable_name, EXTRACT(EPOCH FROM j.retry_period)::bigint AS retry_seconds
FROM timescaledb_information.jobs AS j
WHERE (j.proc_name LIKE '%compression%'
   OR  j.proc_name LIKE '%columnstore%'
   OR (j.hypertable_schema = 'collect' AND j.proc_name = 'policy_refresh_continuous_aggregate'))
AND   j.retry_period IS DISTINCT FROM INTERVAL '{PolicyJobRetryPeriod}'";

    /// <summary>Sets ONE job's <c>retry_period</c> and nothing else: <c>$1</c> the job id (<c>::integer</c>, the #1586
    /// trap). No <c>scheduled</c>, <c>config</c> or schedule argument is named, so this neither arms a paused job nor
    /// moves a window or a phase.</summary>
    public static string SetPolicyJobRetryPeriodSql =>
        $"SELECT alter_job($1::integer, retry_period => INTERVAL '{PolicyJobRetryPeriod}')";

    /// <summary>
    /// Puts every scheduled job this product creates on <see cref="PolicyJobRetryPeriod"/> (#8302). Runs after the
    /// policies exist, on the start path and the hourly store-maintenance tick. Differ-only
    /// (<see cref="PolicyJobRetryStateSql"/>), which keeps it inside the <see cref="PolicyJobListReloadFloorSpan"/>
    /// constraint. Failure-isolated per job (#1775). Returns how many it changed.
    /// </summary>
    public static async Task<int> ConvergePolicyJobRetryPeriodAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var stale = new List<(int JobId, string Proc, string? Relation, long? WasSeconds)>();
        try
        {
            using var probe = new NpgsqlCommand(PolicyJobRetryStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                stale.Add((
                    Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture),
                    reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? (long?)null : reader.GetInt64(3)));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Policy job retry-period converge: could not read the jobs: {Message}", ex.Message);
            return 0;
        }

        var converged = 0;
        foreach (var (jobId, proc, relation, wasSeconds) in stale)
        {
            try
            {
                using var alter = new NpgsqlCommand(SetPolicyJobRetryPeriodSql, connection) { CommandTimeout = SetupTimeoutSeconds };
                alter.Parameters.AddWithValue(jobId);
                await alter.ExecuteNonQueryAsync(cancellationToken);
                converged++;

                logger?.LogInformation(
                    "TimescaleDB: job {JobId} ({Proc}{Relation}) now retries a crashed run after {Retry} (was {WasSeconds}s) - a crashed job runs again within about that long of the scheduler's next job-list reload instead of being pushed out by every hourly pass (#8302).",
                    jobId, proc, string.IsNullOrEmpty(relation) ? "" : " on " + relation, PolicyJobRetryPeriod, wasSeconds);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Could not set job {JobId}'s ({Proc}{Relation}) retry_period to {Retry} - after a crash it keeps waiting its old retry period, which every hourly pass restarts (often a permission issue: the store login must own the job): {Message}",
                    jobId, proc, string.IsNullOrEmpty(relation) ? "" : " on " + relation, PolicyJobRetryPeriod, ex.Message);
            }
        }

        return converged;
    }

    /// <summary>The most chunks one pass of <see cref="EnsureRollupChunkVisibilityAsync"/> vacuums (#9274). A lagging chunk the cap leaves
    /// is found again by the next hourly pass.</summary>
    public const int RollupVacuumMaxChunksPerPass = 8;

    /// <summary>A chunk is vacuumed when fewer than this share of its pages are all-visible (#9274), as a percentage.</summary>
    public const int RollupVacuumAllVisibleFloorPercent = 90;

    /// <summary>Chunks smaller than this many pages are left to autovacuum (#9274): at 1 MB a heap fetch per row costs nothing worth a vacuum.</summary>
    public const int RollupVacuumMinPages = 128;

    /// <summary>The SQLSTATEs of the notices <c>VACUUM (SKIP_LOCKED)</c> raises that this step names in its Debug line (#9274): lock not available
    /// and relation gone. They only name a reason: whether a chunk counts is read from <c>relallvisible</c>, because the not-owner and not-a-table
    /// skips arrive as plain <c>01000</c> warnings that carry no code of their own.</summary>
    private const string VacuumLockedSqlState = "55P03";
    private const string VacuumGoneSqlState = "42P01";

    /// <summary>One chunk's visibility map counts, read from <c>pg_class</c> (#9274): <c>relallvisible</c> and <c>relpages</c>, which a VACUUM
    /// updates before it returns. No row when the chunk no longer exists.</summary>
    private const string RollupChunkVisibilityReadSql = "SELECT relallvisible, relpages FROM pg_class WHERE oid = to_regclass($1)";

    /// <summary>
    /// Uncompressed <c>collect</c> rollup chunks whose visibility map lags (#9274): under
    /// <see cref="RollupVacuumAllVisibleFloorPercent"/> percent of pages all-visible, at least
    /// <see cref="RollupVacuumMinPages"/> pages, and a last vacuum at least <see cref="RollupVacuumMinAge"/> old
    /// (<c>$2</c>). A chunk also needs either no insert since the last vacuum or a range that ends before its
    /// aggregate's refresh window starts (<c>range_end</c> older than <c>$1</c> minus the policy's <c>start_offset</c>),
    /// so no refresh can write it again. Compressed chunks are never listed, nor chunks the login cannot vacuum (VACUUM
    /// skips them with a warning and success). Worst lag first, at most <see cref="RollupVacuumMaxChunksPerPass"/>.
    /// </summary>
    public static string RollupChunkVisibilityLagSql =>
        $@"SELECT format('%I.%I', ch.chunk_schema, ch.chunk_name) AS chunk, c.relpages, c.relallvisible
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.chunks AS ch
  ON ch.hypertable_schema = ca.materialization_hypertable_schema AND ch.hypertable_name = ca.materialization_hypertable_name
JOIN pg_class AS c ON c.relname = ch.chunk_name AND c.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = ch.chunk_schema)
JOIN pg_stat_all_tables AS st ON st.relid = c.oid
LEFT JOIN LATERAL (
    SELECT (j.config->>'start_offset')::interval AS start_offset
    FROM timescaledb_information.jobs AS j
    WHERE j.proc_name = 'policy_refresh_continuous_aggregate'
    AND   ((j.hypertable_schema = ca.view_schema AND j.hypertable_name = ca.view_name)
           OR (j.hypertable_schema = ca.materialization_hypertable_schema AND j.hypertable_name = ca.materialization_hypertable_name))
    ORDER BY j.job_id
    LIMIT 1) AS rp ON true
WHERE ca.view_schema = 'collect'
AND   NOT ch.is_compressed
AND   pg_has_role(c.relowner, 'USAGE')
AND   c.relpages >= {RollupVacuumMinPages}
AND   c.relallvisible::bigint * 100 < c.relpages::bigint * {RollupVacuumAllVisibleFloorPercent}
AND   (st.n_ins_since_vacuum = 0 OR ch.range_end < $1::timestamptz - rp.start_offset)
AND   coalesce(greatest(st.last_vacuum, st.last_autovacuum), '-infinity'::timestamptz) < $1::timestamptz - $2::interval
ORDER BY (c.relpages - c.relallvisible) DESC
LIMIT {RollupVacuumMaxChunksPerPass}";

    /// <summary>Sets the session's <c>vacuum_cost_delay</c> and <c>vacuum_cost_limit</c> to what autovacuum runs with (#9274): its own setting, or
    /// the plain one where its setting is -1.</summary>
    private const string RollupVacuumThrottleSql = @"
SELECT set_config('vacuum_cost_delay',
         (SELECT CASE WHEN a.setting::numeric = -1 THEN v.setting ELSE a.setting END
          FROM pg_settings AS a, pg_settings AS v
          WHERE a.name = 'autovacuum_vacuum_cost_delay' AND v.name = 'vacuum_cost_delay'), false),
       set_config('vacuum_cost_limit',
         (SELECT CASE WHEN a.setting::numeric = -1 THEN v.setting ELSE a.setting END
          FROM pg_settings AS a, pg_settings AS v
          WHERE a.name = 'autovacuum_vacuum_cost_limit' AND v.name = 'vacuum_cost_limit'), false)";

    /// <summary>
    /// Vacuums the chunks <see cref="RollupChunkVisibilityLagSql"/> lists (#9274), last in the hourly store-maintenance
    /// tick. A chunk written once by the refresh gets one autovacuum, which marks no page all-visible if an older
    /// transaction is still open, so index-only scans fetch from the heap until compression rewrites the chunk. A plain
    /// <c>VACUUM (SKIP_LOCKED)</c>, never FULL, blocks no reader or refresh. The session uses autovacuum's cost delay
    /// and limit for the loop and resets them in a <c>finally</c> so a pooled connection never keeps them. No vacuum
    /// starts once <see cref="RollupVacuumStepBudget"/> has passed (<paramref name="stepElapsed"/> is the clock, for a
    /// test). A chunk counts only when its <c>relallvisible</c> rose. A per-chunk failure is logged and the rest still
    /// run. Returns how many chunks it vacuumed.
    /// </summary>
    public static async Task<int> EnsureRollupChunkVisibilityAsync(
        NpgsqlConnection connection, ILogger? logger, TimeSpan? minVacuumAge = null, Func<TimeSpan>? stepElapsed = null,
        CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var stepClock = Stopwatch.StartNew();
        var elapsed = stepElapsed ?? (() => stepClock.Elapsed);
        var lagging = new List<(string Chunk, int Pages, int AllVisible)>();
        try
        {
            using var probe = new NpgsqlCommand(RollupChunkVisibilityLagSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            probe.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.TimestampTz, DateTime.UtcNow);
            probe.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Interval, minVacuumAge ?? RollupVacuumMinAge);
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                lagging.Add((reader.GetString(0), Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture), Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture)));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Rollup chunk visibility: could not read the chunks: {Message}", ex.Message);
            return 0;
        }

        if (lagging.Count == 0)
        {
            return 0;
        }

        var throttled = false;
        try
        {
            using var throttle = new NpgsqlCommand(RollupVacuumThrottleSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await throttle.ExecuteNonQueryAsync(cancellationToken);
            throttled = true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* An unpaced vacuum is the write burst this step must not cause on a large store: leave the chunks for the next pass. */
            logger?.LogDebug("Rollup chunk visibility: could not set autovacuum's cost limits ({Message}); the next hourly pass looks again.", ex.Message);
            return 0;
        }

        var vacuumed = 0;
        try
        {
            for (var i = 0; i < lagging.Count; i++)
            {
                var (chunk, pages, allVisible) = lagging[i];
                if (elapsed() >= RollupVacuumStepBudget)
                {
                    logger?.LogDebug(
                        "Rollup chunk visibility: {Left} lagging chunk(s) left for the next hourly pass after {Seconds:F0}s.", lagging.Count - i, RollupVacuumStepBudget.TotalSeconds);
                    break;
                }

                string? reason = null;
                void OnNotice(object? sender, NpgsqlNoticeEventArgs e)
                {
                    if (e.Notice.SqlState == VacuumLockedSqlState)
                    {
                        reason = "it was locked";
                    }
                    else if (e.Notice.SqlState == VacuumGoneSqlState)
                    {
                        reason = "it no longer exists";
                    }
                }

                try
                {
                    var before = await ReadRollupChunkVisibilityAsync(connection, chunk, cancellationToken);
                    if (before is null)
                    {
                        logger?.LogDebug("Rollup chunk visibility: {Chunk} no longer exists, so it was skipped.", chunk);
                        continue;
                    }

                    var clock = Stopwatch.StartNew();
                    connection.Notice += OnNotice;
                    try
                    {
                        using var vacuum = new NpgsqlCommand($"VACUUM (SKIP_LOCKED) {chunk}", connection) { CommandTimeout = SetupTimeoutSeconds };
                        await vacuum.ExecuteNonQueryAsync(cancellationToken);
                    }
                    finally
                    {
                        connection.Notice -= OnNotice;
                    }

                    var after = await ReadRollupChunkVisibilityAsync(connection, chunk, cancellationToken);
                    if (after is null || after.Value.AllVisible <= before.Value.AllVisible)
                    {
                        logger?.LogDebug(
                            "Rollup chunk visibility: the vacuum of {Chunk} marked no page all-visible ({Reason}); the next hourly pass looks again.",
                            chunk, reason ?? (after is null ? "the chunk is gone" : "an old snapshot may pin the horizon, or the login cannot vacuum it"));
                        continue;
                    }

                    vacuumed++;
                    logger?.LogInformation(
                        "TimescaleDB: vacuumed rollup chunk {Chunk} in {Seconds:F1}s, all-visible {Before} -> {After} of {Pages} pages (it had {AllVisible} of {ListedPages} when listed), so index-only scans of it stop reading the heap for those pages.",
                        chunk, clock.Elapsed.TotalSeconds, before.Value.AllVisible, after.Value.AllVisible, after.Value.Pages, allVisible, pages);
                }
                catch (PostgresException ex) when (ex.SqlState == VacuumGoneSqlState)
                {
                    logger?.LogDebug("Rollup chunk visibility: {Chunk} was dropped before its vacuum ran, so it was skipped.", chunk);
                }
                catch (OperationCanceledException)
                {
                    logger?.LogInformation(
                        "Rollup chunk visibility: the vacuum of {Chunk} was cancelled by the pass's budget; the next hourly pass looks again.", chunk);
                    throw;
                }
                catch (Exception ex)
                {
                    logger?.LogInformation("Rollup chunk visibility: vacuuming {Chunk} failed ({Message}); the next hourly pass looks again.", chunk, ex.Message);
                    if (connection.State != System.Data.ConnectionState.Open)
                    {
                        break;
                    }
                }
            }
        }
        finally
        {
            if (throttled && connection.State == System.Data.ConnectionState.Open)
            {
                try
                {
                    using var reset = new NpgsqlCommand("RESET vacuum_cost_delay; RESET vacuum_cost_limit", connection) { CommandTimeout = SetupTimeoutSeconds };
                    await reset.ExecuteNonQueryAsync(CancellationToken.None);
                }
                catch (Exception ex)
                {
                    logger?.LogDebug("Rollup chunk visibility: could not reset the session's vacuum cost limits ({Message}).", ex.Message);
                }
            }
        }

        return vacuumed;
    }

    private static async Task<(int AllVisible, int Pages)?> ReadRollupChunkVisibilityAsync(
        NpgsqlConnection connection, string chunk, CancellationToken cancellationToken)
    {
        using var read = new NpgsqlCommand(RollupChunkVisibilityReadSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        read.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Text, chunk);
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return (Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture), Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture));
    }
}
