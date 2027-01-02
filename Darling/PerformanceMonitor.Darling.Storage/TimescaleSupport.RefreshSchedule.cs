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
    /// The hourly refresh window: <c>[now - 1 day, now - 1 hour]</c> (#3012). A refresh's cost follows the window it
    /// re-scans, and a 3-day window made the heaviest one outrun its cadence, so compression locks queued behind it and
    /// stalled collector writes.
    /// <para><c>QueryStoreBackfill</c>, the one writer of backdated rows, takes its reach from this span.</para>
    /// </summary>
    public const string HourlyRefreshStartOffset = "1 day";

    /// <summary>The hourly refresh cadence, and also the hourly <c>end_offset</c> — the still-filling current
    /// bucket is left unmaterialized so no run reworks it.</summary>
    public const string HourlyRefreshScheduleInterval = "1 hour";

    /// <summary>
    /// The <c>end_offset</c> of <see cref="QueryStatsIoHourlyView"/> and its sample-count child (#11477): a bucket lands an hour sooner
    /// if <see cref="QueryStatsIoHourlyRefreshMinute"/> is at or after it.
    /// <para>Not less than 15: a late-committed batch leaves the hour's sample count short, which sends the cell to raw.</para>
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
    /// The daily refresh window. It must reach far enough back that the <see cref="HourlyRetentionInterval"/> drop never
    /// outruns the daily aggregate. A shorter window holds one whole bucket per run, so a missed run loses that day
    /// for good (#8302). It is deliberately wider than the hourly window (#3012).
    /// </summary>
    public const string DailyRefreshStartOffset = "4 days";

    /// <summary>
    /// The refresh window of a daily whose parent is another daily (#6070), one bucket wider than
    /// <see cref="DailyRefreshStartOffset"/>. Daily jobs have no fixed order (finish-to-start), so a child that runs first
    /// would otherwise never refresh the parent's late day. Keep it below <see cref="HourlyRetentionSpan"/>, and see
    /// <see cref="AggregateCompressAfterSpanFor"/>.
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

    /// <summary>The daily refresh cadence, and also the <c>end_offset</c> of every daily but the two io dailies
    /// (<see cref="DailyRefreshEndOffsetFor"/>).</summary>
    public const string DailyRefreshScheduleInterval = "1 day";

    /// <summary>The <c>end_offset</c> of the two io dailies (#13613). With <see cref="DailyRefreshStartTimeFor"/> it puts a finished
    /// day in the summary the same night.</summary>
    public const string IoDailyRefreshEndOffset = "1 hour";

    /// <summary><see cref="TimeSpan"/> twin of <see cref="IoDailyRefreshEndOffset"/>.</summary>
    public static readonly TimeSpan IoDailyRefreshEndSpan = TimeSpan.FromHours(1);

    /// <summary>The fixed UTC start time of an io daily's refresh, null for every other view. Both hourly parents hold hour 23
    /// of the day before by then (#13613).</summary>
    public static TimeSpan? DailyRefreshStartTimeFor(string? view) => view switch
    {
        QueryStatsIoDailyView => new TimeSpan(1, 34, 0),
        ProcedureStatsIoDailyView => new TimeSpan(1, 44, 0),
        _ => null,
    };

    /// <summary>The <c>end_offset</c> text a daily's refresh policy carries.</summary>
    public static string DailyRefreshEndOffsetFor(string view)
        => DailyRefreshStartTimeFor(view) is null ? DailyRefreshScheduleInterval : IoDailyRefreshEndOffset;

    /// <summary>
    /// One bucket per transaction for daily refreshes (#3745). In a single transaction a run overruns <c>max_wal_size</c>
    /// and forces a checkpoint. Daily only, since the hourly window is already one bucket per run (#3012).
    /// </summary>
    public const int DailyRefreshBucketsPerBatch = 1;

    /// <summary>
    /// The hourly refresh grid width in minutes, from <see cref="HourlyRefreshScheduleSpan"/> so the grid and
    /// the cadence it tiles cannot disagree.
    /// </summary>
    public static int MinutesInHourlyCadence => (int)HourlyRefreshScheduleSpan.TotalMinutes;

    /// <summary>
    /// The hourly refresh grid (#3012, #3174): light refreshes, <see cref="CompressionPhaseGuardMinutes"/>, the heaviest refresh's
    /// window, compression, then refreshes built from another hourly refresh (#8053).
    /// <para>The step cannot widen: <see cref="HeaviestRefreshWindowMinutes"/> must keep the watch line under
    /// <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/> (#3185). Wider gaps:
    /// <see cref="UnboundedLightRefreshSeparationMinutes"/>.</para>
    /// </summary>
    public const int LightRefreshStepMinutes = 1;

    /// <summary>
    /// The hourly refresh policies sharing the light band: all but <see cref="HeaviestHourlyRefreshView"/>, the tail
    /// (<see cref="HierarchicalHourlyRefreshCount"/>, #8053) and <see cref="QueryStatsIoHourlyView"/> (#11477).
    /// </summary>
    public static int LightHourlyRefreshCount => HourlyRefreshPhaseOrder.Count(IsLightBandMember);

    /// <summary>
    /// Whether <paramref name="view"/> takes a position in the light band. The heaviest refresh, the tail and
    /// <see cref="QueryStatsIoHourlyView"/> each have a minute of their own, so the band keeps no position for them (#12769).
    /// </summary>
    private static bool IsLightBandMember(string view) =>
        !string.Equals(view, HeaviestHourlyRefreshView, StringComparison.Ordinal)
        && !string.Equals(view, QueryStatsIoHourlyView, StringComparison.Ordinal)
        && !HierarchicalHourlyRefreshViews.Contains(view);

    /// <summary>
    /// How many minutes the light band spans: the first light refresh's minute to the last one's. The guard sits after it, shared by
    /// <see cref="HeaviestRefreshStartMinute"/>, <see cref="GuardAndWindowSharedMinutes"/> and the watch line's feasibility walk.
    /// </summary>
    public static int LightBandSpanMinutes =>
        (LightHourlyRefreshCount - 1) * LightRefreshStepMinutes;

    /// <summary>
    /// The heaviest hourly refresh's start minute. A compression lock from the hour's last minute can still be held when
    /// the next grid opens, so the grid opens with the light band and that wait lands on a light policy.
    /// </summary>
    public static int HeaviestRefreshStartMinute =>
        LightBandSpanMinutes + CompressionPhaseGuardMinutes;

    /// <summary>
    /// The heaviest hourly refresh's window: what the hour has left after the other bands.
    /// TimescaleSupportTests asserts its recorded run stays under <see cref="RefreshSlotWarningSeconds"/>.
    /// </summary>
    public static int HeaviestRefreshWindowMinutes =>
        MinutesInHourlyCadence - HeaviestRefreshStartMinute - CompressionPhaseBandMinutes - HierarchicalHourlyRefreshCount;

    /// <summary>
    /// The minute <see cref="QueryStatsIoHourlyView"/>'s refresh starts on (#11477): just past the recorded run of
    /// <see cref="HeaviestHourlyRefreshView"/>, so two long aggregations never share CPU and disk (#3185).
    /// </summary>
    public static int QueryStatsIoHourlyRefreshMinute =>
        HeaviestRefreshStartMinute + (int)Math.Ceiling(HeaviestHourlyRefreshObservedCeilingSeconds / 60.0);

    /// <summary>
    /// One refresh slot as a percent of the hourly cadence, the default of #2136's Store Job Over Cadence warning. Fixed at
    /// 25 because V57 seeds the store column with <c>DEFAULT 25</c>, so changing it needs a new migration. It must land
    /// inside <see cref="RefreshPhaseSlotSeconds"/> so it speaks before the grid's precondition fails.
    /// </summary>
    public const int RefreshSlotPercentOfHourlyCadence = 25;

    /// <summary>
    /// The GROUP BY terms of one aggregate's CREATE, parsed for <see cref="IsUnboundedCardinalityRefresh"/>. Split at
    /// parenthesis depth zero so <c>time_bucket('1 hour', bucket)</c> stays one term. Takes the last <c>GROUP BY</c>, since
    /// every registered aggregate has one. Case-insensitive, because a missed clause reads as deployment-bounded.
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
    /// The first light-band position for unbounded-cardinality members (#8053). With a tail, its guard reaches into the
    /// band, so they start past it.
    /// </summary>
    public static int UnboundedLightBandOffset =>
        HierarchicalHourlyRefreshCount == 0 ? 0 : UnboundedLightRefreshSeparationIndexes - 1;

    /// <summary>
    /// Whether one CREATE's group key reaches a <see cref="PerStatementGroupingColumns"/> column. An unparseable GROUP BY
    /// answers true, the side that asks for more of the band.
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
    /// Minutes between two consecutive unbounded-cardinality light refreshes. A bound against
    /// <see cref="OtherHourlyRefreshObservedCeilingSeconds"/>, so two of them do not overlap (#3182).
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
    /// Whether the light band holds <paramref name="count"/> unbounded-cardinality members, each
    /// <see cref="UnboundedLightRefreshSeparationMinutes"/> apart. When it does not, the map uses consecutive positions
    /// instead of throwing, since a throw in a static initializer would fail the whole type.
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
    /// Which minute of the hour <paramref name="view"/>'s hourly refresh starts on, a distinct one per view (#8053). That
    /// separates locks, not CPU and I/O, so long-running members are spread apart (#3185). Throws for an unlisted view,
    /// including dailies, because a default of 0 would collide with the first light refresh (#3012).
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
    /// The phase map over an explicit order, so tests can check injectivity at every order. Unbounded-cardinality members
    /// are spread <see cref="UnboundedLightRefreshSeparationIndexes"/> apart and bounded ones fill the rest (#3185).
    /// <para>The heaviest refresh, the tail and <see cref="QueryStatsIoHourlyView"/> (#11477) are answered by identity.</para>
    /// </summary>
    internal static int RefreshPhaseMinutesFor(IReadOnlyList<string> order, string view)
    {
        if (order is null)
        {
            throw new ArgumentNullException(nameof(order));
        }

        var lightCount = order.Count(IsLightBandMember);

        var unboundedCount = order.Count(candidate =>
            IsLightBandMember(candidate)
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
            var light = IsLightBandMember(candidate);
            var unbounded = separates
                && light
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

                if (!light)
                {
                    return QueryStatsIoHourlyRefreshMinute;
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
            else if (light)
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
    /// The hourly refresh the compression grid is placed against. Its ceiling does not fit inside
    /// <see cref="CompressionPhaseGuardMinutes"/> (#3174), so no compression minute may enter its window.
    /// </summary>
    public const string HeaviestHourlyRefreshView = QueryStoreStatsIntervalHourlyView;

    /// <summary>
    /// Largest run of the <see cref="HeaviestHourlyRefreshView"/> refresh after the narrowing boundary, no margin (#3182, #3188).
    /// The compression grid is sized against it, and <see cref="ClassifyRefreshCeilingFreshness"/> reports an overrun (#3183).
    /// Do not compare it with <see cref="OtherHourlyRefreshObservedCeilingSeconds"/> or a whole-history maximum.
    /// <para>Read it from <c>job_history</c> (needs <c>timescaledb.enable_job_execution_logging</c>, #3175), never from
    /// <see cref="StoreSelfMetrics.BackgroundJobInsertSql"/> (no status column, so it can carry an aborted run). Past
    /// <see cref="RefreshPhaseSlotSeconds"/> the grid needs a redesign. No wider step is available: every step that divides 60 puts the query_stats trio
    /// on one minute (#3166, #3174, #3653).</para>
    /// </summary>
    public const int HeaviestHourlyRefreshObservedCeilingSeconds = 896;

    /// <summary>
    /// The heaviest hourly refresh's window in seconds, derived from <see cref="HeaviestRefreshWindowMinutes"/> so the
    /// build-time assertion and the runtime watch agree.
    /// </summary>
    public static int RefreshPhaseSlotSeconds => HeaviestRefreshWindowMinutes * 60;

    /// <summary>
    /// The fraction of a window at which a runtime watch speaks. Shared by <see cref="RefreshSlotWarningSeconds"/> and
    /// <see cref="CompressionClearanceWatchSeconds"/> so the two lead times do not drift.
    /// </summary>
    public const int WindowWatchLeadNumerator = 5;

    /// <summary>The denominator of <see cref="WindowWatchLeadNumerator"/>'s fraction.</summary>
    public const int WindowWatchLeadDenominator = 6;

    /// <summary>
    /// The lead-time line of the heaviest hourly refresh's slot, a fixed fraction of <see cref="RefreshPhaseSlotSeconds"/>
    /// (#3044). The live watch uses <see cref="HeaviestRefreshWatchLineSeconds"/> (#11477), and the compression watch
    /// shares the fraction (<see cref="WindowWatchLeadNumerator"/>). It does not depend on
    /// <see cref="CompressionPhaseGuardMinutes"/>, so changing that width does not move it.
    /// </summary>
    public static int RefreshSlotWarningSeconds =>
        RefreshPhaseSlotSeconds * WindowWatchLeadNumerator / WindowWatchLeadDenominator;

    /// <summary>
    /// Seconds the heaviest refresh can run before <see cref="QueryStatsIoHourlyView"/>'s refresh starts beside it
    /// (#11477, #3185).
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

        /// <summary>At or past <see cref="RefreshPhaseSlotSeconds"/>: the grid's precondition is false and it has to be
        /// re-derived (#3035), from a single run (#3188). The Error line does not name
        /// <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/>, because RefreshCeilingStalenessTests keeps the two
        /// findings apart.</summary>
        SlotExceeded,
    }

    /// <summary>
    /// Classifies a runtime of <see cref="HeaviestHourlyRefreshView"/> against its slot, both boundaries inclusive, with
    /// the watch line at <see cref="HeaviestRefreshWatchLineSeconds"/> (#11477). Negative and NaN readings are
    /// <see cref="RefreshSlotHeadroom.InsideSlot"/>, so a bad catalog value never breaks the sweep.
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
    /// Classifies a runtime against a constant that claims to be a maximum: strictly greater falsifies it, and negative
    /// or NaN readings hold.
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
    /// Warns that a live reading has passed a ceiling constant (#3182, #3188). Separate from
    /// <see cref="LogHeaviestRefreshSlotHeadroom"/> so it is reachable from every slot band. Rate-limited by
    /// <see cref="RefreshCeilingStalenessWatch"/>'s high-water mark.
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
    /// The minutes guaranteed between <paramref name="view"/>'s start and the next start in its class. A band too small for
    /// the unbounded members is caught by a build-time assertion, not here.
    /// </summary>
    public static int LightRefreshSpacingMinutesFor(string view) =>
        IsUnboundedCardinalityRefresh(view)
            ? UnboundedLightRefreshSeparationMinutes
            : LightRefreshStepMinutes;

    /// <summary>
    /// The constant <see cref="LogLightRefreshSpacingBreach"/> reports a breach under. One per class, because the repairs
    /// differ and a shared rate-limiter key would let one breach suppress the other.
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
    /// Warns that a light refresh overran its band step and so overlapped the next start in its class (#3185). Unlike
    /// <see cref="LogRefreshCeilingStaleness"/>, the fix is separating the view or widening the separation. Rate-limited by
    /// <see cref="RefreshCeilingStalenessWatch"/>, keyed per class.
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
    /// Longest job-history run, after the narrowing boundary, of any hourly refresh but <see cref="HeaviestHourlyRefreshView"/>.
    /// <see cref="CompressionPhaseGuardMinutes"/> is checked against it, not derived from it, so moving it is a scheduling decision
    /// (#3188).
    /// Do not compare it with <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/> (#3182).
    /// <see cref="LogRefreshCeilingStaleness"/> reports a live run that exceeds it.
    /// </summary>
    public const double OtherHourlyRefreshObservedCeilingSeconds = 226.8;

    /// <summary>
    /// How long after a light refresh starts compression may be scheduled: a compression lock request queued behind the refresh's
    /// <c>AccessShareLock</c> blocks every later reader and writer (#3012).
    /// <para>Declared, since a measurement would depend on the grid it shapes (#3188). Must cover
    /// <see cref="OtherHourlyRefreshObservedCeilingSeconds"/> and stay within
    /// <see cref="WidestFeasibleCompressionPhaseGuardMinutes"/>.</para>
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
    /// The widest <see cref="CompressionPhaseGuardMinutes"/> that keeps the heaviest refresh under
    /// <see cref="RefreshSlotWarningSeconds"/>, negative when none does (#3182). Searched, not solved, so integer division
    /// agrees with the build at the boundary.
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
    /// The widest <see cref="LightRefreshStepMinutes"/> that keeps the heaviest refresh under the watch line, zero when
    /// none does (#3185). Searched like <see cref="WidestFeasibleCompressionPhaseGuardMinutes"/>.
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
    /// The most compression policies per minute (#3174). Chunks become eligible at a shared UTC boundary, so this is the
    /// count of simultaneous rewrites. A catalog past the band's capacity needs a wider band.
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
    /// Minutes from a compression policy starting on <paramref name="minute"/> to the next hourly refresh start, round the
    /// hour (#3112). This is a run's real limit, far tighter than <see cref="CompressScheduleInterval"/>.
    /// <para>It counts every refresh, not only one on the same hypertable (#3012), so it is a lower bound. Modular rather
    /// than range-checked so an impossible value never breaks the sweep.</para>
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
    /// Classifies a compression runtime against its minute's clearance, both boundaries inclusive. Negative and NaN read
    /// as inside, so a bad catalog value never breaks the sweep.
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
    /// A daily aggregate's refresh policy: finish-to-start, or at <see cref="DailyRefreshStartTimeFor"/> when the view has a fixed
    /// time. The window comes from <see cref="DailyRefreshStartOffsetFor"/> and <see cref="DailyRefreshEndOffsetFor"/>.
    /// </summary>
    public static string AddDailyRefreshPolicySql(string view)
        => AddContinuousAggregatePolicySql(
            view,
            DailyRefreshStartOffsetFor(view),
            DailyRefreshEndOffsetFor(view),
            DailyRefreshScheduleInterval,
            phaseMinutes: null,
            bucketsPerBatch: DailyRefreshBucketsPerBatch,
            dailyStartTime: DailyRefreshStartTimeFor(view));

    /// <summary>The TimescaleDB policy proc behind a continuous-aggregate refresh job — what
    /// <c>timescaledb_information.jobs.proc_name</c> reports, and the leading token of the job label both
    /// <see cref="JobCadenceReadSql"/> and <see cref="StoreSelfMetrics.BackgroundJobInsertSql"/>
    /// build.</summary>
    public const string RefreshPolicyProcName = "policy_refresh_continuous_aggregate";

    /// <summary>
    /// Whether a job's <c>schedule_interval</c> is also its <c>end_offset</c>, from its telemetry label
    /// (<see cref="JobCadenceReadSql"/>). True for refresh policies except those with their own
    /// (<see cref="OwnRefreshEndOffsetOfLabel"/>). Widening such an interval narrows what the refresh materializes and
    /// shortens <c>QueryStoreBackfill.RollupStoreHorizon</c> (#3060). Keyed on <c>proc_name</c>, never a substring.
    /// </summary>
    public static bool ScheduleIntervalDoublesAsEndOffset(string? jobLabel)
        => IsRefreshPolicyLabel(jobLabel) && OwnRefreshEndOffsetOfLabel(jobLabel) is null;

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
    /// (<see cref="HasOwnRefreshEndOffset"/> or an io daily), otherwise null: the label of every other policy, and of a policy that names no view.</summary>
    public static string? OwnRefreshEndOffsetOfLabel(string? jobLabel)
    {
        var view = ViewOfRefreshPolicyLabel(jobLabel);
        if (view is null)
        {
            return null;
        }

        return HasOwnRefreshEndOffset(view) ? HourlyRefreshEndOffsetFor(view)
            : DailyRefreshStartTimeFor(view) is not null ? DailyRefreshEndOffsetFor(view)
            : null;
    }

    /// <summary>
    /// A continuous aggregate's refresh policy. Prefer <see cref="AddHourlyRefreshPolicySql"/> and <see cref="AddDailyRefreshPolicySql"/>.
    /// <para><paramref name="phaseMinutes"/> also fixes the schedule, since finish-to-start let jobs phase-lock (#3012). The anchor is
    /// UTC: session-zone <c>date_trunc</c> lands off-grid on half-hour zones. <paramref name="bucketsPerBatch"/>: see
    /// <see cref="DailyRefreshBucketsPerBatch"/>.</para>
    /// <para><paramref name="dailyStartTime"/> fixes a daily schedule at that UTC time. Its <c>initial_start</c> is the newest one
    /// already past, so a new policy runs at once and then keeps the time.</para>
    /// </summary>
    public static string AddContinuousAggregatePolicySql(
        string view,
        string startOffset,
        string endOffset,
        string scheduleInterval,
        int? phaseMinutes,
        int? bucketsPerBatch = null,
        TimeSpan? dailyStartTime = null)
    {
        var initialStart = dailyStartTime is TimeSpan start
            ? $", initial_start => {NewestDailyStartSql($"INTERVAL '{((int)start.TotalMinutes).ToString(CultureInfo.InvariantCulture)} minutes'")}"
            : phaseMinutes is int phase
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

    /// <summary>The newest UTC moment, not in the future, that lies <paramref name="sinceMidnight"/> (an interval expression) after a
    /// UTC midnight.</summary>
    private static string NewestDailyStartSql(string sinceMidnight)
        => $"date_trunc('day', now() AT TIME ZONE 'UTC' - {sinceMidnight}) AT TIME ZONE 'UTC' + {sinceMidnight}";

    /// <summary>
    /// Drops a continuous aggregate of an outdated shape, which <c>IF NOT EXISTS</c> cannot alter. CASCADE takes its daily
    /// too, and <see cref="EnsureContinuousAggregatesAsync"/> recreates both. A failed drop is logged, not fatal.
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
    /// Creates the continuous aggregates and refresh policies, hourly before daily, outside a transaction (CAGG CREATE rejects one).
    /// Failure-isolated per aggregate, idempotent, returns the number ready.
    /// <para>Must run after <see cref="ConvergeContinuousAggregateRefreshAsync"/>: with <c>if_not_exists</c>, a policy with a different
    /// window raises <c>22023</c> (#3012). No backfill (#1759): <see cref="RetentionTierRouter"/> sends older windows to raw.</para>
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
    /// Every refresh job in <c>collect</c>: window, fixed-schedule flag, start minute and start time of day (#3012). The join matches either
    /// identity because <c>jobs</c> reports a continuous-aggregate job under its user view. Offsets are in seconds so
    /// <c>1 day</c> and <c>24:00:00</c> compare equal. Both start times are UTC, not the session time zone.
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
    EXTRACT(EPOCH FROM (j.config->>'end_offset')::interval)::bigint AS end_offset_seconds,
    EXTRACT(EPOCH FROM (j.initial_start AT TIME ZONE 'UTC')::time)::bigint AS start_time_of_day_seconds
FROM timescaledb_information.jobs AS j
JOIN timescaledb_information.continuous_aggregates AS ca
  ON  (ca.view_schema = j.hypertable_schema AND ca.view_name = j.hypertable_name)
  OR  (ca.materialization_hypertable_schema = j.hypertable_schema AND ca.materialization_hypertable_name = j.hypertable_name)
WHERE j.proc_name = 'policy_refresh_continuous_aggregate'
AND   ca.view_schema = 'collect'";

    /// <summary>
    /// Moves one hourly refresh policy onto the shipped window and phase: <c>$1</c> job id (<c>::integer</c>, #1586),
    /// <c>$2</c> <c>start_offset</c>, <c>$3</c> minute, <c>$4</c> <c>end_offset</c> (#11477) or NULL to keep the job's.
    /// <para><c>jsonb_set</c> keeps the other config keys, and <c>scheduled</c> is unnamed so a paused job stays paused.
    /// <see cref="EnsureContinuousAggregatesAsync"/> must run after this.</para>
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
    /// Converges hourly refresh policies onto <see cref="HourlyRefreshStartOffset"/> and <see cref="RefreshPhaseMinutesFor"/>, over
    /// any hand-applied value, since an unfixed stagger drifts back together (#3012). Daily policies are left alone.
    /// <para>The io hourly and its sample-count child also converge <c>end_offset</c> (#11477).</para>
    /// <para>Failure-isolated per job, since a least-privilege login may not own it (#1775). Returns how many it moved.</para>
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
    /// Each refresh policy's <c>buckets_per_batch</c> from its <c>config</c> (#3745). A missing key yields NULL and needs
    /// converging, because TimescaleDB's default runs ten buckets in one transaction.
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
    /// Sets <c>buckets_per_batch</c> on one refresh policy (<c>$1</c> job id, <c>::integer</c>, #1586). Naming
    /// <c>initial_start</c> would put the daily tier on a fixed schedule, so only the one config key is written.
    /// </summary>
    public const string SetContinuousAggregateBatchingSql = "SELECT alter_job(j.job_id, config => jsonb_set(j.config, '{buckets_per_batch}', to_jsonb($2::int))) FROM timescaledb_information.jobs AS j WHERE j.job_id = $1::integer";

    /// <summary>
    /// Converges existing daily refresh policies onto <see cref="DailyRefreshBucketsPerBatch"/> (#3745), because
    /// <c>if_not_exists</c> does not reconcile the config of an existing policy. Alters only policies that differ (NULL
    /// differs). Failure-isolated per job (#1775). Returns how many it set.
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
    /// Sets <c>start_offset</c> on one refresh policy (<c>$1</c> job id, #1586, <c>$2</c> interval) (#6070). It names no
    /// schedule parameter, so the job keeps finish-to-start and a paused job stays paused. The io dailies use
    /// <see cref="SetDailyRefreshSlotSql"/>.
    /// </summary>
    public const string SetDailyRefreshWindowSql = "SELECT alter_job(j.job_id, config => jsonb_set(j.config, '{start_offset}', to_jsonb($2::text))) FROM timescaledb_information.jobs AS j WHERE j.job_id = $1::integer";

    /// <summary>
    /// Moves one io daily's policy onto its window and fixed UTC start (#13613): <c>$1</c> job id, <c>$2</c> <c>start_offset</c>,
    /// <c>$3</c> <c>end_offset</c>, <c>$4</c> start in minutes after midnight. <c>scheduled</c> is unnamed, so a paused job stays paused.
    /// </summary>
    public static readonly string SetDailyRefreshSlotSql = $@"
SELECT alter_job(
    j.job_id,
    config => jsonb_set(jsonb_set(j.config, '{{start_offset}}', to_jsonb($2::text)), '{{end_offset}}', to_jsonb($3::text)),
    fixed_schedule => true,
    initial_start => {NewestDailyStartSql("$4::int * INTERVAL '1 minute'")})
FROM timescaledb_information.jobs AS j
WHERE j.job_id = $1::integer";

    /// <summary>
    /// Converges each daily's refresh window onto <see cref="DailyRefreshStartOffsetFor"/> (#6070, #8302), and the io dailies' end
    /// offset and fixed start too (#13613). Runs before the aggregate ensure, because <c>if_not_exists</c> raises 22023 against a
    /// different window. Failure-isolated per job, never arms a job. Returns how many it changed.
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
                var slotCurrent = DailyRefreshStartTimeFor(view) is not TimeSpan startTime
                    || (!reader.IsDBNull(3) && reader.GetBoolean(3)
                        && !reader.IsDBNull(5) && reader.GetInt64(5) == (long)IoDailyRefreshEndSpan.TotalSeconds
                        && !reader.IsDBNull(6) && reader.GetInt64(6) == (long)startTime.TotalSeconds);
                if (seconds == (long)DailyRefreshStartSpanFor(view).TotalSeconds && slotCurrent)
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
                var startTime = DailyRefreshStartTimeFor(view);
                using var alter = new NpgsqlCommand(startTime is null ? SetDailyRefreshWindowSql : SetDailyRefreshSlotSql, connection) { CommandTimeout = SetupTimeoutSeconds };
                alter.Parameters.AddWithValue(jobId);
                alter.Parameters.AddWithValue(DailyRefreshStartOffsetFor(view));
                if (startTime is TimeSpan slot)
                {
                    alter.Parameters.AddWithValue(IoDailyRefreshEndOffset);
                    alter.Parameters.AddWithValue((int)slot.TotalMinutes);
                }

                await alter.ExecuteNonQueryAsync(cancellationToken);
                converged++;

                if (startTime is not null)
                {
                    logger?.LogInformation(
                        "TimescaleDB: {View}'s daily refresh policy (job {JobId}) now runs at {StartTime} UTC with a {EndOffset} end offset, so a finished day is in the summary the same night (#13613)",
                        view, jobId, startTime, IoDailyRefreshEndOffset);
                    continue;
                }

                logger?.LogInformation(
                    "TimescaleDB: {View}'s daily refresh policy (job {JobId}) now refreshes a {Window} window (was {WasSeconds}s) - every day is inside the window on two consecutive daily runs, so a run the store misses loses no day, and a daily-parented daily keeps one bucket more for the day its parent writes after it (#6070, #8302).",
                    view, jobId, DailyRefreshStartOffsetFor(view), wasSeconds);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Could not move {View}'s daily refresh policy (job {JobId}) to its shipped schedule and {Window} window - it keeps the old ones, so a finished day can be late or, after a missed run, lost (often a permission issue: the store login must own the job): {Message}",
                    view, jobId, DailyRefreshStartOffsetFor(view), ex.Message);
            }
        }

        return converged;
    }

    /// <summary>
    /// The <c>retry_period</c> of every policy job this product creates (#8302). A crashed job's retry is timed from the
    /// scheduler's last job-list reload, which every <c>alter_job</c>, <c>add_job</c> or <c>delete_job</c> triggers, so a
    /// period of an hour or more is never reached under the hourly purge record.
    /// <para>The scheduler re-runs a crashed job no sooner than five minutes after a reload, so nothing may call those more often than that.</para>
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
    /// Puts every policy job this product creates on <see cref="PolicyJobRetryPeriod"/> (#8302). Alters only jobs that
    /// differ, because each alteration reloads the job list. Failure-isolated per job (#1775). Returns how many changed.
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
    /// Uncompressed rollup chunks whose visibility map lags (#9274), worst first: <c>$1</c> the clock, <c>$2</c>
    /// <see cref="RollupVacuumMinAge"/>. A chunk qualifies only if it had no insert since its last vacuum or no refresh can
    /// write it again. Chunks the login cannot vacuum are left out, because VACUUM skips them with a warning and success.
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
    /// Vacuums the chunks <see cref="RollupChunkVisibilityLagSql"/> lists (#9274). One autovacuum can mark no page
    /// all-visible behind an older transaction, so index-only scans keep reading the heap. Plain <c>VACUUM (SKIP_LOCKED)</c>
    /// blocks no reader or refresh. The session cost settings are reset so a pooled connection does not keep them.
    /// <paramref name="stepElapsed"/> is the budget clock (<see cref="RollupVacuumStepBudget"/>). Returns chunks vacuumed.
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
