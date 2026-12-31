using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpPerfmonTools
{
    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [McpServerTool(Name = "get_perfmon_stats"), Description("Gets the latest SQL Server performance counter values (batch requests/sec, compilations/sec, deadlocks/sec, and more). LATEST IS A TIME: the newest snapshot, not a window; captured_at is when it was collected; use get_perfmon_trend for history. counter_kind: gauge = value IS the reading, delta_value null; rate = value is cumulative, delta_value its per-interval change, per_second that change per second (null when unknowable); other = a non-rate per-interval change; null counter_kind predates the column, classify by name (ends in /sec = rate). <<GUIDE>> Gets the latest SQL Server performance counter values: batch requests/sec, compilations/sec, deadlocks/sec, and more. Provides throughput context to distinguish a busy server from a sick one. Use counter_name or instance_name to filter results: each matches the whole name first, ignoring case, and falls back to a case-insensitive substring match only when no name equals it, so 'Transactions/sec' returns that one counter and not Write Transactions/sec beside it, while a partial name still finds its counters. LATEST IS A TIME: this reads the newest counter snapshot, not a window, and captured_at is the instant it was collected; use get_perfmon_trend for a counter over time. Each row carries counter_kind from the stored cntr_type: 'gauge' means value IS the reading (a level such as Total Server Memory (KB); delta_value is null because a level has no delta), 'rate' means value is a cumulative count (a running total, not a rate), delta_value is its change over the last collection interval, and per_second is that change divided by the interval's seconds: the counter's rate, the figure to report for it, and null when no delta was knowable (a first collection, a counter reset or a restart), 'other' means an average/fraction numerator whose delta_value is a per-interval change and not a rate; null counter_kind is a row written before the type was stored, classify it by name (a counter whose name ends in /sec is a rate, and carries per_second). Log Growths is a running count stored as a gauge, so diff two samples for growths in a period. Percent Log Used trends prefer _Total, so filter by instance_name to see one database." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetPerfmonStats(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Filter to one counter name, e.g. 'Batch Requests/sec': the whole name, ignoring case; a case-insensitive substring match only when no counter has that exact name.")] string? counter_name = null,
        [Description("Filter to one instance name, e.g. a database name: the whole name, ignoring case; a case-insensitive substring match only when no instance has that exact name.")] string? instance_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var rows = await dataService.GetLatestPerfmonStatsAsync(resolved.ServerId);
            if (rows.Count == 0)
            {
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "perfmon_stats", awsRdsKind: AwsRdsKind.None)
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "perfmon_stats")
                    ?? McpHelpers.Status("unavailable", "No perfmon stats available."));
            }

            /* #7903: the whole name first, ignoring case; a substring match only when no name equals the filter, so one
               counter's name does not take its longer neighbours. The shared helper is Darling's twin's too. */
            var byCounter = McpHelpers.FilterByNameExactThenContains(rows, r => r.CounterName, counter_name);
            var filtered = McpHelpers.FilterByNameExactThenContains(byCounter, r => r.InstanceName, instance_name);

            /* #8090: a filter that matches nothing answers a status word with the names the snapshot does hold, as the trend
               does for an unknown counter, instead of counters: [] with no word beside it. */
            if (filtered.Count == 0)
            {
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, TrendPayloads.PerfmonLatestMiss(
                    counter_name, instance_name, McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                    rows.Select(r => r.CounterName).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList(),
                    byCounter.Select(r => r.InstanceName).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList()));
            }

            /* One row per counter, built by the shared TrendPayloads.PerfmonLatestRow that Darling's
               DarlingMcpDataTools calls too: counter_kind is the stored type's three-way reading (v62, #3653 A7),
               delta_value is null on a gauge because the collector writes none, and a rate row adds per_second,
               its delta over the stored interval, so the running total in value is never the only number a
               reader gets. */
            var result = filtered.Select(r => TrendPayloads.PerfmonLatestRow(
                r.CounterName, r.InstanceName, r.Value, r.DeltaValue, r.SampleIntervalSeconds, r.CntrType, r.ObjectName)).ToList();

            /* #3541 A10: captured_at is taken from the unfiltered snapshot, so a filter that matches nothing still says when.
               #6180: the page is cut to the shared response target (see TrendPayloads.PerfmonLatestReply). */
            var masterNote = await McpMasterFigures.NoteAsync(dataService, serverManager, resolved.ServerId);
            return McpMasterFigures.With(TrendPayloads.PerfmonLatestReply(
                resolved.DisplayName, McpHelpers.FormatUtcInstant(rows[0].CollectionTime), result, McpMasterFigures.BudgetFor(masterNote)), masterNote);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_perfmon_stats", ex);
        }
    }

    [McpServerTool(Name = "get_perfmon_trend"), Description("Gets one performance counter over time in buckets, ending at as_of. counter_kind says the unit: gauge - value is the bucket average, delta_value and sample_interval_seconds null (no delta for a level); rate - per-second is delta_value divided by sample_interval_seconds, never delta_value alone or when the interval is 0; other - delta_value is a non-rate change; null - classify by name (ends in /sec = rate). No points never returns empty: not_collected covers a gated engine, Page Life Expectancy, or an unknown counter name; unavailable: no counter at all collected in the window. <<GUIDE>> Gets one performance counter over time in time buckets. Use get_perfmon_stats first to see available counter names. counter_kind (from the stored cntr_type) says what a point's number is: 'gauge', value is the bucket's average reading and peak_value its highest, delta_value and sample_interval_seconds are null because a level has no delta; 'rate', the per-second figure is delta_value divided by sample_interval_seconds, never delta_value alone, and never where sample_interval_seconds is 0 (no delta was knowable), and each point carries it as per_second (null where the interval is 0); 'other', delta_value is the change of an average/fraction numerator, not a rate and not a level; null, the rows predate the stored type or the instances mix types, so classify by name (a name ending in /sec is a rate)." + McpHelpers.UtcStampsDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static async Task<string> GetPerfmonTrend(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("The exact counter name, e.g. 'Batch Requests/sec'. get_perfmon_stats lists the names.")] string counter_name,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            /* #3960: bucketed as on Darling; the desktop chart's per-collection read (GetPerfmonTrendAsync) is untouched. */
            var budget = TrendBudget.Mcp(TrendBuckets.PerfmonMaxPoints);
            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
            if (bucketError != null) return bucketError;

            var bucketsResult = await dataService.GetPerfmonBucketsAsync(resolved.ServerId, counter_name, hours_back, windowEnd, bucketMinutes);
            var points = bucketsResult.Points;
            if (points.Count == 0)
            {
                /* The engine question comes BEFORE the distinct-counter probe, not after it. Both are on
                   the miss path, so either order keeps the property that matters — but a permanently gated
                   engine takes this branch on every call, forever, and neither the probe nor the PLE branch
                   below could tell it anything. Asking first makes that case one query instead of two. */
                var gated = await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "perfmon_stats", awsRdsKind: AwsRdsKind.None);
                if (gated != null)
                {
                    return gated;
                }

                /* No points can mean three different things to a caller. Distinguish them so an LLM
                   doesn't read a bad counter name as "this metric looks fine." */
                var collected = await dataService.GetDistinctPerfmonCountersAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);

                /* Page Life Expectancy is the counter people reach for by habit; it is intentionally
                   not collected, so an empty trend would otherwise be misread as "PLE looks fine." */
                if (IsPageLifeExpectancy(counter_name))
                    return McpHelpers.Status(
                        "not_collected",
                        $"No trend data for counter '{counter_name}'. Page Life Expectancy is a legacy metric and is intentionally not collected. " +
                        "Use get_memory_stats for buffer pool / memory pressure instead.",
                        new { collected_counters = collected });

                /* #10204: the collector's newest run recorded a named skip: that is the answer, asked AFTER the engine gate and the PLE answer above
                   (a permanent answer is never replaced by a fixable-sounding one) and only for a counter the skip could be hiding: nothing was
                   collected in the window, or this counter was. An unknown counter over a window that holds other counters keeps its own answer
                   below. Darling's twin. */
                if ((collected.Count == 0 || collected.Contains(counter_name))
                    && await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "perfmon_stats", range: (windowEnd.AddHours(-hours_back), windowEnd)) is { } precondition)
                {
                    return precondition;
                }

                /* Nothing collected at all for this server in the window: the collector likely hasn't
                   produced perfmon data yet (delta counters need two cycles). Not retrievable now. */
                if (collected.Count == 0)
                    /* #7005: the window notice, so an empty answer says whether the store holds the window. */
                    return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithEmptyWindowNoticeAsync(McpHelpers.Status(
                        "unavailable",
                        $"No trend data for counter '{counter_name}'. No perfmon counters have been collected for this server {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} yet " +
                        "(the collector may not have run, or delta counters need a second collection cycle)."),
                        dataService, QueryWindowRelation.PerfmonStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "perfmon_stats"));

                /* Other counters exist but not this one: the name is almost certainly wrong. Hand back
                   the collected names so the caller can correct it. */
                return McpHelpers.Status(
                    "not_collected",
                    $"No trend data for counter '{counter_name}'. It may not be a counter this server collects: see hints.collected_counters for the {collected.Count} that are.",
                    new { collected_counters = collected });
            }

            /* counter_kind is the series' stored type read three ways (v62, #3653 A7): the type of any point
               that has one, because a counter's type does not change and the read reports a type only where
               the point's instance rows agree; null when no point has one. A gauge's points publish null
               delta_value and null sample_interval_seconds — the collector writes neither for a level — and
               value is the bucket's average reading. sample_interval_seconds is the delta's denominator: 0 means
               no delta was knowable, so delta_value = 0 with an interval of 0 must NOT be read as "no activity"
               (#2234). TrendPayloads.PerfmonTrend builds both SKUs' envelope. */
            /* #3653 A5: the window's baseline discontinuities as the trailing key — see BaselineDiscontinuities. */
            var discontinuities = await dataService.GetBaselineDiscontinuitiesAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);

            return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithDataWindowNoticeAsync(TrendPayloads.PerfmonTrend(
                resolved.DisplayName, counter_name, hours_back, points, bucketMinutes, bucket_minutes is not null,
                budget.AutoPoints, BaselineDiscontinuities.ToPayload(discontinuities), bucketsResult.ArtifactsSetAside),
                dataService, QueryWindowRelation.PerfmonStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "perfmon_stats"));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_perfmon_trend", ex);
        }
    }

    /// <summary>
    /// True for the full counter name (case-insensitive) or an exact "PLE", not "PLE" as a substring, so counters like "samples" do not match.
    /// </summary>
    private static bool IsPageLifeExpectancy(string counterName) =>
        counterName.Contains("page life expectancy", StringComparison.OrdinalIgnoreCase) ||
        counterName.Trim().Equals("PLE", StringComparison.OrdinalIgnoreCase);
}
