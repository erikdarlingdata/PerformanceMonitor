/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// <c>save_perfcast_projection</c> (#10531): computes one server's CPU projection as of now through the same path as
/// <c>get_headroom_projection</c> (<see cref="DarlingMcpHeadroomTools.ComputeProjectionAsync"/>) and saves it with
/// <see cref="PerfCastSavedProjectionStore.SaveAsync"/>, the header and every row in one transaction: its inputs, every projected hour of
/// <see cref="CpuP95Metric"/> and <see cref="CpuMeanMetric"/>, the headroom per limit, and per hour of week the top consumers measured over
/// the lookback (<see cref="PerfCastConsumerReader"/>). A projection at 1x carries the decision the checks read (<see cref="DecisionOf"/>).
/// It is a write: served only with <c>mcp.allowWrites</c>, on <see cref="DarlingMcpWritePolicy.NeverAgentTools"/>, and saved_by is the
/// caller's token identity (<see cref="DarlingMcpServerActionTools.ActorOf"/>), never an argument.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPerfCastSaveTools
{
    /// <summary>The model every saved CPU projection names: each hour of the week is the median of that hour over the lookback weeks.</summary>
    internal const string Model = "hour_of_week_median";

    /// <summary>The hours metric of the projected hourly 95th percentile CPU, in percent of today's CPUs, with its 80% and 95% band. The checks
    /// score a saved projection's decision against what happened on exactly this metric.</summary>
    internal const string CpuP95Metric = "cpu_p95";

    /// <summary>The hours metric of the projected hourly mean CPU, in percent of today's CPUs. The engine bands only the 95th percentile, so
    /// this metric's band columns equal its point.</summary>
    internal const string CpuMeanMetric = "cpu_mean";

    /// <summary>The headroom row's limit name for the CPU limit.</summary>
    internal const string CpuLimitName = "cpu";

    /// <summary>The share of the save's 5 s budget the consumer reads get, all of them together: they run at once, and a read still
    /// running at the deadline is saved with no rows and named in <c>consumers_note</c>.</summary>
    internal static readonly TimeSpan ConsumerDeadline = TimeSpan.FromSeconds(2.5);

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "save_perfcast_projection"), Description(
        "Saves one server's CPU projection as of now, as get_headroom_projection computes it with the same arguments, so a later check can say whether it came true. Who saved it comes from the token the call was made with. Changes shared configuration. Returns the saved projection's id." +
        "<<GUIDE>>" +
        "It saves the inputs (model hour_of_week_median, lookback_days, lookahead_days, level_shift, the queries multiplier applied, the requested and applied multipliers, today's CPU count, memory_mb from the newest server_properties row, database), every projected hour of the metrics cpu_p95 (with its 80% band as inner_low and inner_high and its 95% band as outer_low and outer_high) and cpu_mean (whose band columns equal its point: the engine bands only the 95th percentile), and one headroom row per limit (limit, unit, today_use, limit_value, reached_at_multiplier, not_reached_up_to, reached_on). " +
        "Its consumers are, for the first occurrence of each hour of the week in the lookahead (at most 168 hours), the top 5 of each kind measured in that hour of the week over the lookback: query (by CPU, named by query hash, never query text), procedure (schema.name, by CPU), database_cpu, database_io, database_size (the latest size), wait (by wait ms), and sqlserver_cpu and other_cpu (one row each: value the mean CPU percent, share that over 100). Values are CPU ms, MB read and written, MB or wait ms. A kind whose read fails or runs past its share of the time is saved with no rows and consumers_note names it. " +
        "detail holds the other facts: band_measured, low_confidence, the CPU count changes (the first and the newest, with cpu_count_changes_left_out counting the ones between them left out), the level step, the assumptions, the multiplier check, and decision. A projection at 1x (the queries multiplier applied is 1) gets decision {metric:\"cpu_p95\", limit, crosses, by_utc, weekday, sentence}: crosses is true when the state is reached_at_today, with by_utc that first hour and weekday its UTC day, else by_utc is the end of the lookahead and weekday is null, and sentence names its UTC date with UTC. The projection is never quiet, so a quiet server is saved with every hour. Any other save is a what-if: decision is null and what_if is true, and it is never scored. " +
        "detail.plan_risk is get_headroom_projection's plan_risk section as it answers at the save's as_of. When that read fails or runs past its time, detail.plan_risk_note (also in the reply) says so in place of plan_risk, and the save still succeeds. " +
        "A name that fits more than one server is refused. Writes only the four config.perfcast_* projection tables, in one transaction. get_saved_perfcast_projections reads it back. Needs mcp.allowWrites or a named operator token. An agent investigation can never call it.")]
    public static Task<string> SavePerfCastProjection(
        NpgsqlDataSource postgres,
        [Description("The server (the name list_servers shows, or a unique part of it).")] string server_name,
        [Description("Database name, saved with the projection, at most 128 characters. CPU headroom is server-wide, so it does not narrow the CPU section.")] string? database_name = null,
        [Description("Days of history ending now (default and most 28).")] int lookback_days = DarlingMcpHeadroomTools.MaxLookbackDays,
        [Description("Days to project ahead (default and most 28).")] int lookahead_days = DarlingMcpHeadroomTools.MaxLookaheadDays,
        [Description("Queries multiplier (default 1). Applied only on a server whose check passes, and at most the highest it offers. Anything but 1x applied is a what-if.")] double queries_multiplier = 1.0,
        [Description("How a level step is treated: since_step, exclude or keep_both. Omit to use every week and flag low confidence.")] string? level_shift = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        SavePerfCastProjectionAsync(postgres, server_name, database_name, lookback_days, lookahead_days, queries_multiplier, level_shift, DateTime.UtcNow, logger, cancellationToken);

    /// <param name="now">The clock: the projection is computed as of it and saved at it.</param>
    /// <param name="consumerReads">The consumer reads, by the kinds each one fills. Null in the tool, which runs <see cref="PerfCastConsumerReader.Reads"/>.
    /// A test passes a read that throws.</param>
    internal static async Task<string> SavePerfCastProjectionAsync(
        NpgsqlDataSource postgres, string server_name, string? database_name, int lookback_days, int lookahead_days, double queries_multiplier,
        string? level_shift, DateTime now, ILogger? logger, CancellationToken cancellationToken,
        IReadOnlyList<PerfCastConsumerRead>? consumerReads = null)
    {
        try
        {
            /* #10690: the label is repeated in every page's header of get_saved_perfcast_projections, so it is bounded on save. */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name.Trim();
            if (database is { Length: > DarlingMcpPerfCastSavedTools.MaxDatabaseLabelLength })
            {
                return DarlingMcpAlertTools.Outcome("invalid", string.Create(CultureInfo.InvariantCulture,
                    $"database_name is {database.Length} characters long. A database name is at most {DarlingMcpPerfCastSavedTools.MaxDatabaseLabelLength} characters. Nothing was saved."));
            }

            var clock = PerfCastSavedProjectionStore.Utc(now);
            var asOf = clock.ToString("o", CultureInfo.InvariantCulture);
            var (computed, refusal) = await DarlingMcpHeadroomTools.ComputeProjectionAsync(
                postgres, server_name, lookback_days, lookahead_days, queries_multiplier, level_shift, asOf, NameClash.Refuse, cancellationToken);
            if (computed is null)
            {
                return refusal!;
            }

            var (server, windowEnd, _, projection) = computed;
            var summary = projection.Summary;
            var lookaheadStart = CpuHeadroomEngine.HourOf(windowEnd);
            var lookaheadEnd = lookaheadStart.AddDays(lookahead_days);

            /* The consumer reads run at once under one deadline, and so does the memory read: none of them changes the projection. */
            var slots = Enumerable.Range(0, Math.Min(PerfCastConsumerReader.HoursPerWeek, lookahead_days * 24)).Select(i => lookaheadStart.AddHours(i)).ToList();
            var consumersTask = ReadConsumersAsync(
                postgres, server.ServerId, windowEnd.AddDays(-lookback_days), windowEnd, slots, consumerReads ?? PerfCastConsumerReader.Reads, cancellationToken);
            /* #10977: the plan_risk section as get_headroom_projection answers it at the save's as_of, under its own deadline. A read that fails
               or runs past it answers the failed state, which is saved as plan_risk_note, and the save goes on. */
            var planRiskTask = DarlingMcpHeadroomPlanRisk.ReadSectionAsync(
                postgres, server.ServerId, server.DisplayName, "save_perfcast_projection", windowEnd, lookback_days, DarlingMcpHeadroomPlanRisk.ReadSeconds, logger,
                cancellationToken);
            var memoryMb = await PerfCastConsumerReader.ReadMemoryMbAsync(postgres, server.ServerId, windowEnd, McpCommandDeadlines.ReadSeconds, cancellationToken);
            var (consumers, failedKinds) = await consumersTask;
            var (planRisk, planRiskNote) = PlanRiskOf((await planRiskTask).Node);

            var hours = HoursOf(projection);
            var cpuRow = HeadroomRowOf(CpuLimitName, summary);
            var headroom = cpuRow is null ? new List<PerfCastProjectionHeadroom>() : [cpuRow];
            var decision = DecisionOf(summary, projection.QueriesMultiplierApplied, lookaheadEnd);
            var whatIf = decision is null;

            var detail = DetailOf(computed, lookaheadEnd, failedKinds, cpuRow is null, decision, whatIf, planRisk, planRiskNote);
            var multipliers = JsonSerializer.Serialize(new
            {
                queries_requested = queries_multiplier,
                queries_applied = projection.QueriesMultiplierApplied,
            }, McpHelpers.JsonOptions);
            var inputs = new PerfCastProjectionInputs(
                Model, lookback_days, lookahead_days, LevelShiftWord(level_shift), projection.QueriesMultiplierApplied, projection.TodayCpuCount, memoryMb,
                database, multipliers, detail);

            var by = DarlingMcpServerActionTools.ActorOf();
            var id = await PerfCastSavedProjectionStore.SaveAsync(
                postgres, server.ServerId, clock, by, inputs, hours, consumers, headroom, McpCommandDeadlines.ReadSeconds, cancellationToken);
            logger?.LogInformation("MCP write save_perfcast_projection by {Identity}: {Server} projection {ProjectionId}", ReadCaller.WriteIdentity(), server.DisplayName, id);

            return JsonSerializer.Serialize(new
            {
                status = "saved",
                server = server.DisplayName,
                projection_id = id,
                saved_at = clock,
                saved_by = by,
                rows = new
                {
                    perfcast_saved_projections = 1,
                    perfcast_projection_hours = hours.Count,
                    perfcast_projection_consumers = consumers.Count,
                    perfcast_projection_headroom = headroom.Count,
                },
                decision = decision?.Sentence,
                what_if = whatIf,
                cpu = new
                {
                    state = DarlingMcpHeadroomTools.StateWord(summary.Headroom.State),
                    today_use_percent = summary.TodayUse,
                    limit = new { resource = summary.Limit.Resource, value = summary.Limit.Value, unit = summary.Limit.Unit, basis = summary.Limit.Basis },
                    headroom = DarlingMcpHeadroomTools.HeadroomNode(summary.Headroom),
                },
                consumers_note = ConsumersNote(failedKinds),
                plan_risk_note = planRiskNote,
                message = whatIf
                    ? "Saved as a what-if: the queries multiplier applied is not 1x, so it carries no decision and is never scored against what happened."
                    : "Saved. get_saved_perfcast_projections with this projection_id reads it back.",
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("save_perfcast_projection", ex);
        }
    }

    /// <summary>The level-step choice as saved: the word the caller gave, lower case, or null when none was given.</summary>
    private static string? LevelShiftWord(string? level_shift) =>
        string.IsNullOrWhiteSpace(level_shift) ? null : level_shift.Trim().ToLowerInvariant();

    /// <summary>Every projected hour of <see cref="CpuP95Metric"/> with its band, and of <see cref="CpuMeanMetric"/> with its band equal to its
    /// point. When the band is not measured the engine's band fields already equal the projection, so they are saved as given.</summary>
    internal static List<PerfCastProjectionHour> HoursOf(CpuProjection projection)
    {
        var hours = new List<PerfCastProjectionHour>(projection.Hours.Count * 2);
        foreach (var h in projection.Hours)
        {
            hours.Add(new PerfCastProjectionHour(CpuP95Metric, h.HourUtc, h.ProjectedP95, h.Lower80, h.Upper80, h.Lower95, h.Upper95));
            hours.Add(new PerfCastProjectionHour(CpuMeanMetric, h.HourUtc, h.ProjectedMean, h.ProjectedMean, h.ProjectedMean, h.ProjectedMean, h.ProjectedMean));
        }

        return hours;
    }

    /// <summary>One limit's headroom row from its summary, the one mapping every limit's row is built by: <paramref name="limitName"/>, the
    /// limit's unit and value, today's use, reached_at_multiplier, not_reached_up_to (the highest multiplier offered when the state is
    /// not_reached, else null) and reached_on (the summary's first hour over the limit). Null when the summary measured no use today, since a
    /// row's today_use is required: the caller states that in detail instead.</summary>
    internal static PerfCastProjectionHeadroom? HeadroomRowOf(string limitName, PerfCastSummary summary)
    {
        ArgumentNullException.ThrowIfNull(summary);
        var today = summary.TodayUse;
        if (today is null)
        {
            return null;
        }

        var h = summary.Headroom;
        return new PerfCastProjectionHeadroom(
            limitName, summary.Limit.Unit, today.Value, summary.Limit.Value, h.ReachedAtMultiplier,
            h.State == PerfCastHeadroomState.NotReached ? h.HighestMultiplierOffered : null,
            h.ReachedAtUtc is { } on ? PerfCastSavedProjectionStore.Utc(on) : null);
    }

    /// <summary>The decision a projection at 1x carries, in the shape the checks read.</summary>
    internal sealed record PerfCastDecision(string Metric, double Limit, bool Crosses, DateTime ByUtc, string? Weekday, string Sentence);

    /// <summary>The decision of a projection at 1x: it crosses exactly when the CPU headroom state is reached_at_today, by its first hour over
    /// the limit, on that hour's UTC weekday, as "crosses 80% CPU on Tuesdays by 12-20 UTC". Otherwise it does not cross by
    /// <paramref name="lookaheadEnd"/>, as "does not cross 80% CPU by 01-03 UTC". The sentence says UTC because the weekday and date are UTC's,
    /// which can differ from the server's own clock. A what-if (the queries multiplier applied is not 1, so the
    /// projection is not of today's workload) gets none: null, and it is never scored against what happened.</summary>
    internal static PerfCastDecision? DecisionOf(PerfCastSummary summary, double queriesMultiplierApplied, DateTime lookaheadEnd)
    {
        ArgumentNullException.ThrowIfNull(summary);
        if (queriesMultiplierApplied != 1.0)
        {
            return null;
        }

        var limit = summary.Limit.Value;
        var limitText = limit.ToString("0.#", CultureInfo.InvariantCulture);
        if (summary.Headroom.State == PerfCastHeadroomState.ReachedAtToday && summary.Headroom.ReachedAtUtc is { } reached)
        {
            var by = PerfCastSavedProjectionStore.Utc(reached);
            var weekday = by.DayOfWeek.ToString();
            return new PerfCastDecision(CpuP95Metric, limit, true, by, weekday,
                $"crosses {limitText}% CPU on {weekday}s by {by.ToString("MM-dd", CultureInfo.InvariantCulture)} UTC");
        }

        var end = PerfCastSavedProjectionStore.Utc(lookaheadEnd);
        return new PerfCastDecision(CpuP95Metric, limit, false, end, null,
            $"does not cross {limitText}% CPU by {end.ToString("MM-dd", CultureInfo.InvariantCulture)} UTC");
    }

    /// <summary>The detail JSON: the facts the projection states beyond the header's columns, the consumers note and the decision.</summary>
    private static string DetailOf(
        DarlingMcpHeadroomTools.HeadroomComputation computed, DateTime lookaheadEnd, IReadOnlyList<string> failedKinds, bool noHeadroomRow,
        PerfCastDecision? decision, bool whatIf, JsonElement? planRisk, string? planRiskNote)
    {
        var (_, windowEnd, read, projection) = computed;
        var summary = projection.Summary;
        var step = projection.LevelStep;
        var check = projection.Multiplier;
        return JsonSerializer.Serialize(new
        {
            as_of = windowEnd,
            lookahead_end = lookaheadEnd,
            metrics = new Dictionary<string, string>
            {
                [CpuP95Metric] = "the projected hourly 95th percentile CPU, percent of today's CPUs; inner is the 80% band, outer the 95% band",
                [CpuMeanMetric] = "the projected hourly mean CPU, percent of today's CPUs; the engine bands only the 95th percentile, so its band columns equal its point",
            },
            state = DarlingMcpHeadroomTools.StateWord(summary.Headroom.State),
            sentence = summary.Headroom.Sentence,
            quiet_sentence = summary.QuietSentence,
            low_confidence = summary.LowConfidence,
            band_measured = projection.BandMeasured,
            cpu_count_source = read.CpuCountSource,
            cpu_count_changes = projection.CpuCountChanges.Select(c => new { changed_at_utc = c.ChangedAtUtc, from = c.From, to = c.To }),
            cpu_count_changes_left_out = projection.CpuCountChangesLeftOut,
            cpu_count_sentence = projection.CpuCountSentence,
            level_step = step is null ? null : new
            {
                start_utc = step.StartUtc,
                end_utc = step.EndUtc,
                level_outside = step.LevelOutside,
                level_inside = step.LevelInside,
                treatment = step.Treatment == LevelShiftChoice.Unresolved ? "unresolved" : JsonNamingPolicy.SnakeCaseLower.ConvertName(step.Treatment.ToString()),
                sentence = step.Sentence,
            },
            assumptions = DarlingMcpHeadroomTools.AssumptionsOf(computed).Select(a => new { key = a.Key, sentence = a.Sentence }),
            multiplier_check = check is null ? null : new
            {
                passed = check.Passed,
                hours = check.Hours,
                slope = check.Slope,
                p95_slope = check.P95Slope,
                p95_fit_holds = check.P95FitHolds,
                p95_fit_failure = check.P95FitFailure == P95FitFailure.None ? null : JsonNamingPolicy.SnakeCaseLower.ConvertName(check.P95FitFailure.ToString()),
                in_sample_fit_error_points = check.InSampleError,
                busy_hour_fit_error_points = check.BusyHourError,
                highest_load = check.HighestLoad,
                highest_multiplier = check.HighestMultiplier,
                sentence = check.Sentence,
            },
            headroom_note = noHeadroomRow
                ? "No CPU headroom row: no counted hour in the 24 hours before the save, so today's use was not measured."
                : null,
            consumers_note = ConsumersNote(failedKinds),
            decision = decision is null ? null : new
            {
                metric = decision.Metric,
                limit = decision.Limit,
                crosses = decision.Crosses,
                by_utc = decision.ByUtc.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
                weekday = decision.Weekday,
                sentence = decision.Sentence,
            },
            what_if = whatIf,
            plan_risk = planRisk,
            plan_risk_note = planRiskNote,
        }, McpHelpers.JsonOptions);
    }

    /// <summary>#10977: the plan_risk section as saved. A section in any state but failed is saved whole as plan_risk, in the shape the live
    /// section answers. A failed one (its read threw or ran past its time) saves no plan_risk, and its sentence is saved as plan_risk_note.</summary>
    internal static (JsonElement? PlanRisk, string? Note) PlanRiskOf(object node)
    {
        ArgumentNullException.ThrowIfNull(node);
        var element = JsonSerializer.SerializeToElement(node, McpHelpers.JsonOptions);
        if (element.TryGetProperty("state", out var state) && state.ValueKind == JsonValueKind.String
            && string.Equals(state.GetString(), DarlingMcpHeadroomPlanRisk.StateFailed, StringComparison.Ordinal))
        {
            var sentence = element.TryGetProperty("sentence", out var s) && s.ValueKind == JsonValueKind.String ? s.GetString() : null;
            return (null, "Saved with no plan_risk, because its read failed or ran past its time: " + (sentence ?? "no reason was given."));
        }

        return (element, null);
    }

    /// <summary>The note that names the consumer kinds saved with no rows because their read failed or ran past its time, or null.</summary>
    internal static string? ConsumersNote(IReadOnlyList<string> failedKinds) => failedKinds.Count == 0
        ? null
        : "Saved with no rows, because the read failed or ran past its share of the time: " + string.Join(", ", failedKinds) + ".";

    /// <summary>Runs every consumer read at once under <see cref="ConsumerDeadline"/> and maps each hour of week to the lookahead hour that is
    /// its first occurrence. A read that throws or runs past the deadline adds its kinds to the failed list and nothing to the rows.</summary>
    private static async Task<(List<PerfCastProjectionConsumer> Rows, List<string> FailedKinds)> ReadConsumersAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyList<DateTime> slots,
        IReadOnlyList<PerfCastConsumerRead> reads, CancellationToken cancellationToken)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(ConsumerDeadline);
        var timeoutSeconds = (int)Math.Ceiling(ConsumerDeadline.TotalSeconds);
        var tasks = reads.Select(async r =>
        {
            try
            {
                /* #11067: each read is waited for only until the deadline, even on an open the store has not answered. */
                return (r, Rows: await StoreReadDeadline.WithinAsync(t => r.Read(postgres, serverId, start, end, timeoutSeconds, t), deadline.Token), Failed: false);
            }
            catch (Exception) when (!cancellationToken.IsCancellationRequested)
            {
                return (r, Rows: (IReadOnlyList<PerfCastHourOfWeekConsumer>)[], Failed: true);
            }
        }).ToList();
        var results = await Task.WhenAll(tasks);

        var slotOf = new Dictionary<int, DateTime>();
        foreach (var slot in slots)
        {
            slotOf.TryAdd(PerfCastConsumerReader.HourOfWeek(slot), slot);
        }

        var rows = new List<PerfCastProjectionConsumer>();
        var failed = new List<string>();
        foreach (var (read, found, didFail) in results)
        {
            if (didFail)
            {
                failed.AddRange(read.Kinds);
                continue;
            }

            foreach (var c in found)
            {
                if (slotOf.TryGetValue(c.HourOfWeek, out var hourStart))
                {
                    rows.Add(new PerfCastProjectionConsumer(hourStart, c.Kind, c.Rank, c.Name, c.Value, c.Share));
                }
            }
        }

        return (rows, failed);
    }
}
