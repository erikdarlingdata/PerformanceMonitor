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
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10535: the plan_risk section of <c>get_headroom_projection</c>. The server's 10 queries with the most CPU over the lookback's hours
/// holding a CPU sample (ranked in the store by <see cref="DarlingHeadroomReader.ReadPlanRiskCandidatesAsync(NpgsqlDataSource, int, DateTime, DateTime, IReadOnlyList{DateTime}, int, int, CancellationToken)"/>
/// on the relation the ceilings read takes for the query kind), each one's plan from its newest
/// <see cref="DarlingHeadroomReader.PlanRiskRecentRows"/> samples at or before as_of, parsed and reduced to its grant facts
/// (<see cref="PlanRiskFacts.From"/>), its spilling query_stats rows in the spill reach, and the per-query grant cap read through
/// <see cref="DarlingResourceSemaphoreReader.GetLatestAsync"/>, go to the pure <see cref="PlanRiskEngine"/>. Every listed query is a risk,
/// never a forecast of the plan SQL Server picks.
/// </summary>
internal static class DarlingMcpHeadroomPlanRisk
{
    /// <summary>A PostgreSQL target: no SQL Server plan is collected, and the engine is not called.</summary>
    internal const string StateNotCollected = "not_collected";

    /// <summary>The read threw or ran past its own deadline. The rest of the answer is complete.</summary>
    internal const string StateFailed = "failed";

    /// <summary>The section's own deadline in seconds: one bound over every statement and every parse, shorter than the ceilings' 15 s
    /// because the sections run one after another.</summary>
    internal const int ReadSeconds = 10;

    /// <summary>The most the section takes in the reply, in bytes. Past it the section lists one fewer query at a time.</summary>
    internal const int SectionBytes = 4 * 1024;

    /// <summary>The largest plan the section parses, in UTF-8 bytes of its text: 4 times the capture cap's figure (2 MB). The capture cap is
    /// measured in the collector's own unit, so this is a bound on the text the parser reads, not a multiple of the cap in its unit. A
    /// larger plan counts in plans_too_large, so one huge plan cannot spend the deadline.</summary>
    internal const long PlanRiskMaxParseBytes = 4L * QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes;

    /// <summary>The share of the default pool's regular semaphore target one query can be granted: the Resource Governor default
    /// request_max_memory_grant_percent (workload groups are not collected).</summary>
    internal const int GrantCapPercent = 25;

    /// <summary>Test seam (#10535): runs just before the plans are parsed with the token the section reads under, so a test can fail or
    /// stall it.</summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> TestOnlyBeforePlanParse = new();

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", Inv) : null;

    /// <summary>The section as the reply carries it and the engine's answer it was fitted from (null on a state the engine did not
    /// answer), so the reply can cut it again.</summary>
    internal sealed record PlanRiskSection(object Node, PlanRiskResult? Result);

    /// <summary>
    /// The section for one projection over [<paramref name="windowEnd"/> - <paramref name="lookbackDays"/>, <paramref name="windowEnd"/>].
    /// A PostgreSQL target answers <see cref="StateNotCollected"/>, a read that throws or runs past <paramref name="commandTimeoutSeconds"/>
    /// answers <see cref="StateFailed"/>, and only the caller's own cancellation propagates. <paramref name="knownEngineKind"/> is the
    /// engine kind the limits read found, null reads it here.
    /// </summary>
    internal static async Task<PlanRiskSection> ReadSectionAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, int lookbackDays, int commandTimeoutSeconds,
        ILogger? logger, CancellationToken cancellationToken, EngineKindRead? knownEngineKind = null)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(commandTimeoutSeconds));
        var token = deadline.Token;
        try
        {
            var engineKind = knownEngineKind is { } known
                ? known.Kind
                : await DarlingSqlLimitsReader.ReadEngineKindAsync(postgres, serverId, commandTimeoutSeconds, token);
            if (MonitoredEngineKind.IsPostgres(engineKind))
            {
                return new(Status(StateNotCollected,
                    $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, which collects no SQL Server plans, so no plan risks are given. This is a permanent engine gap, not a collection outage."), null);
            }

            var end = DateTime.SpecifyKind(windowEnd, DateTimeKind.Utc);
            var start = end.AddDays(-lookbackDays);
            var hours = Enumerable.Range(0, lookbackDays * 24 + 1)
                .Select(i => CpuHeadroomEngine.HourOf(start).AddHours(i))
                .Where(h => h < end)
                .ToList();
            /* One ranking statement in the store over the hours holding a CPU sample: no other section reads the query kind at every hour
               of the lookback (ceilings reads only the crossing hours of the week), so there is no read to share. */
            var rollupsOf = DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value;
            var ranked = rollupsOf is null
                ? await DarlingHeadroomReader.ReadPlanRiskCandidatesAsync(
                    postgres, serverId, start, end, hours, DarlingHeadroomReader.PlanRiskCandidates, commandTimeoutSeconds, token)
                : await DarlingHeadroomReader.ReadPlanRiskCandidatesAsync(
                    postgres, serverId, start, end, hours, DarlingHeadroomReader.PlanRiskCandidates, commandTimeoutSeconds,
                    async (source, ct) => (await rollupsOf(source, ct)).Coverage, token);
            var top = Ranked(ranked);
            if (top.Count == 0)
            {
                var none = PlanRiskEngine.Compute(new PlanRiskRequest([], null));
                return new(Fitted(none, SectionBytes), none);
            }

            var hashes = top.Select(t => t.Hash).ToList();
            var read = await DarlingHeadroomReader.ReadPlanRiskPlansAsync(
                postgres, serverId, hashes, start, end, QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes, commandTimeoutSeconds, token);
            var plans = read.Plans;
            var semaphores = await DarlingResourceSemaphoreReader.GetLatestAsync(postgres, serverId, start, end, commandTimeoutSeconds, token);
            long? storeLine = LineKb(semaphores);
            DateTime? storeLineSnapshot = LineRow(semaphores)?.CollectionTime;
            var spillFloor = await DarlingHeadroomReader.ReadSpillReachFloorAsync(postgres, start, DateTime.UtcNow, rollupsOf, token);
            var spillFrom = spillFloor is { } floor && floor > start ? floor : start;
            var spills = await DarlingHeadroomReader.ReadPlanRiskSpillsAsync(postgres, serverId, hashes, spillFrom, end, commandTimeoutSeconds, token);

            if (TestOnlyBeforePlanParse.Value is { } seam)
            {
                await seam(token);
            }

            var candidates = new List<PlanRiskCandidate>(top.Count);
            for (int i = 0; i < top.Count; i++)
            {
                token.ThrowIfCancellationRequested();
                var (hash, cpuMs) = top[i];
                plans.TryGetValue(hash, out var stored);
                PlanRiskPlanFacts? facts = null;
                bool tooLarge = stored?.TooLarge == true;
                if (stored?.Xml is { } xml)
                {
                    if (Encoding.UTF8.GetByteCount(xml) > PlanRiskMaxParseBytes)
                    {
                        tooLarge = true;
                    }
                    else
                    {
                        /* The parser never throws on a bad plan: it sets ParseError. One that errs, or that it reads no statement from,
                           is not judged and counts in plans_missing. */
                        var parsed = ShowPlanParser.Parse(xml, token);
                        facts = parsed.ParseError is not null || !parsed.Batches.Any(b => b.Statements.Count > 0) ? null : PlanRiskFacts.From(parsed);
                    }
                }

                spills.TryGetValue(hash, out var spill);
                candidates.Add(new PlanRiskCandidate(hash, stored?.DatabaseName, Math.Round(cpuMs, 1), i + 1, facts, tooLarge,
                    spill?.Executions ?? 0, spill?.LastSpillUtc, spill?.Spills ?? 0));
            }

            var result = PlanRiskEngine.Compute(new PlanRiskRequest(candidates, storeLine, read.LargestGrantGivenKb, SpillReachNote(spillFloor, start, end), storeLineSnapshot,
                StoreSnapshotRead: semaphores.Count > 0));
            return new(Fitted(result, SectionBytes), result);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "get_headroom_projection: the plan risk read for server {ServerId} failed; the answer goes without its plan risks.", serverId);
            var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException || ex is OperationCanceledException;
            return new(Status(StateFailed, timedOut
                ? string.Create(Inv, $"The plan risk read timed out after {commandTimeoutSeconds} s, so no plan risks are given. The CPU answer is complete.")
                : $"The plan risk read failed ({ex.GetType().Name}), so no plan risks are given. The CPU answer is complete."), null);
        }
    }

    /// <summary>The candidates in rank order: the store's picks with a hash, most CPU first, ties to the smaller hash by ordinal, at most
    /// <see cref="DarlingHeadroomReader.PlanRiskCandidates"/>.</summary>
    internal static List<(string Hash, double CpuMs)> Ranked(IReadOnlyList<PlanRiskCandidateCpu> ranked) =>
        ranked
            .Where(c => c.QueryHash.Length > 0)
            .Select(c => (Hash: c.QueryHash, c.CpuMs))
            .OrderByDescending(c => c.CpuMs)
            .ThenBy(c => c.Hash, StringComparer.Ordinal)
            .Take(DarlingHeadroomReader.PlanRiskCandidates)
            .ToList();

    /// <summary>The per-query grant cap in KB: <see cref="GrantCapPercent"/>% of target_memory_mb on the default pool's (pool_id 2) regular
    /// semaphore (resource_semaphore_id 0) in the newest snapshot, null when there is no such row or its target is not above 0.</summary>
    internal static long? LineKb(IReadOnlyList<ResourceSemaphoreRow> rows) =>
        LineRow(rows) is { } regular ? (long)Math.Floor(regular.TargetMemoryMb * 1024.0 * GrantCapPercent / 100.0) : null;

    /// <summary>The newest snapshot's row <see cref="LineKb"/> reads (the default pool's regular semaphore with a target above 0), whose
    /// collection time the line names as snapshot_utc, or null when there is none.</summary>
    internal static ResourceSemaphoreRow? LineRow(IReadOnlyList<ResourceSemaphoreRow> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var regular = rows.FirstOrDefault(r => r.PoolId == 2 && r.ResourceSemaphoreId == 0);
        return regular is null || !(regular.TargetMemoryMb > 0) ? null : regular;
    }

    /// <summary>The spill_reach_note when the spill source reaches less of the lookback than the section read: spills read raw query_stats
    /// only, and the floor is the one the ceilings spill links take (<see cref="DarlingHeadroomReader.ReadSpillReachFloorAsync"/>): the
    /// oldest raw query_stats row the store's coverage probe measured, else the raw tier's retention back from now, kept inside the raw
    /// window get_query_trend serves. Null when it reaches the whole lookback.</summary>
    internal static string? SpillReachNote(DateTime? spillFloor, DateTime start, DateTime end)
    {
        if (spillFloor is not { } floor || floor <= start)
        {
            return null;
        }

        int lookbackHours = (int)Math.Round((end - start).TotalHours);
        int coveredHours = floor >= end ? 0 : (int)Math.Floor((end - floor).TotalHours);
        return string.Create(Inv,
            $"Spills are read from raw query_stats only, back to {Format(floor)}: the later of the oldest raw row this store keeps (else its raw retention back from now) and the raw window get_query_trend serves, as the ceilings spill links read them. They cover the last {coveredHours} of the section's {lookbackHours} hours, and a spill before that is not judged.");
    }

    private static readonly object Range = new { from = 1.1, to = 10.0, step = 0.1 };

    private static object[] LeftOutNode(IReadOnlyList<PlanRiskLeftOut> leftOut) =>
        leftOut.Select(l => (object)new { signal = l.Signal, reason = l.Reason }).ToArray();

    /// <summary>A section the engine did not answer, in <see cref="Node"/>'s shape: nothing judged, so no query listed.</summary>
    internal static object Status(string state, string sentence) => new
    {
        state,
        sentence,
        range = Range,
        queries_checked = 0,
        plans_parsed = 0,
        plans_without_line = 0,
        plans_missing = 0,
        plans_too_large = 0,
        largest_grant_given_kb = (long?)null,
        queries = Array.Empty<object>(),
        queries_left_off = 0,
        queries_note = (string?)null,
        spill_reach_note = (string?)null,
        left_out = LeftOutNode([PlanRiskEngine.SeekTippingPointLeftOut]),
        assumptions = Array.Empty<object>(),
    };

    /// <summary><paramref name="result"/>'s node cut to <paramref name="maxBytes"/>: while it passes them it lists one fewer query (the last
    /// listed), down to <paramref name="floor"/>, and queries_note counts the queries the cut left off.</summary>
    internal static object Fitted(PlanRiskResult result, int maxBytes, int floor = 0)
    {
        ArgumentNullException.ThrowIfNull(result);
        int shown = result.Queries.Count;
        var node = Node(result, shown);
        while (shown > floor && JsonSerializer.SerializeToUtf8Bytes(node, McpHelpers.JsonOptions).Length > maxBytes)
        {
            shown--;
            node = Node(result, shown);
        }

        return node;
    }

    /// <summary>The engine's answer with its first <paramref name="shown"/> queries listed.</summary>
    internal static object Node(PlanRiskResult result, int shown) => new
    {
        state = result.State,
        sentence = result.Sentence,
        range = Range,
        queries_checked = result.QueriesChecked,
        plans_parsed = result.PlansParsed,
        plans_without_line = result.PlansWithoutLine,
        plans_missing = result.PlansMissing,
        plans_too_large = result.PlansTooLarge,
        largest_grant_given_kb = result.LargestGrantGivenKb,
        queries = result.Queries.Take(shown).Select(q => new
        {
            query_hash = q.QueryHash,
            database_name = q.DatabaseName,
            cpu_ms = q.CpuMs,
            cpu_rank = q.Rank,
            signal = q.Signal,
            state = q.State,
            crossing_multiplier = q.CrossingMultiplier,
            /* snapshot_utc only on the store's line: the semaphore snapshot its kb was read from. Any other line has no snapshot. */
            line = q.LineSource == PlanRiskEngine.LineSourceSemaphore
                ? new { kind = q.LineKind, kb = q.LineKb, source = q.LineSource, snapshot_utc = Format(q.LineSnapshotUtc) }
                : (object)new { kind = q.LineKind, kb = q.LineKb, source = q.LineSource },
            today_kb = q.TodayKb,
            projected_kb = q.ProjectedKb,
            spills = q.Spills,
            executions_in_spill_intervals = q.SpillExecutions,
            last_spill_utc = Format(q.LastSpillUtc),
            plan_kind = q.PlanKind,
            memory_operators = q.MemoryOperators,
            sentence = q.Sentence,
        }).ToList(),
        queries_left_off = result.QueriesLeftOff + result.Queries.Count - shown,
        queries_note = shown < result.Queries.Count
            ? string.Create(Inv, $"The reply budget listed {shown} of the {result.Queries.Count} queries the section shows, so queries_left_off counts {result.QueriesLeftOff + result.Queries.Count - shown} flagged queries left off the list.")
            : null,
        spill_reach_note = result.SpillReachNote,
        left_out = LeftOutNode(result.LeftOut),
        assumptions = result.Assumptions.Select(a => new { key = a.Key, sentence = a.Sentence }).ToList(),
    };
}

/// <summary>
/// #10535: the grant facts of one parsed plan. The query's grant is the statement with the largest SerialDesiredMemoryKB (one grant per
/// query hash). Its memory consumers are its Sort and Hash Match operators, a TopN Sort left out (its memory is bounded by N rows). A
/// consumer's input grows with data when its input (a Sort's subtree, a Hash Match's build input, its first child) holds a scan or seek with
/// a table cardinality and at least <see cref="GrowingAccessMinimumRows"/> estimated rows.
/// </summary>
internal static class PlanRiskFacts
{
    /// <summary>The fewest estimated rows of a base object access that grows with data. A point seek reads fewer.</summary>
    internal const double GrowingAccessMinimumRows = 1000;

    internal static PlanRiskPlanFacts From(ParsedPlan plan)
    {
        ArgumentNullException.ThrowIfNull(plan);
        var statements = plan.Batches.SelectMany(b => b.Statements).ToList();
        bool actual = statements.Any(s => s.MemoryGrant?.HasMaxUsedMemory == true);
        var chosen = statements
            .Where(s => s.MemoryGrant is not null)
            .OrderByDescending(s => s.MemoryGrant!.SerialDesiredMemoryKB)
            .FirstOrDefault();
        if (chosen is null)
        {
            return new PlanRiskPlanFacts(0, 0, false, null, actual, []);
        }

        var consumers = new List<PlanNode>();
        if (chosen.RootNode is { } root)
        {
            Collect(root, consumers);
        }

        long? available = chosen.HardwareProperties is { EstimatedAvailableMemoryGrant: > 0 } hw ? hw.EstimatedAvailableMemoryGrant : null;
        return new PlanRiskPlanFacts(
            chosen.MemoryGrant!.SerialRequiredMemoryKB,
            chosen.MemoryGrant.SerialDesiredMemoryKB,
            consumers.Any(InputGrows),
            available,
            actual,
            consumers.Select(c => c.PhysicalOp).Distinct(StringComparer.Ordinal).Take(3).ToList());
    }

    /// <summary>Is <paramref name="node"/> a memory consumer: a Sort or Hash Match that is not a TopN Sort?</summary>
    internal static bool IsConsumer(PlanNode node) =>
        (string.Equals(node.PhysicalOp, "Sort", StringComparison.Ordinal) || string.Equals(node.PhysicalOp, "Hash Match", StringComparison.Ordinal))
        && !IsTopNSort(node.LogicalOp);

    /// <summary>A TopN Sort: the parser names a TopSort element's logical operator "Top N Sort", and showplan's own attribute is
    /// "TopN Sort".</summary>
    private static bool IsTopNSort(string logicalOp) =>
        string.Equals(logicalOp, "Top N Sort", StringComparison.Ordinal) || string.Equals(logicalOp, "TopN Sort", StringComparison.Ordinal);

    /// <summary>A Top or Top N operator with a fixed row count, or a node whose estimate carries a row goal. A TOP PERCENT returns a share
    /// of its input and a TOP WITH TIES returns every row tied with the last, so their rows grow with the data and neither bounds the walk
    /// (#10978).</summary>
    private static bool BoundsRows(PlanNode node) =>
        ((string.Equals(node.PhysicalOp, "Top", StringComparison.Ordinal)
          || string.Equals(node.LogicalOp, "Top", StringComparison.Ordinal)
          || IsTopNSort(node.LogicalOp))
         && !node.IsPercent
         && !node.WithTies)
        || node.EstimateRowsWithoutRowGoal > 0;

    private static void Collect(PlanNode node, List<PlanNode> consumers)
    {
        var stack = new Stack<PlanNode>();
        stack.Push(node);
        while (stack.Count > 0)
        {
            var n = stack.Pop();
            if (IsConsumer(n))
            {
                consumers.Add(n);
            }

            for (int i = n.Children.Count - 1; i >= 0; i--)
            {
                stack.Push(n.Children[i]);
            }
        }
    }

    /// <summary>Does the consumer's input hold a growing base object access? The walk stops at a Top or Top N operator with a fixed row count
    /// (not PERCENT, not WITH TIES) and at a node carrying a row goal (EstimateRowsWithoutRowGoal): the rows above it are bounded by the TOP or the goal, not by the table, so a scan
    /// below it does not make the consumer's input grow.</summary>
    internal static bool InputGrows(PlanNode consumer)
    {
        var inputs = string.Equals(consumer.PhysicalOp, "Hash Match", StringComparison.Ordinal)
            ? consumer.Children.Take(1)
            : consumer.Children;
        var stack = new Stack<PlanNode>(inputs);
        while (stack.Count > 0)
        {
            var n = stack.Pop();
            if (BoundsRows(n))
            {
                continue;
            }

            if (n.HasTableCardinality && n.EstimateRows >= GrowingAccessMinimumRows
                && (n.PhysicalOp.Contains("Scan", StringComparison.Ordinal) || n.PhysicalOp.Contains("Seek", StringComparison.Ordinal)))
            {
                return true;
            }

            foreach (var child in n.Children)
            {
                stack.Push(child);
            }
        }

        return false;
    }
}
