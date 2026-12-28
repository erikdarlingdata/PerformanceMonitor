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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10535: the plan_risk section of <c>get_headroom_projection</c>: the plan risk read (<see cref="DarlingPlanRiskRead.ComputeAsync"/>, shared
/// with the Viewer's PerfCast tab) under the section's own deadline, cut to its bytes. Every listed query is a risk, never a forecast of the
/// plan SQL Server picks.
/// </summary>
internal static class DarlingMcpHeadroomPlanRisk
{
    /// <summary>A PostgreSQL target: no SQL Server plan is collected, and the engine is not called.</summary>
    internal const string StateNotCollected = "not_collected";

    /// <summary>The read threw or ran past its own deadline. The rest of the answer is complete.</summary>
    internal const string StateFailed = "failed";

    /// <summary>The section's own deadline in seconds: one bound over every statement and every parse. The sections after limits read
    /// together (#11048), each under its own deadline armed when it starts, so plan_risk takes the ceilings' and the resize section's bound
    /// and does not lengthen the call past theirs (#11200).</summary>
    internal const int ReadSeconds = DarlingMcpHeadroomCeilings.ReadSeconds;

    /// <summary>The most the section takes in the reply, in bytes. Past it the section lists one fewer query at a time.</summary>
    internal const int SectionBytes = 4 * 1024;

    /// <summary>The largest plan the section parses (<see cref="DarlingPlanRiskRead.PlanRiskMaxParseBytes"/>).</summary>
    internal const long PlanRiskMaxParseBytes = DarlingPlanRiskRead.PlanRiskMaxParseBytes;

    /// <summary>The share of the default pool's regular semaphore target one query can be granted when the store holds no cap for the default workload group (<see cref="DarlingPlanRiskRead.GrantCapPercent"/>, #11042).</summary>
    internal const int GrantCapPercent = DarlingPlanRiskRead.GrantCapPercent;

    /// <summary>Test seam (#10535): runs just before the plans are parsed with the token the section reads under, so a test can fail or
    /// stall it.</summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> TestOnlyBeforePlanParse = new();

    /// <summary>Test seam (#11039): runs just before the plan read, so a test can hold it. It gets the plan read's token, linked to the
    /// section's and also cancelled when the line read fails while the plan read runs (#11320).</summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> TestOnlyBeforePlansRead = new();

    /// <summary>Test seam (#11039): runs at the start of the spills read with its own token, so a test can hold it.</summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> TestOnlyBeforeSpillsRead = new();

    /// <summary>Test seam (#11212): runs just before the semaphore read with that read's token, so a test can hold it.</summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> TestOnlyBeforeSemaphoresRead = new();

    /// <summary>Test seam (#11039): the spills read's own deadline. Null takes <see cref="DarlingPlanRiskRead.SpillsReadSeconds"/>.</summary>
    internal static readonly AsyncLocal<TimeSpan?> TestOnlySpillsReadDeadline = new();

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", Inv) : null;

    /// <summary>The section as the reply carries it and the engine's answer it was fitted from (null on a state the engine did not
    /// answer), so the reply can cut it again.</summary>
    internal sealed record PlanRiskSection(object Node, PlanRiskResult? Result);

    /// <summary>
    /// One projection's section over <paramref name="lookbackDays"/> ending <paramref name="windowEnd"/>. A PostgreSQL target answers
    /// <see cref="StateNotCollected"/>, a throw or a run past <paramref name="commandTimeoutSeconds"/> answers
    /// <see cref="StateFailed"/>, only caller cancellation propagates. Null <paramref name="knownEngineKind"/> reads it here.
    /// <paramref name="toolName"/> names the caller in warnings. <paramref name="cpuSampleHours"/> (#11048) saves re-reading raw
    /// CPU rows. <paramref name="lineBesidePlans"/> (#11212) reads semaphores and grant cap beside the plans (three connections).
    /// </summary>
    internal static async Task<PlanRiskSection> ReadSectionAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string toolName, DateTime windowEnd, int lookbackDays, int commandTimeoutSeconds,
        ILogger? logger, CancellationToken cancellationToken, EngineKindRead? knownEngineKind = null, IReadOnlyCollection<DateTime>? cpuSampleHours = null,
        bool lineBesidePlans = false)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(commandTimeoutSeconds));
        var token = deadline.Token;
        var rollupsOf = DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value;
        var beforePlanParse = TestOnlyBeforePlanParse.Value;
        var beforePlansRead = TestOnlyBeforePlansRead.Value;
        var beforeSpillsRead = TestOnlyBeforeSpillsRead.Value;
        var spillsReadDeadline = TestOnlySpillsReadDeadline.Value;
        var beforeSemaphoresRead = TestOnlyBeforeSemaphoresRead.Value;
        try
        {
            /* #11067: the section stops waiting at its deadline, even on an open the store has not answered. */
            return await StoreReadDeadline.WithinAsync(async t =>
            {
                var engineKind = knownEngineKind is { } known
                    ? known.Kind
                    : await DarlingSqlLimitsReader.ReadEngineKindAsync(postgres, serverId, commandTimeoutSeconds, t);
                if (MonitoredEngineKind.IsPostgres(engineKind))
                {
                    return new PlanRiskSection(Status(StateNotCollected,
                        $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, which collects no SQL Server plans, so no plan risks are given. This is a permanent engine gap, not a collection outage."), null);
                }

                /* #10977: the read is shared with the Viewer's PerfCast tab (DarlingPlanRiskRead), so both answer the same queries. */
                var result = await DarlingPlanRiskRead.ComputeAsync(
                    postgres, serverId, windowEnd, lookbackDays, commandTimeoutSeconds, rollupsOf,
                    beforePlanParse, t, beforePlansRead, beforeSpillsRead, spillsReadDeadline, cpuSampleHours: cpuSampleHours,
                    beforeSemaphoresRead: beforeSemaphoresRead, lineBesidePlans: lineBesidePlans);
                return new PlanRiskSection(Fitted(result, SectionBytes), result);
            }, token);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "{Tool}: the plan risk read for server {ServerId} failed; the answer goes without its plan risks.", toolName, serverId);
            var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException || ex is OperationCanceledException;
            return new(Status(StateFailed, timedOut
                ? string.Create(Inv, $"The plan risk read timed out after {commandTimeoutSeconds} s, so no plan risks are given. The CPU answer is complete.")
                : $"The plan risk read failed ({DarlingPlanRiskRead.FailureName(ex)}), so no plan risks are given. The CPU answer is complete."), null);
        }
    }

    /// <summary>The candidates in rank order (<see cref="DarlingPlanRiskRead.Ranked"/>).</summary>
    internal static List<PlanRiskCandidateCpu> Ranked(IReadOnlyList<PlanRiskCandidateCpu> ranked) => DarlingPlanRiskRead.Ranked(ranked);

    /// <summary>The per-query grant cap in KB (<see cref="DarlingPlanRiskRead.LineKb"/>).</summary>
    internal static long? LineKb(IReadOnlyList<ResourceSemaphoreRow> rows) => DarlingPlanRiskRead.LineKb(rows);

    /// <summary>The newest snapshot's row the line reads (<see cref="DarlingPlanRiskRead.LineRow"/>).</summary>
    internal static ResourceSemaphoreRow? LineRow(IReadOnlyList<ResourceSemaphoreRow> rows) => DarlingPlanRiskRead.LineRow(rows);

    /// <summary>The spill_reach_note (<see cref="DarlingPlanRiskRead.SpillReachNote"/>).</summary>
    internal static string? SpillReachNote(DateTime? spillFloor, DateTime start, DateTime end) => DarlingPlanRiskRead.SpillReachNote(spillFloor, start, end);

    private static readonly object Range = new { from = 1.1, to = 10.0, step = 0.1 };

    private static object[] LeftOutNode(IReadOnlyList<PlanRiskLeftOut> leftOut) =>
        leftOut.Select(l => (object)new { signal = l.Signal, reason = l.Reason }).ToArray();

    /// <summary>A section the engine did not answer, in <see cref="Node"/>'s shape: nothing judged, so no query listed.</summary>
    internal static object Status(string state, string sentence) => new
    {
        state,
        sentence,
        next_call = (string?)null,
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
        spills_known_from_utc = (string?)null,
        spills_read = false,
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

    /// <summary>The queries_note when the reply budget lists <paramref name="shown"/> of <paramref name="listed"/> queries, in the singular
    /// at 1 (#11072).</summary>
    private static string QueriesNote(int shown, int listed, int leftOff) => string.Create(Inv,
        $"The reply budget listed {shown} of the {listed} {(listed == 1 ? "query" : "queries")} the section shows, so queries_left_off counts {leftOff} flagged {(leftOff == 1 ? "query" : "queries")} left off the list.");

    /// <summary>The engine's answer with its first <paramref name="shown"/> queries listed.</summary>
    internal static object Node(PlanRiskResult result, int shown) => new
    {
        state = result.State,
        sentence = result.Sentence,
        // #13191: the sentence is printed to a reader, so the tool that lists the plans too large to read is named here.
        next_call = result.PlansTooLarge > 0 ? "get_oversized_plan_backlog lists the plans too large to read." : null,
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
            other_databases = q.OtherDatabases,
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
            ? QueriesNote(shown, result.Queries.Count, result.QueriesLeftOff + result.Queries.Count - shown)
            : null,
        spill_reach_note = result.SpillReachNote,
        spills_known_from_utc = Format(result.SpillsKnownFromUtc),
        /* #11039: false when the spills read passed its own deadline, so no query's spill fields are read. */
        spills_read = result.SpillsRead,
        left_out = LeftOutNode(result.LeftOut),
        assumptions = result.Assumptions.Select(a => new { key = a.Key, sentence = a.Sentence }).ToList(),
    };
}

