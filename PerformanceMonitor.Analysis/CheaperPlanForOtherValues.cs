/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// A query whose newest plan costs at least twice the CPU of an older one, where the two were compiled for different parameter
/// values. PLAN_REGRESSION leaves it out, and the query's own BAD_ACTOR fact carries the two figures instead (#14426).
/// </summary>
public sealed record CheaperPlanForOtherValues(string DatabaseName, string QueryHash, double CurrentCpuUs, double CheaperCpuUs)
{
    /// <summary>BAD_ACTOR metadata: average CPU a run of the query's newest plan, in ms.</summary>
    public const string CurrentPlanKey = "current_plan_avg_cpu_ms";

    /// <summary>BAD_ACTOR metadata: average CPU a run of the cheaper plan, in ms.</summary>
    public const string CheaperPlanKey = "cheaper_plan_avg_cpu_ms";

    private const string BadActorPrefix = "BAD_ACTOR_";
    private const double MinCpuFactor = 2;

    /// <summary>
    /// Adds a judged pair of plans to <paramref name="found"/> when the plan check dropped it for its values alone and its CPU at
    /// least doubled. One entry per database and hash: the one with the larger CPU gap. A secondary replica's pair is not added: the
    /// BAD_ACTOR fact comes from the plan cache of the primary, the only replica whose Query Store is collected.
    /// </summary>
    public static void Record(
        List<CheaperPlanForOtherValues> found, PlanInputOutcome outcome, string databaseName, string? queryHash,
        string? replicaRole, double currentCpuUs, double cheaperCpuUs)
    {
        if (outcome != PlanInputOutcome.DropValuesOnly || string.IsNullOrEmpty(queryHash)
            || !FactRemediation.IsPrimaryReplicaRow(replicaRole) || cheaperCpuUs <= 0 || currentCpuUs < cheaperCpuUs * MinCpuFactor)
            return;

        var entry = new CheaperPlanForOtherValues(databaseName, queryHash, currentCpuUs, cheaperCpuUs);
        var at = found.FindIndex(e => e.IsFor(databaseName, queryHash));
        if (at < 0)
            found.Add(entry);
        else if (entry.CurrentCpuUs - entry.CheaperCpuUs > found[at].CurrentCpuUs - found[at].CheaperCpuUs)
            found[at] = entry;
    }

    /// <summary>
    /// Puts the two figures on the BAD_ACTOR fact of each query in <paramref name="found"/>. Call it after every collector of the
    /// pass ended, because the plan check and the BAD_ACTOR read can run side by side.
    /// </summary>
    public static void AttachToBadActors(IReadOnlyList<CheaperPlanForOtherValues>? found, IEnumerable<Fact> facts)
    {
        if (found is null || found.Count == 0)
            return;

        foreach (var fact in facts)
        {
            if (!fact.Key.StartsWith(BadActorPrefix, StringComparison.Ordinal))
                continue;

            var queryHash = fact.Key[BadActorPrefix.Length..];
            foreach (var entry in found)
            {
                if (!entry.IsFor(fact.DatabaseName, queryHash))
                    continue;

                fact.Metadata[CurrentPlanKey] = entry.CurrentCpuUs / 1000.0;
                fact.Metadata[CheaperPlanKey] = entry.CheaperCpuUs / 1000.0;
                break;
            }
        }
    }

    private bool IsFor(string? databaseName, string queryHash) =>
        string.Equals(DatabaseName, databaseName, StringComparison.Ordinal)
        && string.Equals(QueryHash, queryHash, StringComparison.OrdinalIgnoreCase);
}
