/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>#12805: showplan XML as the JSON the web draws. A figure the plan lacks is null, never 0.</summary>
public static class PlanTreeView
{
    public const int OperatorCap = 1_000;
    public const int StatementTextCap = 2_000;

    /// <summary>Null when the parser cannot read the plan or it holds no operators.</summary>
    public static JsonObject? Build(string xml, AnalyzerConfig? config = null, CancellationToken cancellationToken = default)
    {
        var plan = ShowPlanParser.Parse(xml, cancellationToken);
        if (!string.IsNullOrWhiteSpace(plan.ParseError)) return null;
        PlanAnalysisPipeline.Run(plan, config, null, cancellationToken);

        var statements = new JsonArray();
        var shown = 0;
        var total = 0;
        foreach (var statement in PlanStatements.EnumerateAll(plan).Where(s => s.RootNode != null))
        {
            var nodes = new List<(PlanNode Node, int Depth)>();
            Collect(statement.RootNode!, 0, nodes);
            total += nodes.Count;
            var taken = nodes.Take(OperatorCap - shown).ToList();
            shown += taken.Count;
            statements.Add(Statement(statement, nodes, taken));
        }

        if (statements.Count == 0) return null;
        return new JsonObject
        {
            ["statements"] = statements,
            ["operatorsTotal"] = total,
            ["operatorsShown"] = shown,
        };
    }

    private static void Collect(PlanNode node, int depth, List<(PlanNode, int)> into)
    {
        into.Add((node, depth));
        foreach (var child in node.Children)
            Collect(child, depth + 1, into);
    }

    private static JsonObject Statement(PlanStatement s, List<(PlanNode Node, int Depth)> all, List<(PlanNode Node, int Depth)> taken)
    {
        var text = s.StatementText ?? "";
        var cut = text.Length > StatementTextCap;
        if (cut) text = text[..(char.IsHighSurrogate(text[StatementTextCap - 1]) ? StatementTextCap - 1 : StatementTextCap)];

        var actual = all.Any(n => n.Node.HasActualStats);
        var hottest = actual
            ? taken.Where(n => OwnMs(n.Node) > 0).OrderByDescending(n => OwnMs(n.Node)).Select(n => n.Node).FirstOrDefault()
            : taken.Where(n => !n.Node.OperatorCostUnknown && n.Node.CostPercent > 0).OrderByDescending(n => n.Node.CostPercent).Select(n => n.Node).FirstOrDefault();

        var warnings = s.PlanWarnings.Concat(all.SelectMany(n => n.Node.Warnings))
            .OrderByDescending(w => w.Severity)
            .ThenByDescending(w => w.MaxBenefitPercent ?? -1);

        var grant = s.MemoryGrant;
        return new JsonObject
        {
            ["text"] = text,
            ["textCut"] = cut,
            ["type"] = s.StatementType,
            ["cost"] = Finite(s.StatementSubTreeCost),
            ["dop"] = s.HasDegreeOfParallelism ? s.DegreeOfParallelism : null,
            ["actual"] = actual,
            ["memoryGrant"] = grant == null ? null : new JsonObject
            {
                ["requestedKb"] = Positive(grant.RequestedMemoryKB),
                ["grantedKb"] = Positive(grant.GrantedMemoryKB),
                ["maxUsedKb"] = grant.HasMaxUsedMemory ? grant.MaxUsedMemoryKB : null,
                ["desiredKb"] = Positive(grant.DesiredMemoryKB),
            },
            ["warnings"] = Warnings(warnings),
            ["missingIndexes"] = new JsonArray(s.MissingIndexes.Select(i => (JsonNode)new JsonObject
            {
                ["impact"] = Finite(i.Impact),
                ["createStatement"] = i.CreateStatement,
            }).ToArray()),
            ["parameters"] = new JsonArray(s.Parameters.Select(p => (JsonNode)new JsonObject
            {
                ["name"] = p.Name,
                ["compiledValue"] = p.CompiledValue,
                ["runtimeValue"] = p.RuntimeValue,
            }).ToArray()),
            ["operatorsTotal"] = all.Count,
            ["operators"] = new JsonArray(taken.Select(n => (JsonNode)Operator(n.Node, n.Depth, ReferenceEquals(n.Node, hottest))).ToArray()),
        };
    }

    private static JsonObject Operator(PlanNode n, int depth, bool hottest) => new()
    {
        ["depth"] = depth,
        ["label"] = Label(n),
        ["costPercent"] = n.OperatorCostUnknown ? null : n.CostPercent,
        ["estimatedRows"] = Finite(n.EstimateRows),
        ["actualRows"] = n.HasActualStats ? n.ActualRows : null,
        ["executions"] = n.HasActualStats ? n.ActualExecutions : null,
        ["ownMs"] = OwnMs(n),
        ["ownCpuMs"] = n.HasActualStats ? PlanAnalyzer.GetOperatorMaxThreadOwnCpuMs(n) : null,
        ["warnings"] = Warnings(n.Warnings),
        ["hottest"] = hottest,
    };

    /* An exchange's elapsed time is waiting on its neighbours, so it has no own time (#4690). */
    private static long? OwnMs(PlanNode n) =>
        !n.HasActualStats || n.PhysicalOp == "Parallelism" ? null : PlanAnalyzer.GetOperatorOwnElapsedMs(n);

    private static string Label(PlanNode n)
    {
        var label = n.PhysicalOp;
        if (!string.IsNullOrEmpty(n.LogicalOp) && !string.Equals(n.LogicalOp, n.PhysicalOp, StringComparison.Ordinal))
            label += " (" + n.LogicalOp + ")";
        var target = !string.IsNullOrEmpty(n.FullObjectName) ? n.FullObjectName : n.ObjectName;
        return string.IsNullOrEmpty(target) ? label : label + " on " + target;
    }

    private static JsonArray Warnings(IEnumerable<PlanWarning> warnings) =>
        new(warnings.Select(w => (JsonNode)new JsonObject
        {
            ["severity"] = w.Severity.ToString(),
            ["text"] = w.Message,
        }).ToArray());

    private static double? Finite(double value) => double.IsFinite(value) ? value : null;

    private static long? Positive(long value) => value > 0 ? value : null;
}
