/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Reads one PostgreSQL JSON plan into a <see cref="PgPlan"/> (#12275). The root is <c>{"Plan": {...}}</c> as
/// <c>auto_explain</c> writes it (the collector's parser drops <c>Query Text</c> and keeps the tree), or the
/// <c>EXPLAIN (FORMAT JSON)</c> array of one such object, or a bare node object. Children nest under <c>"Plans"</c>
/// arrays at any depth, InitPlans, SubPlans and CTE scans included.
///
/// <para>A plan that does not parse, or has no root node, is null: the collector stored what <c>auto_explain</c> wrote,
/// and a truncated log line or a foreign row is a plan with no nodes, not an error. A number is read only when the field is
/// a JSON number; any other shape is null, never guessed and never 0. The nesting limit is 256 JSON levels (about 128 plan
/// levels, each node and its <c>Plans</c> array being two), four times the default, so a deep real plan reads and the walk below
/// cannot run the stack out.</para>
/// </summary>
internal static class PgPlanParser
{
    internal const int MaxJsonDepth = 256;

    public static PgPlan? Parse(string? planJson)
    {
        if (string.IsNullOrWhiteSpace(planJson))
            return null;

        try
        {
            using var document = JsonDocument.Parse(planJson, new JsonDocumentOptions { MaxDepth = MaxJsonDepth });
            var root = document.RootElement;
            if (root.ValueKind == JsonValueKind.Array)
            {
                foreach (var element in root.EnumerateArray())
                {
                    var plan = FromRoot(element);
                    if (plan != null)
                        return plan;
                }

                return null;
            }

            return FromRoot(root);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static PgPlan? FromRoot(JsonElement element)
    {
        if (element.ValueKind != JsonValueKind.Object)
            return null;

        JsonElement nodeElement;
        if (element.TryGetProperty("Plan", out var plan) && plan.ValueKind == JsonValueKind.Object)
            nodeElement = plan;
        else if (element.TryGetProperty("Node Type", out _))
            nodeElement = element;
        else
            return null;

        var nextId = 0;
        var root = BuildNode(nodeElement, null, ref nextId);
        if (root == null)
            return null;

        PgPlanJit? jit = null;
        if (element.TryGetProperty("JIT", out var jitElement) && jitElement.ValueKind == JsonValueKind.Object)
        {
            double? total = null;
            if (jitElement.TryGetProperty("Timing", out var timing) && timing.ValueKind == JsonValueKind.Object)
                total = Number(timing, "Total");
            jit = new PgPlanJit(Number(jitElement, "Functions"), total);
        }

        return new PgPlan
        {
            Root = root,
            Jit = jit,
            PlanningTimeMs = Number(element, "Planning Time"),
            ExecutionTimeMs = Number(element, "Execution Time"),
            NodeCount = nextId,
        };
    }

    private static PgPlanNode? BuildNode(JsonElement element, PgPlanNode? parent, ref int nextId)
    {
        if (element.ValueKind != JsonValueKind.Object
            || !element.TryGetProperty("Node Type", out var type) || type.ValueKind != JsonValueKind.String)
        {
            return null;
        }

        var node = new PgPlanNode
        {
            Id = nextId++,
            NodeType = type.GetString() ?? "",
            ParentRelationship = Text(element, "Parent Relationship"),
            JoinType = Text(element, "Join Type"),
            RelationName = Text(element, "Relation Name"),
            SchemaName = Text(element, "Schema"),
            IndexName = Text(element, "Index Name"),
            SubplanName = Text(element, "Subplan Name"),
            HasFilter = element.TryGetProperty("Filter", out var filter) && filter.ValueKind == JsonValueKind.String,
            TotalCost = Number(element, "Total Cost"),
            PlanRows = Number(element, "Plan Rows"),
            ActualRows = Number(element, "Actual Rows"),
            ActualLoops = Number(element, "Actual Loops"),
            ActualTotalTimeMs = Number(element, "Actual Total Time"),
            RowsRemovedByFilter = Number(element, "Rows Removed by Filter"),
            RowsRemovedByIndexRecheck = Number(element, "Rows Removed by Index Recheck"),
            ExactHeapBlocks = Number(element, "Exact Heap Blocks"),
            LossyHeapBlocks = Number(element, "Lossy Heap Blocks"),
            SortMethod = Text(element, "Sort Method"),
            SortSpaceType = Text(element, "Sort Space Type"),
            SortSpaceUsedKb = Number(element, "Sort Space Used"),
            HashBatches = Number(element, "Hash Batches"),
            OriginalHashBatches = Number(element, "Original Hash Batches"),
            PeakMemoryUsageKb = Number(element, "Peak Memory Usage"),
            WorkersPlanned = Number(element, "Workers Planned"),
            WorkersLaunched = Number(element, "Workers Launched"),
            SharedHitBlocks = Number(element, "Shared Hit Blocks"),
            SharedReadBlocks = Number(element, "Shared Read Blocks"),
            TempReadBlocks = Number(element, "Temp Read Blocks"),
            TempWrittenBlocks = Number(element, "Temp Written Blocks"),
            Parent = parent,
        };

        if (element.TryGetProperty("Plans", out var children) && children.ValueKind == JsonValueKind.Array)
        {
            foreach (var child in children.EnumerateArray())
            {
                var built = BuildNode(child, node, ref nextId);
                if (built != null)
                    node.Children.Add(built);
            }
        }

        return node;
    }

    private static string? Text(JsonElement element, string name) =>
        element.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString() : null;

    private static double? Number(JsonElement element, string name) =>
        element.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.Number && value.TryGetDouble(out var d) ? d : null;
}
