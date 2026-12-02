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
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

public sealed class ComposeQueryStoreStampPlanLiveTests
{
    internal sealed record PlanNode(string Type, string? Relation, string? Index, long Loops, double Rows, string Conditions, int Depth, string Path);

    /// <summary>Compiles a panel on the stamp route and runs it under EXPLAIN (ANALYZE, FORMAT JSON); returns every plan node, flattened.</summary>
    internal static async Task<(string Sql, IReadOnlyList<PlanNode> Nodes)> ExplainAsync(
        NpgsqlConnection connection, string planJson, ComposeRunContext context, CancellationToken ct)
    {
        var plan = QueryStoreRankedHarness.Parse(planJson);
        var (compiled, error) = QueryStoreRankedHarness.Product(plan, context);
        Assert.True(error is null, error);
        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + compiled!.Sql, connection) { CommandTimeout = 120 };
        foreach (var parameter in compiled.Parameters)
        {
            command.Parameters.Add(parameter);
        }

        var text = Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;
        var root = (JsonArray)JsonNode.Parse(text)!;
        var nodes = new List<PlanNode>();
        Walk(root[0]!["Plan"]!, 0, string.Empty, nodes);
        return (compiled.Sql, nodes);
    }

    private static void Walk(JsonNode node, int depth, string parentPath, List<PlanNode> into)
    {
        var type = node["Node Type"]!.GetValue<string>();
        var relation = node["Relation Name"]?.GetValue<string>();
        var path = parentPath + "/" + type + (relation is null ? string.Empty : "(" + relation + ")");
        var conditions = string.Join(" ;; ", new[] { "Index Cond", "Filter", "Recheck Cond", "Join Filter", "Hash Cond", "Merge Cond" }
            .Select(k => node[k]?.GetValue<string>() is { } v ? k + ": " + v : null).Where(x => x is not null));
        into.Add(new PlanNode(type, relation, node["Index Name"]?.GetValue<string>(), node["Actual Loops"]?.GetValue<long>() ?? 1,
            node["Actual Rows"]?.GetValue<double>() ?? 0, conditions, depth, path));
        if (node["Plans"] is JsonArray children)
        {
            foreach (var child in children)
            {
                Walk(child!, depth + 1, path, into);
            }
        }
    }

    internal static string Dump(IReadOnlyList<PlanNode> nodes)
    {
        var text = new StringBuilder();
        foreach (var n in nodes)
        {
            text.Append(new string(' ', n.Depth * 2)).Append(n.Type).Append(' ').Append(n.Relation).Append(' ').Append(n.Index)
                .Append(" loops=").Append(n.Loops).Append(" rows=").Append(n.Rows).Append(" | ").AppendLine(n.Conditions);
        }

        return text.ToString();
    }

    private const string Panel = "{\"source\":\"query_store_stats\",\"ratio\":\"qs_avg_duration_us\",\"topN\":4,\"groupBy\":[\"module_name\"],\"timeBucket\":\"hour\",\"includeOther\":true,\"viz\":\"line\"}";

    private static bool IsWide(PlanNode n) => n.Relation is not null && n.Relation.StartsWith("query_store_interval_wide", StringComparison.Ordinal);

    /// <summary>The stamp rollup: the table itself or one of its partitions (the legacy table, the DEFAULT partition, a day partition), never the built ledger or the hours list.</summary>
    private static bool IsStamp(PlanNode n) =>
        n.Relation is not null && Regex.IsMatch(n.Relation, "^query_store_compose_stamp(_legacy|_default|_p[0-9]{8})?$", RegexOptions.CultureInvariant);

    /// <summary>A node that reads the stamp rollup through its index: an index scan of the table or one of its partitions, or the bitmap index scan
    /// under a bitmap heap scan of one (a bitmap index scan names its index but not its table, so its table is its parent's).</summary>
    private static bool ReadsStampThroughIndex(PlanNode n) =>
        n.Index is not null
        && (IsStamp(n) || (n.Relation is null && Regex.IsMatch(n.Path, @"/Bitmap Heap Scan\(query_store_compose_stamp(_legacy|_default|_p[0-9]{8})?\)/Bitmap Index Scan$", RegexOptions.CultureInvariant)));

    private const string StampLegacy = "query_store_compose_stamp_legacy";

    /// <summary>The relations of the stamp rollup a plan reads, sorted and without repeats. A bitmap index scan names none, but the bitmap heap scan above it does.</summary>
    private static string[] StampRelations(IReadOnlyList<PlanNode> nodes) =>
        nodes.Where(IsStamp).Select(n => n.Relation!).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();

    /// <summary>Every row of the seed is in the legacy partition and the window ends below S, so the read scans that one partition: not the table's DEFAULT partition, not a day partition.</summary>
    private static void AssertScansOnlyTheLegacyStamp(string label, IReadOnlyList<PlanNode> nodes)
    {
        var scanned = StampRelations(nodes);
        Assert.True(scanned.SequenceEqual(new[] { StampLegacy }, StringComparer.Ordinal), $"{label}: the stamp read scans [{string.Join(", ", scanned)}] and not exactly the legacy partition\n{Dump(nodes)}");
    }

    private static string Literal(DateTime value) => "'" + value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";

    /// <summary>The wide-table scans of the TAIL arm: the ones that carry the lower bound at the stamp-through instant.</summary>
    private static List<PlanNode> TailScans(IReadOnlyList<PlanNode> nodes, DateTime through) =>
        nodes.Where(n => IsWide(n) && n.Conditions.Contains("collection_time >= " + Literal(through), StringComparison.Ordinal)).ToList();

    [Fact]
    public void TheRollupIndexRead_IsAnIndexScanOrTheBitmapIndexScanUnderTheRollupsHeapScan_AndNoOtherTables()
    {
        static PlanNode Node(string type, string? relation, string? index, string path) => new(type, relation, index, 1, 0, string.Empty, 0, path);

        Assert.True(ReadsStampThroughIndex(Node("Index Scan", "query_store_compose_stamp_legacy", "ix_query_store_compose_stamp_time_server_legacy", "/Index Scan(query_store_compose_stamp_legacy)")));
        Assert.True(ReadsStampThroughIndex(Node("Index Scan", "query_store_compose_stamp_p20261204", "query_store_compose_stamp_p2026_collection_time_server_id_idx10", "/Index Scan(query_store_compose_stamp_p20261204)")));
        Assert.True(ReadsStampThroughIndex(Node("Bitmap Index Scan", null, "ix_query_store_compose_stamp_time_server_legacy", "/Sort/Nested Loop/Bitmap Heap Scan(query_store_compose_stamp_legacy)/Bitmap Index Scan")));
        Assert.True(ReadsStampThroughIndex(Node("Bitmap Index Scan", null, "query_store_compose_stamp_default_collection_time_server_id_idx", "/Bitmap Heap Scan(query_store_compose_stamp_default)/Bitmap Index Scan")));

        Assert.False(ReadsStampThroughIndex(Node("Bitmap Heap Scan", "query_store_compose_stamp_legacy", null, "/Bitmap Heap Scan(query_store_compose_stamp_legacy)")));
        Assert.False(ReadsStampThroughIndex(Node("Index Scan", "query_store_compose_stamp_built", "pk_query_store_compose_stamp_built", "/Index Scan(query_store_compose_stamp_built)")));
        Assert.False(ReadsStampThroughIndex(Node("Bitmap Index Scan", null, "pk_query_store_compose_stamp_built", "/Bitmap Heap Scan(query_store_compose_stamp_built)/Bitmap Index Scan")));
        Assert.False(ReadsStampThroughIndex(Node("Bitmap Index Scan", null, "ux_query_store_interval_wide_legacy", "/Bitmap Heap Scan(query_store_interval_wide_legacy)/Bitmap Index Scan")));
    }

    [Fact]
    public async Task TheCompiledRoute_ReadsTheRollupThroughItsIndex_TheTailIsBoundedBelowByStampThrough_AndTheStaleArmReadsNothingWhenNoPairIsStale()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            await ComposeStampLiveSupport.UnbuildNewestTwoAsync(connection, hourNow, ct);
            await ComposeStampLiveSupport.ExecAsync(connection, "ANALYZE collect.query_store_interval_wide; ANALYZE collect.query_store_compose_stamp; ANALYZE collect.query_store_compose_stamp_built; ANALYZE collect.query_store_compose_stamp_hours; ANALYZE collect.servers", ct);
            Assert.True(await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_compose_stamp_hours", ct) >= 10, "the seed has 10 or more built hours");
            var start = hourNow.AddHours(-28).AddMinutes(17);
            var end = hourNow.AddMinutes(-40);
            var through = await ComposeStampLiveSupport.StampThroughAsync(connection, start, end, ct);
            Assert.Equal(hourNow.AddHours(-2), through);
            var tailRows = await ComposeStampLiveSupport.CountAsync(connection,
                $"SELECT count(*) FROM collect.query_store_interval_wide WHERE collection_time >= TIMESTAMP '{ComposeStampLiveSupport.At(through!.Value)}' AND collection_time <= TIMESTAMP '{ComposeStampLiveSupport.At(end)}'", ct);
            Assert.True(tailRows > 100);

            foreach (var scope in new IReadOnlyList<string>?[] { null, new[] { "srv1" } })
            {
                var label = scope is null ? "fleet" : "srv1";
                var context = QueryStoreRankedHarness.WideContext(start, end, scope) with { QueryStoreStampThrough = through };

                /* The natural plan: no stale pair, so the stale arm's wide scan never starts (zero loops), and the tail scans the wide table
                   from the stamp-through instant only. */
                var (sql, nodes) = await ExplainAsync(connection, Panel, context, ct);
                Assert.Contains("query_store_compose_stamp", sql, StringComparison.Ordinal);
                AssertScansOnlyTheLegacyStamp(label + " natural plan", nodes);
                var tail = TailScans(nodes, through.Value);
                Assert.True(tail.Count > 0, $"{label}: no wide-table scan carries the stamp-through lower bound\n{Dump(nodes)}");
                var wideScans = nodes.Where(n => IsWide(n) && n.Type.Contains("Scan", StringComparison.Ordinal)).ToList();
                var stale = wideScans.Except(tail).ToList();
                Assert.True(stale.Count > 0, $"{label}: the stale arm's wide scan is missing from the plan\n{Dump(nodes)}");
                Assert.True(stale.All(n => n.Loops == 0), $"{label}: the stale arm read the wide table although no pair is stale\n{Dump(nodes)}");
                Assert.True(tail.All(n => n.Loops == 1));
                Assert.Equal(scope is null ? tailRows : await ComposeStampLiveSupport.CountAsync(connection,
                    $"SELECT count(*) FROM collect.query_store_interval_wide WHERE server_id = 1 AND collection_time >= TIMESTAMP '{ComposeStampLiveSupport.At(through.Value)}' AND collection_time <= TIMESTAMP '{ComposeStampLiveSupport.At(end)}'", ct),
                    (long)tail.Sum(n => n.Rows));

                /* The rollup arm: with a sequential scan ruled out (the seed's rollup is a few thousand rows, where a seq scan is the cheaper
                   plan), its predicates are served by the (collection_time, server_id) index, with both bounds in the index condition. */
                await ComposeStampLiveSupport.ExecAsync(connection, "SET enable_seqscan = off", ct);
                try
                {
                    var (_, forced) = await ExplainAsync(connection, Panel, context, ct);
                    /* The table is day-partitioned, so its index is reached through the table's partitions (the legacy table's index carries a
                       _legacy suffix, each day partition has its own copy), and the table has no other index. The scan is an index scan or a
                       bitmap index scan, whichever the planner's cost settings pick. */
                    var rollup = forced.Where(ReadsStampThroughIndex).ToList();
                    AssertScansOnlyTheLegacyStamp(label + " index plan", forced);
                    Assert.True(rollup.Count > 0, $"{label}: the rollup arm does not read through the stamp table's (collection_time, server_id) index\n{Dump(forced)}");
                    Assert.True(rollup.Any(n => n.Conditions.Contains("collection_time >= " + Literal(start.AddSeconds(0)), StringComparison.Ordinal)
                        && n.Conditions.Contains("collection_time < " + Literal(through.Value), StringComparison.Ordinal)), $"{label}: the index condition lacks a bound\n{Dump(forced)}");
                }
                finally
                {
                    await ComposeStampLiveSupport.ExecAsync(connection, "RESET enable_seqscan", ct);
                }
            }

            /* Promoted: the legacy partition is bounded at S and the day partitions from S on exist. The window ends below S, so the read still scans the legacy
               partition alone, and the day partitions and the DEFAULT partition are pruned by their bounds. */
            var stamp = QueryStoreRollupPartitions.All.Single(t => t.Name == "query_store_compose_stamp");
            var armed = await QueryStoreRollupPartitions.ReadStateAsync(connection, stamp, ct);
            Assert.True(armed.CheckBound.HasValue, "the tick armed the legacy bound");
            var promoted = await QueryStoreRollupPartitions.ConvertAsync(connection, stamp, hourNow, validate: true, NullLogger.Instance, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, promoted.Outcome);
            var partitions = await QueryStoreRollupPartitions.ReadPartitionsAsync(connection, stamp, ct);
            Assert.NotEmpty(partitions.Where(p => !p.IsDefault && !p.UpperUnbounded && p.Lower >= armed.CheckBound!.Value));
            await ComposeStampLiveSupport.ExecAsync(connection, "ANALYZE collect.query_store_compose_stamp", ct);
            var afterContext = QueryStoreRankedHarness.WideContext(hourNow.AddHours(-28).AddMinutes(17), hourNow.AddMinutes(-40), null) with { QueryStoreStampThrough = through };
            var (_, afterNodes) = await ExplainAsync(connection, Panel, afterContext, ct);
            AssertScansOnlyTheLegacyStamp("promoted natural plan", afterNodes);
            await ComposeStampLiveSupport.ExecAsync(connection, "SET enable_seqscan = off", ct);
            try
            {
                var (_, afterForced) = await ExplainAsync(connection, Panel, afterContext, ct);
                AssertScansOnlyTheLegacyStamp("promoted index plan", afterForced);
            }
            finally
            {
                await ComposeStampLiveSupport.ExecAsync(connection, "RESET enable_seqscan", ct);
            }

            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task TheStaleArm_ProbesTheWideTableOncePerStaleHourInScope_NotOncePerPair()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            await ComposeStampLiveSupport.UnbuildNewestTwoAsync(connection, hourNow, ct);
            /* Three pairs turn stale after the lookup, in two hours (#7762: the arm reads each stale hour once with server_id = ANY(...)):
               servers 1 and 2 ten hours ago, server 3 fifteen hours ago. */
            await ComposeStampLiveSupport.InsertRowAsync(connection, 1, hourNow.AddHours(-10).AddMinutes(55), 9_000_001, ct);
            await ComposeStampLiveSupport.InsertRowAsync(connection, 2, hourNow.AddHours(-10).AddMinutes(50), 9_000_003, ct);
            await ComposeStampLiveSupport.InsertRowAsync(connection, 3, hourNow.AddHours(-15).AddMinutes(55), 9_000_002, ct);
            await ComposeStampLiveSupport.ExecAsync(connection, "ANALYZE collect.query_store_interval_wide; ANALYZE collect.query_store_compose_stamp; ANALYZE collect.query_store_compose_stamp_built; ANALYZE collect.servers", ct);
            var start = hourNow.AddHours(-28).AddMinutes(17);
            var end = hourNow.AddMinutes(-40);
            var through = hourNow.AddHours(-2);

            foreach (var (scope, expectedProbes) in new[] { ((IReadOnlyList<string>?)null, 2L), (new[] { "srv1" }, 1L), (new[] { "srv2" }, 1L), (new[] { "srv3" }, 1L) })
            {
                var context = QueryStoreRankedHarness.WideContext(start, end, scope) with { QueryStoreStampThrough = through };
                var (_, nodes) = await ExplainAsync(connection, Panel, context, ct);
                var stale = nodes.Where(n => IsWide(n) && n.Type.Contains("Scan", StringComparison.Ordinal)).Except(TailScans(nodes, through)).ToList();
                Assert.True(stale.Count > 0, Dump(nodes));
                Assert.True(stale.All(n => n.Loops == expectedProbes),
                    $"scope {(scope is null ? "fleet" : scope[0])}: expected {expectedProbes} probe(s) of the wide table, saw {string.Join(",", stale.Select(n => n.Loops))}\n{Dump(nodes)}");
            }

            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }
}
