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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres and works entirely inside it, so it never touches the shared database and cannot race the
   live collection. */
public sealed class ComposeQueryStoreStampPlanLiveTests
{
    internal sealed record PlanNode(string Type, string? Relation, string? Index, long Loops, double Rows, string Conditions, int Depth, string Path, double Removed = 0);

    /// <summary>Compiles a panel on the stamp route and runs it under EXPLAIN (ANALYZE, FORMAT JSON); returns every plan node, flattened.</summary>
    internal static async Task<(string Sql, IReadOnlyList<PlanNode> Nodes)> ExplainAsync(
        NpgsqlConnection connection, string planJson, ComposeRunContext context, CancellationToken ct)
    {
        var plan = QueryStoreRankedHarness.Parse(planJson);
        var (compiled, error) = QueryStoreRankedHarness.Product(plan, context);
        Assert.True(error is null, error);
        /* A run that scopes by resolved ids binds them before the statement runs (#11777); a compile with no ids parameter is left alone. */
        await ComposePanelRunner.BindServerIdsAsync(connection, compiled!, ct);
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
            node["Actual Rows"]?.GetValue<double>() ?? 0, conditions, depth, path, node["Rows Removed by Filter"]?.GetValue<double>() ?? 0));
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

    private static string Literal(DateTime value) => "'" + value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";

    /// <summary>The wide-table scans of the TAIL arm: the ones that carry the lower bound at the stamp-through instant.</summary>
    private static List<PlanNode> TailScans(IReadOnlyList<PlanNode> nodes, DateTime through) =>
        nodes.Where(n => IsWide(n) && n.Conditions.Contains("collection_time >= " + Literal(through), StringComparison.Ordinal)).ToList();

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
                    var rollup = forced.Where(n => n.Index == "ix_query_store_compose_stamp_time_server").ToList();
                    Assert.True(rollup.Count > 0, $"{label}: the rollup arm does not read through ix_query_store_compose_stamp_time_server\n{Dump(forced)}");
                    Assert.True(rollup.Any(n => n.Conditions.Contains("collection_time >= " + Literal(start.AddSeconds(0)), StringComparison.Ordinal)
                        && n.Conditions.Contains("collection_time < " + Literal(through.Value), StringComparison.Ordinal)), $"{label}: the index condition lacks a bound\n{Dump(forced)}");
                }
                finally
                {
                    await ComposeStampLiveSupport.ExecAsync(connection, "RESET enable_seqscan", ct);
                }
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

    private const string ScopedPanel = "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"topN\":5,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}";

    private static bool IsStamp(PlanNode n) => string.Equals(n.Relation, "query_store_compose_stamp", StringComparison.Ordinal);

    /// <summary>
    /// #11777: a scoped panel on the stamp route reads the scoped server's stamp rows of the window about once, however many hours the build
    /// ledger holds for that server. The scope sits on the fact row, so the planner cannot start from the registry and walk the stamp index
    /// once per ledger hour (the ledger holds 201 hours of the scoped server, the window 24). The count is the rows each stamp scan returns
    /// plus the rows it removes with a filter, times its loops. A scope that also names a server the registry does not hold reads no more.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AScopedStampRead_ReadsTheScopedServersWindowRowsOnce_WhateverHoursTheLedgerHolds(bool withUnregisteredName)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ComposeStampLiveSupport.BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            var hourNow = ComposeStampLiveSupport.ThisHour();
            const int LedgerHours = 201;
            const int WindowHours = 24;
            var newestHour = hourNow.AddHours(-3);
            var start = newestHour.AddHours(-(WindowHours - 1));
            var end = hourNow.AddMinutes(-40);
            var through = hourNow.AddHours(-2);

            /* Forty registered servers, each with 30 stamp rows to the hour for 201 hours (the 24 of the window and 177 older), so the window
               is a small slice of a stamp table the planner reads through its index. The ledger holds all 201 hours for the scoped server
               (server 1) and the window's 24 for the others. */
            await ComposeStampLiveSupport.ExecAsync(connection,
                "INSERT INTO collect.servers (server_id, server_name, is_enabled) SELECT i, 'plan-srv' || i, TRUE FROM generate_series(1, 40) AS i", ct);
            await ComposeStampLiveSupport.ExecAsync(connection, $@"
INSERT INTO collect.query_store_compose_stamp_built (server_id, hour, late_seq, built_seq, built_at, source_rows, stamp_rows)
SELECT s.i, h.hour, 1, 1, h.hour, 30, 30
FROM generate_series(1, 40) AS s (i)
CROSS JOIN LATERAL (SELECT TIMESTAMP '{ComposeStampLiveSupport.At(newestHour)}' - g * interval '1 hour' AS hour
                    FROM generate_series(0, CASE WHEN s.i = 1 THEN {LedgerHours - 1} ELSE {WindowHours - 1} END) AS g) AS h", ct);
            await ComposeStampLiveSupport.ExecAsync(connection, $@"
INSERT INTO collect.query_store_compose_stamp
(collection_time, wide_rows, ec_count, ec_min, ec_max, ec_sum, server_id, database_name, module_name, query_hash)
SELECT h.hour + (k % 12) * interval '5 minutes', 1, 1, k, k, k, s.i, 'db' || (k % 4), 'mod' || k, 'hash' || k
FROM generate_series(1, 40) AS s (i)
CROSS JOIN LATERAL (SELECT TIMESTAMP '{ComposeStampLiveSupport.At(newestHour)}' - g * interval '1 hour' AS hour FROM generate_series(0, {LedgerHours - 1}) AS g) AS h
CROSS JOIN generate_series(0, 29) AS k
ORDER BY h.hour, s.i, k", ct);
            await ComposeStampLiveSupport.ExecAsync(connection,
                "ANALYZE collect.query_store_compose_stamp; ANALYZE collect.query_store_compose_stamp_built; ANALYZE collect.servers", ct);

            var windowRows = await ComposeStampLiveSupport.CountAsync(connection,
                $"SELECT count(*) FROM collect.query_store_compose_stamp WHERE server_id = 1 AND collection_time >= TIMESTAMP '{ComposeStampLiveSupport.At(start)}' AND collection_time < TIMESTAMP '{ComposeStampLiveSupport.At(through)}'", ct);
            Assert.Equal(WindowHours * 30, windowRows);
            Assert.Equal(LedgerHours, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE server_id = 1", ct));

            var context = QueryStoreRankedHarness.WideContext(start, end, withUnregisteredName ? new[] { "plan-srv1", "plan-ghost" } : new[] { "plan-srv1" }) with
            {
                QueryStoreStampThrough = through, ScopeByResolvedIds = true, UnregisteredServers = withUnregisteredName ? new[] { "plan-ghost" } : null,
            };
            var (sql, nodes) = await ExplainAsync(connection, ScopedPanel, context, ct);
            Assert.Contains("collect.query_store_compose_stamp AS f", sql, StringComparison.Ordinal);
            var stamp = nodes.Where(n => IsStamp(n) && n.Type.Contains("Scan", StringComparison.Ordinal)).ToList();
            Assert.True(stamp.Count > 0, "the plan reads no stamp scan\n" + Dump(nodes));

            var read = stamp.Sum(n => (n.Rows + n.Removed) * n.Loops);
            Assert.True(read < 2 * windowRows,
                $"the stamp scans read {read} rows (returned plus removed, times loops) for {windowRows} scoped rows in the window\n{Dump(nodes)}");
            Assert.True(stamp.All(n => n.Loops <= WindowHours),
                $"a stamp scan loops {stamp.Max(n => n.Loops)} times, more than the window has hours ({WindowHours})\n{Dump(nodes)}");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }
}
