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
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10200: the interval table read runs with <see cref="PgFactCollector.PlanRegressionTableReadSettingsSql"/> (<c>enable_sort</c> and
/// <c>enable_incremental_sort</c> off). On a store whose table holds millions of interval rows, the planner estimates the (plan key,
/// hash) groups of <c>plan_agg</c> far above the real count, costs the hash aggregate as spilling, and takes a sorted path: a Sort or an
/// Incremental Sort under a GroupAggregate. That sorted <c>plan_agg</c> has a known output order, and the two candidate
/// lookups (latest plan, best plan) become merge joins over it. With both sorts off, <c>plan_agg</c> hashes (it is one aggregate on the
/// plan_id grain with the hash, #10260) and the lookups are hash joins.
///
/// <para>The plant is 5.4 million interval rows (150,000 plans of 36 intervals) of one server, the table's per-column distinct counts
/// pinned well above the real ones as a table shared by many servers has them, and the collector's own index on
/// <c>(server_id, database_name, query_id, first_execution_time)</c>. Read as the collector reads it (a read-only transaction, the 64MB
/// work_mem), the plant takes the sorted path without the settings. The assertions are on the rendered EXPLAIN (FORMAT JSON) and on rows,
/// never on the SQL text: the plan the collector's own transaction gets (a seam runs the EXPLAIN on the collector's connection, just
/// before its read), the plan without the settings, and that both reads return the same rows.</para>
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It CREATEs and DROPs its own database through ScratchPostgres
   and then works entirely inside it. */
public sealed class PlanRegressionTableReadSettingsLiveTests
{
    private const int ServerA = -10200301;

    private const int Plans = 150000;

    private const int Intervals = 36;

    /// <summary>Queries whose latest plan regressed (two plans, two hashes each), so the read returns candidates to compare.</summary>
    private const int Regressed = 40;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheIntervalTableRead_HashesPlanAgg_UnderItsSettings_AndReturnsTheRowsTheSortedPathReturns()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10200 table read settings test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var today = DateTime.SpecifyKind(LiveClock.Now().Date, DateTimeKind.Unspecified);
        await SeedAsync(connection, today, ct);

        /* Parallel workers off, so every aggregate node of the plan is whole and not a partial and a final. */
        await ExecAsync(connection, "SET max_parallel_workers_per_gather = 0", ct);

        /* The plant takes the sorted path under the server's own settings (the work_mem the collector sets, nothing else): this is the
           shape the settings exist to avoid, and the red proof of the next assertions. */
        var without = await ReadAsync(connection, today, withSettings: false, ct);
        var sorted = PlanAggs(without.Plan).Where(a => a.Strategy == "Sorted" && a.SortBelow).ToList();
        Assert.NotEmpty(sorted);
        Assert.NotEmpty(MergeJoinsOverPlanAgg(without.Plan.RootElement[0].GetProperty("Plan")));

        var with = await ReadAsync(connection, today, withSettings: true, ct);
        AssertPlanAggHashed(with.Plan, "the read run under the settings constant");

        /* The same rows, in the same order: the regressed queries, with their costs. */
        Assert.Equal(Regressed, without.Rows.Count);
        Assert.Equal(without.Rows, with.Rows);

        /* The collector's own transaction: the plan its read gets, asked on its connection right before the read. */
        var collectorPlans = new List<JsonDocument>();
        var collectorSettings = new List<string>();
        PgFactCollector.TestOnlyBeforeRegressionRead.Value = async (c, tx, cmd) =>
        {
            await using (var show = new NpgsqlCommand("SELECT current_setting('enable_sort') || '/' || current_setting('enable_incremental_sort')", c, tx))
            {
                collectorSettings.Add((string)(await show.ExecuteScalarAsync(ct))!);
            }

            await using var explain = new NpgsqlCommand("EXPLAIN (FORMAT JSON) " + cmd.CommandText, c, tx) { CommandTimeout = 600 };
            foreach (NpgsqlParameter p in cmd.Parameters)
            {
                explain.Parameters.Add(p.Clone());
            }

            collectorPlans.Add(JsonDocument.Parse((string)(await explain.ExecuteScalarAsync(ct))!));
        };
        try
        {
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var end = DateTime.UtcNow;
            var pass = new AnalysisContext
            {
                ServerId = ServerA,
                ServerName = "settings",
                TimeRangeStart = end.AddHours(-4),
                TimeRangeEnd = end,
                ServerUtcOffset = TimeSpan.Zero,
            };
            await new PgFactCollector(postgres).CollectFactsAsync(pass);
            Assert.True(pass.PlanRegressionReadsIntervalTable);
        }
        finally
        {
            PgFactCollector.TestOnlyBeforeRegressionRead.Value = null;
        }

        Assert.Equal("off/off", Assert.Single(collectorSettings));
        AssertPlanAggHashed(Assert.Single(collectorPlans), "the read in the collector's transaction");
    }

    /// <summary>
    /// Without a coverage row the pass reads the raw slice: that read keeps the server's settings, as the daily read does (it runs in the
    /// snapshot transaction, which never sets them). The empty raw table reads nothing, so the test is the settings the read runs under.
    /// </summary>
    [Fact]
    public async Task TheRawRead_KeepsTheServersSortSettings()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10200 table read settings test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var collectorSettings = new List<string>();
        PgFactCollector.TestOnlyBeforeRegressionRead.Value = async (c, tx, cmd) =>
        {
            await using var show = new NpgsqlCommand("SELECT current_setting('enable_sort') || '/' || current_setting('enable_incremental_sort')", c, tx);
            collectorSettings.Add((string)(await show.ExecuteScalarAsync(ct))!);
        };
        try
        {
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var end = DateTime.UtcNow;
            var pass = new AnalysisContext
            {
                ServerId = ServerA,
                ServerName = "settings",
                TimeRangeStart = end.AddHours(-4),
                TimeRangeEnd = end,
                ServerUtcOffset = TimeSpan.Zero,
            };
            await new PgFactCollector(postgres).CollectFactsAsync(pass);
            Assert.False(pass.PlanRegressionReadsIntervalTable);
        }
        finally
        {
            PgFactCollector.TestOnlyBeforeRegressionRead.Value = null;
        }

        Assert.Equal("on/on", Assert.Single(collectorSettings));
    }

    /// <summary>
    /// plan_agg (the plan_id grain with the plan hash and the statement's hash, 6 keys) is one HashAggregate, no aggregate groups on less of that
    /// grain (4 or 5 keys: the level a pick of one hash per plan_id or per statement would add), and no candidate lookup is a merge join over it.
    /// </summary>
    private static void AssertPlanAggHashed(JsonDocument plan, string which)
    {
        var aggs = PlanAggs(plan);
        Assert.Contains(aggs, a => a.Keys == 6);
        Assert.DoesNotContain(aggs, a => a.Keys < 6);
        Assert.All(aggs, a => Assert.True(a.Strategy == "Hashed", $"plan_agg ({a.Names}) of {which} ran as the {a.Strategy} aggregate, not a HashAggregate"));
        Assert.Empty(MergeJoinsOverPlanAgg(plan.RootElement[0].GetProperty("Plan")));
    }

    private static async Task<(JsonDocument Plan, List<string> Rows)> ReadAsync(NpgsqlConnection connection, DateTime today, bool withSettings, CancellationToken ct)
    {
        /* The collector's transaction: read-only, the PLAN_REGRESSION work_mem, and for the table read its sort settings. */
        await using var tx = await connection.BeginTransactionAsync(ct);
        await ExecAsync(connection, "SET TRANSACTION READ ONLY", ct, tx);
        await ExecAsync(connection, PgFactCollector.PlanRegressionWorkMemSql, ct, tx);
        if (withSettings)
        {
            await ExecAsync(connection, PgFactCollector.PlanRegressionTableReadSettingsSql, ct, tx);
        }

        JsonDocument plan;
        await using (var explain = Command(connection, tx, "EXPLAIN (FORMAT JSON) " + PgFactCollector.PlanRegressionTableSql, today))
        {
            plan = JsonDocument.Parse((string)(await explain.ExecuteScalarAsync(ct))!);
        }

        var rows = new List<string>();
        await using (var select = Command(connection, tx, PgFactCollector.PlanRegressionTableSql, today))
        await using (var reader = await select.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                rows.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount)
                    .Select(i => reader.IsDBNull(i) ? string.Empty : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
            }
        }

        return (plan, rows);
    }

    private static NpgsqlCommand Command(NpgsqlConnection connection, NpgsqlTransaction tx, string sql, DateTime today)
    {
        var command = new NpgsqlCommand(sql, connection, tx) { CommandTimeout = 600 };
        command.Parameters.AddWithValue(ServerA);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, today.AddDays(-14));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, today.AddDays(-15));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, today.AddDays(-15));
        return command;
    }

    /// <summary>
    /// Plants <see cref="Plans"/> single-hash plans of <see cref="Intervals"/> intervals each, plus <see cref="Regressed"/> queries with a
    /// cheap older plan and a costly newer one, all of one server and all starting yesterday or later (the late-row trigger watches the
    /// days before). Then the collector's index, the distinct counts of the id and hash columns pinned at ten million as a table of many
    /// servers reports them, and ANALYZE.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime today, CancellationToken ct)
    {
        const string columns = @"server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time, collection_time,
    query_plan_hash, execution_count, avg_cpu_time_us, avg_duration_us, avg_rowcount, last_execution_time, is_forced_plan, force_failure_count";
        await ExecAsync(connection, "INSERT INTO collect.query_store_interval_latest (" + columns + @")
SELECT @s, 'settingsdb', g, g, NULL, k, @t::timestamp - interval '1 day' + k * interval '10 minutes', @t::timestamp - interval '1 day' + (k + 1) * interval '10 minutes',
       'H' || g, 40, 1000 + k, 3000 + k, 5, @t::timestamp - interval '1 day' + k * interval '10 minutes' + interval '5 minutes', false, 0
FROM generate_series(1, @g) AS g CROSS JOIN generate_series(0, @k) AS k",
            ct, null, ("s", ServerA), ("t", today), ("g", Plans), ("k", Intervals - 1));
        await ExecAsync(connection, "INSERT INTO collect.query_store_interval_latest (" + columns + @")
SELECT @s, 'regresseddb', 1000000 + q, 2000000 + q * 10 + p, NULL, p * 10 + k, @t::timestamp - interval '1 day' + (p - 1) * interval '2 hours' + k * interval '10 minutes',
       @t::timestamp - interval '1 day' + (p - 1) * interval '2 hours' + (k + 1) * interval '10 minutes',
       CASE WHEN p = 1 THEN 'B' || q ELSE 'L' || q END, 100, CASE WHEN p = 1 THEN 1000 ELSE 50000 END, CASE WHEN p = 1 THEN 3000 ELSE 150000 END, 5,
       @t::timestamp - interval '1 day' + (p - 1) * interval '2 hours' + k * interval '10 minutes' + interval '5 minutes', false, 0
FROM generate_series(1, @r) AS q CROSS JOIN generate_series(1, 2) AS p CROSS JOIN generate_series(0, 3) AS k",
            ct, null, ("s", ServerA), ("t", today), ("r", Regressed));
        /* One interval 20 days old, outside every read's window: the table's floor is below the read's bound, so the pass reads the table. */
        await ExecAsync(connection, "INSERT INTO collect.query_store_interval_latest (" + columns + @")
VALUES (@s, 'olddb', 1, 1, NULL, 1, @t::timestamp - interval '20 days', @t::timestamp - interval '20 days' + interval '10 minutes', 'HOLD', 40, 1000, 3000, 5,
        @t::timestamp - interval '20 days' + interval '5 minutes', false, 0)", ct, null, ("s", ServerA), ("t", today));
        await ExecAsync(connection, "CREATE INDEX ix_query_store_interval_latest_db_query_first_exec ON collect.query_store_interval_latest (server_id, database_name, query_id, first_execution_time)", ct);

        /* The pins sit on the partitioned parent (its inherited statistics) and on the partitions. */
        var children = new List<string>();
        await using (var q = new NpgsqlCommand("SELECT inhrelid::regclass::text FROM pg_inherits WHERE inhparent = 'collect.query_store_interval_latest'::regclass", connection))
        await using (var reader = await q.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                children.Add(reader.GetString(0));
            }
        }

        foreach (var column in new[] { "query_id", "plan_id", "query_plan_hash" })
        {
            await ExecAsync(connection, $"ALTER TABLE collect.query_store_interval_latest ALTER COLUMN {column} SET (n_distinct_inherited = 10000000)", ct);
            foreach (var child in children)
            {
                await ExecAsync(connection, $"ALTER TABLE {child} ALTER COLUMN {column} SET (n_distinct = 10000000)", ct);
            }
        }

        await ExecAsync(connection, "ANALYZE collect.query_store_interval_latest", ct);
        await ExecAsync(connection,
            "INSERT INTO collect.query_store_interval_latest_coverage (server_id, filled_since, applied_through) VALUES (@s, @f, @f)",
            ct, null, ("s", ServerA), ("f", today.AddDays(-40)));
    }

    /// <summary>The Aggregate nodes at the plan_id grain (database, query, plan, replica: 4 keys), at that grain plus one hash (5 keys) and plus both hashes (6 keys).</summary>
    private static List<(string Strategy, int Keys, string Names, bool SortBelow)> PlanAggs(JsonDocument plan)
    {
        var found = new List<(string, int, string, bool)>();
        Walk(plan.RootElement[0].GetProperty("Plan"), node =>
        {
            if (node.GetProperty("Node Type").GetString() == "Aggregate" && node.TryGetProperty("Group Key", out var keys))
            {
                var list = keys.EnumerateArray().Select(k => k.GetString() ?? string.Empty).ToList();
                var planKey = new[] { "database_name", "query_id", "plan_id", "replica_role" }.All(c => list.Any(k => k.EndsWith(c, StringComparison.Ordinal)));
                var withHash = list.Any(k => k.EndsWith("query_plan_hash", StringComparison.Ordinal));
                /* The statement's hash (query_hash, #10262) is in the plan grain beside the plan hash. */
                var withStatement = list.Any(k => k.EndsWith(".query_hash", StringComparison.Ordinal) || k == "query_hash");
                if (planKey && (list.Count == 4 || (list.Count == 5 && (withHash || withStatement)) || (list.Count == 6 && withHash && withStatement)))
                {
                    found.Add((node.GetProperty("Strategy").GetString() ?? string.Empty, list.Count, string.Join(", ", list), HasSortBelow(node)));
                }
            }
        });
        return found;
    }

    private static bool HasSortBelow(JsonElement node)
    {
        var below = false;
        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                Walk(child, n =>
                {
                    var type = n.GetProperty("Node Type").GetString();
                    below |= type == "Sort" || type == "Incremental Sort";
                });
            }
        }

        return below;
    }

    /// <summary>The Merge Join nodes with a scan of the plan_agg CTE below them: the candidate lookups over a sorted plan_agg.</summary>
    private static List<string> MergeJoinsOverPlanAgg(JsonElement root)
    {
        var found = new List<string>();
        Walk(root, node =>
        {
            if (node.GetProperty("Node Type").GetString() == "Merge Join")
            {
                var over = false;
                Walk(node, n => over |= n.GetProperty("Node Type").GetString() == "CTE Scan"
                    && n.TryGetProperty("CTE Name", out var name) && name.GetString() == "plan_agg");
                if (over)
                {
                    found.Add("Merge Join over plan_agg");
                }
            }
        });
        return found;
    }

    private static void Walk(JsonElement node, Action<JsonElement> visit)
    {
        visit(node);
        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                Walk(child, visit);
            }
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, NpgsqlTransaction? tx = null, params (string Name, object Value)[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection, tx) { CommandTimeout = 600 };
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }
}
