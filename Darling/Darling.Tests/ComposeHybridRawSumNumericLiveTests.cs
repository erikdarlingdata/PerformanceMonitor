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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints its own scratch store database through ScratchPostgres and works entirely inside it,
   so the class is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #9960: the hourly-raw-edges FROM item casts its raw arms' SUM measures to numeric. The rollup's <c>&lt;base&gt;_sum</c> is numeric, so
/// UNION ALL already read the raw bigint deltas as numeric. Written out in the arm, the same cast lets the planner build a Partial
/// Aggregate over the Append, where the implicit coercion kept it to one serial aggregate.
/// <para>The oracle fact runs a panel-shaped aggregate over the relation the product built before the cast (a fixed private copy
/// below) and over the relation it builds now, for both sources and every aggregate, and asserts the same rows in the same order with the
/// same column types. The plan fact explains the real compiler's statement on a store big enough for a parallel plan, once as a custom
/// plan and once as the generic plan of a prepared statement.</para>
/// </summary>
[Trait("Cost", "Slow")]
public sealed class ComposeHybridRawSumNumericLiveTests
{
    private const int ServerIdA = -49601;
    private const int ServerIdB = -49602;
    private const string ServerA = "SumNumericServerA";
    private const string ServerB = "SumNumericServerB";

    private const string Panel =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":50,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}";

    private static readonly DateTime Anchor = new(2026, 1, 5, 12, 37, 21, DateTimeKind.Utc);
    private static readonly DateTime WindowStart = Anchor.AddHours(-24);
    private static readonly DateTime WindowEnd = Anchor;
    private static readonly DateTime H2 = new(Anchor.Year, Anchor.Month, Anchor.Day, Anchor.Hour, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime H1 = new DateTime(WindowStart.Year, WindowStart.Month, WindowStart.Day, WindowStart.Hour, 0, 0, DateTimeKind.Utc).AddHours(1);

    private static long s_collectionId = Anchor.Ticks;

    /// <summary>The relation text before #9960, kept as the oracle: the raw arms project the bigint columns as they are.</summary>
    private static string OldRelation(string sourceTable, string successor, ComposeAggregate aggregate)
    {
        var groups = ComposeHybridColumns.GroupColumns[sourceTable];
        var suffix = aggregate switch { ComposeAggregate.Max => "max", ComposeAggregate.Min => "min", _ => "sum" };
        var midCols = string.Join(", ", groups.Select(c => $"mid.{c}")) + ", mid.bucket AS collection_time, "
            + string.Join(", ", ComposeHybridColumns.Measures.Select(kv => $"mid.{kv.Value}_{suffix} AS {kv.Key}")) + ", 1 AS sample_interval_seconds";
        var rawCols = string.Join(", ", groups) + ", collection_time, " + string.Join(", ", ComposeHybridColumns.Measures.Keys) + ", sample_interval_seconds";
        var restartArm = ComposeHybridColumns.ReadsRestartRows(sourceTable)
            ? $"UNION ALL SELECT {rawCols} FROM collect.{sourceTable} WHERE collection_time >= $3 AND collection_time < $4 AND sample_interval_seconds = 0 "
            : "";
        return $"(SELECT {midCols} FROM collect.{successor} AS mid WHERE mid.bucket >= $3 AND mid.bucket < $4 {restartArm}"
            + $"UNION ALL SELECT {rawCols} FROM collect.{sourceTable} WHERE collection_time >= $1 AND collection_time <= $2 AND (collection_time < $3 OR collection_time >= $4))";
    }

    [Fact]
    public async Task TheCastRelation_GivesTheOldRelationsRows_AndColumnTypes_ForBothSources_UnderSumMaxAndMin()
    {
        await using var store = await StoreAsync();
        var bodySucceeded = false;
        try
        {
            await SeedSmallAsync(store);

            var compared = 0;
            foreach (var (source, successor) in new[]
            {
                ("query_stats", TimescaleSupport.QueryStatsIntervalHourlyView),
                ("procedure_stats", TimescaleSupport.ProcedureStatsIntervalHourlyView),
            })
            {
                foreach (var aggregate in new[] { ComposeAggregate.Sum, ComposeAggregate.Max, ComposeAggregate.Min })
                {
                    var oracle = await AggregateAsync(store, source, OldRelation(source, successor, aggregate), aggregate);
                    var actual = await AggregateAsync(
                        store, source, ComposeCompiler.HourlyRawEdgesRelation(source, successor, aggregate, "$1", "$2", "$3", "$4"), aggregate);

                    Assert.True(oracle.Count > 5, $"{source} {aggregate}: the seeded store has many groups");
                    Assert.Equal(oracle, actual);
                    if (source == "query_stats")
                    {
                        Assert.Contains(oracle, row => row.Contains("|RestartOnlyDb|", StringComparison.Ordinal));
                        Assert.Contains(oracle, row => row.Contains("|NullDb|", StringComparison.Ordinal) && row.Contains("|<null>|", StringComparison.Ordinal));
                    }

                    compared++;
                }
            }

            Assert.Equal(6, compared);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(store.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheHybridPanelStatement_PlansAPartialAggregate_AsACustomPlan_AndAsAGenericPlan()
    {
        await using var store = await StoreAsync();
        var bodySucceeded = false;
        try
        {
            await SeedLargeAsync(store);

            var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(store.DataSource, store.Ct);
            var (plan, parseError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(Panel)!, Array.Empty<string>());
            Assert.True(parseError is null, parseError);
            var candidate = ComposeSourceRouter.HourlyRawEdgesCandidate(plan!, Anchor, WindowStart, WindowEnd, rollups, coverage);
            Assert.NotNull(candidate);
            var context = new ComposeRunContext(
                null, WindowStart, WindowEnd, ComposeRunContext.NoVariables, rollups, Anchor, coverage,
                HourlyEdges: new ComposeHourlyEdgesVerdict(candidate!.SourceTable, candidate.HourStartUtc, candidate.HourEndUtc, null));
            var (compiled, compileError) = ComposeCompiler.Compile(plan!, context);
            Assert.True(compileError is null, compileError);
            Assert.Equal(ComposeSourceTier.HourlyRawEdges, compiled!.Route.Tier);

            var custom = await ExplainAsync(store, compiled, generic: false);
            Assert.True(HasPartialAggregate(custom), "custom plan: the hybrid panel aggregate has a Partial Aggregate node\n" + custom);

            var generic = await ExplainAsync(store, compiled, generic: true);
            Assert.True(HasPartialAggregate(generic), "generic plan: the hybrid panel aggregate has a Partial Aggregate node\n" + generic);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(store.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>EXPLAINs the statement in a transaction whose parallel costs are zeroed (this session only), so a store of this size
    /// plans in parallel wherever the statement lets it. The generic form prepares the statement with its parameter types and forces
    /// the generic plan, as the product's parameterized read can run it.</summary>
    private static async Task<string> ExplainAsync(Store store, ComposeCompiled compiled, bool generic)
    {
        await using var connection = await store.DataSource.OpenConnectionAsync(store.Ct);
        await using var transaction = await connection.BeginTransactionAsync(store.Ct);
        foreach (var setting in new[]
        {
            "SET LOCAL parallel_setup_cost = 0", "SET LOCAL parallel_tuple_cost = 0", "SET LOCAL min_parallel_table_scan_size = 0",
            "SET LOCAL min_parallel_index_scan_size = 0", "SET LOCAL max_parallel_workers_per_gather = 2",
            generic ? "SET LOCAL plan_cache_mode = force_generic_plan" : "SET LOCAL plan_cache_mode = force_custom_plan",
        })
        {
            await using var set = new NpgsqlCommand(setting, connection, transaction);
            await set.ExecuteNonQueryAsync(store.Ct);
        }

        if (generic)
        {
            var types = string.Join(", ", compiled.Parameters.Select(p => PgTypeName(p.NpgsqlDbType)));
            await using var prepare = new NpgsqlCommand($"PREPARE hybrid_panel({types}) AS {compiled.Sql}", connection, transaction);
            await prepare.ExecuteNonQueryAsync(store.Ct);
        }

        var args = string.Join(", ", compiled.Parameters.Select((_, i) => $"${i + 1}"));
        var text = generic ? $"EXPLAIN (FORMAT JSON) EXECUTE hybrid_panel({args})" : $"EXPLAIN (FORMAT JSON) {compiled.Sql}";
        await using var explain = new NpgsqlCommand(text, connection, transaction);
        foreach (var parameter in compiled.Parameters)
        {
            explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = parameter.NpgsqlDbType, Value = parameter.Value });
        }

        var plan = (string)(await explain.ExecuteScalarAsync(store.Ct))!;
        await transaction.RollbackAsync(store.Ct);
        return plan;
    }

    private static string PgTypeName(NpgsqlDbType type) => type switch
    {
        NpgsqlDbType.Text => "text",
        NpgsqlDbType.Integer => "integer",
        NpgsqlDbType.Bigint => "bigint",
        NpgsqlDbType.Timestamp => "timestamp",
        NpgsqlDbType.Array | NpgsqlDbType.Text => "text[]",
        NpgsqlDbType.Array | NpgsqlDbType.Integer => "integer[]",
        NpgsqlDbType.Array | NpgsqlDbType.Timestamp => "timestamp[]",
        _ => throw new NotSupportedException($"the plan fact has no type name for {type}"),
    };

    private static bool HasPartialAggregate(string explainJson)
    {
        using var document = JsonDocument.Parse(explainJson);
        return AnyNode(document.RootElement[0].GetProperty("Plan"));

        static bool AnyNode(JsonElement node)
        {
            if (node.TryGetProperty("Node Type", out var type) && type.GetString() == "Aggregate"
                && node.TryGetProperty("Partial Mode", out var mode) && mode.GetString() == "Partial")
            {
                return true;
            }

            return node.TryGetProperty("Plans", out var children) && children.EnumerateArray().Any(AnyNode);
        }
    }

    /// <summary>The panel's aggregate over the relation as <c>f</c>: every measure under the aggregate with the measured-delta filter,
    /// per group, with each value's pg type, ordered by the group. Each row is one string, so the order is part of what is compared.</summary>
    private static async Task<List<string>> AggregateAsync(Store store, string source, string relation, ComposeAggregate aggregate)
    {
        var fn = aggregate switch { ComposeAggregate.Max => "MAX", ComposeAggregate.Min => "MIN", _ => "SUM" };
        var groups = string.Join(", ", ComposeHybridColumns.GroupColumns[source].Select(c => $"f.{c}"));
        var values = string.Join(", ", ComposeHybridColumns.Measures.Keys.Select(
            c => $"{fn}(f.{c}) FILTER (WHERE f.sample_interval_seconds IS DISTINCT FROM 0), pg_typeof({fn}(f.{c}))::text"));
        var sql = $"SELECT {groups}, {values} FROM {relation} AS f WHERE f.collection_time >= $1 AND f.collection_time <= $2 GROUP BY {groups} ORDER BY {groups}";
        await using var command = new NpgsqlCommand(sql, store.Connection);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(WindowStart, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(WindowEnd, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(H1, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(H2, DateTimeKind.Unspecified));

        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(store.Ct);
        while (await reader.ReadAsync(store.Ct))
        {
            rows.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount).Select(i =>
                reader.IsDBNull(i) ? "<null>" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
        }

        return rows;
    }

    /// <summary>A small store with the rollups materialized: whole-hour middle groups with values, a group of restart rows only (query_stats),
    /// a group whose every delta is NULL, edge-only groups on each side, and restart rows carrying a delta.</summary>
    private static async Task SeedSmallAsync(Store store)
    {
        for (var h = H1; h < H2; h = h.AddHours(1))
        {
            var n = (int)(h - H1).TotalHours;
            foreach (var (table, db, handle) in new[] { ("query_stats", "MainDb", "0xMain"), ("procedure_stats", "ProcDb", "usp_One") })
            {
                await RowAsync(store, table, ServerIdA, db, handle, h.AddMinutes(10), 100 + n, 3 * (100 + n) + 1, 1 + n % 5, 300);
                await RowAsync(store, table, ServerIdA, db, handle, h.AddMinutes(40), 7 + n * 2, 5 * (7 + n * 2) + 2, 2 + n % 3, 300);
                await RowAsync(store, table, ServerIdA, db, handle, h.AddMinutes(25), n == 3 ? 999_999 : 0, 0, 0, 0);
                if (n % 4 == 0)
                {
                    await RowAsync(store, table, ServerIdB, db + "Two", handle + "2", h.AddMinutes(15), 50 + n, 9 * (50 + n) + 3, 4 + n, 300);
                }
            }

            await RowAsync(store, "query_stats", ServerIdA, "NullDb", "0xNull", h.AddMinutes(20), null, null, null, 300);
            await RowAsync(store, "procedure_stats", ServerIdA, "NullDb", "usp_Null", h.AddMinutes(20), null, null, null, 300);
        }

        foreach (var table in new[] { "query_stats", "procedure_stats" })
        {
            await RowAsync(store, table, ServerIdA, "RestartOnlyDb", "0xRestart", H1.AddHours(2).AddMinutes(5), 0, 0, 0, 0);
            await RowAsync(store, table, ServerIdB, "RestartEdgeDb", "0xRestartEdge", H1.AddMinutes(-10), 0, 0, 0, 0);
            await RowAsync(store, table, ServerIdA, "EdgeDb", "0xLeft", H1.AddMinutes(-10), 31, 62, 3, 300);
            await RowAsync(store, table, ServerIdB, "EdgeDb", "0xRight", H2.AddMinutes(5), 41, 82, 4, 300);
            await RowAsync(store, table, ServerIdA, "PreUpgradeDb", "0xPre", H1.AddHours(7).AddMinutes(12), 4242, 8484, 6, null);
        }

        await RefreshAsync(store);
    }

    /// <summary>Tens of thousands of raw rows over the window and the hourly rollup over them, analyzed, so the planner has a real size
    /// to cost a parallel plan against.</summary>
    private static async Task SeedLargeAsync(Store store)
    {
        await using (var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT $3 + row_number() OVER (), t, $4, $5, 'Db' || (g % 20), '0xQ' || g, '0xH' || g,
       (g * 7 + extract(minute FROM t))::bigint, (g * 13 + extract(minute FROM t))::bigint, 1 + g % 5,
       CASE WHEN g % 97 = 0 AND extract(minute FROM t) < 12 THEN 0 ELSE 300 END
FROM generate_series($1::timestamp, $2::timestamp, interval '12 minutes') AS t, generate_series(1, 600) AS g", store.Connection))
        {
            insert.Parameters.AddWithValue(DateTime.SpecifyKind(H1.AddMinutes(-90), DateTimeKind.Unspecified));
            insert.Parameters.AddWithValue(DateTime.SpecifyKind(H2.AddMinutes(90), DateTimeKind.Unspecified));
            insert.Parameters.AddWithValue(Interlocked.Add(ref s_collectionId, 10_000_000));
            insert.Parameters.AddWithValue(ServerIdA);
            insert.Parameters.AddWithValue(ServerA);
            await insert.ExecuteNonQueryAsync(store.Ct);
        }

        await RefreshAsync(store);
        await using var analyze = new NpgsqlCommand("ANALYZE", store.Connection);
        await analyze.ExecuteNonQueryAsync(store.Ct);
    }

    private static async Task RefreshAsync(Store store)
    {
        foreach (var view in new[] { TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIntervalHourlyView })
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", store.Connection);
            refresh.Parameters.AddWithValue(DateTime.SpecifyKind(H1.AddHours(-2), DateTimeKind.Unspecified));
            refresh.Parameters.AddWithValue(DateTime.SpecifyKind(H2, DateTimeKind.Unspecified));
            await refresh.ExecuteNonQueryAsync(store.Ct);
        }
    }

    private static async Task RowAsync(
        Store store, string table, int serverId, string database, string handle, DateTime at, long? worker, long? elapsed, long? executions, int? interval)
    {
        var identity = table == "procedure_stats" ? "schema_name, object_name, sql_handle" : "query_hash, sql_handle";
        var identityValues = table == "procedure_stats" ? "'dbo', $6, $7" : "$6, $7";
        await using var insert = new NpgsqlCommand($@"
INSERT INTO collect.{table}
    (collection_id, collection_time, server_id, server_name, database_name, {identity},
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, {identityValues}, $8, $9, $10, $11)", store.Connection);
        insert.Parameters.AddWithValue(Interlocked.Increment(ref s_collectionId));
        insert.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
        insert.Parameters.AddWithValue(serverId);
        insert.Parameters.AddWithValue(serverId == ServerIdA ? ServerA : ServerB);
        insert.Parameters.AddWithValue(database);
        insert.Parameters.AddWithValue(handle);
        insert.Parameters.AddWithValue("0x" + handle);
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)worker ?? DBNull.Value });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)elapsed ?? DBNull.Value });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)executions ?? DBNull.Value });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)interval ?? DBNull.Value });
        await insert.ExecuteNonQueryAsync(store.Ct);
    }

    private static async Task<Store> StoreAsync()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #9960 hybrid raw-sum live test.");
        var ct = TestContext.Current.CancellationToken;

        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct, emptyStore: true);
        NpgsqlConnection? connection = null;
        NpgsqlDataSource? dataSource = null;
        try
        {
            connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
            Assert.SkipWhen(!timescaleEnabled, "The hourly rollups are continuous aggregates: TimescaleDB is required.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerIdA, ServerA, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerIdB, ServerB, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

            /* a FRESH data source per fact: the rollup and coverage probe is cached per data source */
            dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            return new Store(scratch, connection, dataSource, ct);
        }
        catch
        {
            if (dataSource is not null)
            {
                await dataSource.DisposeAsync();
            }

            if (connection is not null)
            {
                await connection.DisposeAsync();
            }

            await scratch.DisposeAsync();
            throw;
        }
    }

    private sealed class Store : IAsyncDisposable
    {
        private readonly ScratchPostgres _scratch;

        public Store(ScratchPostgres scratch, NpgsqlConnection connection, NpgsqlDataSource dataSource, CancellationToken ct)
        {
            _scratch = scratch;
            Connection = connection;
            DataSource = dataSource;
            Ct = ct;
        }

        public NpgsqlConnection Connection { get; }
        public NpgsqlDataSource DataSource { get; }
        public CancellationToken Ct { get; }
        public string ConnectionString => _scratch.ConnectionString;

        public async ValueTask DisposeAsync()
        {
            await DataSource.DisposeAsync();
            await Connection.DisposeAsync();
            await _scratch.DisposeAsync();
        }
    }
}
