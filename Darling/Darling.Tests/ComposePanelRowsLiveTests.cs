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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The rows a composed panel returns from seeded tables, over the raw route. Each expected row reads "bucket hour|group|value".</summary>
/* #1776 own-store: every test here boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ComposePanelRowsLiveTests
{
    /* The quotes here and in the fixture names below break the statement if a value ever lands in its text. */
    private const string Alpha = "pm14673-al'pha";
    private const string Beta = "pm14673-beta";
    private const string Gamma = "pm14673-gamma";
    private static readonly DateTime Start = new(2026, 7, 18, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime End = Start.AddHours(6);

    [Fact]
    public async Task AWaitPanel_CountsItsOwnWindowAndServers()
    {
        await using var store = await Store.CreateAsync();
        Task Add(string server, int minute, long wait, long signal, int interval = 60) =>
            store.AddAsync("wait_stats", server, minute, ("wait_type", "LCK_M_X"), ("delta_wait_time_ms", wait), ("delta_signal_wait_time_ms", signal), ("sample_interval_seconds", interval));
        await Add(Alpha, 70, 300, 30);
        await Add(Alpha, 80, 100, 50, interval: 0); /* an unmeasured interval counts in a ratio, not in a sum */
        await Add(Alpha, 200, 0, 0, interval: 0); /* an hour with no wait has no percentage */
        await Add(Alpha, -1, 1_000, 0);
        await Add(Alpha, 361, 2_000, 0);
        await Add(Beta, 130, 500, 0);
        await Add(Gamma, 140, 700, 0);

        const string Sum = """{"source":"wait_stats","measure":"wait_time_ms","aggregate":"sum","timeBucket":"hour","viz":"line"}""";
        Assert.Equal(["1|300"], await store.RunAsync(Sum, [Alpha]));
        Assert.Equal(["1|300", "2|500"], await store.RunAsync(Sum, [Alpha, Beta]));
        Assert.Equal(["1|300", "2|1200"], await store.RunAsync(Sum));
        Assert.Equal(["1|20", "3|"], await store.RunAsync("""{"source":"wait_stats","ratio":"signal_wait_pct","timeBucket":"hour","viz":"line"}""", [Alpha]));
    }

    [Fact]
    public async Task AProcedurePanel_FiltersByItsValues_AndWeighsTheAverageByExecutions()
    {
        await using var store = await Store.CreateAsync();
        Task Add(string database, string name, long elapsedUs, long executions) =>
            store.AddAsync("procedure_stats", Alpha, 70, ("database_name", database), ("object_name", name), ("delta_elapsed_time", elapsedUs), ("delta_execution_count", executions), ("sample_interval_seconds", 60));
        await Add("Sales", "usp_PaymentAdd", 4_000, 1);
        await Add("O'Brien", "usp_Payment'List", 10_000, 4);
        await Add("Other", "usp_Report", 46_000, 1);

        static string Sum(string filter) =>
            $$"""{"source":"procedure_stats","measure":"proc_elapsed_us","aggregate":"sum","timeBucket":"hour","viz":"line","filters":[{{filter}}]}""";
        Assert.Equal(["1|60"], await store.RunAsync(Sum("")));
        Assert.Equal(["1|14"], await store.RunAsync(Sum("""{"dimension":"database_name","op":"eq","value":["Sales","O'Brien"]}""")));
        Assert.Equal(["1|10"], await store.RunAsync(Sum("""{"dimension":"database_name","op":"eq","value":"$db"}"""), variable: ("db", "O'Brien")));
        Assert.Equal(["1|10"], await store.RunAsync(Sum("""{"dimension":"object_name","op":"like","value":"usp_Payment'%"}""")));
        Assert.Equal(["1|10"], await store.RunAsync("""{"source":"procedure_stats","ratio":"proc_avg_elapsed_us","timeBucket":"hour","viz":"line"}"""));
    }

    [Fact]
    public async Task EventAndGaugePanels_AggregateTheirRows()
    {
        await using var store = await Store.CreateAsync();
        for (var i = 1; i <= 21; i++)
        {
            await store.AddAsync("long_query_completions", Alpha, 60 + i, ("duration_microseconds", i * 1_000L));
        }

        static string Completions(string aggregate) =>
            $$"""{"source":"long_query_completions","measure":"lqc_duration_us","aggregate":"{{aggregate}}","timeBucket":"hour","viz":"line"}""";
        Assert.Equal(["1|20"], await store.RunAsync(Completions("percentile_cont")));
        Assert.Equal(["1|11"], await store.RunAsync(Completions("avg")));
        Assert.Equal(["1|21"], await store.RunAsync(Completions("count")));

        await store.AddAsync("deadlocks", Alpha, 70);
        await store.AddAsync("deadlocks", Alpha, 80);
        await store.AddAsync("deadlocks", Alpha, 400);
        Assert.Equal(["1|2"], await store.RunAsync("""{"source":"deadlocks","measure":"deadlock_count","aggregate":"count","timeBucket":"hour","viz":"line"}"""));

        await store.AddAsync("memory_grant_stats", Alpha, 70, ("used_memory_mb", 50), ("granted_memory_mb", 100), ("waiter_count", 2));
        await store.AddAsync("memory_grant_stats", Alpha, 80, ("used_memory_mb", 100), ("granted_memory_mb", 400), ("waiter_count", 7));
        Assert.Equal(["1|30"], await store.RunAsync("""{"source":"memory_grant_stats","ratio":"grant_used_pct","timeBucket":"hour","viz":"line"}"""));
        Assert.Equal(["1|7"], await store.RunAsync("""{"source":"memory_grant_stats","measure":"grant_waiters","aggregate":"max","timeBucket":"hour","viz":"line"}"""));

        foreach (var (server, minute, value) in new[] { (Alpha, 70, 10), (Alpha, 80, 30), (Beta, 70, 50) })
        {
            await store.AddAsync("cpu_utilization_stats", server, minute, ("sqlserver_cpu_utilization", value));
            await store.AddAsync("memory_stats", server, minute, ("total_server_memory_mb", value * 10));
        }

        Assert.Equal([Beta + "|50", Alpha + "|20"], await store.RunAsync("""{"source":"cpu_utilization_stats","measure":"sqlserver_cpu_utilization","aggregate":"avg","topN":5,"groupBy":["server"],"viz":"bar"}"""));
        Assert.Equal([Beta + "|500", Alpha + "|200"], await store.RunAsync("""{"source":"memory_stats","measure":"mem_total_server_mb","aggregate":"avg","topN":5,"groupBy":["server"],"viz":"bar"}"""));

        foreach (var (replica, minute, lag, state) in new[] { ("R1", 70, 9, "SYNCHRONIZED"), ("R1", 80, 5, "SYNCHRONIZED"), ("R2", 70, 0, "NOT SYNCHRONIZING") })
        {
            await store.AddAsync("ag_database_replica_states", Alpha, minute, ("replica_server_name", replica), ("secondary_lag_seconds", (long)lag), ("synchronization_state_desc", state));
        }

        static string Lag(string filter) =>
            $$"""{"source":"ag_database_replica_states","measure":"ag_secondary_lag","aggregate":"max","timeBucket":"hour","groupBy":["replica_server_name"],"viz":"line","filters":[{{filter}}]}""";
        Assert.Equal(["1|R1|9", "1|R2|0"], (await store.RunAsync(Lag(""))).Order(StringComparer.Ordinal));
        Assert.Equal(["1|R1|9"], await store.RunAsync(Lag("""{"dimension":"synchronization_state_desc","op":"neq","value":"NOT SYNCHRONIZING"}""")));
    }

    [Fact]
    public async Task ARankedPanel_KeepsTheLargestTotals()
    {
        await using var store = await Store.CreateAsync();
        foreach (var (server, database, worker) in new[] { (Alpha, "Small", 1_000L), (Alpha, "Sales", 3_000L), (Alpha, "HR", 2_000L), (Beta, "HR", 4_000L), (Alpha, "Unmeasured", (long?)null) })
        {
            await store.AddAsync("query_stats", server, 70, ("database_name", database), ("delta_worker_time", worker), ("sample_interval_seconds", 60));
        }

        const string TopTwo = """{"source":"query_stats","measure":"query_worker_us","aggregate":"sum","topN":2,"groupBy":["database_name"],"viz":"bar"}""";
        Assert.Equal(["HR|6", "Sales|3"], await store.RunAsync(TopTwo));
        Assert.Equal(["Sales|3", "HR|2"], await store.RunAsync(TopTwo, [Alpha]));
    }

    [Fact]
    public async Task AQueryStorePanel_WeighsByExecutions_OnBothRoutes()
    {
        await using var store = await Store.CreateAsync();
        Task Add(string table, string server, int minute, long query, long interval, long executions, long durationUs, long cpuUs, string? module) =>
            store.AddAsync(table, server, minute, ("database_name", "Sales"), ("query_id", query), ("plan_id", query), ("runtime_stats_interval_id", interval),
                ("first_execution_time", Start.AddHours(interval).Date), ("execution_type_desc", "Regular"), ("query_hash", "0x0" + query), ("module_name", module),
                ("execution_count", executions), ("avg_duration_us", durationUs), ("avg_cpu_time_us", cpuUs));

        /* Query 1's first interval was captured twice: only the later capture counts. */
        await Add("query_store_stats", Alpha, 70, 1, 1, 10, 1_000, 1_000_000, "usp_Order");
        await Add("query_store_stats", Alpha, 80, 1, 1, 30, 2_000, 1_000_000, "usp_Order");
        await Add("query_store_stats", Alpha, 90, 1, 2, 10, 6_000, 1_000_000, "usp_Order");
        await Add("query_store_stats", Alpha, 90, 2, 1, 1, 126_000, 30_000_000, null);

        Assert.Equal(["1|6"], await store.RunAsync("""{"source":"query_store_stats","ratio":"qs_avg_duration_us","timeBucket":"hour","viz":"line"}"""));
        Assert.Equal(["0x01|40", "0x02|30"], await store.RunAsync("""{"source":"query_store_stats","ratio":"qs_total_cpu_us","topN":10,"groupBy":["query_hash"],"viz":"table"}"""));

        await Add("query_store_interval_wide", Alpha, 80, 1, 1, 30, 2_000, 1_000_000, "usp_Order");
        await Add("query_store_interval_wide", Beta, 80, 2, 1, 5, 2_000, 1_000_000, null);
        const string Executions = """{"source":"query_store_stats","measure":"qs_executions","aggregate":"sum","topN":10,"groupBy":["server"],"viz":"table"}""";
        Assert.Equal([Alpha + "|41"], await store.RunAsync(Executions));
        Assert.Equal([Alpha + "|30", Beta + "|5"], await store.RunAsync(Executions, wide: true));
        Assert.Equal([Alpha + "|30"], await store.RunAsync(
            """{"source":"query_store_stats","measure":"qs_executions","aggregate":"sum","topN":10,"groupBy":["server"],"viz":"table","filters":[{"dimension":"module_name","op":"like","value":"usp_%"}]}""", wide: true));
    }

    [Fact]
    public async Task ATimeSeriesOverTheRowCap_KeepsTheNewestBuckets()
    {
        await using var store = await Store.CreateAsync();
        /* 360 minutes of 30 wait types is 10,800 rows, 800 over the cap: the first 26 minutes drop out. */
        await store.ExecuteAsync($"""
            INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_wait_time_ms, sample_interval_seconds)
            SELECT m, TIMESTAMP '2026-07-18 00:00:30' + m * INTERVAL '1 minute', {Store.IdOf(Beta)}, '{Beta}', 'W' || w, 1, 60
            FROM generate_series(0, 359) AS m CROSS JOIN generate_series(1, 30) AS w
            """);

        var buckets = await store.BucketsAsync("""{"source":"wait_stats","measure":"wait_time_ms","aggregate":"sum","timeBucket":"minute","groupBy":["wait_type"],"viz":"stacked"}""");
        Assert.Equal(ComposeLimits.HardRowCap, buckets.Count);
        Assert.Equal(DateTime.SpecifyKind(Start.AddMinutes(26), DateTimeKind.Unspecified), DateTime.SpecifyKind(buckets[0], DateTimeKind.Unspecified));
        Assert.Equal(DateTime.SpecifyKind(Start.AddMinutes(359), DateTimeKind.Unspecified), DateTime.SpecifyKind(buckets[^1], DateTimeKind.Unspecified));
        Assert.Equal(buckets.Order(), buckets);
    }

    private sealed class Store(ScratchPostgres scratch, NpgsqlConnection connection) : IAsyncDisposable
    {
        private static CancellationToken Ct => TestContext.Current.CancellationToken;

        public static int IdOf(string server) => server == Alpha ? 146731 : server == Beta ? 146732 : 146733;

        public static async Task<Store> CreateAsync()
        {
            var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live composed panels.");

            var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, Ct);
            var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(Ct);
            foreach (var server in new[] { Alpha, Beta, Gamma })
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, IdOf(server), server, Ct);
            }

            return new Store(scratch, connection);
        }

        public Task AddAsync(string table, string server, int minute, params (string Column, object? Value)[] values) =>
            StoreRowSeed.InsertAsync(connection, table, IdOf(server), server, Start.AddMinutes(minute), Ct, values);

        public async Task ExecuteAsync(string sql)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync(Ct);
        }

        public async Task<List<string>> RunAsync(string panel, string[]? servers = null, (string Name, string Value)? variable = null, bool wide = false)
        {
            await using var command = Command(panel, servers, variable, wide);
            await using var reader = await command.ExecuteReaderAsync(Ct);
            var rows = new List<string>();
            while (await reader.ReadAsync(Ct))
            {
                rows.Add(string.Join('|', Enumerable.Range(0, reader.FieldCount).Select(i => reader.GetValue(i) switch
                {
                    DateTime bucket => bucket.Hour.ToString(CultureInfo.InvariantCulture),
                    double value => Math.Round(value, 3).ToString(CultureInfo.InvariantCulture),
                    var other => other.ToString(),
                })));
            }

            return rows;
        }

        public async Task<List<DateTime>> BucketsAsync(string panel)
        {
            await using var command = Command(panel, null, null, wide: false);
            await using var reader = await command.ExecuteReaderAsync(Ct);
            var buckets = new List<DateTime>();
            while (await reader.ReadAsync(Ct))
            {
                buckets.Add(reader.GetDateTime(reader.GetOrdinal("bucket")));
            }

            return buckets;
        }

        private NpgsqlCommand Command(string panel, string[]? servers, (string Name, string Value)? variable, bool wide)
        {
            var (plan, parseError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(panel)!, variable is { } declared ? [declared.Name] : []);
            Assert.True(parseError is null, parseError);
            var variables = variable is { } bound
                ? new Dictionary<string, string?>(StringComparer.Ordinal) { [bound.Name] = bound.Value }
                : ComposeRunContext.NoVariables;
            var (compiled, compileError) = ComposeCompiler.Compile(plan!, new ComposeRunContext(
                servers, Start, End, variables, RollupAvailability.All, End, RollupCoverage.Unknown, QueryStoreWideEligible: wide));
            Assert.True(compileError is null, compileError);

            var command = new NpgsqlCommand(compiled!.Sql, connection);
            command.Parameters.AddRange(compiled.Parameters.ToArray());
            return command;
        }

        public async ValueTask DisposeAsync()
        {
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }
}
