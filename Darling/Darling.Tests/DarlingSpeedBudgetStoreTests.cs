/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the class seeds its own database on the DARLING_TEST_PG cluster (DarlingSpeedBudgetStore.SeedAsync) and drops it
   through LiveStoreCleanup.RunOwnedAsync. #11715 phase 2. */

/// <summary>The seeded store the tests read: one seed at scale 0.01 with no service-state phases, shared by the class.</summary>
public sealed class DarlingSpeedBudgetSeedFixture : IAsyncLifetime
{
    internal const double Scale = 0.01;

    internal DarlingSeeded? Seeded { get; private set; }

    public async ValueTask InitializeAsync()
    {
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        if (string.IsNullOrEmpty(admin))
        {
            return;
        }

        Seeded = await DarlingSpeedBudgetStore.SeedAsync(admin, DateTime.UtcNow, Scale, phases: null, CancellationToken.None);
    }

    public async ValueTask DisposeAsync()
    {
        var seeded = Seeded;
        if (seeded is not null)
        {
            await LiveStoreCleanup.RunOwnedAsync(bodySucceeded: true, () => DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None));
        }
    }
}

public sealed class DarlingSpeedBudgetStoreTests : IClassFixture<DarlingSpeedBudgetSeedFixture>
{
    private readonly DarlingSpeedBudgetSeedFixture _fixture;

    public DarlingSpeedBudgetStoreTests(DarlingSpeedBudgetSeedFixture fixture) => _fixture = fixture;

    private DarlingSeeded Seeded
    {
        get
        {
            Assert.SkipWhen(_fixture.Seeded is null, "Set DARLING_TEST_PG to a Postgres connection string to run the speed-budget seed tests.");
            return _fixture.Seeded!;
        }
    }

    private static async Task<List<object?[]>> QueryAsync(DarlingSeeded seeded, string sql)
    {
        await using var connection = new NpgsqlConnection(seeded.ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await using var reader = await command.ExecuteReaderAsync();
        var result = new List<object?[]>();
        while (await reader.ReadAsync())
        {
            var row = new object[reader.FieldCount];
            reader.GetValues(row);
            result.Add(row.Select(v => v is DBNull ? null : v).ToArray());
        }

        return result;
    }

    /// <summary>The seed's day slices run from the seed's start, not from midnight.</summary>
    private static string DaySlice(DarlingSeeded seeded) =>
        $"floor(extract(epoch FROM collection_time - TIMESTAMP '{seeded.StartUtc:yyyy-MM-dd HH:mm:ss}') / 86400)";

    private static async Task<long> CountAsync(DarlingSeeded seeded, string sql) => Convert.ToInt64((await QueryAsync(seeded, sql))[0][0]);

    [Fact]
    public async Task EveryServerKind_IsRegistered_WithItsRegistryRow()
    {
        var seeded = Seeded;
        Assert.Equal(
            new[] { "Blocking", "Busy", "PostgreSql", "Quiet", "Quiet" },
            seeded.Servers.Select(s => s.Kind.ToString()).OrderBy(k => k, StringComparer.Ordinal).ToArray());

        var registered = await QueryAsync(seeded, "SELECT s.server_id, s.engine_kind, (SELECT count(*) FROM config.config_monitored_servers m WHERE m.server_id = s.server_id) FROM collect.servers s");
        Assert.Equal(seeded.Servers.Count, registered.Count);
        foreach (var server in seeded.Servers)
        {
            var row = Assert.Single(registered, r => (int)r[0]! == server.ServerId);
            Assert.Equal(server.Kind == DarlingSeededServerKind.PostgreSql ? "postgres" : "sqlserver", row[1]);
            Assert.Equal(1L, row[2]);
        }
    }

    /// <summary>
    /// #11715: a busy real store's three biggest raw tables hold 6 hour chunks, so the newest day is four chunks a table and a raw read of it scans one chunk
    /// of a quarter of the day, not one daily chunk holding every server's rows. The seed sets that width before it writes, and the busy server's rows an hour
    /// are a test store's measured ones (about 23,000, 30,000 and 28,000 an hour at scale 1.0), not the plan's figures.
    /// </summary>
    [Fact]
    public async Task TheBusiestRawTables_HoldSixHourChunks_AtARealStoresDensity()
    {
        var seeded = Seeded;
        var busy = seeded.Servers.Single(s => s.Kind == DarlingSeededServerKind.Busy).ServerId;
        var weekStart = seeded.StartUtc.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture);

        foreach (var (table, perHour) in new[] { ("query_stats", 23_000.0), ("procedure_stats", 30_000.0), ("query_store_stats", 28_000.0) })
        {
            var width = await QueryAsync(seeded,
                $"SELECT EXTRACT(EPOCH FROM time_interval)::bigint / 3600 FROM timescaledb_information.dimensions WHERE hypertable_schema = 'collect' AND hypertable_name = '{table}'");
            Assert.Equal(6L, Convert.ToInt64(Assert.Single(width)[0]));

            /* A day holds four 6 hour chunks, so the week holds at least 28 and none is a daily chunk. */
            var chunks = await CountAsync(seeded, $"SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = '{table}'");
            Assert.True(chunks >= 28, $"{table} holds {chunks} chunks for a week of 6 hour chunks.");

            /* The week only: the Query Store tables also hold the days before it. */
            var busyRows = await CountAsync(seeded, $"SELECT count(*) FROM collect.{table} WHERE server_id = {busy} AND collection_time >= TIMESTAMP '{weekStart}'");
            var seededPerHour = busyRows / (7.0 * 24) / DarlingSpeedBudgetSeedFixture.Scale;
            Assert.InRange(seededPerHour, perHour / 1.5, perHour * 1.5);
        }
    }

    /// <summary>
    /// #12292: a real server holds one object type for a (database, schema, object) name, because a schema's object names are unique across procedures, triggers and
    /// functions. The top procedures mid read ranks its winners by name and answers from the raw rows when a winner holds two types, so a seed that gave one name
    /// several types sent the first-call read down both paths.
    /// </summary>
    [Fact]
    public async Task AProcedureName_CarriesOneObjectType()
    {
        var seeded = Seeded;
        Assert.True(await CountAsync(seeded, "SELECT count(*) FROM collect.procedure_stats") > 0);
        Assert.True(await CountAsync(seeded, "SELECT count(DISTINCT object_type) FROM collect.procedure_stats") > 1);

        var split = await QueryAsync(seeded,
            "SELECT server_id, database_name, schema_name, object_name, count(DISTINCT object_type) FROM collect.procedure_stats " +
            "GROUP BY server_id, database_name, schema_name, object_name HAVING count(DISTINCT object_type) > 1 ORDER BY 1, 2, 3, 4 LIMIT 5");
        Assert.Empty(split);
    }

    [Fact]
    public async Task RowsPerServer_FollowTheServerScale_AndTheStoresCadence()
    {
        var seeded = Seeded;
        var busy = seeded.Servers.Single(s => s.Kind == DarlingSeededServerKind.Busy).ServerId;
        var blocking = seeded.Servers.Single(s => s.Kind == DarlingSeededServerKind.Blocking).ServerId;
        var quiet = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Quiet).ServerId;

        /* The busy server's daily rows at scale 1.0, times the scale, for 7 days. Each collection rounds its row count, so the bound is a quarter either way. */
        var expectedBusy = DarlingSpeedBudgetStore.BusyRowsPerDay["query_stats"] * DarlingSpeedBudgetSeedFixture.Scale * 7;
        var busyRows = await CountAsync(seeded, $"SELECT count(*) FROM collect.query_stats WHERE server_id = {busy}");
        Assert.InRange(busyRows, expectedBusy * 0.75, expectedBusy * 1.25);

        var blockingRows = await CountAsync(seeded, $"SELECT count(*) FROM collect.query_stats WHERE server_id = {blocking}");
        var quietRows = await CountAsync(seeded, $"SELECT count(*) FROM collect.query_stats WHERE server_id = {quiet}");
        Assert.InRange(blockingRows, expectedBusy * 0.25 * 0.5, expectedBusy * 0.25 * 1.5);
        /* #11715: query_stats collects every minute, so at the test scale the measured busy rate puts the blocking server (0.25) and the quiet ones (0.05) both under
           one row a collection, and the seed writes one row a collection at the least. They tie there, so the order of the two scales is read on query_store_stats,
           which collects every 5 minutes and leaves the blocking server above that floor. */
        Assert.True(quietRows > 0 && quietRows <= blockingRows, $"quiet {quietRows} should not be over blocking {blockingRows}");
        var blockingStoreRows = await CountAsync(seeded, $"SELECT count(*) FROM collect.query_store_stats WHERE server_id = {blocking}");
        var quietStoreRows = await CountAsync(seeded, $"SELECT count(*) FROM collect.query_store_stats WHERE server_id = {quiet}");
        Assert.True(quietStoreRows > 0 && quietStoreRows < blockingStoreRows, $"quiet {quietStoreRows} should be under blocking {blockingStoreRows}");

        /* The cadence is the store's own: a day of wait_stats has one collection time per interval of its schedule row. */
        var cadence = PerformanceMonitor.Collectors.CollectorScheduleDefaults.All["wait_stats"].FrequencyMinutes;
        var perDay = await QueryAsync(seeded,
            $"SELECT {DaySlice(seeded)}, count(DISTINCT collection_time) FROM collect.wait_stats WHERE server_id = {busy} GROUP BY 1");
        Assert.Equal(7, perDay.Count);
        Assert.True(perDay.All(r => Convert.ToInt32(r[1]) == Math.Max(1, 1440 / cadence)), $"cadence {cadence} min wants {Math.Max(1, 1440 / cadence)} collections a day, got {string.Join(",", perDay.Select(r => r[1]))}");

        Assert.True(seeded.Timings.ContainsKey("inserts"));
        Assert.True(seeded.RowsByTable["query_stats"] >= busyRows + blockingRows + quietRows);
    }

    [Fact]
    public async Task EachDay_HoldsTheServersWholeHashPool_NotOneRepeatedHash()
    {
        var seeded = Seeded;
        var busy = seeded.Servers.Single(s => s.Kind == DarlingSeededServerKind.Busy).ServerId;
        var days = await QueryAsync(seeded,
            $"SELECT {DaySlice(seeded)}, count(*), count(DISTINCT query_hash) FROM collect.query_stats WHERE server_id = {busy} GROUP BY 1 ORDER BY 1");
        Assert.Equal(7, days.Count);
        foreach (var day in days)
        {
            Assert.Equal(Math.Min(10_000L, (long)day[1]!), (long)day[2]!);
        }
    }

    [Fact]
    public async Task CumulativeColumns_NeverDecreasePerKey()
    {
        var seeded = Seeded;
        var waits = await CountAsync(seeded, """
            SELECT count(*) FROM (
                SELECT waiting_tasks_count, wait_time_ms,
                       lag(waiting_tasks_count) OVER w AS prev_count, lag(wait_time_ms) OVER w AS prev_time
                FROM collect.wait_stats WINDOW w AS (PARTITION BY server_id, wait_type ORDER BY collection_time)) t
            WHERE waiting_tasks_count < prev_count OR wait_time_ms < prev_time
            """);
        Assert.Equal(0L, waits);

        var queries = await CountAsync(seeded, """
            SELECT count(*) FROM (
                SELECT execution_count, total_worker_time,
                       lag(execution_count) OVER w AS prev_count, lag(total_worker_time) OVER w AS prev_cpu
                FROM collect.query_stats WINDOW w AS (PARTITION BY server_id, query_hash, query_plan_hash ORDER BY collection_time)) t
            WHERE execution_count < prev_count OR total_worker_time < prev_cpu
            """);
        Assert.Equal(0L, queries);

        /* The check can fail: it sees keys that repeat, so it compared something. */
        var repeated = await CountAsync(seeded, "SELECT count(*) FROM (SELECT 1 FROM collect.wait_stats GROUP BY server_id, wait_type HAVING count(*) > 1) t");
        Assert.True(repeated > 0);
    }

    [Fact]
    public async Task TheBlockingServer_HoldsTheMostBlockedProcessReports()
    {
        var seeded = Seeded;
        var counts = (await QueryAsync(seeded, "SELECT server_id, count(*) FROM collect.blocked_process_reports GROUP BY server_id"))
            .ToDictionary(r => (int)r[0]!, r => (long)r[1]!);
        var blocking = seeded.Servers.Single(s => s.Kind == DarlingSeededServerKind.Blocking).ServerId;
        Assert.Equal(counts.Values.Max(), counts[blocking]);
        Assert.Equal(7 * 100, counts[blocking]);
        Assert.All(counts.Where(c => c.Key != blocking), c => Assert.True(c.Value < counts[blocking]));

        var deadlocks = await CountAsync(seeded, $"SELECT count(*) FROM collect.deadlocks WHERE server_id = {blocking}");
        Assert.Equal(7 * 100, deadlocks);
    }

    [Fact]
    public async Task EveryCollectTable_AnMcpReadReads_HasRows()
    {
        var seeded = Seeded;
        var docs = FindDocs();
        var tokens = Regex.Matches(File.ReadAllText(docs), @"`collect\.([a-z0-9_]+)`").Select(m => m.Groups[1].Value).Distinct(StringComparer.Ordinal).ToList();
        Assert.True(tokens.Count > 50, "the tool-table page names the tables the MCP reads read");

        /* The catalog's own list of collect tables written by a collector: its hypertables. */
        var hypertables = (await QueryAsync(seeded,
            "SELECT hypertable_name FROM timescaledb_information.hypertables WHERE hypertable_schema = 'collect'"))
            .Select(r => (string)r[0]!).ToHashSet(StringComparer.Ordinal);
        var read = tokens.Where(hypertables.Contains).ToList();
        Assert.True(read.Count > 30, "the MCP reads read many collector tables");

        var empty = new List<string>();
        foreach (var table in read)
        {
            if (await CountAsync(seeded, $"SELECT CASE WHEN EXISTS (SELECT 1 FROM collect.\"{table}\") THEN 1 ELSE 0 END") == 0)
            {
                empty.Add(table);
            }
        }

        Assert.True(empty.Count == 0, "Tables an MCP read reads that the seed left empty: " + string.Join(", ", empty));
    }

    [Fact]
    public async Task PgStatementText_HoldsTheTextOfEveryQueryIdTheStatementStatsCarry()
    {
        var seeded = Seeded;
        var pg = seeded.Servers.Single(s => s.Kind == DarlingSeededServerKind.PostgreSql).ServerId;
        Assert.True(await CountAsync(seeded, $"SELECT count(*) FROM collect.pg_statement_stats WHERE server_id = {pg}") > 0);

        /* A statement the tools list with no text is a query id the seed left without a row, or one that does not match the stats' id. */
        var withoutText = await CountAsync(seeded,
            $"SELECT count(*) FROM (SELECT DISTINCT queryid FROM collect.pg_statement_stats WHERE server_id = {pg}) AS s LEFT JOIN collect.pg_statement_text AS t ON t.server_id = {pg} AND t.queryid = s.queryid WHERE t.queryid IS NULL");
        Assert.Equal(0, withoutText);
        Assert.True(await CountAsync(seeded, $"SELECT count(*) FROM collect.pg_statement_text WHERE server_id = {pg} AND length(query_text) > 0 AND first_seen < last_seen") > 0);
    }

    [Fact]
    public async Task SchemaInventory_HoldsTheTablesTheQueryTextNames_WithTheirColumnsKeysAndStatistics()
    {
        var seeded = Seeded;
        var busy = seeded.Servers.Single(s => s.Kind == DarlingSeededServerKind.Busy).ServerId;

        /* Every table the busy server's Query Store text reads is a current table of that database, the way the text names it. */
        var missing = await CountAsync(seeded,
            $"SELECT count(*) FROM (SELECT DISTINCT q.database_name, m[1] AS name FROM collect.query_store_text AS q CROSS JOIN LATERAL regexp_matches(q.query_sql_text, 'dbo\\.(Orders[0-9]+)', 'g') AS m WHERE q.server_id = {busy}) AS n " +
            $"WHERE NOT EXISTS (SELECT 1 FROM collect.schema_objects AS o WHERE o.server_id = {busy} AND o.database_name = n.database_name AND o.object_name = n.name AND o.valid_to IS NULL AND o.object_type = 'U')");
        Assert.Equal(0, missing);

        /* A current table has columns, a primary key and the index the fixture plan names, and statistics that name the same object id. */
        var bare = await CountAsync(seeded,
            $"SELECT count(*) FROM collect.schema_objects AS o WHERE o.server_id = {busy} AND o.valid_to IS NULL AND o.object_type = 'U' AND NOT (" +
            "EXISTS (SELECT 1 FROM collect.schema_columns c WHERE c.version_id = o.version_id AND c.is_current) AND " +
            "EXISTS (SELECT 1 FROM collect.schema_indexes i WHERE i.version_id = o.version_id AND i.is_primary_key) AND " +
            "EXISTS (SELECT 1 FROM collect.schema_constraints k WHERE k.version_id = o.version_id AND k.kind = 'P') AND " +
            "EXISTS (SELECT 1 FROM collect.column_stats s WHERE s.server_id = o.server_id AND s.database_name = o.database_name AND s.object_id = o.object_id))");
        Assert.Equal(0, bare);

        /* The history has a closed version and its successor, so a read of changes in a window finds something, and each database has its capture cursor. */
        Assert.True(await CountAsync(seeded, $"SELECT count(*) FROM collect.schema_objects c JOIN collect.schema_objects n ON n.server_id = c.server_id AND n.database_name = c.database_name AND n.object_id = c.object_id AND n.valid_to IS NULL AND n.change_kind = 'altered' WHERE c.server_id = {busy} AND c.valid_to = n.valid_from") > 0);
        Assert.Equal(
            await CountAsync(seeded, $"SELECT count(DISTINCT database_name) FROM collect.schema_objects WHERE server_id = {busy}"),
            await CountAsync(seeded, $"SELECT count(*) FROM collect.schema_capture_state WHERE server_id = {busy}"));
        Assert.True(await CountAsync(seeded, $"SELECT count(*) FROM collect.schema_capture_passes WHERE server_id = {busy}") > 0);
        Assert.True(await CountAsync(seeded, $"SELECT count(*) FROM collect.column_stats_runs WHERE server_id = {busy}") > 0);
    }

    [Fact]
    public async Task ObjectInventoryAndDependencies_AnswerTheReferenceBuildersQueries_AndAgreeWithTheSchemaInventory()
    {
        var seeded = Seeded;
        var busy = seeded.Servers.Single(s => s.Kind == DarlingSeededServerKind.Busy).ServerId;

        /* The references build's own read of the views to search statement text for: the newest object list of every database. */
        var views = await QueryAsync(seeded, $"SELECT i.database_name, i.object_name FROM collect.object_inventory AS i WHERE i.server_id = {busy} AND i.type_desc = 'VIEW' AND i.database_name IS NOT NULL AND i.object_name IS NOT NULL AND i.collection_time = (SELECT max(l.collection_time) FROM collect.object_inventory AS l WHERE l.server_id = i.server_id AND l.database_name = i.database_name)");
        Assert.NotEmpty(views);

        /* The inventory and the schema history name the same views, and every dependency names a view and a table of the inventory. */
        Assert.Equal(0, await CountAsync(seeded,
            $"SELECT count(*) FROM collect.object_inventory AS i WHERE i.server_id = {busy} AND i.type_desc = 'VIEW' AND NOT EXISTS (SELECT 1 FROM collect.schema_objects AS o WHERE o.server_id = i.server_id AND o.database_name = i.database_name AND o.object_name = i.object_name AND o.object_type = 'V' AND o.valid_to IS NULL)"));
        var dependencies = await CountAsync(seeded, $"SELECT count(*) FROM collect.object_dependencies WHERE server_id = {busy}");
        Assert.True(dependencies > 0);
        Assert.Equal(0, await CountAsync(seeded,
            $"SELECT count(*) FROM collect.object_dependencies AS d WHERE d.server_id = {busy} AND NOT (EXISTS (SELECT 1 FROM collect.object_inventory i WHERE i.server_id = d.server_id AND i.database_name = d.database_name AND i.object_name = d.referencing_name AND i.type_desc = 'VIEW') " +
            "AND EXISTS (SELECT 1 FROM collect.object_inventory i WHERE i.server_id = d.server_id AND i.database_name = COALESCE(d.referenced_database, d.database_name) AND i.object_name = d.referenced_name AND i.type_desc = 'USER_TABLE'))"));
    }

    private static string FindDocs()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null)
        {
            var candidate = Path.Combine(directory.FullName, "docs", "darling", "mcp-tool-tables.md");
            if (File.Exists(candidate))
            {
                return candidate;
            }

            directory = directory.Parent;
        }

        throw new FileNotFoundException("docs/darling/mcp-tool-tables.md is not above the test binaries.");
    }
}
