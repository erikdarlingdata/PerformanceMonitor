using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here reaches DARLING_TEST_PG only
   to CREATE and DROP its own database through ScratchPostgres, then works entirely inside it.

   #11583: a fleet or scoped procedure_stats panel filtered on object_name reads the procedure name catalog's keys and then the table through
   the name index, for the servers whose catalog coverage holds over the window. The answer must be dev's answer: the same statement compiled
   without the catalog (ProcedureNameCatalogReady false), run on the same rows, row for row. The store below is seeded to hold every edge the
   three arms split on: servers with full coverage, coverage that ends inside the window (rows after it), coverage that starts after the window
   start, no coverage row, a server the registry does not list, restart rows, a name in two databases and two schemas, a NULL schema, a catalog
   whose last_seen lags its newest row by the full hour, and two keys that spell one qualified name. */
public sealed class ComposeProcedureNameCatalogLiveTests
{
    private static readonly string[] s_scopedNames = ["srv1", "srv3"];

    /// <summary>
    /// Servers 1 and 2 are covered over the whole window (2 stops covering 100 minutes before its end, 1 stops 30 minutes before), server 3
    /// has no coverage row, server 4 starts its coverage an hour after the window starts, server 5 is not registered and has none. Every server
    /// holds one row per key every 5 minutes from 90 minutes before the window to 10 minutes after it.
    /// </summary>
    private const string Seed = @"
INSERT INTO collect.procedure_stats(collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type,
    execution_count, delta_execution_count, delta_worker_time, sample_interval_seconds)
SELECT row_number() OVER (ORDER BY s.id, k.db, k.sch, k.obj, g.t), g.t, s.id, 'srv' || s.id, k.db, k.sch, k.obj, 'P',
       1000, 2 + (extract(minute FROM g.t)::int % 3), (extract(minute FROM g.t)::int % 7 + 1) * 100 + s.id,
       CASE WHEN s.id = 1 AND k.obj = 'usp_Target' AND extract(minute FROM g.t)::int % 20 = 0 THEN 0 ELSE 60 END
FROM (VALUES (1), (2), (3), (4), (5)) AS s(id)
CROSS JOIN (VALUES ('db1', 'dbo', 'usp_Target'), ('db2', 'dbo', 'usp_Target'), ('db1', 'app', 'usp_Target'), ('db1', NULL, 'usp_Target'),
                   ('db1', 'dbo', 'usp_TargetBig'), ('db1', 'dbo', 'usp_Other'), ('db1', 'a', 'b.c'), ('db1', 'a.b', 'c')) AS k(db, sch, obj)
CROSS JOIN generate_series($1::timestamp - interval '5 hours 30 minutes', $1::timestamp + interval '10 minutes', interval '5 minutes') AS g(t);
INSERT INTO collect.procedure_stats(collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type,
    execution_count, delta_execution_count, delta_worker_time, sample_interval_seconds)
SELECT 100000 + row_number() OVER (ORDER BY t), t, 1, 'srv1', 'db1', 'dbo', 'usp_Lag', 'P', 5, 3, 250, 60
FROM (VALUES ($1::timestamp - interval '4 hours 50 minutes'), ($1::timestamp - interval '4 hours 10 minutes'),
             ($1::timestamp - interval '3 hours 55 minutes'), ($1::timestamp - interval '3 hours 50 minutes')) AS lag(t);";

    /* The catalog as the collector writes it: first_seen and last_seen of each key over the rows the server's coverage holds. Server 4's
       catalog is left empty on purpose: its coverage starts after the window start, so a read of it that used the catalog would return nothing. The lag
       key's last_seen stays at its first row (the collector moves it only when it advances by more than an hour). */
    private const string CatalogSeed = @"
INSERT INTO collect.procedure_name_catalog_coverage(server_id, covered_from, covered_through)
VALUES (1, $1::timestamp - interval '7 hours', $1::timestamp - interval '30 minutes'),
       (2, $1::timestamp - interval '7 hours', $1::timestamp - interval '100 minutes'),
       (4, $1::timestamp - interval '3 hours', $1::timestamp);
INSERT INTO collect.procedure_name_catalog(server_id, database_name, schema_name, object_name, first_seen, last_seen)
SELECT p.server_id, p.database_name, COALESCE(p.schema_name, ''), p.object_name, min(p.collection_time), max(p.collection_time)
FROM collect.procedure_stats AS p
JOIN collect.procedure_name_catalog_coverage AS cv ON cv.server_id = p.server_id
WHERE p.server_id IN (1, 2) AND p.collection_time <= cv.covered_through AND p.object_name <> 'usp_Lag'
GROUP BY p.server_id, p.database_name, COALESCE(p.schema_name, ''), p.object_name;
INSERT INTO collect.procedure_name_catalog(server_id, database_name, schema_name, object_name, first_seen, last_seen)
SELECT 1, 'db1', 'dbo', 'usp_Lag', $1::timestamp - interval '4 hours 50 minutes', $1::timestamp - interval '4 hours 50 minutes';
ANALYZE collect.procedure_stats;
ANALYZE collect.procedure_name_catalog;";

    private const string Field =
        "{\"source\":\"procedure_stats\",\"ratio\":\"proc_avg_cpu_us\",\"timeBucket\":\"minute\",\"viz\":\"line\","
        + "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"eq\",\"value\":\"usp_Target\"}]}";

    private const string InListGrouped =
        "{\"source\":\"procedure_stats\",\"measure\":\"proc_executions\",\"aggregate\":\"sum\",\"topN\":50,\"timeBucket\":\"hour\","
        + "\"groupBy\":[\"database_name\",\"schema_name\",\"object_name\"],\"viz\":\"table\","
        + "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"eq\",\"value\":[\"usp_Target\",\"usp_Lag\",\"usp_NoSuchName\"]}]}";

    private const string LikeGrouped =
        "{\"source\":\"procedure_stats\",\"measure\":\"proc_worker_us\",\"aggregate\":\"sum\",\"topN\":50,\"timeBucket\":\"minute\","
        + "\"groupBy\":[\"server\",\"database_name\",\"object_name\"],\"viz\":\"table\","
        + "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"like\",\"value\":\"%Target%\"}]}";

    private const string TwinKeys =
        "{\"source\":\"procedure_stats\",\"measure\":\"proc_executions\",\"aggregate\":\"sum\",\"topN\":50,\"timeBucket\":\"minute\","
        + "\"groupBy\":[\"database_name\",\"schema_name\",\"object_name\"],\"viz\":\"table\","
        + "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"like\",\"value\":\"%c\"}]}";

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection, DateTime End)> OpenStoreAsync(CancellationToken ct)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11583 live test.");
        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecAsync(connection, ProcedureNameCatalog.MigrationSql, ct);
        await ExecAsync(connection, ProcedureStatsNameIndex.CreateSql, ct);
        for (var id = 1; id <= 4; id++)
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, id, "srv" + id, ct);
        }

        var end = LiveClock.AnchoredEnd();
        foreach (var statement in System.Text.RegularExpressions.Regex.Split(Seed, @";\s*(?=INSERT INTO)"))
        {
            await ExecAsync(connection, statement, ct, end);
        }

        foreach (var statement in System.Text.RegularExpressions.Regex.Split(CatalogSeed, @";\s*(?=INSERT INTO|ANALYZE)"))
        {
            var text = statement.TrimEnd(';');
            await ExecAsync(connection, text, ct, text.Contains("$1", StringComparison.Ordinal) ? [end] : []);
        }

        return (scratch, connection, end);
    }

    private static ComposeCompiled Compile(string panel, DateTime end, bool catalogReady, IReadOnlyList<string>? servers)
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var context = new ComposeRunContext(servers, end.AddHours(-4), end, ComposeRunContext.NoVariables, RollupAvailability.None, now, RollupCoverage.Unknown,
            QueryStoreWideEligible: false, ProcedureNameCatalogReady: catalogReady);
        var (plan, parseError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(panel)!, Array.Empty<string>());
        Assert.True(parseError is null, parseError);
        var (compiled, compileError) = ComposeCompiler.Compile(plan!, context);
        Assert.True(compileError is null, compileError);
        return compiled!;
    }

    [Fact]
    public async Task Panel_WithTheCatalog_ReturnsTheRowsDevReturns_ForEqInListLikeScopedAndTwinKeys()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, end) = await OpenStoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        var bodySucceeded = false;
        try
        {
            var cases = new (string Name, string Panel, IReadOnlyList<string>? Servers)[]
            {
                ("field shape: fleet, minute, ratio, eq one name", Field, null),
                ("in-list, hour grain, grouped", InListGrouped, null),
                ("like, per server", LikeGrouped, null),
                ("two keys that spell one qualified name", TwinKeys, null),
                ("scoped to a covered and an uncovered server", Field, s_scopedNames),
                ("scoped like", LikeGrouped, s_scopedNames),
            };
            foreach (var (name, panel, servers) in cases)
            {
                var dev = Compile(panel, end, catalogReady: false, servers);
                var catalog = Compile(panel, end, catalogReady: true, servers);
                Assert.NotEqual(dev.Sql, catalog.Sql);
                var devRows = await RowsAsync(connection, dev, ct);
                var catalogRows = await RowsAsync(connection, catalog, ct);
                Assert.True(devRows.Count > 0, name + ": the panel must return rows");
                Assert.True(devRows.SequenceEqual(catalogRows), name + ": the catalog read must return dev's rows.\n dev:     " + string.Join(" ; ", devRows.Take(6))
                    + "\n catalog: " + string.Join(" ; ", catalogRows.Take(6)) + $"\n counts dev={devRows.Count} catalog={catalogRows.Count}");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    [Fact]
    public void Panel_WithoutTheCatalogOrWithoutAnObjectFilter_CompilesDevsStatement()
    {
        var end = LiveClock.AnchoredEnd();
        const string noFilter = "{\"source\":\"procedure_stats\",\"ratio\":\"proc_avg_cpu_us\",\"timeBucket\":\"minute\",\"viz\":\"line\","
            + "\"filters\":[{\"dimension\":\"database_name\",\"op\":\"eq\",\"value\":\"db1\"}]}";
        const string neq = "{\"source\":\"procedure_stats\",\"ratio\":\"proc_avg_cpu_us\",\"timeBucket\":\"minute\",\"viz\":\"line\","
            + "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"neq\",\"value\":\"usp_Target\"}]}";
        foreach (var panel in new[] { noFilter, neq })
        {
            Assert.Equal(Compile(panel, end, catalogReady: false, null).Sql, Compile(panel, end, catalogReady: true, null).Sql);
        }

        /* the flag off is the context every caller built before it existed */
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var (plan, error) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(Field)!, Array.Empty<string>());
        Assert.True(error is null, error);
        var oldContext = new ComposeRunContext(null, end.AddHours(-4), end, ComposeRunContext.NoVariables, RollupAvailability.None, now, RollupCoverage.Unknown, QueryStoreWideEligible: false);
        Assert.Equal(ComposeCompiler.Compile(plan!, oldContext).Compiled!.Sql, Compile(Field, end, catalogReady: false, null).Sql);
    }

    [Fact]
    public async Task CoveredServers_AreReadWithOneIndexSeekPerCatalogKey()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, end) = await OpenStoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        var bodySucceeded = false;
        try
        {
            var catalog = Compile(Field, end, catalogReady: true, null);
            var keys = (long)(await ScalarAsync(connection,
                "SELECT count(*) FROM collect.procedure_name_catalog AS k JOIN collect.procedure_name_catalog_coverage AS cv ON cv.server_id = k.server_id "
                + "WHERE k.object_name = 'usp_Target' AND cv.covered_from <= $1::timestamp - interval '4 hours'", ct, end))!;
            Assert.Equal(8, keys);

            /* the planner is held to indexes so a store this small plans like a large one: the seeks must come from the name index, once per key */
            await using var transaction = await connection.BeginTransactionAsync(ct);
            await ExecAsync(connection, "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_hashjoin = off; SET LOCAL enable_mergejoin = off", ct);
            /* A table this small plans on whichever index is smallest. Inside this transaction (rolled back below) the other plain indexes are dropped,
               so the question the test asks is the one a large table answers by cost: can the arm's quals be served as one probe of the name index. */
            await ExecAsync(connection,
                "DO $$ DECLARE i text; BEGIN FOR i IN SELECT indexname FROM pg_indexes WHERE schemaname = 'collect' AND tablename = 'procedure_stats' "
                + "AND indexname <> '" + ProcedureStatsNameIndex.IndexName + "' AND indexdef NOT LIKE 'CREATE UNIQUE%' LOOP EXECUTE format('DROP INDEX collect.%I', i); END LOOP; END $$", ct);
            await using var command = Command(connection, "EXPLAIN (ANALYZE, FORMAT JSON) " + catalog.Sql, catalog);
            var plan = Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;
            using var document = JsonDocument.Parse(plan);
            var loops = new List<double>();
            CollectLoops(document.RootElement[0].GetProperty("Plan"), ProcedureStatsNameIndex.IndexName, loops);
            Assert.True(loops.Select(l => (long)l).Contains(keys), $"one seek per key: {keys} keys, the name index's loops {string.Join(",", loops)}, plan:\n{Summarize(document.RootElement[0].GetProperty("Plan"), 0)}");
            await transaction.RollbackAsync(ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    private static string Summarize(JsonElement node, int depth)
    {
        string Text(string property) => node.TryGetProperty(property, out var value) ? value.ToString() : "";
        var line = new string(' ', depth * 2) + Text("Node Type") + " " + Text("Index Name") + " " + Text("Relation Name") + " loops=" + Text("Actual Loops") + " rows=" + Text("Actual Rows") + "\n";
        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                line += Summarize(child, depth + 1);
            }
        }

        return line;
    }

    private static void CollectLoops(JsonElement node, string indexName, List<double> loops)
    {
        if (node.TryGetProperty("Index Name", out var name) && name.GetString() == indexName && node.TryGetProperty("Actual Loops", out var l))
        {
            loops.Add(l.GetDouble());
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                CollectLoops(child, indexName, loops);
            }
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        foreach (var value in parameters)
        {
            command.Parameters.AddWithValue(value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var value in parameters)
        {
            command.Parameters.AddWithValue(value);
        }

        return await command.ExecuteScalarAsync(ct);
    }

    private static NpgsqlCommand Command(NpgsqlConnection connection, string sql, ComposeCompiled compiled)
    {
        var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        foreach (var p in compiled.Parameters)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = p.NpgsqlDbType, Value = p.Value });
        }

        return command;
    }

    private static async Task<List<string>> RowsAsync(NpgsqlConnection connection, ComposeCompiled compiled, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var command = Command(connection, compiled.Sql, compiled);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount)
                .Select(i => reader.IsDBNull(i) ? "<null>" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }
}
