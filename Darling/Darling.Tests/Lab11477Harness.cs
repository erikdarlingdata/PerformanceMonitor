using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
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

/* LAB ONLY (#11477), removed before the PR is ready. */
public sealed class Lab11477Harness
{
    private const int Servers = 8;
    private const int QueriesPerServer = 4000;
    private const int ModulesPerServer = 1500;

    private static string Out(string line)
    {
        File.AppendAllText("lab11477.txt", line + "\n");
        return line;
    }

    [Fact]
    public async Task Lab()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "no pg");
        var ct = TestContext.Current.CancellationToken;
        File.WriteAllText("lab11477.txt", "");
        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct));
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        for (var s = 1; s <= Servers; s++)
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, -61000 - s, "LabSrv" + s, ct);
        }

        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        Assert.True(await DarlingModuleMap.EnsureTableAsync(connection, null, ct));

        var now = DateTime.UtcNow;
        var t0 = DateTime.SpecifyKind(new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0).AddHours(-31), DateTimeKind.Unspecified);
        var sw = Stopwatch.StartNew();
        // procedure_stats: every module, every 30 minutes over 31 hours
        await Exec(connection, $@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT 1000000000 + ((s * 1000 + m) * 100 + k), '{t0:yyyy-MM-dd HH:mm:ss}'::timestamp + (k * interval '30 minutes'), -61000 - s, 'LabSrv' || s,
       'Db' || (m % 5), 'dbo', 'usp_Mod' || m, '0xM' || s || '_' || m, 5 + m, 7 + m, 1, 1800
FROM generate_series(1, {Servers}) s CROSS JOIN generate_series(1, {ModulesPerServer}) m CROSS JOIN generate_series(0, 61) k", ct);
        // query_stats: every query on half of the 15 minute samples; handle is a module's for the first 800, ad hoc beyond
        await Exec(connection, $@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT 2000000000 + ((s * 10000 + q) * 200 + k), '{t0:yyyy-MM-dd HH:mm:ss}'::timestamp + (k * interval '15 minutes'), -61000 - s, 'LabSrv' || s,
       'Db' || (q % 5), 'H' || s || '_' || q,
       CASE WHEN q <= {ModulesPerServer} THEN '0xM' || s || '_' || q ELSE '0xA' || s || '_' || q END,
       10 + q + k, 3 * (q + k) + 1, 1 + (q % 7), 900
FROM generate_series(1, {Servers}) s CROSS JOIN generate_series(1, {QueriesPerServer}) q CROSS JOIN generate_series(0, 123) k
WHERE (q + k) % 2 = 0", ct);
        // restart rows: about 1 percent of the rows, scattered
        await Exec(connection, "UPDATE collect.query_stats SET sample_interval_seconds = 0, delta_worker_time = NULL, delta_elapsed_time = NULL, delta_execution_count = NULL WHERE (collection_id % 97) = 0", ct);
        Out($"tuning {await PgTableTuning.ApplyAsync(connection, null, ct)}");
        Out($"plant {sw.ElapsedMilliseconds} ms");
        await DarlingModuleMap.RefreshRecentAsync(connection, null, now, ct);
        var names = new List<string>();
        await using (var cmd = new NpgsqlCommand("SELECT view_name FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND (view_name IN ('query_stats_interval_hourly','query_stats_io_hourly','procedure_stats_interval_hourly','procedure_stats_io_hourly') OR view_name LIKE '%sample%')", connection))
        await using (var rd = await cmd.ExecuteReaderAsync(ct))
        {
            while (await rd.ReadAsync(ct)) { names.Add(rd.GetString(0)); }
        }

        foreach (var n in names)
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{n}'::regclass, $1::timestamp, $2::timestamp)", connection);
            refresh.CommandTimeout = 600;
            refresh.Parameters.AddWithValue(t0.AddHours(-2));
            refresh.Parameters.AddWithValue(DateTime.SpecifyKind(new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0), DateTimeKind.Unspecified));
            await refresh.ExecuteNonQueryAsync(ct);
        }

        Out("cagg " + string.Join(",", names));
        await QueryStatsLedgerSeed.SeedAsync(connection, t0.AddDays(-1), now.AddDays(1), ct);
        await Exec(connection, "ANALYZE collect.procedure_stats; ANALYZE collect.query_stats; ANALYZE collect.module_map", ct);
        Out($"ready {sw.ElapsedMilliseconds} ms");

        var panels = new (string Name, string Json)[]
        {
            ("dbobj", "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":20,\"groupBy\":[\"database_name\",\"object_name\"],\"viz\":\"table\"}"),
            ("hash", "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":20,\"groupBy\":[\"query_hash\"],\"viz\":\"table\"}"),
        };

        foreach (var (name, json) in panels)
        {
            var body = new JsonObject { ["panel"] = JsonNode.Parse(json), ["hours"] = 24 };
            for (var run = 0; run < 4; run++)
            {
                await using var ds = run == 0 ? NpgsqlDataSource.Create(scratch.ConnectionString) : NpgsqlDataSource.Create(scratch.ConnectionString);
                var t = Stopwatch.StartNew();
                var outcome = await DarlingWebEndpoints.RunComposedPanelAsync(ds, (JsonObject)body.DeepClone(), ct);
                var first = t.ElapsedMilliseconds;
                var t2 = Stopwatch.StartNew();
                var again = await DarlingWebEndpoints.RunComposedPanelAsync(ds, (JsonObject)body.DeepClone(), ct);
                var second = t2.ElapsedMilliseconds;
                var sql = outcome.Payload?["sql"]?.GetValue<string>() ?? ("ERR " + outcome.Error);
                var rows = (outcome.Payload?["rows"] as JsonArray)?.Count;
                Out($"e2e {name} run{run} fresh={first} ms again={second} ms rows={rows}");
                if (run == 0)
                {
                    Out($"sql {name} len={sql.Length} hourly={sql.Contains("interval_hourly") || sql.Contains("io_hourly")} :: " + sql.Replace("\r", " ").Replace("\n", " "));
                }
            }
        }

        var dsx = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(dsx, ct);
        var watermark = await DarlingModuleMap.ReadWatermarkAsync(connection, ct);
        foreach (var (name, json) in panels)
        {
            var (plan, perr) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(json)!, Array.Empty<string>());
            Assert.Null(perr);
            var start = now.AddHours(-24);
            ComposeHourlyEdgesVerdict? verdict = null;
            if (ComposeSourceRouter.HourlyRawEdgesCandidate(plan!, now, start, now, rollups, coverage, true, out _) is { } cand)
            {
                verdict = new ComposeHourlyEdgesVerdict(cand.SourceTable, cand.HourStartUtc, cand.HourEndUtc, null);
            }

            var ctx = new ComposeRunContext(null, start, now, ComposeRunContext.NoVariables, rollups, now, coverage, HourlyEdges: verdict, ModuleMapThrough: watermark, ScopeByResolvedIds: true);
            var (compiled, cerr) = ComposeCompiler.Compile(plan!, ctx);
            Assert.Null(cerr);
            Out($"explain {name} verdict={verdict is not null} tier={compiled!.Route.Tier}");
            if (name == "none")
            {
                var flat = System.Text.RegularExpressions.Regex.Replace(compiled.Sql, @"\s+", " ");
                for (var i = 0; i < flat.Length; i += 170) { Out("SQL| " + flat.Substring(i, Math.Min(170, flat.Length - i))); }
            }

            for (var pass = 0; pass < 3; pass++)
            {
                await using var c2 = new NpgsqlConnection(scratch.ConnectionString);
                await c2.OpenAsync(ct);
                for (var rep = 0; rep < (pass == 0 ? 1 : 2); rep++)
                {
                    await using var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, SUMMARY) " + compiled.Sql, c2) { CommandTimeout = 300 };
                    foreach (var p in compiled.Parameters) { cmd.Parameters.Add(p.Clone()); }
                    var lines = new List<string>();
                    await using var rd = await cmd.ExecuteReaderAsync(ct);
                    while (await rd.ReadAsync(ct)) { lines.Add(rd.GetString(0)); }
                    var plan_t = lines.FirstOrDefault(l => l.StartsWith("Planning Time")) ?? "";
                    var exec_t = lines.FirstOrDefault(l => l.StartsWith("Execution Time")) ?? "";
                    Out($"  {name} {(pass == 0 ? "cold-conn" : "warm")} {plan_t.Trim()} | {exec_t.Trim()}");
                    if (pass == 0)
                    {
                        File.WriteAllText($"plan_{name}.txt", string.Join("\n", lines));
                    }
                }
            }
        }

        foreach (var name in new[] { "dbobj", "hash" })
        {
            var lines = File.ReadAllLines($"plan_{name}.txt");
            Out($"  plan {name} lines={lines.Length}");
            foreach (var l in lines)
            {
                var at = l.IndexOf("actual time=", StringComparison.Ordinal);
                if (at < 0) { continue; }
                var rest = l.Substring(at + 12);
                var dots = rest.IndexOf("..", StringComparison.Ordinal);
                var sp = rest.IndexOf(' ');
                if (dots < 0 || sp < dots) { continue; }
                var total = double.Parse(rest.Substring(dots + 2, sp - dots - 2), System.Globalization.CultureInfo.InvariantCulture);
                var li = rest.IndexOf("loops=", StringComparison.Ordinal);
                var loops = li < 0 ? 1.0 : double.Parse(new string(rest.Substring(li + 6).TakeWhile(char.IsDigit).ToArray()));
                if (total * loops >= 60)
                {
                    var t = System.Text.RegularExpressions.Regex.Replace(l.Replace("  ", " ").TrimStart(), @"\(cost=[^)]*\) ", "");
                    Out("    " + name + ": " + (l.Length - l.TrimStart().Length) + "| " + t.Substring(0, Math.Min(190, t.Length)));
                }
            }
        }

        await scratch.DisposeAsync();
    }

    private static async Task Exec(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
