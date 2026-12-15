using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Throwaway lab for #11774 (get_query_store_hints): per-statement split, EXPLAIN, interleaved candidates.</summary>
[Collection("darling-config-env")]
public sealed class QueryStoreHintsReadLab
{
    private static readonly List<string> Out = [];

    private static void Say(string line) { Out.Add(line); Console.WriteLine(line); }

    private sealed record Run(double Ms, List<string> Rows, List<string> Plan);

    private static async Task<Run> RunAsync(NpgsqlDataSource ds, string sql, Action<NpgsqlCommand> bind, bool noNest, bool jitOff, bool explain)
    {
        await using var conn = await ds.OpenConnectionAsync();
        await using var tx = await conn.BeginTransactionAsync();
        if (noNest) { await using var s = new NpgsqlCommand("SET LOCAL enable_nestloop = off", conn, tx); await s.ExecuteNonQueryAsync(); }
        if (jitOff) { await using var s = new NpgsqlCommand("SET LOCAL jit = off", conn, tx); await s.ExecuteNonQueryAsync(); }
        await using var cmd = new NpgsqlCommand((explain ? "EXPLAIN (ANALYZE, BUFFERS) " : "") + sql, conn, tx) { CommandTimeout = 600 };
        bind(cmd);
        var rows = new List<string>();
        var sw = Stopwatch.StartNew();
        await using var r = await cmd.ExecuteReaderAsync();
        while (await r.ReadAsync())
        {
            var parts = new string[r.FieldCount];
            for (var i = 0; i < r.FieldCount; i++) parts[i] = r.IsDBNull(i) ? "<null>" : Convert.ToString(r.GetValue(i), CultureInfo.InvariantCulture) ?? "";
            rows.Add(string.Join("|", parts));
        }
        sw.Stop();
        return explain ? new Run(sw.Elapsed.TotalMilliseconds, [], rows) : new Run(sw.Elapsed.TotalMilliseconds, rows, []);
    }

    private static string Summ(List<double> v)
    {
        var s = v.OrderBy(x => x).ToList();
        return FormattableString.Invariant($"med {s[s.Count / 2]:0.0} min {s[0]:0.0} max {s[^1]:0.0}");
    }

    private static void ShowPlan(string label, Run plan, int max)
    {
        var keep = plan.Plan.Where(l => l.Contains("Execution Time") || l.Contains("Planning Time") || l.Contains("JIT") || l.Contains("Timing:")
            || l.Contains("Scan") || l.Contains("Buffers: shared") && !l.StartsWith("  ", StringComparison.Ordinal) || l.Contains("Decompress") || l.Contains("Batches")).Take(max);
        foreach (var l in keep) Say("P " + label + " " + (l.Length > 150 ? l[..150] : l.Trim()));
    }

    [Fact]
    public async Task Lab()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_HINTS_LAB") == "1", "lab");
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG")!;
        var ct = TestContext.Current.CancellationToken;
        var scale = double.Parse(Environment.GetEnvironmentVariable("PM_FIRSTCALL_SCALE") ?? "0.12", CultureInfo.InvariantCulture);
        var end = DateTime.UtcNow;
        var state = new DarlingSpeedBudgetState();
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(admin, end, scale, state, ct);
        try
        {
            await using var ds = NpgsqlDataSource.Create(seeded.ConnectionString);
            var server = seeded.Servers.First(x => x.Kind == DarlingSeededServerKind.Busy);
            var to = DateTime.SpecifyKind(seeded.EndUtc, DateTimeKind.Unspecified);
            var from = to.AddHours(-168);
            DatabaseFilter all = DatabaseFilter.All;

            void Bind(NpgsqlCommand c)
            {
                c.Parameters.AddWithValue(server.ServerId);
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, from);
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, to);
                c.Parameters.Add(all.Parameter());
                c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = DBNull.Value });
            }
            void BindCaptures(NpgsqlCommand c)
            {
                c.Parameters.AddWithValue(server.ServerId);
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, from);
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, to);
                c.Parameters.Add(all.Parameter());
            }

            Say($"L stats: {string.Join(", ", seeded.RowsByTable.Where(kv => kv.Key.Contains("hint") || kv.Key == "query_store_text" || kv.Key == "query_store_stats").Select(kv => kv.Key + "=" + kv.Value))}");

            /* A: the whole tool, first call after the seed, then three more. */
            var whole = new List<double>();
            for (var i = 0; i < 4; i++)
            {
                var sw = Stopwatch.StartNew();
                var json = await DarlingMcpForcedPlanTools.GetQueryStoreHints(ds, server.ServerName, 168, null, DatabaseFilter.All, ct);
                whole.Add(sw.Elapsed.TotalMilliseconds);
                if (i == 0) Say($"A first call {sw.Elapsed.TotalMilliseconds:0} ms, {json.Length} chars, status in head: {(json.Contains("\"status\"") ? "yes" : "data")}");
            }
            Say("A whole tool 4 calls ms: " + string.Join(", ", whole.Select(x => x.ToString("0"))));

            /* B: each dev statement, first execution then warm. */
            var captures = await RunAsync(ds, DarlingQueryStoreHintReader.CapturesSql(all), BindCaptures, false, false, false);
            Say($"B captures first {captures.Ms:0.0} ms rows {captures.Rows.Count}");
            var counts = await RunAsync(ds, DarlingQueryStoreHintReader.CountsSql(all), Bind, false, false, false);
            Say($"B counts first {counts.Ms:0.0} ms rows {counts.Rows.Count}");
            var hints = await RunAsync(ds, DarlingQueryStoreHintReader.HintsSql(all), Bind, true, false, false);
            Say($"B hints first {hints.Ms:0.0} ms rows {hints.Rows.Count}");
            var keysDb = hints.Rows.Select(r => r.Split('|')[0]).Distinct().ToArray();
            var keys = hints.Rows.Select(r => (r.Split('|')[0], long.Parse(r.Split('|')[1], CultureInfo.InvariantCulture))).Distinct().ToList();
            void BindText(NpgsqlCommand c)
            {
                c.Parameters.AddWithValue(server.ServerId);
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, from);
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, to);
                c.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, keys.Select(k => k.Item1).ToArray());
                c.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Bigint, keys.Select(k => k.Item2).ToArray());
            }
            var text = await RunAsync(ds, DarlingQueryStoreHintReader.QueryTextSql, BindText, false, false, false);
            Say($"B text first {text.Ms:0.0} ms rows {text.Rows.Count} nulls {text.Rows.Count(r => r.EndsWith("<null>", StringComparison.Ordinal))} keys {keys.Count}");
            var floorSql = DataWindowFloor.FloorSql([DataWindowFloor.Source.ForCollectorTable("query_store_hints")], DataWindowFloor.Scope.ServerNames);
            void BindFloor(NpgsqlCommand c)
            {
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, to);
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, from);
                c.Parameters.AddWithValue(NpgsqlDbType.Timestamp, to);
                c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = new[] { server.ServerName } });
            }
            try
            {
                var floor = await RunAsync(ds, floorSql, BindFloor, false, false, false);
                Say($"B floor first {floor.Ms:0.0} ms");
            }
            catch (Exception ex) { Say("B floor failed: " + ex.Message[..Math.Min(100, ex.Message.Length)]); }

            /* C: EXPLAIN of each. */
            ShowPlan("hints", await RunAsync(ds, DarlingQueryStoreHintReader.HintsSql(all), Bind, true, false, true), 14);
            ShowPlan("counts", await RunAsync(ds, DarlingQueryStoreHintReader.CountsSql(all), Bind, false, false, true), 12);
            ShowPlan("text", await RunAsync(ds, DarlingQueryStoreHintReader.QueryTextSql, BindText, false, false, true), 8);

            /* D: candidates interleaved with dev. */
            const string NewestCtes = @"win AS (
    SELECT database_name, collection_time, query_hint_id, query_id, query_hint_text, last_query_hint_failure_reason, query_hint_failure_count, source_desc
    FROM collect.query_store_hints
    WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3" + "{0}" + @"),
newest AS (SELECT database_name, MAX(collection_time) AS newest_capture FROM win WHERE query_hint_id IS NULL GROUP BY database_name),
cur AS (
    SELECT w.* FROM win AS w JOIN newest AS n ON n.database_name = w.database_name AND n.newest_capture = w.collection_time
    WHERE w.query_hint_id IS NOT NULL AND ($5::bigint IS NULL OR w.query_id = $5))";
            var nc = string.Format(NewestCtes, all.Clause("database_name", 4));
            /* C1: counts from the newest rows only. */
            var countsNew = $@"WITH {nc}
SELECT h.database_name, COUNT(*), COUNT(*) FILTER (WHERE (COALESCE(h.last_query_hint_failure_reason, '') <> '' OR COALESCE(h.query_hint_failure_count, 0) > 0))
FROM cur AS h GROUP BY h.database_name";
            /* H1: the listed rows first, then only those hints' rows for the absence walk. */
            var hintsNew = $@"WITH {nc},
hints AS (
    SELECT w.* FROM win AS w
    WHERE w.query_hint_id IS NOT NULL AND ($5::bigint IS NULL OR w.query_id = $5)
      AND EXISTS (SELECT 1 FROM cur AS c WHERE c.database_name = w.database_name AND c.query_id = w.query_id AND c.query_hint_id = w.query_hint_id)),
marks AS MATERIALIZED (
    SELECT database_name, collection_time, row_number() OVER (PARTITION BY database_name ORDER BY collection_time DESC) AS mr
    FROM (SELECT DISTINCT database_name, collection_time FROM win WHERE query_hint_id IS NULL) AS s),
presence AS (
    SELECT x.database_name, x.query_id, x.query_hint_id, m.mr,
           row_number() OVER (PARTITION BY x.database_name, x.query_id, x.query_hint_id ORDER BY m.mr) AS i
    FROM (SELECT DISTINCT database_name, query_id, query_hint_id, collection_time FROM hints) AS x
    JOIN marks AS m ON m.database_name = x.database_name AND m.collection_time = x.collection_time),
absent AS (
    SELECT g.database_name, g.query_id, g.query_hint_id, mk.collection_time AS last_absent
    FROM (SELECT database_name, query_id, query_hint_id, COALESCE(MIN(i) FILTER (WHERE mr <> i), MAX(i) + 1) AS miss_rank
          FROM presence GROUP BY database_name, query_id, query_hint_id) AS g
    JOIN marks AS mk ON mk.database_name = g.database_name AND mk.mr = g.miss_rank),
firsts AS (
    SELECT x.database_name, x.query_id, x.query_hint_id, MIN(x.collection_time) AS first_seen
    FROM hints AS x LEFT JOIN absent AS a ON a.database_name = x.database_name AND a.query_id = x.query_id AND a.query_hint_id = x.query_hint_id
    WHERE a.last_absent IS NULL OR x.collection_time > a.last_absent
    GROUP BY x.database_name, x.query_id, x.query_hint_id)
SELECT h.database_name, h.query_id, h.query_hint_id, h.query_hint_text, h.last_query_hint_failure_reason, h.query_hint_failure_count, h.source_desc, h.collection_time, f.first_seen
FROM cur AS h
LEFT JOIN firsts AS f ON f.database_name = h.database_name AND f.query_id = h.query_id AND f.query_hint_id = h.query_hint_id
ORDER BY CASE WHEN (COALESCE(h.last_query_hint_failure_reason, '') <> '' OR COALESCE(h.query_hint_failure_count, 0) > 0) THEN 0 ELSE 1 END, h.database_name, h.query_id, h.query_hint_id
LIMIT {DarlingQueryStoreHintReader.MaxHints}";

            var devCounts = new List<double>(); var newCounts = new List<double>(); var nnCounts = new List<double>();
            var devHints = new List<double>(); var newHints = new List<double>(); var jitHints = new List<double>();
            List<string>? cRows = null, hRows = null;
            for (var i = 0; i < 7; i++)
            {
                var a = await RunAsync(ds, DarlingQueryStoreHintReader.CountsSql(all), Bind, false, false, false); devCounts.Add(a.Ms);
                var b = await RunAsync(ds, countsNew, Bind, false, false, false); newCounts.Add(b.Ms); cRows = b.Rows;
                var b2 = await RunAsync(ds, DarlingQueryStoreHintReader.CountsSql(all), Bind, true, false, false); nnCounts.Add(b2.Ms);
                var c = await RunAsync(ds, DarlingQueryStoreHintReader.HintsSql(all), Bind, true, false, false); devHints.Add(c.Ms);
                var d = await RunAsync(ds, hintsNew, Bind, true, false, false); newHints.Add(d.Ms); hRows = d.Rows;
                var e = await RunAsync(ds, DarlingQueryStoreHintReader.HintsSql(all), Bind, true, true, false); jitHints.Add(e.Ms);
                if (i == 0)
                {
                    Say($"D rows equal: counts {a.Rows.OrderBy(x => x).SequenceEqual(b.Rows.OrderBy(x => x))} hints {c.Rows.SequenceEqual(d.Rows)}");
                }
            }
            Say("D counts dev " + Summ(devCounts));
            Say("D counts newest-only " + Summ(newCounts));
            Say("D counts dev+nonest " + Summ(nnCounts));
            Say("D hints dev " + Summ(devHints));
            Say("D hints H1 " + Summ(newHints));
            Say("D hints dev jit off " + Summ(jitHints));
            ShowPlan("H1", await RunAsync(ds, hintsNew, Bind, true, false, true), 10);
        }
        finally
        {
            if (Environment.GetEnvironmentVariable("PM_TIMING_OUT") is { Length: > 0 } outDir)
            {
                Directory.CreateDirectory(outDir);
                File.WriteAllLines(Path.Combine(outDir, "hints-lab.txt"), Out);
            }

            await DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None);
        }
    }
}
