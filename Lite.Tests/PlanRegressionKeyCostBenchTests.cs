using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#11829 measurement: the keyed statement's time against its key count and its rows. Throwaway.</summary>
[Collection("timing")]
public sealed class PlanRegressionKeyCostBenchTests
{
    private const int ServerId = 99829;
    private const int Runs = 7;

    private static readonly DateTime Anchor = DateTime.SpecifyKind(
        new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerSecond)).AddHours(-1), DateTimeKind.Unspecified);

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private static PerformanceMonitor.Analysis.AnalysisContext Window(DateTime start, DateTime end) => new()
    {
        ServerId = ServerId,
        ServerName = "Bench",
        TimeRangeStart = start,
        TimeRangeEnd = end,
    };

    /// <summary>Keys two-plan queries of <paramref name="rowsPerKey"/> rows each, and filler one-plan queries up to <paramref name="totalRows"/> rows.</summary>
    private static string Seed(int keys, int rowsPerKey, long totalRows)
    {
        var baseStart = Anchor.AddHours(-28).AddMinutes(30);
        var compStart = Anchor.AddHours(-4).AddMinutes(30);
        const string cols = @"collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
 execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
 avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, avg_rowcount, replica_role";
        string Select(string src, string queryExpr, string planExpr, string winExpr, string cpuExpr, string idBase) => $@"
INSERT INTO query_store_stats ({cols})
SELECT {idBase} + q * 100000 + i, lastexec + to_minutes((i // 360 + 1)::BIGINT), {ServerId}, 'Bench', 'Db1', {queryExpr}, {planExpr},
 'Regular', lastexec - to_hours(1), lastexec, 'SELECT ' || {queryExpr}, '0xQ' || {queryExpr}, 30, {cpuExpr},
 {cpuExpr} + 20000, 'H' || {planExpr}, false, 0, i // 2 + 1000000 * ({planExpr} % 10), lastexec - to_hours(1), 10, NULL
FROM (SELECT q, i, {winExpr} AS lastexec FROM {src}) AS s";
        var keyed = Select(
            $"range({keys}) a(q), range({rowsPerKey}) b(i)", "q", "(q * 10 + 1 + (i % 2))",
            $"CASE WHEN i % 2 = 0 THEN {Ts(baseStart)} + to_minutes(((i // 2) % 180)::BIGINT) ELSE {Ts(compStart)} + to_minutes(((i // 2) % 180)::BIGINT) END",
            "CASE WHEN i % 2 = 0 THEN 20000 ELSE 200000 + q END", "0");
        var sql = keyed + ";";
        var fillerRows = totalRows - (long)keys * rowsPerKey;
        if (fillerRows > 0)
        {
            var fillerKeys = Math.Max(1, (int)(fillerRows / 40));
            var per = (int)(fillerRows / fillerKeys);
            sql += Select(
                $"(SELECT 100000 + a AS q, b AS i FROM range({fillerKeys}) x(a), range({per}) y(b))", "q", "(q * 10 + 1)",
                $"CASE WHEN i % 2 = 0 THEN {Ts(baseStart)} + to_minutes(((i // 2) % 180)::BIGINT) ELSE {Ts(compStart)} + to_minutes(((i // 2) % 180)::BIGINT) END",
                "20000", "50000000000");
        }

        return sql;
    }

    private static async Task<string> RunAsync(string label, int keys, int rowsPerKey, long totalRows)
    {
        var dir = Path.Combine(Path.GetTempPath(), "LiteTests_11829_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(Path.Combine(dir, "archive"));
        using var duckDb = new DuckDbInitializer(Path.Combine(dir, "test.duckdb"));
        await duckDb.InitializeFromTemplateAsync();
        global::Lite.Tests.RawQueryStoreReads.Mark(duckDb);
        try
        {
            var token = TestContext.Current.CancellationToken;
            using (var seedLock = duckDb.AcquireReadLock())
            using (var seedConn = duckDb.CreateConnection())
            {
                seedConn.Open();
                foreach (var stmt in Seed(keys, rowsPerKey, totalRows).Split(';', StringSplitOptions.RemoveEmptyEntries))
                {
                    using var cmd = seedConn.CreateCommand();
                    cmd.CommandText = stmt;
                    cmd.ExecuteNonQuery();
                }
            }

            var baseCtx = Window(Anchor.AddHours(-28), Anchor.AddHours(-24));
            var compCtx = Window(Anchor.AddHours(-4), Anchor);
            var first = DuckDbFactCollector.PlanRegressionCostWindow.Exact(baseCtx);
            var second = DuckDbFactCollector.PlanRegressionCostWindow.Exact(compCtx);
            var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
            var plan = await duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", both.ScanStart, token);

            var times = new List<double>();
            var keyPassMs = new List<double>();
            long dbRows = 0;
            int keyCount = 0;
            int resultRows = 0;
            for (var run = 0; run < Runs; run++)
            {
                using var readLock = duckDb.AcquireReadLock(token);
                using var connection = duckDb.CreateConnection();
                await connection.OpenAsync(token);
                var pass = new DuckDbFactCollector.PlanRegressionKeyPass(first, second);
                var sw = Stopwatch.StartNew();
                var listed = await pass.ReadAsync(connection, baseCtx, plan, both, null);
                keyPassMs.Add(sw.Elapsed.TotalMilliseconds);
                dbRows = listed.Sum(d => d.Rows);
                keyCount = listed.Sum(d => pass.KeyCount(d.Name));
                sw.Restart();
                var result = await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, baseCtx, plan, null, both, first, second, keys: pass);
                times.Add(sw.Elapsed.TotalMilliseconds);
                resultRows = result.Count;
            }

            double Median(List<double> v) { var s = v.OrderBy(x => x).ToList(); return s[s.Count / 2]; }
            return $"{label}: keys={keyCount} dbRows={dbRows} result={resultRows} keyPassMedian={Median(keyPassMs):0}ms stmtMedian={Median(times):0}ms min={times.Min():0} max={times.Max():0} first={times[0]:0} all=[{string.Join(",", times.Select(t => t.ToString("0")))}]";
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best effort */ }
        }
    }

    [Fact]
    public async Task Bench()
    {
        var lines = new List<string>();
        // A: rows fixed (every row belongs to a key), keys vary
        foreach (var k in new[] { 50, 500, 2000, 7000 })
            lines.Add(await RunAsync($"A rows=400k keys={k}", k, 400_000 / k, 400_000));
        // B: keys fixed at 500, rows vary
        foreach (var r in new[] { 100_000, 200_000, 400_000, 800_000 })
            lines.Add(await RunAsync($"B keys=500 rows={r}", 500, r / 500, r));
        // C: database rows fixed at 400k, 10 keyed rows per key, the rest filler, keys vary
        foreach (var k in new[] { 50, 500, 2000, 7000 })
            lines.Add(await RunAsync($"C dbrows=400k keyedRowsPerKey=10 keys={k}", k, 10, 400_000));
        // D: keys fixed at 7000, rows vary
        foreach (var r in new[] { 140_000, 280_000, 560_000, 840_000 })
            lines.Add(await RunAsync($"D keys=7000 rows={r}", 7000, r / 7000, r));
        File.WriteAllLines(Environment.GetEnvironmentVariable("BENCH_OUT") ?? Path.Combine(Path.GetTempPath(), "bench11829.txt"), lines);
        Assert.NotEmpty(lines);
    }
}
