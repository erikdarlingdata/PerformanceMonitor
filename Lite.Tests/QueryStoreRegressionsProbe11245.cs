using System;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/* Temporary timing probe for #11245. Not part of the PR. */
[Collection("CollectionResetGate")]
public sealed class QueryStoreRegressionsProbe11245 : IDisposable
{
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_11245_" + Guid.NewGuid().ToString("N")[..8]);

    public void Dispose()
    {
        try { Directory.Delete(_tempDir, recursive: true); } catch { /* best effort */ }
    }

    [Fact]
    public async Task Probe()
    {
        var ct = TestContext.Current.CancellationToken;
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        var initializer = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        await initializer.InitializeFromTemplateAsync();
        var now = DateTime.UtcNow;
        var entities = int.Parse(Environment.GetEnvironmentVariable("QS_ENTITIES") ?? "6000");
        var sb = new StringBuilder();
        var sw = Stopwatch.StartNew();
        long rows;
        using (var connection = new DuckDBConnection($"Data Source={Path.Combine(_tempDir, "test.duckdb")}"))
        {
            await connection.OpenAsync(ct);
            rows = await QueryStoreArchiveFixture.SeedAsync(connection, now, 14, [entities], 20, 600, ct);
        }
        sb.AppendLine($"seeded {rows} rows in {sw.ElapsedMilliseconds} ms");

        var archive = new ArchiveService(initializer, Path.Combine(_tempDir, "archive"));
        foreach (var days in new[] { 10, 6, 3, 1 })
        {
            archive.TimestampForTests = now.AddDays(-days).ToString("yyyyMMdd_HHmm");
            await archive.ArchiveOldDataAsync(hotDataDays: days, cancellationToken: ct);
        }

        var data = new LocalDataService(initializer);
        var windowEnd = now;
        var baselineStart = windowEnd.AddHours(-168).AddDays(-LocalDataService.BaselineLookbackDays);
        for (var run = 1; run <= 3; run++)
        {
            sw.Restart();
            var floor = await data.GetQueryWindowFloorAsync(QueryWindowRelation.QueryStoreStats, 1, baselineStart, windowEnd);
            var floorMs = sw.ElapsedMilliseconds;
            sw.Restart();
            var (list, hasBase, hasRecent) = await data.GetQueryStoreRegressionsWithCoverageAsync(
                1, 168, 51, null, asOfUtc: windowEnd, excludedDatabases: null, dataStartUtc: McpQueryTools.EffectiveWindowStart(floor, baselineStart));
            var readMs = sw.ElapsedMilliseconds;
            sw.Restart();
            var shown = list.Take(50).Select(r => (r.DatabaseName, r.QueryId)).Distinct().ToList();
            var plans = await data.GetQueryStoreRecentPlansAsync(1, shown, 168, windowEnd);
            var plansMs = sw.ElapsedMilliseconds;
            sb.AppendLine($"run {run}: floor {floorMs} ms, regressions read {readMs} ms ({list.Count} rows, total {(list.Count > 0 ? list[0].TotalCount : 0)}), recent plans {plansMs} ms ({plans.Count} plans)");
        }

        var explainFile = Environment.GetEnvironmentVariable("QS_EXPLAIN");
        if (!string.IsNullOrEmpty(explainFile))
        {
            var baseHours = "336.0";
            var sql = LocalDataService.RegressionsSql("", 4, "", baseHours, "168.0", "FALSE", "CAST($5 AS INTEGER)");
            using var connection = await data.OpenConnectionAsync();
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "EXPLAIN ANALYZE " + sql;
            var end = windowEnd;
            var start = end.AddHours(-168);
            cmd.Parameters.Add(new DuckDBParameter { Value = 1 });
            cmd.Parameters.Add(new DuckDBParameter { Value = start });
            cmd.Parameters.Add(new DuckDBParameter { Value = end });
            cmd.Parameters.Add(new DuckDBParameter { Value = start.AddDays(-7) });
            cmd.Parameters.Add(new DuckDBParameter { Value = 51 });
            using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                sb.AppendLine(reader.GetValue(reader.FieldCount - 1)?.ToString());
            }
        }

        File.WriteAllText(Environment.GetEnvironmentVariable("QS_OUT") ?? Path.Combine(Path.GetTempPath(), "qs11245.txt"), sb.ToString());
    }
}
