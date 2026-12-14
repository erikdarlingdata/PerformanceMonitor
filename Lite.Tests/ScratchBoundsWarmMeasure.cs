using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>Scratch measurement for #11245, removed before the PR is ready.</summary>
public sealed class ScratchBoundsWarmMeasure : IDisposable
{
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "BoundsMeasure_" + Guid.NewGuid().ToString("N")[..8]);

    public void Dispose()
    {
        try { Directory.Delete(_tempDir, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }

    private static async Task<double> ReadMsAsync(DuckDbInitializer store, QueryStoreReducedSource.Kind kind, DateTime now)
    {
        var token = TestContext.Current.CancellationToken;
        var start = now.AddDays(-60);
        var plan = await store.PlanArchiveReadAsync("query_store_stats", "last_execution_time", start, token);
        var watch = Stopwatch.StartNew();
        using var readLock = store.AcquireReadLock(token);
        using var connection = store.CreateConnection();
        await connection.OpenAsync(token);
        await QueryStoreReducedSource.RunAsync(connection, store, plan, 7, [new QueryStoreReducedSource.Window(start, now)], _ => Task.FromResult(0), token, kind);
        return watch.Elapsed.TotalMilliseconds;
    }

    [Fact]
    public async Task Measure()
    {
        var token = TestContext.Current.CancellationToken;
        Directory.CreateDirectory(_tempDir);
        var store = new DuckDbInitializer(Path.Combine(_tempDir, "store.duckdb"));
        await store.InitializeAsync();
        Directory.CreateDirectory(store.ArchivePath);
        var now = DateTime.UtcNow;
        var rowsPerFile = int.Parse(Environment.GetEnvironmentVariable("BM_ROWS") ?? "150000");
        var fileCount = int.Parse(Environment.GetEnvironmentVariable("BM_FILES") ?? "39");
        using (var con = new DuckDBConnection("DataSource=:memory:"))
        {
            con.Open();
            for (var f = 0; f < fileCount; f++)
            {
                var day = now.AddDays(-f - 1);
                var path = Path.Combine(store.ArchivePath, $"{day:yyyyMMdd}_000000_query_store_stats.parquet").Replace('\\', '/');
                using var cmd = con.CreateCommand();
                cmd.CommandText = $@"COPY (SELECT 7 AS server_id, 'Db' || (i % 20) AS database_name, (i % 5000)::BIGINT AS query_id, ((i % 5000) * 3 + i % 3)::BIGINT AS plan_id,
 NULL::VARCHAR AS replica_role, (i / 40)::BIGINT AS runtime_stats_interval_id, TIMESTAMP '{day:yyyy-MM-dd} 00:00:00' + to_hours((i / 6000)::INTEGER) AS first_execution_time,
 CASE WHEN i % 50 = 0 THEN 'Aborted' ELSE 'Regular' END AS execution_type_desc, TIMESTAMP '{day:yyyy-MM-dd} 00:00:00' + to_minutes((i % 1400)::INTEGER) AS collection_time,
 (i % 100)::BIGINT AS execution_count, i::BIGINT AS collection_id, 'h' || (i % 5000) AS query_plan_hash, (i % 1000)::BIGINT AS avg_cpu_time_us, (i % 2000)::BIGINT AS avg_duration_us,
 10::BIGINT AS avg_rowcount, TIMESTAMP '{day:yyyy-MM-dd} 00:00:00' + to_minutes((i % 1400)::INTEGER) AS last_execution_time, false AS is_forced_plan, 0::BIGINT AS force_failure_count,
 'q' || (i % 5000) AS query_hash FROM range({rowsPerFile}) t(i)) TO '{path}' (FORMAT PARQUET)";
                cmd.ExecuteNonQuery();
            }
        }

        await store.CreateArchiveViewsAsync();
        var line = new List<string>();
        var build = Stopwatch.StartNew();
        var result = await QueryStoreDerivedFiles.ReconcileAsync(store.ArchivePath, null, token);
        line.Add($"build {result.Built} files {build.ElapsedMilliseconds} ms");
        var files = Directory.GetFiles(QueryStoreDerivedFiles.FolderFor(store.ArchivePath), "*.parquet");
        line.Add($"derived bytes {files.Sum(f => new FileInfo(f).Length)}");
        void Forget() { foreach (var file in files) File.SetLastWriteTimeUtc(file, File.GetLastWriteTimeUtc(file).AddSeconds(2)); }

        for (var round = 1; round <= 3; round++)
        {
            line.Add($"round {round} after build or warm: cost {await ReadMsAsync(store, QueryStoreReducedSource.Kind.PlanRegressionCost, now):F0} regressions {await ReadMsAsync(store, QueryStoreReducedSource.Kind.Regressions, now):F0}");
            Forget();
            line.Add($"round {round} cold (no kept): cost {await ReadMsAsync(store, QueryStoreReducedSource.Kind.PlanRegressionCost, now):F0} regressions {await ReadMsAsync(store, QueryStoreReducedSource.Kind.Regressions, now):F0}");
            line.Add($"round {round} warm again: cost {await ReadMsAsync(store, QueryStoreReducedSource.Kind.PlanRegressionCost, now):F0} regressions {await ReadMsAsync(store, QueryStoreReducedSource.Kind.Regressions, now):F0}");
            Forget();
            var warm = Stopwatch.StartNew();
            var n = await QueryStoreDerivedFiles.WarmBoundsAsync(store.ArchivePath, null, token);
            line.Add($"round {round} warm pass {n} files {warm.ElapsedMilliseconds} ms");
            line.Add($"round {round} after warm pass: cost {await ReadMsAsync(store, QueryStoreReducedSource.Kind.PlanRegressionCost, now):F0} regressions {await ReadMsAsync(store, QueryStoreReducedSource.Kind.Regressions, now):F0}");
            Forget();
            var during = Task.Run(() => QueryStoreDerivedFiles.WarmBoundsAsync(store.ArchivePath, null, token), token);
            await Task.Delay(30, token);
            var concurrent = await ReadMsAsync(store, QueryStoreReducedSource.Kind.PlanRegressionCost, now);
            await during;
            line.Add($"round {round} read started 30 ms into a warm pass: cost {concurrent:F0}");
        }

        File.WriteAllLines(Path.Combine(AppContext.BaseDirectory, "bounds-measure.txt"), line);
        Assert.True(true);
    }
}
