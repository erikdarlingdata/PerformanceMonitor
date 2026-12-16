using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>Throwaway timing of the plan regression pass, serial against beside (removed before the PR is marked ready).</summary>
public sealed class ZzTiming11246
{
    [Fact]
    public async Task Time()
    {
        var parallelism = int.Parse(Environment.GetEnvironmentVariable("PM_PAR") ?? "1");
        var rowsWanted = int.Parse(Environment.GetEnvironmentVariable("PM_ROWS") ?? "1500000");
        var dir = Path.Combine(Path.GetTempPath(), "LiteTests_T11246_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(Path.Combine(dir, "archive"));
        var duckDb = new DuckDbInitializer(Path.Combine(dir, "test.duckdb"));
        await duckDb.InitializeFromTemplateAsync();
        try
        {
            using (var readLock = duckDb.AcquireReadLock())
            using (var connection = duckDb.CreateConnection())
            {
                await connection.OpenAsync();
                using var cmd = connection.CreateCommand();
                cmd.CommandText = $@"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
     query_plan_hash, is_forced_plan, force_failure_count,
     runtime_stats_interval_id, interval_start_time_utc, replica_role, query_text, avg_rowcount)
SELECT i, now()::TIMESTAMP - to_minutes((i % 9000)::INTEGER), 7, 'T', 'Db' || (i % 5), i % 3000, (i % 3000) * 10 + (i % 3),
       CASE WHEN i % 700 = 0 THEN 'Aborted' ELSE 'Regular' END,
       now()::TIMESTAMP - to_minutes((i % 9000)::INTEGER + 30), now()::TIMESTAMP - to_minutes((i % 9000)::INTEGER),
       '0xQH' || (i % 3000), 50, 1000 + (i % 7) * 400, 2000, '0xPH' || ((i % 3000) * 10 + (i % 3)), false, 0,
       i, now()::TIMESTAMP - to_minutes((i % 9000)::INTEGER + 30), NULL, 'SELECT ' || (i % 3000), NULL
FROM range(1, {rowsWanted + 1}) AS t(i)";
                await cmd.ExecuteNonQueryAsync();

                /* The rows move to the archive as one Parquet file a day, as the archive pass leaves them, and the hot table is emptied. */
                for (var d = 0; d <= 8; d++)
                {
                    var day = DateTime.UtcNow.Date.AddDays(-d);
                    using var copy = connection.CreateCommand();
                    copy.CommandText = $"COPY (SELECT * FROM query_store_stats WHERE collection_time >= TIMESTAMP '{day:yyyy-MM-dd}' AND collection_time < TIMESTAMP '{day.AddDays(1):yyyy-MM-dd}') TO '{Path.Combine(dir, "archive", day.ToString("yyyyMMdd") + "_query_store_stats.parquet").Replace('\\', '/')}' (FORMAT PARQUET)";
                    await copy.ExecuteNonQueryAsync();
                }

                using var clear = connection.CreateCommand();
                clear.CommandText = "DELETE FROM query_store_stats";
                await clear.ExecuteNonQueryAsync();
            }

            ReadLockWaitTally.SlowReadThreshold = TimeSpan.Zero;
            for (var t = 1; t <= 5; t++)
            {
                var now = DateTime.UtcNow;
                var context = new AnalysisContext
                {
                    ServerId = 7, ServerName = "T",
                    TimeRangeStart = now.AddHours(-168), TimeRangeEnd = now,
                    FamilyParallelism = parallelism,
                };
                AppLogger.DrainBufferedLines();
                var facts = new List<Fact>();
                var sw = Stopwatch.StartNew();
                await new DuckDbFactCollector(duckDb).CollectPlanRegressionFactsAsync(context, facts);
                sw.Stop();
                var line = AppLogger.DrainBufferedLines().FirstOrDefault(l => l.Contains("Plan regression read took", StringComparison.Ordinal)) ?? "";
                var at = line.IndexOf("archive read plan", StringComparison.Ordinal);
                var failures = context.PlanRegressionFailures ?? [];
                var digest = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(string.Join(";", failures.Select(f => f.ToString()))))).Substring(0, 12);
                Console.WriteLine($"TIMING par={parallelism} try={t} total_ms={sw.ElapsedMilliseconds} failures={failures.Count} offenders={context.PlanRegressionOffenders?.Count} digest={digest} facts={facts.Count} :: {(at < 0 ? "" : line[at..])}");
            }
        }
        finally
        {
            duckDb.Dispose();
            try { Directory.Delete(dir, recursive: true); } catch { }
        }
    }
}
