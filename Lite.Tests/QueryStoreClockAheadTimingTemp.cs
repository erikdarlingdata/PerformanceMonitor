using System;
using System.Diagnostics;
using System.IO;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>Temporary (#10959): durations of the probe and the unbounded read on seeded data. Committed, run once, reverted.</summary>
public sealed class QueryStoreClockAheadTimingTemp : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "QsClockTiming_" + Guid.NewGuid().ToString("N")[..8]);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Fact]
    public async Task Timings()
    {
        Directory.CreateDirectory(_dir);
        var duckDb = new DuckDbInitializer(Path.Combine(_dir, "t.duckdb"));
        await duckDb.InitializeFromTemplateAsync();
        var now = DateTime.SpecifyKind(DateTime.UtcNow.AddTicks(-(DateTime.UtcNow.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

        using (var connection = duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var command = connection.CreateCommand();
            command.CommandText = @"
INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
    first_execution_time, last_execution_time, query_hash, execution_count, avg_cpu_time_us, avg_duration_us, query_plan_hash, is_forced_plan,
    force_failure_count, runtime_stats_interval_id, interval_start_time_utc)
SELECT row_number() OVER (), t.ts, t.srv, 'srv', 'db0', t.q, t.q, 'Regular',
    t.ts + t.skew, t.ts, '0xQH' || t.q, 5 + t.h, 100 + t.q, 100 + t.q, '0xPH' || t.q, false, 0, t.q * 1000 + t.h, t.ts + t.skew
FROM (
    SELECT s.srv, qq.q, hh.h,
        CASE WHEN s.srv = 1 THEN $1::TIMESTAMP - INTERVAL '100 hours' ELSE $1::TIMESTAMP END - to_hours(hh.h) AS ts,
        CASE WHEN s.srv = 1 THEN INTERVAL '2 days' ELSE INTERVAL '-10 minutes' END AS skew
    FROM range(1, 42) AS s(srv), range(0, 40) AS qq(q), range(0, 96) AS hh(h)
) AS t";
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = now });
            await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        var service = new LocalDataService(duckDb);
        var lines = new System.Text.StringBuilder();
        async Task<double> TimeAsync(string what, Func<Task> run)
        {
            var best = double.MaxValue;
            for (var i = 0; i < 4; i++)
            {
                var sw = Stopwatch.StartNew();
                await run();
                var ms = sw.Elapsed.TotalMilliseconds;
                lines.AppendLine($"TIMING {what} run {i + 1}: {ms:F1} ms");
                best = Math.Min(best, ms);
            }
            return best;
        }

        await TimeAsync("probe skewed server", async () => Assert.NotNull(await service.ReadQueryStoreClockAheadAsync(1)));
        await TimeAsync("probe unskewed server", async () => Assert.Null(await service.ReadQueryStoreClockAheadAsync(2)));
        await TimeAsync("unbounded read, skewed server", async () => Assert.NotEmpty(await service.GetQueryStoreTopQueriesAsync(1, 24, 10, asOfUtc: now.AddHours(-48))));
        await TimeAsync("bounded read incl. probe, unskewed server", async () => Assert.NotEmpty(await service.GetQueryStoreTopQueriesAsync(2, 24, 10, asOfUtc: now)));
        File.WriteAllText(Path.Combine(AppContext.BaseDirectory, "timing.txt"), lines.ToString());
    }
}
