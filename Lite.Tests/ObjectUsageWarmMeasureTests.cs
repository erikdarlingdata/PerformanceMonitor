using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.ObjectReferences;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

public sealed class ObjectUsageWarmMeasureTests : IDisposable
{
    private const string Head = "SELECT database_name, query_id, MAX(query_text) FROM v_query_store_stats WHERE server_id = $1 AND database_name IS NOT NULL AND query_text IS NOT NULL AND COALESCE(interval_start_time_utc, collection_time) >= $2 ";
    private const string Tail = " GROUP BY database_name, query_id ORDER BY MAX(last_execution_time) DESC NULLS LAST";
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _db;
    private readonly LocalDataService _service;
    private readonly List<string> _out = [];

    public ObjectUsageWarmMeasureTests()
    {
        Directory.CreateDirectory(Path.Combine(_dir, "archive"));
        _db = new DuckDbInitializer(Path.Combine(_dir, "test.duckdb"));
        _db.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _service = new LocalDataService(_db);
    }

    public void Dispose()
    {
        _db.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { }
    }

    private void Keep(string line)
    {
        _out.Add("KEEP: " + line);
        File.WriteAllLines(Path.Combine(AppContext.BaseDirectory, "warm14146.txt"), _out);
        File.WriteAllLines("C:/runner/warm14146.txt", _out);
    }

    private async Task ExecAsync(string sql)
    {
        using var readLock = _db.AcquireReadLock();
        using var c = _db.CreateConnection();
        await c.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task<(double Ms, List<(string, long, string)> Rows)> ReadAsync(string where, params object[] args)
    {
        var rows = new List<(string, long, string)>();
        var sw = Stopwatch.StartNew();
        using (var c = await _service.OpenConnectionAsync(timer: null, TestContext.Current.CancellationToken))
        using (var cmd = c.CreateCommand())
        {
            cmd.CommandText = Head + where + Tail;
            foreach (var a in args) cmd.Parameters.Add(new DuckDBParameter { Value = a });
            using var r = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
            while (await r.ReadAsync(TestContext.Current.CancellationToken)) rows.Add((r.GetString(0), r.GetInt64(1), r.GetString(2)));
        }

        return (sw.Elapsed.TotalMilliseconds, rows);
    }

    [Fact]
    public async Task Measure()
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var start = now.AddDays(-90);
        string Ts(DateTime d) => $"TIMESTAMP '{d:yyyy-MM-dd HH:mm:ss}'";
        await ExecAsync("CREATE TABLE wm_text AS SELECT q, 'SELECT a FROM dbo.vW' || q || ' WHERE ' || array_to_string(list_transform(range(36), x -> 'c' || md5(q || '_' || x) || ' = 1'), ' AND ') AS t FROM range(43000) r(q)");
        await ExecAsync($@"CREATE TABLE wm_rows AS
            SELECT i, CASE WHEN i % 2 = 0 THEN (i // 2) % 8600 ELSE 8600 + (i * 34400 // 1000000 + (i // 2) % 380) % 34400 END AS q,
                   {Ts(start)} + to_milliseconds(CAST(i * 7775.0 AS BIGINT)) AS ts FROM range(1000000) r(i)");
        for (var d = 0; d < 90; d += 10)
        {
            await ExecAsync($@"INSERT INTO query_store_stats
                (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
                 execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text, is_forced_plan, force_failure_count)
                SELECT -i - 1, ts, 14146, 'S', 'Db', q, 1, 'Regular', 'Adhoc', 5, ts, i, ts, ts, t, q % 50 = 0, i
                FROM wm_rows JOIN wm_text USING (q) WHERE ts >= {Ts(start.AddDays(d))} AND ts < {Ts(start.AddDays(d + 10))} ORDER BY ts");
            var ok = await new ArchiveService(_db, Path.Combine(_dir, "archive")).ArchiveOldDataAsync(hotDataDays: 7, cancellationToken: TestContext.Current.CancellationToken);
            if (!ok) Keep("archive pass incomplete at " + d);
        }

        await ExecAsync("DROP TABLE wm_rows");
        await ExecAsync("DROP TABLE wm_text");
        await _db.CreateArchiveViewsAsync();
        Keep($"archive files {Directory.GetFiles(Path.Combine(_dir, "archive"), "*query_store_stats*").Length}");

        for (var pass = 1; pass <= 2; pass++)
        {
            var old = await ReadAsync("AND collection_time >= $2 - INTERVAL '1 day'", 14146, start);
            Keep($"pass {pass} OLD hold {old.Ms:F0} ms texts {old.Rows.Count} chars {old.Rows.Sum(r => (long)r.Item3.Length)}");
            foreach (var days in new[] { 7, 15 })
            {
                var holds = new List<double>();
                var seen = new HashSet<(string, long)>();
                var until = new DateTime(9999, 12, 31);
                var from = now.AddDays(-days);
                var oldest = start.AddDays(-1);
                while (until > oldest)
                {
                    if (from < oldest) from = oldest;
                    var s = await ReadAsync("AND collection_time >= $3 AND collection_time < $4", 14146, start, from, until);
                    holds.Add(s.Ms);
                    foreach (var r in s.Rows) seen.Add((r.Item1, r.Item2));
                    until = from;
                    from = until.AddDays(-days);
                }

                Keep($"pass {pass} NEW {days}d slices {holds.Count} longest {holds.Max():F0} sum {holds.Sum():F0} texts {seen.Count} each {string.Join(",", holds.Take(14).Select(h => h.ToString("F0")))}");
            }
        }

        for (var pass = 1; pass <= 4; pass++)
        {
            var clock = Stopwatch.StartNew();
            var oldCache = new QueryTextScanCache();
            var oldTexts = new List<string>();
            long chars = 0;
            double hold;
            using (var c = await _service.OpenConnectionAsync(timer: null, TestContext.Current.CancellationToken))
            using (var cmd = c.CreateCommand())
            {
                cmd.CommandText = "SELECT MAX(query_text) FROM v_query_store_stats WHERE server_id = $1 AND database_name IS NOT NULL AND query_text IS NOT NULL AND COALESCE(interval_start_time_utc, collection_time) >= $2 AND collection_time >= $2 - INTERVAL '1 day'" + Tail;
                cmd.Parameters.Add(new DuckDBParameter { Value = 14146 });
                cmd.Parameters.Add(new DuckDBParameter { Value = start });
                using var r = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
                while (await r.ReadAsync(TestContext.Current.CancellationToken))
                {
                    var text = r.GetString(0);
                    if (chars + text.Length > 32_000_000) break;
                    chars += text.Length;
                    oldTexts.Add(text);
                }
            }

            hold = clock.Elapsed.TotalMilliseconds;
            foreach (var text in oldTexts) oldCache.GetOrScan(text);
            Keep($"OLD WARM total {clock.Elapsed.TotalMilliseconds:F0} hold {hold:F0} texts {oldTexts.Count} parsed {oldCache.Scans}");
            var warm = await _service.WarmObjectUsageParseCacheAsync(14146, start, TimeSpan.FromMinutes(5), new QueryTextScanCache(), TestContext.Current.CancellationToken);
            Keep($"WARM METHOD total {warm.Elapsed.TotalMilliseconds:F0} texts {warm.Texts} parsed {warm.Parsed} cap {warm.StoppedByCharCap}");
        }

        for (var pass = 1; pass <= 3; pass++)
        {
            var sw = Stopwatch.StartNew();
            var found = await _service.GetForcePlanFailuresAsync(14146, TestContext.Current.CancellationToken);
            Keep($"FORCE alone {sw.ElapsedMilliseconds} ms rows {found.Count}");
        }

        var running = Task.Run(() => _service.WarmObjectUsageParseCacheAsync(14146, start, TimeSpan.FromMinutes(5), new QueryTextScanCache(), TestContext.Current.CancellationToken), TestContext.Current.CancellationToken);
        var during = new List<long>();
        do
        {
            var sw = Stopwatch.StartNew();
            await _service.GetForcePlanFailuresAsync(14146, TestContext.Current.CancellationToken);
            during.Add(sw.ElapsedMilliseconds);
        }
        while (!running.IsCompleted);
        await running;
        Keep($"FORCE during warm n {during.Count} longest {during.Max()} ms");
    }
}
