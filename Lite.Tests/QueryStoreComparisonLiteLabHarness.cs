using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/* #11493 lab harness, removed before the PR. Runs only when PM_TIMING_HARNESS is 1. */
[Collection("timing")]
public sealed class QueryStoreComparisonLiteLabHarness : IDisposable
{
    private const int ServerId = 7;
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
    private DuckDbInitializer? _duckDb;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); } catch { }
    }

    private static async Task Exec(DuckDBConnection c, string sql)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static string DevSql()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir != null && !File.Exists(Path.Combine(dir.FullName, "Lite", "Services", "LocalDataService.QueryStore.cs"))) dir = dir.Parent;
        var text = File.ReadAllText(Path.Combine(dir!.FullName, "Lite", "Services", "LocalDataService.QueryStore.cs"));
        var m = text.IndexOf("GetQueryStoreComparisonAsync(", StringComparison.Ordinal);
        var s = text.IndexOf("command.CommandText = @\"", m, StringComparison.Ordinal) + "command.CommandText = @\"".Length;
        var e = text.IndexOf("\";\r\n", s, StringComparison.Ordinal);
        if (e < 0) e = text.IndexOf("\";\n", s, StringComparison.Ordinal);
        var sql = text.Substring(s, e - s).Replace("\"\"", "\"", StringComparison.Ordinal);
        return sql.Replace("\" + dbClause + @\"", "", StringComparison.Ordinal);
    }

    [Fact]
    public async Task Lab()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "lab");
        var ct = TestContext.Current.CancellationToken;
        var log = new StringBuilder();
        void L(string s) => log.AppendLine(s);
        var scale = int.TryParse(Environment.GetEnvironmentVariable("PM_QS_PERDB"), out var sc) ? sc : 150;

        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();

        var now = DateTime.UtcNow;
        var nowText = now.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var topHour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Utc);
        const int days = 10;
        var hours = days * 24;
        var sw = Stopwatch.StartNew();
        using (var readLock = _duckDb.AcquireReadLock())
        using (var c = _duckDb.CreateConnection())
        {
            await c.OpenAsync(ct);
            await Exec(c, $@"INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash,
     execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count, replica_role)
SELECT ROW_NUMBER() OVER (ORDER BY ct, qid), ct, {ServerId}, 'lab', 'db' || d, qid, qid * 10, 'Regular',
       st, ct - to_minutes(3), st + INTERVAL 1 HOUR, 1000 + (h_total - h),
       'SELECT o.a, o.b FROM dbo.T' || qid || ' AS o JOIN dbo.U ON o.id = U.id WHERE o.c = @p /* ' || repeat('x', 150) || ' */',
       CASE WHEN q >= 145 AND q < 150 THEN '0xU' || qid WHEN q >= 140 AND q < 145 THEN '0xB' || qid ELSE '0x' || upper(hex(qid % 400)) END,
       (snap + 1) * (1 + q % 5) * (1 + (h % 3)), 300 + q * 2 + snap, 100 + q + h % 7 + snap, 50 + q + snap,
       '0xP' || (qid * 10), false, 0, NULL
FROM (
    SELECT d, q, d * 1000 + q + 1 AS qid, h, {hours} AS h_total, snap,
           TIMESTAMP '{topHour:yyyy-MM-dd HH:mm:ss}' - to_hours(h) AS st,
           TIMESTAMP '{topHour:yyyy-MM-dd HH:mm:ss}' - to_hours(h) + CASE WHEN snap < 4 THEN to_minutes(10 + 15 * snap) ELSE to_minutes(65) END AS ct
    FROM range(4) a(d), range({scale}) b(q), range(1, {hours} + 1) c(h), range(5) e(snap)
    WHERE (((d * 1000 + q + 1) * 7 + h * 13) % 10) < 6
      AND (q < 140 OR q >= 150 OR (q >= 145 AND h <= 24) OR (q >= 140 AND q < 145 AND h > 24 AND h <= 48))
) x
WHERE ct <= TIMESTAMP '{nowText}'");
            using var cnt = c.CreateCommand();
            cnt.CommandText = "SELECT count(*) FROM query_store_stats";
            var total = Convert.ToInt64(await cnt.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
            L($"seed: {total} raw rows in {sw.Elapsed.TotalSeconds:F0}s");

            /* Archive pass: whole UTC days older than now - 7 days go to one Parquet file per day. */
            var cutoff = now.AddDays(-7).Date;
            var first = now.AddDays(-days - 1).Date;
            for (var day = first; day < cutoff; day = day.AddDays(1))
            {
                var dayText = day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
                var file = Path.Combine(_tempDir, "archive", day.ToString("yyyyMMdd", CultureInfo.InvariantCulture) + "_query_store_stats.parquet").Replace('\\', '/');
                await Exec(c, $"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")} WHERE collection_time >= TIMESTAMP '{dayText}' AND collection_time < TIMESTAMP '{dayText}' + INTERVAL 1 DAY ORDER BY collection_time) TO '{file}' ({ParquetCompaction.ArchiveCopyOptions})");
                await Exec(c, $"DELETE FROM query_store_stats WHERE collection_time >= TIMESTAMP '{dayText}' AND collection_time < TIMESTAMP '{dayText}' + INTERVAL 1 DAY");
            }

            cnt.CommandText = "SELECT count(*) FROM query_store_stats";
            L($"hot rows: {Convert.ToInt64(await cnt.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)}");
        }

        await _duckDb.CreateArchiveViewsAsync();
        var files = Directory.GetFiles(Path.Combine(_tempDir, "archive"), "*_query_store_stats*.parquet");
        L($"archive: {files.Length} files, {files.Sum(f => new FileInfo(f).Length) / 1024 / 1024} MB, cutoff {now.AddDays(-7).Date:yyyy-MM-dd}");

        var svc = new LocalDataService(_duckDb);
        var curS = now.AddHours(-24);
        var curE = now;
        var picks = new (string Name, int Index)[] { ("Yesterday", 1), ("Last week", 2), ("Same day last week", 3) };

        /* function-level timing */
        foreach (var p in picks)
        {
            var b = PerformanceMonitorLite.Controls.ServerTab.ShiftComparisonRange(p.Index, curS, curE)!.Value;
            var runs = new List<double>();
            int n = 0;
            for (var i = 0; i < 9; i++)
            {
                var t = Stopwatch.StartNew();
                var r = await svc.GetQueryStoreComparisonAsync(ServerId, curS, curE, b.From, b.To);
                runs.Add(t.Elapsed.TotalMilliseconds);
                n = r.Count;
            }

            var warm = runs.Skip(1).OrderBy(x => x).ToList();
            L($"TIME {p.Name} baseline {b.From:MM-dd HH:mm}..{b.To:MM-dd HH:mm}: rows={n} first={runs[0]:F0} median={warm[warm.Count / 2]:F0} min={warm[0]:F0} max={warm[^1]:F0} ms");
        }

        /* statement-level profile of dev */
        var dev = DevSql();
        L("dev sql chars: " + dev.Length);
        foreach (var p in picks.Take(2))
        {
            var b = PerformanceMonitorLite.Controls.ServerTab.ShiftComparisonRange(p.Index, curS, curE)!.Value;
            var rel = p.Index == 1 ? LiteTextDimensions.HotSource("query_store_stats") : "v_query_store_stats";
            var sql = LocalDataService.SwapArchiveView(dev, "query_store_stats", rel);
            using var readLock = _duckDb.AcquireReadLock();
            using var c = _duckDb.CreateConnection();
            await c.OpenAsync(ct);
            var profilePath = Path.Combine(_tempDir, "profile.json").Replace('\\', '/');
            await Exec(c, "PRAGMA enable_profiling = 'json'");
            await Exec(c, $"PRAGMA profiling_output = '{profilePath}'");
            using (var cmd = c.CreateCommand())
            {
                cmd.CommandText = sql;
                foreach (var v in new object[] { ServerId, curS, curE, b.From, b.To }) cmd.Parameters.Add(new DuckDBParameter { Value = v });
                using var rd = await cmd.ExecuteReaderAsync(ct);
                while (await rd.ReadAsync(ct)) { }
            }
            await Exec(c, "PRAGMA disable_profiling");
            var ops = new List<(string Name, long Rows, double Seconds)>();
            using (var doc = JsonDocument.Parse(File.ReadAllText(profilePath))) Collect(doc.RootElement, ops);
            L($"PROFILE {p.Name} relation={rel}: {ops.Count} operators, total {ops.Sum(o => o.Seconds):F3}s");
            foreach (var op in ops.OrderByDescending(o => o.Seconds).Take(12))
                L(string.Create(CultureInfo.InvariantCulture, $"  {op.Name} | {op.Rows} rows | {op.Seconds:F3} s"));
        }

        var path = Environment.GetEnvironmentVariable("PM_TIMING_OUT");
        if (!string.IsNullOrEmpty(path)) File.WriteAllText(path, log.ToString());
        Console.WriteLine(log.ToString());
    }

    private static void Collect(JsonElement node, List<(string Name, long Rows, double Seconds)> into)
    {
        if (node.TryGetProperty("operator_timing", out var timing) && node.TryGetProperty("operator_type", out var type))
        {
            var name = type.GetString() ?? "?";
            if (node.TryGetProperty("extra_info", out var info) && info.ValueKind == JsonValueKind.Object)
            {
                if (info.TryGetProperty("Function", out var function)) name += " " + function;
                else if (info.TryGetProperty("Table", out var table)) name += " " + table;
            }
            into.Add((name, node.TryGetProperty("operator_cardinality", out var rows) ? rows.GetInt64() : 0, timing.GetDouble()));
        }
        if (node.TryGetProperty("children", out var children))
            foreach (var child in children.EnumerateArray()) Collect(child, into);
    }
}
