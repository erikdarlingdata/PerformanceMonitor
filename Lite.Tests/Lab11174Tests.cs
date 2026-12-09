using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>LAB ONLY (#11174), never committed to the PR: a synthetic store and a timing of the cost read at 2 and 60+ candidates.</summary>
public sealed class Lab11174Tests
{
    private const string Table = "query_store_stats";
    private const int Dbs = 100;
    private const int Qs = 59;
    private const int Hours = 360;
    private static readonly DateTime NowH = new(DateTime.UtcNow.Ticks - DateTime.UtcNow.Ticks % TimeSpan.TicksPerHour, DateTimeKind.Unspecified);
    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private static void Exec(DuckDbInitializer store, params string[] statements)
    {
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        connection.Open();
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    /* server, candidate databases, candidate queries per candidate database */
    private static readonly (int Id, int K, int PerDb)[] Servers = [(1, 20, 3), (2, 2, 1), (3, 40, 5)];

    private static string Gen(int i0, int i1, DateTime baseTime)
    {
        var parts = new List<string>();
        foreach (var (id, k, perDb) in Servers)
        {
            parts.Add($@"
SELECT
  {id}::BIGINT * 10000000000 + ((((i * {Dbs} + d) * {Qs} + q) * 2) + s) AS collection_id,
  t + to_minutes(20 + 30 * (s - 1)) AS collection_time,
  {id} AS server_id, 'Srv{id}' AS server_name, 'Db' || lpad(d::VARCHAR, 3, '0') AS database_name,
  (q + 1)::BIGINT AS query_id,
  (q * 10 + CASE WHEN q >= 54 AND t >= {Ts(NowH.AddHours(-3))} THEN 2 ELSE 1 END)::BIGINT AS plan_id,
  'Regular' AS execution_type_desc, t AS first_execution_time, t + to_minutes(15 + 30 * (s - 1)) AS last_execution_time,
  'SELECT /* ' || q || ' */ ' || repeat('x', 200) || ' FROM dbo.t' || d AS query_text,
  NULL::BLOB AS query_text_digest, '0xQ' || q AS query_hash, (30 * s)::BIGINT AS execution_count,
  (CASE WHEN d < {k} AND q >= 54 AND q < {54 + perDb} AND t >= {Ts(NowH.AddHours(-3))} THEN 400000 WHEN q >= 54 THEN 200 ELSE 100 END)::DOUBLE AS avg_cpu_time_us,
  (CASE WHEN d < {k} AND q >= 54 AND q < {54 + perDb} AND t >= {Ts(NowH.AddHours(-3))} THEN 420000 WHEN q >= 54 THEN 20200 ELSE 20100 END)::DOUBLE AS avg_duration_us,
  '0xP' || q || '_' || CASE WHEN q >= 54 AND t >= {Ts(NowH.AddHours(-3))} THEN 2 ELSE 1 END AS query_plan_hash,
  false AS is_forced_plan, 0::BIGINT AS force_failure_count, i::BIGINT AS runtime_stats_interval_id, t AS interval_start_time_utc,
  NULL::VARCHAR AS replica_role, 10.0::DOUBLE AS avg_rowcount
FROM (SELECT i, {Ts(baseTime)} + to_hours(i) AS t FROM range({i0}, {i1}) AS r(i)) AS iv
CROSS JOIN range({Dbs}) AS dd(d) CROSS JOIN range({Qs}) AS qq(q) CROSS JOIN (VALUES (1), (2)) AS ss(s)");
        }
        return string.Join("\nUNION ALL", parts);
    }

    private static string Hash(IEnumerable<DuckDbFactCollector.PlanRegressionCandidate> rows, int leftOut)
    {
        var json = JsonSerializer.Serialize(rows.ToList());
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(json)))[..16];
    }

    private static AnalysisContext Context(int server) => new()
    {
        ServerId = server,
        ServerName = "Srv" + server,
        TimeRangeStart = NowH.AddHours(-4),
        TimeRangeEnd = NowH,
    };

    [Fact]
    public async Task Lab()
    {
        var token = TestContext.Current.CancellationToken;
        var tag = Environment.GetEnvironmentVariable("LAB_TAG") ?? "run";
        var temp = Path.Combine(Path.GetTempPath(), "Lab11174_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(Path.Combine(temp, "archive"));
        var outLines = new List<string>();
        void Say(string s) { outLines.Add(s); }
        var store = new DuckDbInitializer(Path.Combine(temp, "store.duckdb"));
        try
        {
            await store.InitializeAsync();
            var baseTime = NowH.AddHours(-Hours);
            var sw = Stopwatch.StartNew();
            for (var day = 0; day < Hours / 24; day++)
            {
                Exec(store, $"INSERT INTO {Table} BY NAME {Gen(day * 24, day * 24 + 24, baseTime)}");
                var dayStart = baseTime.AddHours(day * 24);
                if (dayStart.AddHours(24) <= NowH.AddHours(-24))
                {
                    var path = Path.Combine(store.ArchivePath, $"{dayStart:yyyyMMdd_HHmmss}_query_store_stats.parquet").Replace("\\", "/");
                    Exec(store,
                        $"COPY (SELECT * FROM {Table}) TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT PARQUET)",
                        $"DELETE FROM {Table}");
                }
            }
            Exec(store, "CHECKPOINT");
            using (var readLock = store.AcquireReadLock())
            using (var connection = store.CreateConnection())
            {
                connection.Open();
                QueryStoreIntervalNewest.Rebuild(connection);
            }
            await store.CreateArchiveViewsAsync();
            await QueryStoreDerivedFiles.ReconcileAsync(store.ArchivePath, null, token);
            await store.CreateArchiveViewsAsync();
            Say($"built in {sw.Elapsed.TotalSeconds:F1}s, derived files {Directory.GetFiles(Path.Combine(store.ArchivePath, QueryStoreDerivedFiles.DirectoryName), "*.parquet").Length}, archive files {Directory.GetFiles(store.ArchivePath, "*.parquet").Length}");

            async Task<(long Ms, DuckDbFactCollector.PlanRegressionStatementTime Time, string Hash, int Builds, int Rows)> OneAsync(
                int server, TimeSpan? holdTarget, int? cap = null)
            {
                var ctx = Context(server);
                var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", ctx.TimeRangeStart.AddDays(-14), token);
                var collector = new DuckDbFactCollector(store) { PlanRegressionHoldTargetForTests = holdTarget, PlanRegressionCostCapForTests = cap };
                var tally = QueryStoreReducedSource.TallyForTests();
                var t0 = Stopwatch.GetTimestamp();
                var (rows, time) = await collector.ReadPlanRegressionCostAsync(ctx, plan);
                var ms = (long)Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
                return (ms, time, Hash(rows, time.LeftOut) + " left " + time.LeftOut, tally.Builds, rows.Count + time.LeftOut);
            }

            foreach (var (id, _, _) in Servers)
            {
                var all = await OneAsync(id, null, 100000);
                Say($"server {id}: all rows {all.Rows} hash(all) {all.Hash}");
                var cold = await OneAsync(id, null);
                Say($"server {id} cold(2nd call): wall {cold.Ms} ms, statement {(long)cold.Time.Statement.TotalMilliseconds}, held {(long)cold.Time.Held.TotalMilliseconds}, builds {cold.Builds}, rows {cold.Rows}, leftOut {cold.Time.LeftOut}, hash {cold.Hash}");
                var warm = new List<long>();
                string h = "";
                var builds = 0;
                for (var n = 0; n < 5; n++)
                {
                    var r = await OneAsync(id, null);
                    warm.Add(r.Ms);
                    h = r.Hash;
                    builds = r.Builds;
                }
                warm.Sort();
                Say($"server {id} warm: median {warm[2]} ms, min {warm[0]}, max {warm[^1]}, builds {builds}, hash {h}");
                var one = new List<long>();
                var oneBuilds = 0;
                string oneHash = "";
                for (var n = 0; n < 3; n++)
                {
                    var r = await OneAsync(id, TimeSpan.FromHours(1));
                    one.Add(r.Ms);
                    oneBuilds = r.Builds;
                    oneHash = r.Hash;
                }
                one.Sort();
                Say($"server {id} one-batch reference: median {one[1]} ms, min {one[0]}, max {one[^1]}, builds {oneBuilds}, hash {oneHash}");
            }

            /* The profile of each statement a read of server 1 and 3 runs, as the product writes them. */
            foreach (var id in new[] { 1, 3 })
            {
                var folder = Path.Combine(temp, "profiles" + id);
                Directory.CreateDirectory(folder);
                using (DuckDbReadProfile.ScopeForTests(true, folder))
                {
                    await OneAsync(id, null);
                }
                foreach (var file in Directory.GetFiles(folder).OrderBy(f => f, StringComparer.Ordinal))
                {
                    using var doc = JsonDocument.Parse(File.ReadAllText(file), new JsonDocumentOptions { MaxDepth = 2048 });
                    var lat = doc.RootElement.TryGetProperty("latency", out var l) ? l.GetDouble() : -1;
                    var cpu = doc.RootElement.TryGetProperty("cpu_time", out var c) ? c.GetDouble() : -1;
                    var rowsRet = doc.RootElement.TryGetProperty("rows_returned", out var rr) ? rr.GetInt64() : -1;
                    Say($"profile server {id} {Path.GetFileName(file)[..Math.Min(60, Path.GetFileName(file).Length)]}: latency {lat * 1000:F0} ms, cpu {cpu * 1000:F0} ms, rows {rowsRet}");
                }
            }
        }
        finally
        {
            store.Dispose();
            try { Directory.Delete(temp, recursive: true); } catch { }
            Directory.CreateDirectory("C:/runner/labout");
            File.WriteAllLines($"C:/runner/labout/lab11174-{tag}.txt", outLines);
        }
    }
}
