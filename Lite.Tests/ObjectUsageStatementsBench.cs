/* TEMPORARY timing harness for #11909. Deleted before the push. */
using System;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

public sealed class ObjectUsageStatementsBench : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "Bench11909_data3");

    public void Dispose()
    {
        if (Environment.GetEnvironmentVariable("BENCH_CLEAN") == "1")
        {
            try { Directory.Delete(_dir, recursive: true); Directory.Delete(Path.Combine(Path.GetTempPath(), "Bench11909_data"), recursive: true); } catch { }
        }
    }

    private static async Task ExecAsync(DuckDBConnection c, string sql)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync();
    }

    private static string Out => Environment.GetEnvironmentVariable("BENCH_OUT") ?? Path.Combine(Path.GetTempPath(), "bench11909.txt");

    private static void Log(string line) => File.AppendAllText(Out, line + "\n");

    [Fact]
    public async Task Bench()
    {
        try { await RunAsync(); }
        catch (Exception ex) { Log("EXCEPTION " + ex.GetType().Name + ": " + ex.Message.Replace("\n", " ")[..Math.Min(600, ex.Message.Length)]); }
    }

    private async Task RunAsync()
    {
        Directory.CreateDirectory(_dir);
        if (Environment.GetEnvironmentVariable("BENCH_CLEAN") == "1") { return; }
        var archive = Path.Combine(_dir, "archive");
        Directory.CreateDirectory(archive);
        var dbPath = Path.Combine(_dir, "bench.duckdb");
        using var init = new DuckDbInitializer(dbPath);
        await init.InitializeFromTemplateAsync();
        var groups = int.Parse(Environment.GetEnvironmentVariable("BENCH_GROUPS") ?? "30000");
        var days = int.Parse(Environment.GetEnvironmentVariable("BENCH_DAYS") ?? "90");
        var gen = Stopwatch.StartNew();
        if (!File.Exists(Path.Combine(_dir, "generated.flag")))
        using (var c = new DuckDBConnection($"Data Source={dbPath}"))
        {
            await c.OpenAsync();
            await ExecAsync(c, $@"CREATE TABLE grp AS SELECT g, CASE WHEN g % 6 = 0 THEN 'Sales' ELSE 'Db' || (g % 40) END AS db,
                '/* g' || g || ' */ SELECT ' || repeat('col' || (g % 13) || ', ', CASE WHEN g % 6 = 0 THEN 5 + (g % 80) ELSE 20 + (g % 400) END) || ' 1 FROM ' ||
                CASE WHEN g % 2000 = 1 THEN 'sAlEs.dbo.v1' ELSE 'dbo.t' || (g % 50) END AS txt FROM range(0, {groups}) t(g)");
            var windowStart = new DateTime(2026, 6, 1);
            for (var d = 0; d < days; d++)
            {
                var hot = d == days - 1;
                var t0 = windowStart.AddDays(d);
                await ExecAsync(c, $@"INSERT INTO query_store_stats
                    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
                     execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text)
                    SELECT row_number() OVER () + {d} * 10000000, TIMESTAMP '{t0:yyyy-MM-dd HH:mm:ss}' + to_hours(20 + s), 7, 's', db, g, 1, 'Regular', 'Adhoc',
                           1 + (g % 97) + s * 5, TIMESTAMP '{t0:yyyy-MM-dd HH:mm:ss}' + to_hours(19 + s), {d},
                           TIMESTAMP '{t0:yyyy-MM-dd HH:mm:ss}' + to_hours(19), TIMESTAMP '{t0:yyyy-MM-dd HH:mm:ss}' + to_hours(19), txt
                    FROM grp, range(0, 2) b(s)
                    WHERE s = 0 OR (g * 7 + {d}) % 5 < 2");
                if (!hot)
                {
                    var file = Path.Combine(archive, $"{t0:yyyyMMdd}_0000_query_store_stats.parquet").Replace("\\", "/");
                    await ExecAsync(c, $"COPY query_store_stats TO '{file}' (FORMAT PARQUET)");
                    await ExecAsync(c, "DELETE FROM query_store_stats");
                }
            }
        }

        File.WriteAllText(Path.Combine(_dir, "generated.flag"), "x");
        await init.CreateArchiveViewsAsync();
        Log($"generated {groups} groups x {days} days in {gen.Elapsed.TotalSeconds:F0}s");

        using var conn = new DuckDBConnection(init.ConnectionString);
        await conn.OpenAsync();
        using (var cmd = conn.CreateCommand())
        {
            cmd.CommandText = "SELECT (SELECT COUNT(*) FROM v_query_store_stats), (SELECT COUNT(*) FROM query_store_stats)";
            using var r = await cmd.ExecuteReaderAsync();
            await r.ReadAsync();
            Log($"rows {r.GetInt64(0)} hot {r.GetInt64(1)}");
        }

        var start = new DateTime(2026, 6, 1);
        var variants = new (string Name, string Sql)[]
        {
            ("OLD", OldSql),
            ("NEW", LocalDataService.ObjectUsageStatementsSql),
            ("NEW2", Two),
        };
        var only = Environment.GetEnvironmentVariable("BENCH_ONLY");
        if (only is not null)
        {
            variants = variants.Where(v => only.Split(',').Contains(v.Name)).ToArray();
        }

        if (Environment.GetEnvironmentVariable("BENCH_THREADS") is { } threads)
        {
            await ExecAsync(conn, "SET threads TO " + threads);
        }

        foreach (var (name, sql) in variants)
        {
            try
            {
            using (var pc = conn.CreateCommand())
            {
                pc.CommandText = "EXPLAIN " + sql.Replace("$1", "7").Replace("$2", "'Sales'").Replace("$3", $"TIMESTAMP '{start:yyyy-MM-dd HH:mm:ss}'");
                using var pr = await pc.ExecuteReaderAsync();
                var plan = new StringBuilder();
                while (await pr.ReadAsync()) { for (var i = 0; i < pr.FieldCount; i++) { plan.AppendLine(pr.GetValue(i)?.ToString()); } }
                File.WriteAllText(Out + "." + name + ".plan", plan.ToString());
            }

            var times = new System.Collections.Generic.List<double>();
            var rows = 0;
            for (var i = 0; i < 4; i++)
            {
                var sw = Stopwatch.StartNew();
                using var cmd = conn.CreateCommand();
                cmd.CommandText = sql;
                cmd.Parameters.Add(new DuckDBParameter { Value = 7 });
                cmd.Parameters.Add(new DuckDBParameter { Value = "Sales" });
                cmd.Parameters.Add(new DuckDBParameter { Value = start });
                using var reader = await cmd.ExecuteReaderAsync();
                rows = 0;
                while (await reader.ReadAsync())
                {
                    rows++;
                }

                times.Add(sw.Elapsed.TotalSeconds);
            }

            Log($"{name} rows {rows} wall s: {string.Join(" ", times.Select(t => t.ToString("F2")))}");
            }
            catch (Exception ex) { Log($"{name} EXCEPTION {ex.Message[..Math.Min(300, ex.Message.Length)].Replace("\n", " ")}"); }
        }

        foreach (var (name, sql) in variants)
        {
            try
            {
            await ExecAsync(conn, "SET memory_limit='8GB'");
            var explain = new StringBuilder();
            using var cmd = conn.CreateCommand();
            cmd.CommandText = "EXPLAIN ANALYZE " + sql.Replace("$1", "7").Replace("$2", "'Sales'").Replace("$3", $"TIMESTAMP '{start:yyyy-MM-dd HH:mm:ss}'");
            using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                for (var i = 0; i < reader.FieldCount; i++)
                {
                    explain.AppendLine(reader.GetValue(i)?.ToString());
                }
            }

            File.WriteAllText(Out + "." + name + ".explain", explain.ToString());
            }
            catch (Exception ex) { Log($"{name} EXPLAIN EXCEPTION {ex.Message[..Math.Min(300, ex.Message.Length)].Replace("\n", " ")}"); }
        }
    }

    private const string Two = @"
WITH picks AS
(
    SELECT database_name, query_id, MAX(collection_id) AS collection_id
    FROM v_query_store_stats
    WHERE server_id = $1 AND database_name IS NOT NULL
    AND   COALESCE(interval_start_time_utc, collection_time) >= $3
    AND   collection_time >= $3 - INTERVAL '1 day'
    GROUP BY database_name, query_id
),
texts AS
(
    SELECT p.database_name, p.query_id, s.query_text
    FROM picks AS p
    JOIN v_query_store_stats AS s
      ON  s.collection_id = p.collection_id AND s.database_name = p.database_name AND s.query_id IS NOT DISTINCT FROM p.query_id
    WHERE s.server_id = $1
),
kept AS
(
    SELECT database_name, query_id, query_text FROM texts
    WHERE database_name = $2 OR contains(lower(query_text), lower($2))
),
deduped AS
(
    SELECT s.database_name, s.query_id, s.execution_count, s.last_execution_time,
        ROW_NUMBER() OVER (PARTITION BY s.database_name, s.query_id, s.plan_id, s.runtime_stats_interval_id, s.first_execution_time, s.execution_type_desc, s.replica_role
                           ORDER BY s.collection_time DESC, s.execution_count DESC) AS rn
    FROM v_query_store_stats AS s
    JOIN kept AS k ON k.database_name = s.database_name AND k.query_id IS NOT DISTINCT FROM s.query_id
    WHERE s.server_id = $1
    AND   COALESCE(s.interval_start_time_utc, s.collection_time) >= $3
    AND   s.collection_time >= $3 - INTERVAL '1 day'
),
grouped AS
(
    SELECT database_name, query_id, CAST(SUM(execution_count) AS BIGINT) AS executions, MAX(last_execution_time) AS last_execution_time
    FROM deduped WHERE rn = 1
    GROUP BY database_name, query_id
)
SELECT g.database_name, g.executions, g.last_execution_time, k.query_text
FROM grouped AS g
JOIN kept AS k ON k.database_name = g.database_name AND k.query_id IS NOT DISTINCT FROM g.query_id";

    private const string OldSql = @"
WITH deduped AS
(
    SELECT database_name, query_id, query_text, execution_count, last_execution_time,
        ROW_NUMBER() OVER (PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                           ORDER BY collection_time DESC, execution_count DESC) AS rn
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   (database_name = $2 OR contains(lower(query_text), lower($2)))
    AND   COALESCE(interval_start_time_utc, collection_time) >= $3
    AND   collection_time >= $3 - INTERVAL '1 day'
)
SELECT database_name, CAST(SUM(execution_count) AS BIGINT), MAX(last_execution_time), MAX(query_text)
FROM deduped WHERE rn = 1 AND database_name IS NOT NULL
GROUP BY database_name, query_id";
}
