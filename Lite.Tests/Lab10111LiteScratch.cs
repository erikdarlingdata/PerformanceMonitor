using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>Scratch lab for #10111's Lite twin. Removed before the PR is final.</summary>
public sealed class Lab10111LiteScratch
{
    private const string Origin = "TIMESTAMP '2000-01-01 00:00:00'";
    private const string Bucket = "time_bucket(to_minutes(60), collection_time, " + Origin + ")";
    private const string Where = "WHERE server_id = 1 AND collection_time > TIMESTAMP '2026-01-01 00:00:00' AND collection_time <= TIMESTAMP '2026-02-01 00:00:00' AND sample_interval_seconds IS DISTINCT FROM 0";

    [Fact]
    public async Task Lab()
    {
        await Task.Yield();
        var sb = new StringBuilder();
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        Exec(connection, @"CREATE TABLE query_stats AS
SELECT ts AS collection_time, 1 AS server_id, 'db' || (q % 3) AS database_name, '0x' || lpad(printf('%x', q), 16, '0') AS query_hash, 3600 AS sample_interval_seconds,
       1000 * (1 + (hash(q::VARCHAR || ts::VARCHAR) % 20000)) AS delta_worker_time, 2000 * (1 + (hash(ts::VARCHAR || q::VARCHAR) % 30000)) AS delta_elapsed_time,
       1000 * (1 + (q % 50)) AS delta_logical_reads, q % 5 AS delta_logical_writes, q % 7 AS delta_physical_reads
FROM (SELECT DISTINCT ts, 1 + (hash(ts::VARCHAR || ':' || i::VARCHAR) % 360000)::BIGINT AS q
      FROM (SELECT unnest(generate_series(TIMESTAMP '2026-01-01 00:10:00', TIMESTAMP '2026-01-31 23:40:00', INTERVAL 1 HOUR)) AS ts) AS h,
           (SELECT unnest(generate_series(1, 2590)) AS i) AS iv) AS s");
        sb.AppendLine("rows " + Scalar(connection, "SELECT count(*) FROM query_stats"));

        var old = $@"SELECT {Bucket} AS bucket, COUNT(DISTINCT query_hash) AS query_count, COALESCE(SUM(delta_worker_time), 0) / 1000.0 AS total_cpu_ms,
    COALESCE(SUM(delta_elapsed_time), 0) / 1000.0 AS total_elapsed_ms, COALESCE(SUM(delta_logical_reads), 0) AS total_reads, COALESCE(SUM(delta_logical_writes), 0) AS total_writes,
    COALESCE(SUM(delta_physical_reads), 0) AS total_physical_reads
FROM query_stats {Where} GROUP BY {Bucket} ORDER BY bucket";
        var twoLevel = $@"SELECT bucket, COUNT(query_hash) AS query_count, COALESCE(SUM(cpu), 0) / 1000.0, COALESCE(SUM(el), 0) / 1000.0, COALESCE(SUM(rd), 0), COALESCE(SUM(wr), 0), COALESCE(SUM(ph), 0)
FROM (SELECT {Bucket} AS bucket, query_hash, SUM(delta_worker_time) AS cpu, SUM(delta_elapsed_time) AS el, SUM(delta_logical_reads) AS rd, SUM(delta_logical_writes) AS wr, SUM(delta_physical_reads) AS ph
      FROM query_stats {Where} GROUP BY 1, 2) g GROUP BY bucket ORDER BY bucket";
        var joined = $@"WITH sums AS (SELECT {Bucket} AS bucket, COALESCE(SUM(delta_worker_time), 0) / 1000.0 AS c, COALESCE(SUM(delta_elapsed_time), 0) / 1000.0 AS e,
        COALESCE(SUM(delta_logical_reads), 0) AS r, COALESCE(SUM(delta_logical_writes), 0) AS w, COALESCE(SUM(delta_physical_reads), 0) AS p FROM query_stats {Where} GROUP BY 1),
counts AS (SELECT bucket, COUNT(query_hash) AS n FROM (SELECT {Bucket} AS bucket, query_hash FROM query_stats {Where} GROUP BY 1, 2) g GROUP BY bucket)
SELECT s.bucket, COALESCE(c.n, 0), s.c, s.e, s.r, s.w, s.p FROM sums s LEFT JOIN counts c ON c.bucket = s.bucket ORDER BY s.bucket";

        string? baseline = null;
        foreach (var (label, sql) in new[] { ("OLD", old), ("two-level", twoLevel), ("sums+grouped-count", joined) })
        {
            var times = new List<long>();
            string rows = "";
            for (var i = 0; i < 6; i++)
            {
                var sw = Stopwatch.StartNew();
                rows = Rows(connection, sql);
                times.Add(sw.ElapsedMilliseconds);
            }

            baseline ??= rows;
            sb.AppendLine($"Lite {label}: warm {string.Join(",", times.Skip(1))} median {times.Skip(1).OrderBy(x => x).ElementAt(2)} ms, same as OLD {rows == baseline}");
        }

        Assert.Fail("Total: " + sb.ToString().Replace("\n", " Total: "));
    }

    private static void Exec(DuckDBConnection c, string sql)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private static string Scalar(DuckDBConnection c, string sql)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToString(cmd.ExecuteScalar()) ?? "";
    }

    private static string Rows(DuckDBConnection c, string sql)
    {
        using var cmd = c.CreateCommand();
        cmd.CommandText = sql;
        using var r = cmd.ExecuteReader();
        var sb = new StringBuilder();
        while (r.Read())
        {
            for (var i = 0; i < r.FieldCount; i++)
            {
                sb.Append(Convert.ToString(r.GetValue(i), System.Globalization.CultureInfo.InvariantCulture)).Append('|');
            }

            sb.Append('\n');
        }

        return sb.ToString();
    }
}
