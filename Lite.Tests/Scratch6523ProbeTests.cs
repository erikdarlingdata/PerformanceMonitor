using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Numerics;
using System.Text;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/* SCRATCH for #6523, removed before the PR is ready. */
public sealed class Scratch6523ProbeTests
{
    private const string Out = "C:/runner/labout/pq6523";

    private static string Try(Func<object?> f)
    {
        try { var v = f(); return $"ok {v?.GetType().Name}={v}"; }
        catch (Exception ex) { return "THROWS " + ex.GetType().Name + ": " + ex.Message.Split('\n')[0]; }
    }

    [Fact]
    public void HugeintProbe()
    {
        Directory.CreateDirectory(Out);
        var sb = new StringBuilder();
        using var c = new DuckDBConnection("Data Source=:memory:");
        c.Open();
        foreach (var (label, sql) in new[]
        {
            ("sum(bigint)", "SELECT sum(x) FROM (VALUES (1::BIGINT),(2::BIGINT)) t(x)"),
            ("sum(int)", "SELECT sum(x) FROM (VALUES (1::INTEGER),(2::INTEGER)) t(x)"),
            ("huge value", "SELECT 170141183460469231731687303715884105727::HUGEINT"),
            ("sum(bigint) big", "SELECT sum(x) FROM (VALUES (9223372036854775807::BIGINT),(9223372036854775807::BIGINT)) t(x)"),
            ("double frac", "SELECT 5.0/2"),
            ("count", "SELECT count(*)"),
        })
        {
            sb.AppendLine("== " + label);
            using (var cmd = c.CreateCommand()) { cmd.CommandText = sql; sb.AppendLine("ExecuteScalar: " + Try(() => cmd.ExecuteScalar())); }
            using var cmd2 = c.CreateCommand();
            cmd2.CommandText = sql;
            using var r = cmd2.ExecuteReader();
            r.Read();
            sb.AppendLine("FieldType: " + r.GetFieldType(0).Name + " DataTypeName: " + r.GetDataTypeName(0));
            sb.AppendLine("GetValue: " + Try(() => r.GetValue(0)));
            sb.AppendLine("GetInt64: " + Try(() => r.GetInt64(0)));
            sb.AppendLine("GetInt32: " + Try(() => r.GetInt32(0)));
            sb.AppendLine("GetDouble: " + Try(() => r.GetDouble(0)));
            sb.AppendLine("GetDecimal: " + Try(() => r.GetDecimal(0)));
            sb.AppendLine("GetFloat: " + Try(() => r.GetFloat(0)));
            sb.AppendLine("GetFieldValue<long>: " + Try(() => r.GetFieldValue<long>(0)));
            sb.AppendLine("GetFieldValue<double>: " + Try(() => r.GetFieldValue<double>(0)));
            sb.AppendLine("GetFieldValue<int>: " + Try(() => r.GetFieldValue<int>(0)));
            sb.AppendLine("GetFieldValue<BigInteger>: " + Try(() => r.GetFieldValue<BigInteger>(0)));
            sb.AppendLine("GetFieldValue<Int128>: " + Try(() => r.GetFieldValue<Int128>(0)));
            sb.AppendLine("Convert.ToInt64(GetValue): " + Try(() => Convert.ToInt64(r.GetValue(0))));
            sb.AppendLine("Convert.ToDouble(GetValue): " + Try(() => Convert.ToDouble(r.GetValue(0))));
            sb.AppendLine("(long)GetValue: " + Try(() => (long)r.GetValue(0)));
            sb.AppendLine("(double)GetValue: " + Try(() => (double)r.GetValue(0)));
            sb.AppendLine("(decimal)GetValue: " + Try(() => (decimal)r.GetValue(0)));
        }
        File.WriteAllText(Out + "/probe.txt", sb.ToString());
    }

    [Fact]
    public async Task WriteArchiveLikeParquet()
    {
        Directory.CreateDirectory(Out);
        var dir = Path.Combine(Path.GetTempPath(), "p6523_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(dir);
        var log = new StringBuilder();
        using (var init = new DuckDbInitializer(Path.Combine(dir, "m.duckdb")))
        {
            await init.InitializeAsync();
            using var c = new DuckDBConnection(init.ConnectionString);
            c.Open();
            var tables = new List<string>();
            using (var q = c.CreateCommand())
            {
                q.CommandText = "SELECT table_name FROM information_schema.tables WHERE table_schema='main' AND table_type='BASE TABLE' ORDER BY 1";
                using var r = q.ExecuteReader();
                while (r.Read()) tables.Add(r.GetString(0));
            }
            var written = 0;
            foreach (var t in tables)
            {
                var cols = new List<(string n, string ty)>();
                using (var q = c.CreateCommand())
                {
                    q.CommandText = $"SELECT column_name, data_type FROM information_schema.columns WHERE table_name='{t}' ORDER BY ordinal_position";
                    using var r = q.ExecuteReader();
                    while (r.Read()) cols.Add((r.GetString(0), r.GetString(1)));
                }
                var names = string.Join(",", cols.Select(x => $"\"{x.n}\""));
                var vals = string.Join(",", cols.Select((x, idx) => Lit(x.ty, idx)));
                try
                {
                    using var ins = c.CreateCommand();
                    ins.CommandText = $"INSERT INTO \"{t}\" ({names}) SELECT {vals} FROM range(1, 3000) r(i)";
                    ins.ExecuteNonQuery();
                    foreach (var (suffix, opts) in new[]
                    {
                        ("plain", ParquetCompaction.ArchiveCopyOptions),
                        ("sorted", ParquetCompaction.BuildArchiveCopyOptions(2048, 24L * 1024 * 1024, stampSortedCut: true)),
                    })
                    {
                        using var cp = c.CreateCommand();
                        cp.CommandText = $"COPY (SELECT * FROM \"{t}\" ORDER BY 1) TO '{Out}/{t}.{suffix}.parquet' ({opts})";
                        cp.ExecuteNonQuery();
                    }
                    // the compaction shape: merge two files of one table into a third
                    using (var cm = c.CreateCommand())
                    {
                        cm.CommandText = $"COPY (SELECT * FROM read_parquet(['{Out}/{t}.plain.parquet','{Out}/{t}.sorted.parquet'])) TO '{Out}/{t}.merged.parquet' ({ParquetCompaction.ArchiveCopyOptions})";
                        cm.ExecuteNonQuery();
                    }
                    written++;
                }
                catch (Exception ex) { log.AppendLine($"skip {t}: {ex.Message.Split('\n')[0]}"); }
            }
            log.AppendLine($"tables {tables.Count} written {written}");
            using (var v = c.CreateCommand())
            {
                v.CommandText = $"SELECT DISTINCT format_version, created_by FROM parquet_file_metadata('{Out}/*.parquet')";
                using var r = v.ExecuteReader();
                while (r.Read()) log.AppendLine("parquet footer: format_version=" + r.GetValue(0) + " created_by=" + r.GetValue(1));
            }
            using (var v = c.CreateCommand())
            {
                v.CommandText = $"SELECT DISTINCT encodings, compression FROM parquet_metadata('{Out}/*.parquet')";
                using var r = v.ExecuteReader();
                while (r.Read()) log.AppendLine("encodings=" + r.GetValue(0) + " compression=" + r.GetValue(1));
            }
        }
        File.WriteAllText(Out + "/write.txt", log.ToString());
    }

    private static string Lit(string type, int idx)
    {
        var t = type.ToUpperInvariant();
        var n = $"CASE WHEN i % 7 = {idx % 7} AND {idx % 3} = 0 THEN NULL ELSE ";
        string body;
        if (t.Contains("TIMESTAMP")) body = $"CAST(TIMESTAMP '2026-01-02 03:04:05' + to_minutes(i::INTEGER) AS {type})";
        else if (t == "DATE") body = "DATE '2026-01-02' + CAST(i % 30 AS INTEGER)";
        else if (t.StartsWith("TIME")) body = $"CAST('03:04:05' AS {type})";
        else if (t == "BOOLEAN") body = "(i % 2 = 0)";
        else if (t == "VARCHAR" || t == "TEXT" || t == "JSON") body = t == "JSON" ? "CAST('{\"a\":' || i || '}' AS JSON)" : "'text number ' || (i % 50) || repeat('x', i % 40)";
        else if (t == "BLOB") body = "CAST('blob' || i AS BLOB)";
        else if (t == "UUID") body = "uuid()";
        else body = $"CAST(i AS {type})";
        return n + body + " END";
    }
}
