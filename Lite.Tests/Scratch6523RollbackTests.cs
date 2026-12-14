using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/* SCRATCH for #6523 (rollback proof), removed before the PR is ready. */
public sealed class Scratch6523RollbackTests
{
    private const string Out = "C:/runner/labout/store6523";

    [Fact]
    public async Task WriteLiteStoreAndControl()
    {
        var dir = Out + "/lite";
        Directory.CreateDirectory(dir);
        var log = new StringBuilder();
        var path = dir + "/monitor.duckdb";
        if (File.Exists(path)) File.Delete(path);
        using (var init = new DuckDbInitializer(path))
        {
            await init.InitializeAsync();
            using var c = new DuckDBConnection(init.ConnectionString);
            c.Open();
            log.AppendLine("connection string: " + init.ConnectionString);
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
                var vals = string.Join(",", cols.Select(x => Lit(x.ty)));
                try
                {
                    using var ins = c.CreateCommand();
                    ins.CommandText = $"INSERT INTO \"{t}\" ({names}) SELECT {vals} FROM range(1, 501) r(i)";
                    ins.ExecuteNonQuery();
                    written++;
                }
                catch (Exception ex) { log.AppendLine($"skip {t}: {ex.Message.Split('\n')[0]}"); }
            }
            log.AppendLine($"tables {tables.Count} seeded {written}");
        }

        // The control: the same kind of file created with the engine's default settings, no storage_compatibility_version.
        var control = Out + "/lite_control_default.duckdb";
        if (File.Exists(control)) File.Delete(control);
        using (var c = new DuckDBConnection("Data Source=" + control))
        {
            c.Open();
            using var cmd = c.CreateCommand();
            cmd.CommandText = "CREATE TABLE t(a BIGINT); INSERT INTO t SELECT * FROM range(100);";
            cmd.ExecuteNonQuery();
        }
        File.WriteAllText(Out + "/lite_write.txt", log.ToString());
    }

    private static string Lit(string type)
    {
        var t = type.ToUpperInvariant();
        string body;
        if (t.Contains("TIMESTAMP")) body = $"CAST(TIMESTAMP '2026-01-02 03:04:05' + to_minutes(i::INTEGER) AS {type})";
        else if (t == "DATE") body = "DATE '2026-01-02' + CAST(i % 30 AS INTEGER)";
        else if (t.StartsWith("TIME")) body = $"CAST('03:04:05' AS {type})";
        else if (t == "BOOLEAN") body = "(i % 2 = 0)";
        else if (t == "VARCHAR" || t == "TEXT" || t == "JSON") body = t == "JSON" ? "CAST('{\"a\":' || i || '}' AS JSON)" : "'text number ' || (i % 50) || repeat('x', i % 40)";
        else if (t == "BLOB") body = "CAST('blob' || i AS BLOB)";
        else if (t == "UUID") body = "uuid()";
        else body = $"CAST(i AS {type})";
        return "CASE WHEN FALSE THEN NULL ELSE " + body + " END";
    }
}
