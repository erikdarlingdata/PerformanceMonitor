using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using DuckDB.NET.Data;
using PerformanceMonitor.Exporter;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/* SCRATCH for #6523 (rollback proof), removed before the PR is ready. */
public class Scratch6523RollbackTests
{
    private const string Out = "C:/runner/labout/store6523";

    [Fact]
    public void WriteExporterStatesAndControl()
    {
        var log = new StringBuilder();
        foreach (var kind in new[] { "state", "change" })
        {
            var dir = Out + "/exporter_" + kind;
            Directory.CreateDirectory(dir);
            var file = kind == "state" ? "exported_keys.duckdb" : "change_state.duckdb";
            var path = dir + "/" + file;
            if (File.Exists(path)) File.Delete(path);
            if (kind == "state")
            {
                using var s = StateStore.Open(dir);
                s.RecordPgTextKeys("src", new[] { ((string?)"srv", 11L), ((string?)"srv", 12L) });
                s.RecordDailySnapshot("src", "tbl", new DateTime(2026, 1, 2, 0, 0, 0, DateTimeKind.Utc));
            }
            else
            {
                using var s = ChangeStateStore.Open(dir);
            }

            // Fill the remaining tables through the same 1.5 setting, with generic rows.
            using var c = new DuckDBConnection("Data Source=" + path + ";storage_compatibility_version=v1.5.0");
            c.Open();
            var tables = new List<string>();
            using (var q = c.CreateCommand())
            {
                q.CommandText = "SELECT table_name FROM information_schema.tables WHERE table_schema='main' AND table_type='BASE TABLE' ORDER BY 1";
                using var r = q.ExecuteReader();
                while (r.Read()) tables.Add(r.GetString(0));
            }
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
                    ins.CommandText = $"INSERT INTO \"{t}\" ({names}) SELECT {vals} FROM range(1, 301) r(i)";
                    ins.ExecuteNonQuery();
                }
                catch (Exception ex) { log.AppendLine($"skip {t}: {ex.Message.Split('\n')[0]}"); }
            }
            log.AppendLine($"{kind}: {tables.Count} tables");
        }

        var control = Out + "/exporter_control_default.duckdb";
        if (File.Exists(control)) File.Delete(control);
        using (var c = new DuckDBConnection("Data Source=" + control))
        {
            c.Open();
            using var cmd = c.CreateCommand();
            cmd.CommandText = "CREATE TABLE plan_keys (source_store VARCHAR, server_name VARCHAR, query_plan_hash VARCHAR); INSERT INTO plan_keys SELECT 'a','b','c' FROM range(100);";
            cmd.ExecuteNonQuery();
        }
        File.WriteAllText(Out + "/exporter_write.txt", log.ToString());
    }

    private static string Lit(string type)
    {
        var t = type.ToUpperInvariant();
        string body;
        if (t.Contains("TIMESTAMP")) body = $"CAST(TIMESTAMP '2026-01-02 03:04:05' + to_minutes(i::INTEGER) AS {type})";
        else if (t == "VARCHAR") body = "'text number ' || i";
        else body = $"CAST(i AS {type})";
        return body;
    }
}
