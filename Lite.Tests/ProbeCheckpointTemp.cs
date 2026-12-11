using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

public sealed class ProbeCheckpointTemp
{
    [Fact]
    public async Task Probe()
    {
        var dir = Directory.CreateTempSubdirectory("probe-").FullName;
        var db = new DuckDbInitializer(Path.Combine(dir, "pm.duckdb"));
        await db.InitializeFromTemplateAsync();
        using (var c = db.CreateConnection())
        {
            c.Open();
            using var cmd = c.CreateCommand();
            cmd.CommandText = "CREATE TABLE overlap_probe (id INTEGER); INSERT INTO overlap_probe SELECT range FROM range(10)";
            cmd.ExecuteNonQuery();
        }

        var report = "";
        foreach (var stmt in new[] { "DELETE FROM overlap_probe WHERE id < 5", "UPDATE overlap_probe SET id = id + 100 WHERE id = 7", "CREATE TABLE probe_ddl (x INTEGER)", "CREATE TABLE IF NOT EXISTS overlap_probe (id INTEGER)", "INSERT INTO overlap_probe VALUES (99)", "DROP TABLE IF EXISTS nothere" })
        {
            using var w = db.CreateConnection();
            w.Open();
            using (var b = w.CreateCommand()) { b.CommandText = "BEGIN TRANSACTION"; b.ExecuteNonQuery(); }
            using (var d = w.CreateCommand()) { d.CommandText = stmt; d.ExecuteNonQuery(); }
            var t = Task.Run(() =>
            {
                try
                {
                    using var c = db.CreateConnection();
                    c.Open();
                    using var cmd = c.CreateCommand();
                    cmd.CommandText = "CHECKPOINT";
                    cmd.ExecuteNonQuery();
                    return "OK";
                }
                catch (Exception ex) { return ex.GetType().FullName + " :: " + ex.Message; }
            });
            var done = await Task.WhenAny(t, Task.Delay(8000));
            var result = ReferenceEquals(done, t) ? await t : "BLOCKED 8s";
            using (var r = w.CreateCommand()) { r.CommandText = "ROLLBACK"; r.ExecuteNonQuery(); }
            report += " || [" + stmt + "] => " + result;
            if (!ReferenceEquals(done, t)) { await Task.WhenAny(t, Task.Delay(5000)); }
        }
        var result = report;
        Assert.Fail("PROBE: " + result);
    }
}
