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

        var result = "";
        using var w = db.CreateConnection();
        w.Open();
        using (var b = w.CreateCommand()) { b.CommandText = "BEGIN TRANSACTION"; b.ExecuteNonQuery(); }
        using (var d = w.CreateCommand()) { d.CommandText = "DELETE FROM overlap_probe WHERE id < 5"; d.ExecuteNonQuery(); }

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
        var done = await Task.WhenAny(t, Task.Delay(15000));
        result = ReferenceEquals(done, t) ? await t : "BLOCKED 15s";
        using (var r = w.CreateCommand()) { r.CommandText = "ROLLBACK"; r.ExecuteNonQuery(); }
        if (!ReferenceEquals(done, t)) { result += " then " + await Task.WhenAny(t, Task.Delay(5000)).ContinueWith(_ => t.IsCompleted ? t.Result : "still blocked"); }
        Assert.Fail("PROBE: " + result);
    }
}
