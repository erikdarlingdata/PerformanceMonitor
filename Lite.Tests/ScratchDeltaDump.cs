using System;
using System.IO;
using System.Linq;
using System.Collections.Generic;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

public sealed class ScratchDeltaDump
{
    [Fact]
    public async Task Dump()
    {
        var root = Path.Combine(Path.GetTempPath(), "LiteTests_dump" + Guid.NewGuid().ToString("N")[..6]);
        var seeded = await LiteSpeedBudgetStore.SeedAsync(root, DateTime.UtcNow, 0.02, TestContext.Current.CancellationToken);
        using var duckDb = new DuckDbInitializer(seeded.StorePath);
        await duckDb.InitializeAsync();
        using var readLock = duckDb.AcquireReadLock();
        using var connection = duckDb.CreateConnection();
        connection.Open();
        var lines = new List<string>();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT table_name, string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_schema='main' AND table_name IN (SELECT table_name FROM information_schema.columns WHERE column_name LIKE '%delta%' AND table_schema='main') AND data_type NOT LIKE 'VARCHAR%' AND data_type NOT LIKE 'TIMESTAMP%' GROUP BY table_name ORDER BY 1";
        using var r = cmd.ExecuteReader();
        while (r.Read()) lines.Add(r.GetString(0) + ": " + r.GetString(1));
        File.WriteAllLines(Environment.GetEnvironmentVariable("DUMP_OUT")!, lines);
    }
}
