using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #11774 lab, removed before the PR: seeds the budget store, times the forced-plan read, then holds the store open for psql until a stop file appears. */
[Collection("darling-config-env")]
public class ForcedPlansLab11774
{
    [Fact]
    public async Task Lab()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_LAB_11774") == "1", "lab");
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG")!;
        var ct = TestContext.Current.CancellationToken;
        var scale = double.Parse(Environment.GetEnvironmentVariable("PM_FIRSTCALL_SCALE") ?? "0.12", CultureInfo.InvariantCulture);
        var end = DateTime.UtcNow;
        var state = new DarlingSpeedBudgetState();
        var watch = Stopwatch.StartNew();
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(admin, end, scale, state, ct);
        Console.WriteLine($"KEEP: seeded {seeded.DatabaseName} in {watch.Elapsed.TotalSeconds:0} s");

        var dir = "C:/runner/labout/lab11774";
        Directory.CreateDirectory(dir);
        File.Delete(dir + "/stop");
        var b = new NpgsqlConnectionStringBuilder(seeded.ConnectionString);
        File.WriteAllText(dir + "/conn.txt", $"{b.Host} {b.Port} {b.Username} {b.Password} {b.Database} {end:O}\n");
        Console.WriteLine("KEEP: conn written");

        var server = seeded.Servers.First(x => x.Kind == DarlingSeededServerKind.Busy);
        await using var ds = NpgsqlDataSource.Create(seeded.ConnectionString);
        for (var i = 0; i < 3; i++)
        {
            var w = Stopwatch.StartNew();
            var read = await DarlingForcedPlanStateReader.ReadAsync(ds, server.ServerId, DatabaseFilter.One(null), null, end.AddHours(-168), end, null, 120, null, ct);
            Console.WriteLine($"KEEP: ReadAsync {i} {w.ElapsedMilliseconds} ms plans={read.Plans.Count}");
        }

        var limit = DateTime.UtcNow.AddMinutes(double.Parse(Environment.GetEnvironmentVariable("PM_LAB_HOLD_MIN") ?? "25", CultureInfo.InvariantCulture));
        while (DateTime.UtcNow < limit && !File.Exists(dir + "/stop")) await Task.Delay(3000, ct);
        Console.WriteLine("KEEP: lab done");
    }
}
