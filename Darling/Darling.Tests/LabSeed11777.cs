using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Xunit;

namespace Darling.Tests;

/* LAB ONLY (#11777), removed before the ship commit. Seeds once on the persistent lab cluster and keeps the database. */
[Collection("darling-config-env")]
public sealed class LabSeed11777
{
    [Fact]
    public async Task Seed()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_LAB_SEED") == "1", "lab only");
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG")!;
        var scale = double.Parse(Environment.GetEnvironmentVariable("PM_FIRSTCALL_SCALE") ?? "0.12", System.Globalization.CultureInfo.InvariantCulture);
        var state = new DarlingSpeedBudgetState();
        var sw = Stopwatch.StartNew();
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(admin, DateTime.UtcNow, scale, state, TestContext.Current.CancellationToken);
        Console.WriteLine($"KEEP: seeded {seeded.DatabaseName} in {sw.Elapsed.TotalSeconds:0} s");
        File.WriteAllText(@"C:\GitHub\worktrees\rigs\lab11777\seed.json", JsonSerializer.Serialize(new
        {
            seeded.ConnectionString, seeded.DatabaseName, seeded.StartUtc, seeded.EndUtc,
            Servers = seeded.Servers.Select(s => new { s.ServerId, s.ServerName, Kind = s.Kind.ToString(), s.Scale }).ToList(),
        }));
    }
}
