using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: throwaway timing run. */
public sealed class ZzSeedTimingTests
{
    [Fact]
    public async Task Time()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "no pg");
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(cs!, DateTime.UtcNow, 0.1, null, CancellationToken.None);
        try
        {
            var total = seeded.RowsByTable.Values.Sum();
            Console.WriteLine($"TIMING total rows {total} tables {seeded.RowsByTable.Count} inserts {seeded.Timings["inserts"].TotalSeconds:F1}s");
            foreach (var t in seeded.RowsByTable.OrderByDescending(x => x.Value).Take(8)) Console.WriteLine($"TIMING {t.Key} {t.Value}");
        }
        finally
        {
            await DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None);
        }
    }
}
