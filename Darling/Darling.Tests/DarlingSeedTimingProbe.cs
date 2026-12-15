using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: seeds and drops its own database. Temporary probe, removed before the PR is final. */
public sealed class DarlingSeedTimingProbe
{
    [Fact]
    public async Task Probe()
    {
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        var scaleText = Environment.GetEnvironmentVariable("PM_SEED_SCALE");
        Assert.SkipWhen(string.IsNullOrEmpty(admin) || string.IsNullOrEmpty(scaleText), "probe");
        var scale = double.Parse(scaleText!, System.Globalization.CultureInfo.InvariantCulture);
        var state = new DarlingSpeedBudgetState();
        var watch = System.Diagnostics.Stopwatch.StartNew();
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(admin!, DateTime.UtcNow, scale, state, CancellationToken.None);
        var total = watch.Elapsed;
        long size;
        await using (var c = new NpgsqlConnection(seeded.ConnectionString))
        {
            await c.OpenAsync();
            await using var cmd = new NpgsqlCommand("SELECT pg_database_size(current_database())", c);
            size = (long)(await cmd.ExecuteScalarAsync())!;
        }

        var lines = seeded.Timings.OrderBy(t => t.Key, StringComparer.Ordinal).Select(t => $"{t.Key} {t.Value.TotalSeconds:F1}s")
            .Append($"total {total.TotalSeconds:F1}s").Append($"pg_database_size {size / 1048576.0:F0} MB")
            .Append($"rows {seeded.RowsByTable.Values.Sum():N0}").Append("builders " + string.Join(",", state.BuilderTicks.Select(b => b.Key + "=" + b.Value)));
        File.WriteAllLines("seed-timing-" + scaleText + ".txt", lines);
        await LiveStoreCleanup.RunOwnedAsync(bodySucceeded: true, () => DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None));
    }
}
