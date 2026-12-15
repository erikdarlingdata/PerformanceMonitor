using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Darling.Tests;

/* TEMPORARY stand-ins so part C compiles and smoke-runs before parts A and B land. Removed before the merge. */
internal static class DarlingSpeedBudgetStore
{
    private static readonly ConcurrentDictionary<string, ScratchPostgres> Held = new();

    internal static async Task<DarlingSeeded> SeedAsync(string adminConnectionString, DateTime endUtc, double scale, IDarlingSeedPhases? phases, CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(adminConnectionString, ct, scheduler: true);
        Held[scratch.DatabaseName] = scratch;
        DarlingSeededServer[] servers =
        [
            new(1, "seeded-busy", DarlingSeededServerKind.Busy, 1.0), new(2, "seeded-blocking", DarlingSeededServerKind.Blocking, 0.25),
            new(3, "seeded-pg", DarlingSeededServerKind.PostgreSql, 1.0),
        ];
        return new DarlingSeeded(scratch.ConnectionString, scratch.DatabaseName, endUtc.AddDays(-7), endUtc, servers, new Dictionary<string, long>(), new Dictionary<string, TimeSpan>());
    }

    internal static async Task DropAsync(DarlingSeeded seeded, CancellationToken ct)
    {
        if (Held.TryRemove(seeded.DatabaseName, out var scratch)) await scratch.DisposeAsync();
    }
}

internal sealed class DarlingSpeedBudgetState : IDarlingSeedPhases
{
    public Task BeforeInsertsAsync(string connectionString, DateTime startUtc, DateTime endUtc, CancellationToken ct) => Task.CompletedTask;
    public Task AfterDayAsync(string connectionString, DateTime dayStartUtc, DateTime dayEndUtc, CancellationToken ct) => Task.CompletedTask;
    public Task FinishAsync(string connectionString, DateTime endUtc, CancellationToken ct) => Task.CompletedTask;
}
