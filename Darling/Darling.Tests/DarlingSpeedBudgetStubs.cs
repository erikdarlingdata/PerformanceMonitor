using System;
using System.Threading;
using System.Threading.Tasks;

namespace Darling.Tests;

/* TEMPORARY stand-ins so part C compiles before parts A and B land. Removed before the merge. */
internal static class DarlingSpeedBudgetStore
{
    internal static Task<DarlingSeeded> SeedAsync(string adminConnectionString, DateTime endUtc, double scale, IDarlingSeedPhases? phases, CancellationToken ct) =>
        throw new NotImplementedException();

    internal static Task DropAsync(DarlingSeeded seeded, CancellationToken ct) => throw new NotImplementedException();
}

internal sealed class DarlingSpeedBudgetState : IDarlingSeedPhases
{
    public Task BeforeInsertsAsync(string connectionString, DateTime startUtc, DateTime endUtc, CancellationToken ct) => Task.CompletedTask;
    public Task AfterDayAsync(string connectionString, DateTime dayStartUtc, DateTime dayEndUtc, CancellationToken ct) => Task.CompletedTask;
    public Task FinishAsync(string connectionString, DateTime endUtc, CancellationToken ct) => Task.CompletedTask;
}
