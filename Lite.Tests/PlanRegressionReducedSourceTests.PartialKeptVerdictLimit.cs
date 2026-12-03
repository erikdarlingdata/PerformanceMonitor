using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10263: a store keeps at most <see cref="QueryStoreReducedSource.MaxKeptVerdictSets"/> sets of kept verdicts and drops the one kept
/// first for the next, so the sets of the other servers stay. The counts are the checks' own tallies: no timing.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// A store holds one set of verdicts for each server over the same partials. One more than its limit drops the set kept first and
    /// keeps every other: a call for any of those runs no check, and a call for the dropped one runs it again.
    /// </summary>
    [Fact]
    public async Task AStoreAtItsLimitOfKeptVerdictSets_DropsTheSetKeptFirst_AndKeepsTheOthers()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        QueryStoreReducedSource.ForgetKeptVerdictsForTests(store);
        var servers = Enumerable.Range(ServerId + 100, QueryStoreReducedSource.MaxKeptVerdictSets + 1).ToList();

        foreach (var server in servers)
        {
            var made = await PrepareTheCheckAsync(store, server);
            Assert.Equal(1, made.PartialsOnlyChecks);
        }

        foreach (var server in servers.Skip(1))
        {
            var kept = await PrepareTheCheckAsync(store, server);
            Assert.Equal(0, kept.PartialsOnlyChecks);
            Assert.Equal(1, kept.KeptVerdictReuses);
        }

        var dropped = await PrepareTheCheckAsync(store, servers[0]);
        Assert.Equal(1, dropped.PartialsOnlyChecks);
    }

    /// <summary>
    /// The set a call took is the one used last: a store at its limit that is asked for its first set again, then for one more, drops the
    /// set used least recently (the second) and keeps the first.
    /// </summary>
    [Fact]
    public async Task AStoreAtItsLimitOfKeptVerdictSets_DropsTheSetUsedLeastRecently()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        QueryStoreReducedSource.ForgetKeptVerdictsForTests(store);
        var servers = Enumerable.Range(ServerId + 100, QueryStoreReducedSource.MaxKeptVerdictSets + 1).ToList();

        foreach (var server in servers.Take(QueryStoreReducedSource.MaxKeptVerdictSets))
        {
            var made = await PrepareTheCheckAsync(store, server);
            Assert.Equal(1, made.PartialsOnlyChecks);
        }

        var touched = await PrepareTheCheckAsync(store, servers[0]);
        Assert.Equal(1, touched.KeptVerdictReuses);

        var added = await PrepareTheCheckAsync(store, servers[^1]);
        Assert.Equal(1, added.PartialsOnlyChecks);

        var first = await PrepareTheCheckAsync(store, servers[0]);
        Assert.Equal(0, first.PartialsOnlyChecks);
        Assert.Equal(1, first.KeptVerdictReuses);
        var second = await PrepareTheCheckAsync(store, servers[1]);
        Assert.Equal(1, second.PartialsOnlyChecks);
    }
}
