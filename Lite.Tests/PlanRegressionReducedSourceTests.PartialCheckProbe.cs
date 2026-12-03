using System.IO;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10263: the step a call makes before its first hold probes the call's derived files for partials first and opens a connection only when
/// one has a partial. The counts are the step's own tallies: no timing.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>The step before a call's first hold over the store, for <paramref name="serverId"/>, and what it counted.</summary>
    private static async Task<QueryStoreReducedSource.ReadTally> PrepareTheCheckAsync(DuckDbInitializer store, int serverId)
    {
        var token = TestContext.Current.CancellationToken;
        var windows = BothWindows();
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", windows[0].Start, token);
        var tally = QueryStoreReducedSource.TallyForTests();
        await QueryStoreReducedSource.PrepareVerdictsAsync(new QueryStoreReducedSource.ClaimStamp(), store, plan, serverId, windows, token);
        return tally;
    }

    /// <summary>No derived file has a partial: the step has no check to make, so it opens no connection and runs no check.</summary>
    [Fact]
    public async Task TheStepBeforeTheFirstHold_OpensNoConnection_WhenNoDerivedFileHasAPartial()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        File.Delete(ThePartialOf(store));
        QueryStoreReducedSource.ForgetKeptVerdictsForTests(store);

        var tally = await PrepareTheCheckAsync(store, ServerId);

        Assert.Equal(0, tally.CheckConnections);
        Assert.Equal(0, tally.PartialsOnlyChecks);
    }

    /// <summary>A derived file has a partial: the step opens one connection and makes the check.</summary>
    [Fact]
    public async Task TheStepBeforeTheFirstHold_OpensOneConnection_WhenADerivedFileHasAPartial()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        QueryStoreReducedSource.ForgetKeptVerdictsForTests(store);

        var tally = await PrepareTheCheckAsync(store, ServerId);

        Assert.Equal(1, tally.CheckConnections);
        Assert.Equal(1, tally.PartialsOnlyChecks);
    }

    /// <summary>
    /// A second call over the same partials, whose bounds and verdicts the first call kept, reads nothing in its check, so it opens no
    /// connection and pays for no DuckDB instance. The connection the first call opens takes the memory and thread limits of the derived
    /// file builds.
    /// </summary>
    [Fact]
    public async Task TheStepBeforeTheFirstHold_OpensNoConnection_WhenTheBoundsAndTheVerdictsAreKept()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        QueryStoreReducedSource.ForgetKeptVerdictsForTests(store);

        var first = await PrepareTheCheckAsync(store, ServerId);
        var second = await PrepareTheCheckAsync(store, ServerId);

        Assert.Equal(1, first.CheckConnections);
        Assert.Equal(first.CheckConnections, first.CheckConnectionsLimited);
        Assert.Equal(0, second.CheckConnections);
        Assert.Equal(0, second.PartialsOnlyChecks);
        Assert.Equal(1, second.KeptVerdictReuses);
    }
}
