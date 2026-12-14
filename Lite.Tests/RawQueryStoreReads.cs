using PerformanceMonitorLite.Database;

namespace Lite.Tests;

/// <summary>
/// #9994 part 2: a test that writes <c>query_store_stats</c> rows straight into the table (not through the collector's publish, which
/// is what keeps the newest-row tables) marks the store not ready, so the cost read takes the hot rows raw, as it did before the
/// reduced source. The reduced read has its own tests (<c>PlanRegressionReducedSourceTests</c>), which publish through the collector.
/// </summary>
internal static class RawQueryStoreReads
{
    internal static void Mark(DuckDbInitializer store)
    {
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        connection.Open();
        QueryStoreIntervalNewest.MarkNotReady(connection);
    }
}
