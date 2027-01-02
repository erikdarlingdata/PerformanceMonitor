using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Each alert dismiss, and the dismissal purge, takes the store write lock, so it cannot run beside another reader or writer.
/// </summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public class DismissReliabilityTests : IDisposable
{
    private readonly string _tempDir;
    private readonly string _dbPath;

    public DismissReliabilityTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
    }

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    /// <summary>
    /// A read lock on another thread keeps every alert write out. A write that opens under a read lock runs beside it, so no
    /// timeout is thrown and the case fails.
    /// </summary>
    [Theory]
    [InlineData(nameof(LocalDataService.DismissAlertsAsync))]
    [InlineData(nameof(LocalDataService.DismissAllVisibleAlertsWindowAsync))]
    [InlineData(nameof(LocalDataService.PurgeOldDismissedArchiveAlertsAsync))]
    public async Task AlertWrite_WhileAReadLockIsHeld_TimesOutOnTheWriteLock(string method)
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var budget = TimeSpan.FromMilliseconds(100);
        var service = new LocalDataService(initializer, budget, budget);
        var alert = new AlertHistoryRow { AlertTime = DateTime.UtcNow, ServerId = 1, ServerName = "example-sql-01", MetricName = "CPU" };

        Func<Task<int>> write = method switch
        {
            nameof(LocalDataService.DismissAlertsAsync) => () => service.DismissAlertsAsync([alert]),
            nameof(LocalDataService.DismissAllVisibleAlertsWindowAsync) => () => service.DismissAllVisibleAlertsWindowAsync(DateTime.UtcNow.AddDays(-1), null),
            nameof(LocalDataService.PurgeOldDismissedArchiveAlertsAsync) => () => service.PurgeOldDismissedArchiveAlertsAsync(),
            _ => throw new ArgumentOutOfRangeException(nameof(method), method, "No such alert write."),
        };

        /* The lock belongs to the thread that takes it, so one thread takes, holds and releases it. */
        using var held = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var reader = new Thread(() =>
        {
            using var readLock = initializer.AcquireReadLock();
            held.Set();
            release.Wait();
        }) { IsBackground = true };
        reader.Start();
        try
        {
            held.Wait(TestContext.Current.CancellationToken);
            await Assert.ThrowsAnyAsync<TimeoutException>(write);
        }
        finally
        {
            release.Set();
            reader.Join();
        }

        /* With the reader gone the same call succeeds, so the timeout came from the lock. */
        await write();
    }
}
