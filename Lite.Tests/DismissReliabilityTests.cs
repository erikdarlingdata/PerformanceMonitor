using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Tests.Helpers;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Tests that dismiss operations use batched UPDATEs within transactions
/// and that the write lock prevents race conditions.
/// </summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public class DismissReliabilityTests : IDisposable
{
    private readonly string _tempDir;
    private readonly string _dbPath;
    private readonly TestAlertDataHelper _helper;

    public DismissReliabilityTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
        _helper = new TestAlertDataHelper(_dbPath);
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

    [Fact]
    public async Task WriteLock_BlocksReadersDuringDismiss()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();

        // Acquire write lock on this thread
        using var writeLock = initializer.AcquireWriteLock();

        // A second write lock with timeout from a different thread should throw TimeoutException
        Exception? caughtException = null;
        var thread = new System.Threading.Thread(() =>
        {
            try
            {
                using var secondLock = initializer.AcquireWriteLock(timeout: TimeSpan.FromMilliseconds(50));
            }
            catch (Exception ex)
            {
                caughtException = ex;
            }
        });
        thread.Start();
        thread.Join(2000);

        Assert.NotNull(caughtException);
        Assert.IsAssignableFrom<TimeoutException>(caughtException);
        Assert.Contains("could not acquire", caughtException.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task WriteLock_Timeout_ThrowsTimeoutException()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();

        // Simulate archival holding the write lock on a background thread
        using var archivalLock = initializer.AcquireWriteLock();

        // A concurrent dismiss attempt with timeout should throw TimeoutException
        var lockAcquired = false;
        var thread = new System.Threading.Thread(() =>
        {
            try
            {
                using var dismissLock = initializer.AcquireWriteLock(timeout: TimeSpan.FromMilliseconds(100));
                lockAcquired = true;
            }
            catch (TimeoutException)
            {
                lockAcquired = false;
            }
        });
        thread.Start();
        thread.Join(2000);

        Assert.False(lockAcquired, "Dismiss should not acquire write lock while archival holds it");
    }
}
