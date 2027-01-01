using System;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>The standing read of Lite's alert history while a writer such as the archive holds the store's lock. It has its own file
/// because <c>WriteLockBudgetTests</c> counts the longest duration in a file that takes the write lock as a hold.</summary>
public sealed class StandingReadUnderWriteLockTests : IClassFixture<SharedDuckDbFixture>
{
    private readonly DuckDbInitializer _duckDb;

    public StandingReadUnderWriteLockTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    /// <summary>Lite's window asks for the standing rows, so the call must not wait for the writer.</summary>
    [Fact]
    public async Task GetStanding_ReturnsAtOnce_WhileAWriterHoldsTheLock()
    {
        var firedAt = new DateTime(2026, 10, 13, 12, 0, 0, DateTimeKind.Utc);
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var insert = connection.CreateCommand();
            insert.CommandText = @"
INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, muted)
VALUES (TIMESTAMP '2026-10-13 12:00:00', 7, 'Srv', 'High CPU', 0, 0, true, 'email', false)";
            await insert.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        var store = new DuckDbAlertHistoryStore(_duckDb);
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        var writer = Task.Factory.StartNew(
            () =>
            {
                using var writeLock = _duckDb.AcquireWriteLock();
                held.SetResult();

                /* Bounded, so a call that does wait for the lock fails the test instead of hanging it. */
                release.Wait(TimeSpan.FromSeconds(5));
            },
            CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        await Task.WhenAny(held.Task, writer);

        var read = store.GetStandingAsync("7", "High CPU", new[] { "CPU Resolved" }, null, null);
        var finishedUnderTheLock = read.IsCompleted;
        release.Set();
        await writer;

        Assert.False(finishedUnderTheLock);
        Assert.Equal(firedAt, Assert.Single((await read).Fires).FireAtUtc);
    }
}
