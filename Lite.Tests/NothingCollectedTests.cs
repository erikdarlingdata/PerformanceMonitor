using System;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12900: a server nothing was collected from gives no all-clear.</summary>
public sealed class NothingCollectedTests
{
    [Fact]
    public async Task HasCollected_IsFalseUntilOneRunSucceeded_AndASkippedLatestRunGivesItsNote()
    {
        var folder = Path.Combine(Path.GetTempPath(), "pmlite-nothing-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(folder);
        try
        {
            using var duckDb = new DuckDbInitializer(Path.Combine(folder, "test.duckdb"));
            await duckDb.InitializeAsync();
            var data = new LocalDataService(duckDb);
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);

            async Task Log(int id, string status)
            {
                using var command = connection.CreateCommand();
                command.CommandText = $"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status) VALUES ({id}, 7, 's', 'wait_stats', now(), 5, '{status}')";
                await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }

            await Log(1, "ERROR");
            Assert.False(await data.HasCollectedAsync(7));

            await Log(2, "SUCCESS");
            Assert.True(await data.HasCollectedAsync(7));

            /* A grid's all-clear gives way to the collector's latest run while that run was a named skip, and only then. */
            Assert.Null(await ServerTab.SkippedRunNoteAsync(data, 7, "s", "wait_stats"));
            await Log(3, "PERMISSIONS");
            Assert.NotNull(await ServerTab.SkippedRunNoteAsync(data, 7, "s", "wait_stats"));
        }
        finally
        {
            try { Directory.Delete(folder, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }

    [Fact]
    public void TheStatusBar_SaysCollectionIsOff_NotConnected() =>
        Assert.Contains("off for s", MainWindow.ServerTabStatusText(true, "s", MainWindow.CollectionOffSuffix));

    [Fact]
    public void NothingCollectedNote_NamesCollectionOffOnlyForADisabledServer()
    {
        Assert.Contains("off for s", ServerTab.NothingCollectedNote("s", isEnabled: false));
        Assert.Contains("from s ", ServerTab.NothingCollectedNote("s", isEnabled: true));
        Assert.DoesNotContain("off", ServerTab.NothingCollectedNote("s", isEnabled: true));
    }
}
