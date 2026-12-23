using System;
using System.IO;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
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
    public async Task HasCollected_IsFalseUntilOneRunSucceeded()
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
        }
        finally
        {
            try { Directory.Delete(folder, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }

    [Fact]
    public void TheStatusBar_SaysCollectionIsOff_NotConnected() =>
        Assert.Equal("Collection is off for s", MainWindow.ServerTabStatusText(true, "s", MainWindow.CollectionOffSuffix));

    [Fact]
    public void NothingCollectedNote_NamesCollectionOffOnlyForADisabledServer()
    {
        Assert.Equal("Collection is off for s, and nothing was collected before.", ServerTab.NothingCollectedNote("s", isEnabled: false));
        Assert.Equal("Nothing has been collected from s yet.", ServerTab.NothingCollectedNote("s", isEnabled: true));
    }

    [Fact]
    public void EverySystemEventsGrid_AsksForASkippedRunBeforeItsAllClear()
    {
        var source = File.ReadAllText(Path.Combine(Path.GetDirectoryName(ThisFile())!, "..", "Lite", "Controls", "ServerTab.SystemEvents.cs"));
        Assert.Equal(8, Regex.Matches(source, @"await ShowSkipNoteAsync\(\w+NoDataMessage, ""system_health_events""").Count);
        Assert.Contains("await ShowSkipNoteAsync(DefaultTraceNoDataMessage, \"default_trace_events\"", source, StringComparison.Ordinal);
    }

    private static string ThisFile([CallerFilePath] string thisFile = "") => thisFile;
}
