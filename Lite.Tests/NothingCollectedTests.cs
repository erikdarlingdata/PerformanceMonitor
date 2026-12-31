using System;
using System.IO;
using System.Threading.Tasks;
using System.Windows.Controls;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12805, #12900: collector names are said as words, and a server nothing was collected from gives no all-clear.</summary>
public sealed class NothingCollectedTests
{
    [Theory]
    [InlineData("The memory_grant_stats collector has not had its first run.", "The Memory Grant Stats collector has not had its first run.")]
    [InlineData("pg_table_bloat_stats collector", "Table Bloat Stats collector")]
    [InlineData("the cpu_scheduler_stats run and the tempdb_stats run", "the CPU Scheduler Stats run and the tempdb Stats run")]
    [InlineData("Set max_wal_size. A collector ran.", "Set max_wal_size. A collector ran.")]
    public void CollectorWords_SaysOnlyCollectorNamesAsWords(string text, string expected) =>
        Assert.Equal(expected, CollectorWords.InWords(text));

    [Fact]
    public void APanelMessage_ShowsWords_AndKeepsTheOriginalInItsTooltip()
    {
        const string text = "The memory_grant_stats collector has not run.";

        var (shown, tooltip) = StaTestThread.Run(() =>
        {
            var block = new TextBlock();
            EmptyState.SetMessage(block, text);
            return (block.Text, ((TextBlock)block.ToolTip).Text);
        });

        Assert.Equal("The Memory Grant Stats collector has not run.", shown);
        Assert.Equal(text, tooltip);
    }

    /// <summary>#12805: a note added to a panel's message shows one sentence, and the next message takes its tooltip off again.</summary>
    [Fact]
    public void AnAddedNote_ShowsItsFirstSentence_AndLeavesWithTheNextMessage()
    {
        var (shown, tooltip, after, tooltipAfter) = StaTestThread.Run(() =>
        {
            var block = new TextBlock();
            EmptyState.SetMessage(block, "Nothing ran.");
            EmptyState.AddMessage(block, "The count is unknown. The view is absent.");
            var first = (block.Text, ((TextBlock)block.ToolTip).Text);
            EmptyState.SetMessage(block, "Nothing ran.");
            return (first.Item1, first.Item2, block.Text, block.ToolTip);
        });

        Assert.Equal("Nothing ran. The count is unknown.", shown);
        Assert.Equal("Nothing ran.\n\nThe count is unknown. The view is absent.", tooltip);
        Assert.Equal("Nothing ran.", after);
        Assert.Null(tooltipAfter);
    }

    [Fact]
    public async Task HasCollected_IsFalseUntilOneRunSucceeded_AndASkippedLatestRunGivesItsNote()
    {
        var folder = Path.Combine(Path.GetTempPath(), "pmlite-nothing-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(folder);
        try
        {
            using var duckDb = new DuckDbInitializer(Path.Combine(folder, "test.duckdb"));
            await duckDb.InitializeFromTemplateAsync();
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

            /* #13521: over a past range only a run inside it counts. */
            var now = DateTime.UtcNow;
            Assert.NotNull(await ServerTab.SkippedRunNoteAsync(data, 7, "s", "wait_stats", (now.AddHours(-1), now.AddMinutes(1))));
            Assert.Null(await ServerTab.SkippedRunNoteAsync(data, 7, "s", "wait_stats", (now.AddDays(-3), now.AddDays(-2))));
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
