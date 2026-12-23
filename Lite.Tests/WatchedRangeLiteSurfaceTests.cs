/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis.Recommendations;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12948: an empty answer on Lite's screens and single tools says so when its range was not watched to the end. Each surface is asked over
/// the same runs: held to the end (the text of an all-clear), stopped partway, and every run failed.
/// </summary>
[Collection("server-time-helper")]
public sealed class WatchedRangeLiteSurfaceTests : IDisposable
{
    private const string ServerName = "WatchedSurfaceServer";
    private const string Held = "held", Stopped = "stopped", Failed = "failed";

    private readonly int _serverId;
    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly PendingSeedSession _seed;
    private readonly ServerManager _serverManager;
    private readonly DateTime _end;
    private long _nextId = 1;

    public WatchedRangeLiteSurfaceTests()
    {
        var now = DateTime.UtcNow;
        _end = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
        _tempDir = Path.Combine(Path.GetTempPath(), "WatchedSurface_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(Path.Combine(_tempDir, "config"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _seed = new PendingSeedSession(_duckDb);
        _serverManager = new ServerManager(Path.Combine(_tempDir, "config"));
        var server = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seed.Dispose();
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
    }

    private static DateTime Naive(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Unspecified);

    private static JsonElement Root(string json) => JsonDocument.Parse(json).RootElement.Clone();

    private LocalDataService Service()
    {
        _seed.Flush();
        return new(_duckDb);
    }

    /// <summary>Runs every five minutes from an hour before the range, stopped at its middle, or all failed.</summary>
    private async Task SeedRunsAsync(string shape, int hours, params string[] collectors)
    {
        foreach (var collector in collectors)
        {
            for (var t = _end.AddHours(-hours - 1); t <= (shape == Stopped ? _end.AddMinutes(-hours * 30) : _end); t = t.AddMinutes(5))
            {
                await _seed.ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, $4, $5, 12, $6, 0)",
                    _nextId++, _serverId, ServerName, collector, Naive(t), shape == Failed ? "ERROR" : "SUCCESS");
            }
        }
    }

    private Task SeedDeadlockAsync(DateTime at) => _seed.ExecuteAsync(
        "INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, deadlock_graph_xml) VALUES ($1, $2, $3, $4, $2, $5)",
        _nextId, Naive(at), _serverId, ServerName, $"<deadlock id=\"{_nextId++}\"/>");

    private static void AssertSentence(string shape, string text)
    {
        var expected = shape == Stopped ? "was watched" : "no run succeeded";
        Assert.Contains(expected, text, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(Held, 24)]
    [InlineData(Stopped, 24)]
    [InlineData(Failed, 24)]
    [InlineData(Held, 1)]
    [InlineData(Failed, 1)]
    public async Task Banner_OverAnEmptyGrid_SaysWhatWasWatched(string shape, int hours)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, hours, "deadlocks", "blocked_process_report");
        var service = Service();
        var start = _end.AddHours(-hours);

        var floor = await ServerTab.ProbeWindowFloorOrNullAsync(
            () => service.GetQueryWindowFloorAsync(QueryWindowRelation.Deadlocks, _serverId, start, _end), "test", start, _end);
        var grid = await ServerTab.JudgeRelationAsync(service, _serverId, QueryWindowRelation.Deadlocks, start, _end, TimeZoneInfo.Utc);
        var lane = await LiteBlockingLaneDataStart.JudgeAsync(service, _serverId, start, _end, TimeZoneInfo.Utc);

        foreach (var verdict in new[] { grid, lane })
        {
            var (visible, text) = StaTestThread.Run(() =>
            {
                var banner = new System.Windows.Controls.TextBlock();
                ServerTab.ApplyWindowFloorToBanner(banner, floor, start, TimeZoneInfo.Utc, verdict, _end);
                return (banner.Visibility == System.Windows.Visibility.Visible, banner.Text);
            });

            Assert.Equal(shape != Held, visible);
            if (shape == Held)
            {
                Assert.Equal("", text);
            }
            else
            {
                AssertSentence(shape, text);
                Assert.DoesNotContain("nothing was found", text, StringComparison.Ordinal);
            }
        }
    }

    /// <summary>A range that only started late and was watched to its end keeps "Showing since".</summary>
    [Fact]
    public async Task Banner_LateStartWatchedToTheEnd_KeepsShowingSince()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Held, 5, "deadlocks");
        var service = Service();
        var start = _end.AddHours(-24);
        var floor = await service.GetQueryWindowFloorAsync(QueryWindowRelation.Deadlocks, _serverId, start, _end);
        var verdict = await ServerTab.JudgeRelationAsync(service, _serverId, QueryWindowRelation.Deadlocks, start, _end, TimeZoneInfo.Utc);

        var text = StaTestThread.Run(() =>
        {
            var banner = new System.Windows.Controls.TextBlock();
            ServerTab.ApplyWindowFloorToBanner(banner, floor, start, TimeZoneInfo.Utc, verdict, _end);
            return banner.Text;
        });

        Assert.Equal($"Showing since {_end.AddHours(-6):yyyy-MM-dd HH:mm:ss}", text);
    }

    [Theory]
    [InlineData(Held, Held)]
    [InlineData(Held, Stopped)]
    [InlineData(Held, Failed)]
    [InlineData(Failed, Held)]
    public async Task GetBlockingStats_NeedsBothSeriesWatched(string blocking, string deadlocks)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(blocking, 24, "dmv_blocking_snapshot");
        await SeedRunsAsync(deadlocks, 24, "deadlocks");

        var root = Root(await McpHealthTools.GetBlockingStats(Service(), _serverManager, ServerName, 24, _end.ToString("yyyy-MM-ddTHH:mm:ssZ")));

        Assert.Equal(blocking == Failed || deadlocks == Failed ? "unavailable" : "empty", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        var windows = root.GetProperty("hints").GetProperty("windows");
        Assert.Equal(State(blocking), windows.GetProperty("blocking").GetProperty("state").GetString());
        Assert.Equal(State(deadlocks), windows.GetProperty("deadlocks").GetProperty("state").GetString());
        if (blocking == Held && deadlocks == Held)
        {
            Assert.EndsWith("so there was no blocking or deadlock in this window.", message, StringComparison.Ordinal);
        }
        else
        {
            Assert.DoesNotContain("there was no blocking or deadlock", message, StringComparison.Ordinal);
            AssertSentence(deadlocks == Held ? blocking : deadlocks, message);
        }
    }

    private static string State(string shape) => shape switch { Held => "all_clear", Stopped => "partly_watched", _ => "every_run_failed" };

    /// <summary>With rows in one series the other's empty list still says whether it was watched.</summary>
    [Fact]
    public async Task GetBlockingStats_WithDeadlockRows_NamesTheUnwatchedBlockingSeries()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Held, 24, "deadlocks");
        await SeedRunsAsync(Failed, 24, "blocked_process_report", "dmv_blocking_snapshot");
        await _seed.ExecuteAsync(
            "INSERT INTO blocked_process_reports (blocked_report_id, collection_time, event_time, server_id, server_name, wait_time_ms) VALUES ($1, $2, $2, $3, $4, 12000)",
            _nextId++, Naive(_end.AddHours(-2)), _serverId, ServerName);

        var root = Root(await McpHealthTools.GetBlockingStats(Service(), _serverManager, ServerName, 24, _end.ToString("yyyy-MM-ddTHH:mm:ssZ")));

        Assert.Equal(1, root.GetProperty("blocking_duration").GetArrayLength());
        Assert.Equal("every_run_failed", root.GetProperty("windows").GetProperty("blocking").GetProperty("state").GetString());
        Assert.Equal("all_clear", root.GetProperty("windows").GetProperty("deadlocks").GetProperty("state").GetString());
    }

    [Fact]
    public async Task GetCollectionLog_FleetWindowWithNoRun_IsNotCalledQuiet()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Held, 1, "wait_stats");

        var root = Root(await McpHealthTools.GetCollectionLog(Service(), _serverManager, "*", 24, as_of: _end.AddDays(-3).ToString("yyyy-MM-ddTHH:mm:ssZ")));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        Assert.DoesNotContain("genuinely quiet", root.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Equal("not_held", root.GetProperty("hints").GetProperty("window_state").GetString());
    }

    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    [InlineData(Failed)]
    public async Task HealthParser_TypeNeverCaptured_IsAMeasurementOnlyWhereWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        /* The failed runs start late, so the row floor calls the window cut as well. */
        await SeedRunsAsync(shape, shape == Failed ? 5 : 24, "system_health_events");
        await SeedRunsAsync(Held, 1, "wait_stats"); /* the server itself is not offline */
        await _seed.ExecuteAsync(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, $4, $2, 'wait_info', '<event name=""wait_info""/>')",
            _nextId++, Naive(_end.AddHours(-20)), _serverId, ServerName);

        var message = Root(await McpHealthParserTools.GetSevereErrors(Service(), _serverManager, ServerName, 24, as_of: _end.ToString("yyyy-MM-ddTHH:mm:ssZ")))
            .GetProperty("message").GetString()!;

        Assert.DoesNotContain("at any time", message, StringComparison.Ordinal);
        if (shape == Held)
        {
            Assert.EndsWith("the engine did not record one in this window. Not a blind spot.", message, StringComparison.Ordinal);
        }
        else
        {
            Assert.DoesNotContain("Not a blind spot", message, StringComparison.Ordinal);
            AssertSentence(shape, message);
        }
    }

    /// <summary>A server added within the hour is judged from the moment it was added.</summary>
    [Fact]
    public async Task OverviewCard_ServerAddedWithinTheHour_IsMeasuredFromThere()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var added = _end.AddMinutes(-25);
        foreach (var collector in new[] { "deadlocks", "blocked_process_report" })
        {
            for (var t = added; t <= _end; t = t.AddMinutes(5))
            {
                await SeedRunAsync(collector, t);
            }
        }

        var card = (await Service().GetServerSummaryAsync(_serverId, ServerName, registeredAtUtc: added))!;

        Assert.True(card.DeadlocksWatched);
        Assert.True(card.BlockingWatched);
        Assert.False((await Service().GetServerSummaryAsync(_serverId, ServerName, registeredAtUtc: _end.AddDays(-3)))!.DeadlocksWatched);
    }

    private Task SeedRunAsync(string collector, DateTime at) => _seed.ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, $4, $5, 12, 'SUCCESS', 0)",
        _nextId++, _serverId, ServerName, collector, Naive(at));

    /// <summary>
    /// An archive that holds only older runs is not opened (the file is unreadable by then), its oldest run still says where the log
    /// starts, and runs that are in the archive alone are found.
    /// </summary>
    [Fact]
    public async Task TheRunHistory_IsReadFromTheArchive_OnlyWhenTheRangeReachesIt()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var oldest = _end.AddDays(-20);
        await SeedRunAsync("deadlocks", oldest);
        _seed.Flush();
        var file = await ArchiveLogAsync("202001");
        await SeedRunsAsync(Held, 24, "deadlocks");
        var service = Service();
        var start = _end.AddHours(-24);
        var hot = (await service.GetWatchedRangeAsync(_serverId, "deadlocks", start, _end))!;
        Assert.Equal(oldest, hot.LogFromUtc);
        Assert.True(hot.Judge().IsAllClear);

        await File.WriteAllTextAsync(file, "not a parquet file", TestContext.Current.CancellationToken);
        Assert.Equal(hot, await service.GetWatchedRangeAsync(_serverId, "deadlocks", start, _end));

        File.Delete(file);
        await ArchiveLogAsync("202002");
        var archived = (await Service().GetWatchedRangeAsync(_serverId, "deadlocks", start, _end))!;
        Assert.Equal(hot.OkRuns, archived.OkRuns);
        Assert.True(archived.Judge().IsAllClear);
    }

    /// <summary>Moves every logged run to one monthly archive file and leaves the hot table empty.</summary>
    private async Task<string> ArchiveLogAsync(string month)
    {
        Directory.CreateDirectory(_duckDb.ArchivePath);
        var file = Path.Combine(_duckDb.ArchivePath, month + "_collection_log.parquet");
        using (_duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var command = connection.CreateCommand();
            command.CommandText = $"COPY (SELECT * FROM collection_log) TO '{file.Replace('\\', '/')}' (FORMAT PARQUET)";
            await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            command.CommandText = "DELETE FROM collection_log";
            await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        await _duckDb.CreateArchiveViewsAsync();
        return file;
    }

    [Theory]
    [InlineData(Held, 0, "0", true)]
    [InlineData(Stopped, 0, "--", false)]
    [InlineData(Failed, 0, "--", false)]
    [InlineData(Failed, 2, "2", true)]
    public async Task OverviewCard_ZeroShowsOnlyWhereTheHourWasWatched(string shape, int deadlocks, string shown, bool measured)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Held, 1, "wait_stats");
        /* Two hours of range puts the stop one hour back, before the card's hour. */
        await SeedRunsAsync(shape, 2, "deadlocks", "blocked_process_report");
        for (var i = 0; i < deadlocks; i++)
        {
            await SeedDeadlockAsync(_end.AddMinutes(-10 - i));
        }

        var card = (await Service().GetServerSummaryAsync(_serverId, ServerName, registeredAtUtc: null))!;
        card.IsOnline = true;

        Assert.Equal(shown, card.DeadlockDisplay);
        Assert.Equal(shape == Held ? "0" : "--", card.BlockingDisplay);
        var grey = new ServerSummaryItem { IsOnline = true, DeadlocksWatched = false }.DeadlockBrush.Color;
        var calm = new ServerSummaryItem { IsOnline = true }.DeadlockBrush.Color;
        Assert.NotEqual(calm, grey);
        Assert.Equal(!measured, card.DeadlockBrush.Color == grey);
        Assert.Equal(shape == Held ? calm : grey, card.BlockingBrush.Color);

        var payload = Root(McpHealthTools.ServerSummaryPayload(ServerName, card));
        Assert.Equal(deadlocks, payload.GetProperty("deadlock_count").GetInt32());
        Assert.Equal(measured, payload.GetProperty("deadlocks_measured").GetBoolean());
        Assert.Equal(shape == Held, payload.GetProperty("blocking_measured").GetBoolean());
    }

    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    [InlineData(Failed)]
    public async Task HighImpact_EmptyText_SaysWhatWasWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 24, "query_stats");

        var text = await FinOpsTab.HighImpactEmptyTextAsync(Service(), _serverId, 24, TimeZoneInfo.Utc);

        if (shape == Held)
        {
            Assert.Equal(FinOpsTab.HighImpactNoneFound, text);
        }
        else
        {
            AssertSentence(shape, text);
        }
    }

    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    public async Task WaitTrend_ForAWaitWithNoRows_SaysNothingWaitedOnlyWhereWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 24, "wait_stats");
        await SeedRunsAsync(Held, 1, "cpu_utilization"); /* the server itself is not offline */
        await _seed.ExecuteAsync(@"
INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
VALUES ($1, $2, $3, $4, 'PAGEIOLATCH_SH', 10, 5000, 100)",
            _nextId++, Naive(_end.AddHours(-20)), _serverId, ServerName);

        var message = Root(await McpWaitTools.GetWaitTrend(Service(), _serverManager, "CXPACKET", ServerName, 24, as_of: _end.ToString("yyyy-MM-ddTHH:mm:ssZ")))
            .GetProperty("message").GetString()!;

        if (shape == Held)
        {
            Assert.Contains("so there was no waiting on it in this window", message, StringComparison.Ordinal);
        }
        else
        {
            Assert.DoesNotContain("no waiting on it", message, StringComparison.Ordinal);
            AssertSentence(shape, message);
        }
    }

    /// <summary>A reload with no stored card is "All clear" only when the hours the last pass covered were watched.</summary>
    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    [InlineData(Failed)]
    public async Task RecommendationsReload_WithNoCard_SaysWhatWasWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 4, "wait_stats");

        var note = await RecommendationsTab.UnwatchedNoteAsync(Service(), _serverId, ServerClock.Utc);
        var vm = LiteRecommendationsViewModel.FromGenerated([], ServerClock.Utc, note, replicaNote: null);

        if (shape == Held)
        {
            Assert.Equal(LiteRecommendationsState.Empty, vm.State);
        }
        else
        {
            Assert.Equal(LiteRecommendationsState.WindowEmpty, vm.State);
            AssertSentence(shape, vm.WindowEmptyMessage);
        }
    }

    [Theory]
    [InlineData(1.0, LiteRecommendationsState.Empty)]
    [InlineData(0.4, LiteRecommendationsState.WindowEmpty)]
    public void Generate_OverAPartlyCoveredWindow_IsNotAllClear(double observed, LiteRecommendationsState state)
    {
        var coverage = new WindowCoverage { NominalMs = 14_400_000, ObservedMs = 14_400_000 * observed, SampleCount = 10 };

        var vm = LiteRecommendationsViewModel.FromGenerated([], null, WindowCoverage.NotAllClearNote(coverage, null), replicaNote: null);

        Assert.Equal(state, vm.State);
        Assert.Equal(state == LiteRecommendationsState.WindowEmpty, vm.WindowEmptyMessage.StartsWith("PARTIAL COVERAGE: ", StringComparison.Ordinal));
    }
}
