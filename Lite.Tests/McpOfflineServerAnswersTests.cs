/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Darling.Tests;
using Lite.Tests;
using Microsoft.Extensions.DependencyInjection;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #14514: what Lite's MCP server answers about a server nothing has been collected from for weeks. Every call is a <c>tools/call</c>
/// through the host's own filter list. Darling's twin is <c>McpOfflineServerAnswersLiveTests</c>.
/// </summary>
public sealed class McpOfflineServerAnswersTests : IClassFixture<SharedDuckDbFixture>, IAsyncLifetime
{
    private static readonly string[] CollectedReads =
    [
        "get_wait_stats", "get_memory_stats", "get_perfmon_stats", "get_file_io_stats", "get_query_store_top", "get_object_locking", "get_server_config",
    ];

    /// <summary>They read the app's schedules and the investigation requests from services this host only stands in for.</summary>
    private static readonly string[] NotServedHere = ["get_collector_schedules", "list_investigation_requests"];

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir = Path.Combine(Path.GetTempPath(), "pmlite-offlineanswers-" + Guid.NewGuid().ToString("N"));
    private readonly ServerManager _serverManager;
    private readonly LocalDataService _service;
    private McpInProcessHost? _host;
    private long _nextId = 1_000_000_000;

    public McpOfflineServerAnswersTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);
        _service = new LocalDataService(_duckDb);
        ServerResolver.WireOfflineLookups(_service, _serverManager);
    }

    public async ValueTask InitializeAsync() =>
        _host = await McpInProcessHost.StartAsync(
            McpWholeNumberArgumentTests.LiteToolTypes(),
            type => McpServedSchema.IsServiceParameter(type) && type != typeof(McpToolGuideCatalog) && type != typeof(ModelContextProtocol.Server.McpServer),
            type => type == typeof(IInvestigationRequestStore)
                ? NotificationRoutesMcpTests.RouteUseStore.Create(new Dictionary<int, (int LastHour, int LastDay)>())
                : null,
            installGuard: false,
            TestContext.Current.CancellationToken,
            builder =>
            {
                builder.WithRequestFilters(filters => McpHostService.AddCallToolFiltersWithLookupDeadline(filters, TimeSpan.FromMinutes(2)));
                builder.Services.AddSingleton(_service);
                builder.Services.AddSingleton(_serverManager);
                builder.Services.AddSingleton(new AnalysisService(_duckDb));
            });

    public async ValueTask DisposeAsync()
    {
        if (_host is not null) await _host.DisposeAsync();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Fact]
    public async Task AnOfflineServer_IsNamedOffline_ByEveryReadThatFoundNoCollectedData()
    {
        const string server = "OfflineGone";
        await AddServerAsync(server, DateTime.UtcNow.AddDays(-20));

        var wrong = new List<string>();
        foreach (var tool in CollectedReads)
        {
            var answer = await CallAsync(tool, server);
            if (!SaysOffline(answer, server))
            {
                wrong.Add($"{tool}: {Short(answer)}");
            }
        }

        var asked = 0;
        foreach (var tool in _host!.RegisteredTools.Select(t => t.ProtocolTool).Where(t => !McpWritePolicy.IsWrite(t.Name) && !NotServedHere.Contains(t.Name) && NeedsOnlyServerName(t.InputSchema)))
        {
            asked++;
            var answer = await CallAsync(tool.Name, server);
            if ((string?)answer["status"] == "error" || ((string?)answer["status"] == "unavailable" && !SaysOffline(answer, server)))
            {
                wrong.Add($"{tool.Name}: {Short(answer)}");
            }
        }

        Assert.True(asked > 50, $"only {asked} reads were asked");
        Assert.True(wrong.Count == 0, string.Join("\n", wrong));
    }

    [Fact]
    public async Task AnOfflineServer_KeepsEmpty_WhenNoAgentIdentityIsMarked()
    {
        const string server = "OfflineSettings";
        await AddServerAsync(server, DateTime.UtcNow.AddDays(-20));

        foreach (var tool in new[] { "get_agent_permissions", "get_agent_permission_changes" })
        {
            var answer = await CallAsync(tool, server);
            Assert.True((string?)answer["status"] == "empty" && !SaysOfflineAnywhere(answer), $"{tool}: {Short(answer)}");
        }
    }

    [Fact]
    public async Task ARangeInsideCollectedHistory_AndAnOnlineServer_KeepTheReadsOwnAnswer()
    {
        const string gone = "OfflineHistory";
        const string online = "OnlineQuiet";
        var lastRun = DateTime.UtcNow.AddDays(-5);
        var goneId = await AddServerAsync(gone, lastRun);
        await AddServerAsync(online, DateTime.UtcNow);
        /* The connection fails from 5 minutes after the last good run on, which says nothing about a range that ended before. */
        await ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT $1 + t.i, $2, $3, 'wait_stats', $4 + to_minutes(5 + t.i * 60), 100, 'ERROR', 0 FROM range(0, 100) t(i)", NextIds(), goneId, gone, Naive(lastRun));

        foreach (var (tool, also) in new (string, (string, object)[])[]
                 {
                     ("get_wait_stats", [("hours_back", 4)]), ("get_query_store_top", [("hours_back", 4)]), ("get_deadlocks", [("hours_back", 4)]),
                     /* Its trend window ends now whatever as_of says; as_of is the end the call names. */
                     ("get_pvs_stats", [("trend_hours_back", 24)]),
                 })
        {
            foreach (var end in new[] { lastRun.AddHours(-2), lastRun.AddMinutes(1) })
            {
                var inside = await CallAsync(tool, gone, [.. also, ("as_of", AsOf(end))]);
                Assert.True((string?)inside["status"] is "empty" or "unavailable", $"{tool}: {Short(inside)}");
                Assert.False(SaysOfflineAnywhere(inside), $"{tool}: {Short(inside)}");
            }

            /* The same call past the last collection, so the range is what decides. */
            var past = await CallAsync(tool, gone, [.. also, ("as_of", AsOf(lastRun.AddDays(2)))]);
            Assert.True(SaysOffline(past, gone), $"{tool}: {Short(past)}");
        }

        foreach (var tool in CollectedReads)
        {
            var answer = await CallAsync(tool, online);
            Assert.True((string?)answer["status"] is "empty" or "unavailable", $"{tool}: {Short(answer)}");
            Assert.False(SaysOfflineAnywhere(answer), $"{tool}: {Short(answer)}");
        }
    }

    [Fact]
    public async Task AnOfflineCheckThatFails_LeavesTheAnswerAsItWas()
    {
        const string server = "OfflineUnread";
        await AddServerAsync(server, DateTime.UtcNow.AddDays(-20));
        _service.ServerDisplayNameLookup = _ => throw new InvalidOperationException("no name");

        var answer = await CallAsync("get_memory_stats", server);

        Assert.Equal("unavailable", (string?)answer["status"]);
        Assert.False(SaysOfflineAnywhere(answer), Short(answer));
    }

    [Fact]
    public async Task APagePastTheEnd_KeepsWhatTheWindowHolds_BehindTheOfflineSentence()
    {
        const string server = "OfflinePaged";
        var lastRun = DateTime.UtcNow.AddHours(-6);
        var id = await AddServerAsync(server, lastRun);
        await ExecuteAsync(@"
INSERT INTO procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time)
SELECT $1 + t.i, $2, $3, $4, 'AppDb', 'dbo', 'Proc' || t.i, 'SQL_STORED_PROCEDURE', $2, 5, 1000, 1000 FROM range(0, 3) t(i)", NextIds(), Naive(lastRun.AddHours(-2)), id, server);

        var page = await CallAsync("get_top_procedures_by_cpu", server, ("offset", 50));

        Assert.True(SaysOffline(page, server), Short(page));
        Assert.EndsWith(McpHelpers.ReadAnsweredOpening + "No procedures past offset 50: the window holds 3.", (string?)page["message"], StringComparison.Ordinal);
        Assert.StartsWith(lastRun.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture), (string?)page["collected_through"], StringComparison.Ordinal);
    }

    [Fact]
    public async Task ThePastRangeACallNames_IsTheRangeThatIsJudged()
    {
        const string server = "OfflineRange";
        /* Five minutes before midnight, so the day after it starts before the server counts as offline and ends long after. */
        var lastRun = DateTime.UtcNow.Date.AddDays(-5).AddMinutes(-5);
        await AddServerAsync(server, lastRun);
        Task<JsonObject> AnalyzeAsync(DateTime start, DateTime end) =>
            CallAsync("analyze_window", server, ("area", "tempdb"), ("start_utc", AsOf(start).Replace('T', ' ')), ("end_utc", AsOf(end).Replace('T', ' ')));

        var inside = await AnalyzeAsync(lastRun.AddHours(-4), lastRun.AddHours(-2));
        Assert.True((string?)inside["status"] is "empty" or "unavailable", Short(inside));
        Assert.False(SaysOfflineAnywhere(inside), Short(inside));

        var past = await AnalyzeAsync(lastRun.AddDays(1), lastRun.AddDays(1).AddHours(2));
        Assert.True(SaysOffline(past, server), Short(past));

        var day = await CallAsync("get_daily_summary_range", server, ("days_back", 1), ("as_of", AsOf(lastRun.AddMinutes(5))));
        Assert.True(SaysOffline(day, server), Short(day));
    }

    [Fact]
    public async Task ARangeBeforeTheServerWasAdded_IsNotCalledOffline_WhenItsFirstCollectionFailed()
    {
        const string server = "OfflineNew";
        var now = DateTime.UtcNow;
        var id = await AddServerAsync(server, now, addedUtc: now.AddMinutes(-30));
        await ExecuteAsync("DELETE FROM collection_log WHERE server_id = $1 AND collection_time < $2", id, Naive(now.AddMinutes(-30)));
        await ExecuteAsync("UPDATE collection_log SET status = 'ERROR', error_message = 'login failed' WHERE server_id = $1", id);

        foreach (var tool in new[] { "get_wait_stats", "get_memory_trend", "get_cpu_scheduler_pressure", "get_top_procedures_by_cpu" })
        {
            var yesterday = await CallAsync(tool, server, ("hours_back", 4), ("as_of", AsOf(now.AddDays(-1))));
            Assert.True((string?)yesterday["status"] is "empty" or "unavailable", $"{tool}: {Short(yesterday)}");
            Assert.False(SaysOfflineAnywhere(yesterday), $"{tool}: {Short(yesterday)}");

            var today = await CallAsync(tool, server, ("hours_back", 4));
            Assert.True(SaysOffline(today, server), $"{tool}: {Short(today)}");
        }
    }

    [Fact]
    public async Task ADatedAnswer_KeepsItsStatementAndItsDate_BehindTheOfflineSentence()
    {
        const string server = "OfflineDated";
        var lastRun = DateTime.UtcNow.AddHours(-6);
        var id = await AddServerAsync(server, lastRun);
        await ExecuteAsync(@"
INSERT INTO pvs_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, is_accelerated_database_recovery_on, persistent_version_store_size_mb, database_data_size_mb)
VALUES ($1, $2, $3, $4, 'HeldDb', 5, true, 10, 1000)", NextIds(), Naive(lastRun), id, server);

        var flags = await CallAsync("get_trace_flags", server);
        var pvs = await CallAsync("get_pvs_stats", server, ("database_name", "OtherDb"));

        foreach (var (answer, statement) in new[] { (flags, "trace flags"), (pvs, "in the snapshot taken at ") })
        {
            Assert.True(SaysOffline(answer, server), answer.ToJsonString());
            var own = ((string?)answer["message"])!.Split(McpHelpers.ReadAnsweredOpening);
            Assert.True(own.Length == 2 && own[1].Contains(statement, StringComparison.Ordinal)
                && own[1].Contains(lastRun.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), StringComparison.Ordinal), answer.ToJsonString());
            Assert.DoesNotContain(McpHelpers.MissingDataSentence, answer.ToJsonString(), StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task AnEmptyAlertLog_OfAnOfflineServer_IsNoAllClear_AndKeepsItsDismissedCount()
    {
        const string server = "OfflineAlerts";
        var id = await AddServerAsync(server, DateTime.UtcNow.AddDays(-20));
        await ExecuteAsync(@"
INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, dismissed)
VALUES ($1, $2, $3, 'High CPU', 95, 80, true)", Naive(DateTime.UtcNow.AddHours(-1)), id, server);

        var answer = await CallAsync("get_alert_history", server);

        Assert.True(SaysOffline(answer, server), answer.ToJsonString());
        Assert.Contains(McpHelpers.ReadAnsweredOpening + "No undismissed alerts found", (string?)answer["message"], StringComparison.Ordinal);
        Assert.Equal(1, (int?)answer["hints"]?["dismissed_excluded_count"]);
    }

    [Fact]
    public async Task AnOnlineServersEmptyAnswer_IsDatedByItsOwnCollectors_ThatRanInTheRange()
    {
        const string server = "OnlineDated";
        var now = DateTime.UtcNow;
        var id = await AddServerAsync(server, now.AddMinutes(-1));
        Task AgeAsync(string collector, TimeSpan by) =>
            ExecuteAsync("UPDATE collection_log SET collection_time = collection_time - to_seconds($1) WHERE server_id = $2 AND collector_name = $3", by.TotalSeconds, id, collector);
        await AgeAsync("server_config", TimeSpan.FromMinutes(39));
        await AgeAsync("blocked_process_report", TimeSpan.FromMinutes(20));
        await ExecuteAsync(@"
INSERT INTO server_config (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1, $2, $3, $4, 'max degree of parallelism', 4, 4, true, true)", NextIds(), Naive(now.AddHours(-5)), id, server);

        void DatedAt(JsonObject answer, DateTime at)
        {
            var second = at.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture);
            Assert.True((string?)answer["status"] == "empty", Short(answer));
            Assert.StartsWith(second, (string?)answer["newest_collection_at"], StringComparison.Ordinal);
            Assert.EndsWith($" Activity after the last collection at {second}Z is not in this answer yet.", (string?)answer["message"], StringComparison.Ordinal);
        }

        DatedAt(await CallAsync("get_server_config_changes", server, ("hours_back", 4)), now.AddMinutes(-40));
        DatedAt(await CallAsync("get_deadlocks", server, ("hours_back", 4)), now.AddMinutes(-1));

        /* Either of two collectors shows blocking, so the one that ran last dates this read. */
        DatedAt(await CallAsync("get_blocked_process_reports", server, ("hours_back", 4)), now.AddMinutes(-1));
        await AgeAsync("blocked_process_report", TimeSpan.FromDays(3));
        DatedAt(await CallAsync("get_blocked_process_reports", server, ("hours_back", 4)), now.AddMinutes(-1));

        var past = await CallAsync("get_server_config_changes", server, ("hours_back", 2), ("as_of", AsOf(now.AddHours(-3))));
        Assert.True((string?)past["status"] == "empty" && past.ContainsKey("newest_collection_at"), Short(past));
        Assert.DoesNotContain("not in this answer yet", (string?)past["message"], StringComparison.Ordinal);
    }

    [Fact]
    public async Task AReadOfTheAppsOwnRecords_IsNotDatedByItsCoverageCollector()
    {
        const string server = "OnlineRecords";
        var now = DateTime.UtcNow;
        var id = await AddServerAsync(server, now.AddMinutes(-6));
        /* The finding is newer than the newest wait sample. */
        await ExecuteAsync(@"
INSERT INTO analysis_findings (finding_id, analysis_time, server_id, server_name, database_name, severity, confidence, category, story_path, story_path_hash, story_text, root_fact_key, fact_count)
VALUES ($1, $2, $3, $4, 'AppDb', 0.8, 0.6, 'queries', 'path', 'hash', 'story', 'LATER_FACT', 2)", NextIds(), Naive(now.AddMinutes(-1)), id, server);

        var findings = await CallAsync("get_analysis_findings", server, ("hours_back", 4), ("root_fact", "NO_SUCH_FACT"));
        Assert.Contains("LATER_FACT", findings.ToJsonString(), StringComparison.Ordinal);
        foreach (var answer in new[] { findings, await CallAsync("get_alert_history", server, ("hours_back", 4)) })
        {
            Assert.True((string?)answer["status"] == "empty" && !answer.ContainsKey("newest_collection_at"), Short(answer));
            Assert.DoesNotContain("not in this answer yet", (string?)answer["message"], StringComparison.Ordinal);
        }

        /* The server went offline before the finding was written. */
        await ExecuteAsync("UPDATE collection_log SET collection_time = collection_time - to_hours(3) WHERE server_id = $1", id);
        findings = await CallAsync("get_analysis_findings", server, ("hours_back", 4), ("root_fact", "NO_SUCH_FACT"));
        Assert.Contains("LATER_FACT", findings.ToJsonString(), StringComparison.Ordinal);
        foreach (var answer in new[] { findings, await CallAsync("get_alert_history", server, ("hours_back", 4)) })
        {
            Assert.True(SaysOffline(answer, server), Short(answer));
            Assert.False(answer.ContainsKey("collected_through") || answer.ContainsKey("collected_through_note"), answer.ToJsonString());
        }
    }

    /// <summary>The collectors that hold these reads' data ran a minute ago, and every other one, which a read can ask to qualify it, three hours ago.</summary>
    [Fact]
    public async Task AnEmptyAnswer_IsDatedByTheCollectorThatHoldsItsData_NotByAnOlderSupportingOne()
    {
        const string server = "OnlineSupporting";
        var now = DateTime.UtcNow;
        var id = await AddServerAsync(server, now.AddMinutes(-1));
        await ExecuteAsync(@"
UPDATE collection_log SET collection_time = collection_time - to_hours(3)
WHERE server_id = $1 AND collector_name NOT IN ('deadlocks', 'trace_flags', 'plan_correction', 'pvs_stats', 'index_object_stats', 'query_stats', 'procedure_stats', 'query_store')", id);

        var expected = now.AddMinutes(-1).ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture);
        var wrong = new List<string>();
        foreach (var tool in new[]
        {
            "get_deadlocks", "get_trace_flag_changes", "get_plan_corrections", "get_pvs_stats", "get_object_locking", "get_top_queries_by_cpu",
            "get_top_procedures_by_cpu", "get_query_store_top", "get_query_store_regressions",
        })
        {
            var answer = await CallAsync(tool, server);
            if ((string?)answer["status"] != "empty" || (string?)answer["newest_collection_at"] is not { } at || !at.StartsWith(expected, StringComparison.Ordinal))
            {
                wrong.Add($"{tool}: {answer["newest_collection_at"]} {Short(answer)}");
            }
        }

        Assert.True(wrong.Count == 0, string.Join("\n", wrong));
    }

    /// <summary>Every collector last ran at its own time, and the plan cache collector ran last.</summary>
    [Theory]
    [InlineData("get_top_queries_by_cpu")]
    [InlineData("get_cpu_by_database")]
    public async Task AnEmptyAnswer_IsDatedByTheCollectorItIsAbout_WhenEveryCollectorRanAtItsOwnTime(string tool)
    {
        const string server = "OnlineOwnTimes";
        var newest = DateTime.UtcNow.AddMinutes(-1);
        var id = await AddServerAsync(server, newest);
        /* One idle interval, so the store holds the window and the answer stays empty. */
        await ExecuteAsync(@"
INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time)
VALUES ($1, $2, $3, $4, 'QuietDb', '0xA1', '0xH1', $2, 0, 0, 0)", NextIds(), Naive(newest.AddHours(-23)), id, server);
        var age = 7200.0;
        foreach (var collector in DuckDbSchemaGenerator.StoredCollectors.Select(c => c.Name).Where(name => name != "query_stats"))
        {
            await ExecuteAsync("UPDATE collection_log SET collection_time = collection_time - to_seconds($1) WHERE server_id = $2 AND collector_name = $3", age += 5, id, collector);
        }

        var answer = await CallAsync(tool, server);

        Assert.True((string?)answer["status"] == "empty", Short(answer));
        Assert.StartsWith(newest.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture), (string?)answer["newest_collection_at"], StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(40, 30)]
    [InlineData(50, 50)]
    [InlineData(-10, 10)]
    [InlineData(null, 10)]
    public async Task ACompleteTime_IsTheOldestRunInTheRange_ElseTheNewestOfAll(int? startMinutesAgo, int expectedMinutes)
    {
        const string server = "OnlineComplete";
        var now = Naive(new DateTime(2026, 12, 10, 12, 0, 0));
        await ExecuteAsync("DELETE FROM collection_log");
        foreach (var (collector, minutes, status) in new[] { ("deadlocks", 10, "SUCCESS"), ("wait_stats", 30, "SUCCESS"), ("wait_stats", 5, "ERROR"), ("server_config", 50, "SUCCESS") })
        {
            await ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, 77, $2, $3, $4, 100, $5, 0)", NextIds(), server, collector, now.AddMinutes(-minutes), status);
        }

        DateTime? start = startMinutesAgo is { } ago ? now.AddMinutes(-ago) : null;
        var at = await _service.GetCompleteToAsync(77, ["deadlocks", "wait_stats", "server_config", "never_ran"], start);

        Assert.Equal(now.AddMinutes(-expectedMinutes), at);
    }

    /// <summary>An archived run counts for a feed with no run in the hot table, and not for the older half of a pair that still runs.</summary>
    [Fact]
    public async Task AnArchivedRun_CountsOnlyForAFeedWithNoHotRun()
    {
        var clock = DateTime.UtcNow;
        var now = Naive(new DateTime(clock.Year, clock.Month, clock.Day, clock.Hour, clock.Minute, 0));
        Task RunAsync(string collector, int minutes) => ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, 78, 'OnlineArchived', $2, $3, 100, 'SUCCESS', 0)", NextIds(), collector, now.AddMinutes(-minutes));
        async Task CompleteAsync(int expectedMinutes, int? startMinutes, params string[] collectors) =>
            Assert.Equal(now.AddMinutes(-expectedMinutes), await _service.GetCompleteToAsync(78, collectors, startMinutes is { } ago ? now.AddMinutes(-ago) : null));

        await ExecuteAsync("DELETE FROM collection_log");
        await RunAsync("wait_stats", 180);
        await RunAsync("blocked_process_report", 120);
        Directory.CreateDirectory(_duckDb.ArchivePath);
        var file = Path.Combine(_duckDb.ArchivePath, "202612_collection_log_pt001.parquet");
        try
        {
            await ExecuteAsync($"COPY collection_log TO '{file.Replace("\\", "/", StringComparison.Ordinal)}' (FORMAT PARQUET)");
            await ExecuteAsync("DELETE FROM collection_log");
            await _duckDb.CreateArchiveViewsAsync();
            await RunAsync("deadlocks", 10);
            await RunAsync("dmv_blocking_snapshot", 20);

            await CompleteAsync(180, 240, "deadlocks", "wait_stats");
            await CompleteAsync(10, 60, "deadlocks", "wait_stats");
            await CompleteAsync(180, null, "wait_stats");
            await CompleteAsync(180, 60, "wait_stats");
            await CompleteAsync(20, 240, "blocked_process_report", "dmv_blocking_snapshot");

            /* A collector that last ran two days ago is in the hot table, outside its newest day. */
            await RunAsync("server_config", 2880);
            await CompleteAsync(2880, 4320, "deadlocks", "server_config");

            /* The hot table answers a live collector: no other statement runs, however far back the window starts. */
            var commands = 0;
            _service.CommandCreated = () => commands++;
            await CompleteAsync(10, 240, "deadlocks");
            Assert.Equal(1, commands);
        }
        finally
        {
            _service.CommandCreated = null;
            File.Delete(file);
            await _duckDb.CreateArchiveViewsAsync();
        }
    }

    /// <summary>#14556: a server's only attempt failed five minutes after it was added. A range that ends before it holds no failed collection.</summary>
    [Fact]
    public async Task ARangeThatEndsBeforeTheFirstFailedAttempt_IsNotCalledOffline_AndOneThatEndsAfterItIs()
    {
        const string server = "OfflineFirstAttempt";
        var attempt = DateTime.UtcNow.AddMinutes(-20);
        var id = await AddServerAsync(server, attempt, addedUtc: attempt.AddMinutes(-5));
        await ExecuteAsync("DELETE FROM collection_log WHERE server_id = $1 AND collection_time < $2", id, Naive(attempt.AddMinutes(-5)));
        await ExecuteAsync("UPDATE collection_log SET status = 'ERROR', error_message = 'login failed' WHERE server_id = $1", id);

        foreach (var tool in new[] { "get_wait_stats", "get_memory_trend", "get_cpu_scheduler_pressure", "get_top_procedures_by_cpu" })
        {
            var before = await CallAsync(tool, server, ("hours_back", 4), ("as_of", AsOf(attempt.AddMinutes(-3))));
            Assert.True((string?)before["status"] is "empty" or "unavailable", $"{tool}: {Short(before)}");
            Assert.False(SaysOfflineAnywhere(before), $"{tool}: {Short(before)}");

            var after = await CallAsync(tool, server, ("hours_back", 4), ("as_of", AsOf(attempt.AddMinutes(1))));
            Assert.True(SaysOffline(after, server), $"{tool}: {Short(after)}");
        }
    }

    /// <summary>A server whose collectors all ran without error each hour for the day ending at <paramref name="lastRunUtc"/> and found
    /// nothing, and then never ran again. It holds one index with no contention. It was added 30 days before, unless <paramref name="addedUtc"/> is given.</summary>
    private async Task<int> AddServerAsync(string name, DateTime lastRunUtc, DateTime? addedUtc = null)
    {
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = name, IsEnabled = true, CreatedDate = (addedUtc ?? lastRunUtc.AddDays(-30)).ToLocalTime() };
        _serverManager.AddServer(server);
        var id = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        foreach (var collector in DuckDbSchemaGenerator.StoredCollectors.Select(c => c.Name))
        {
            await ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT $1 + t.i, $2, $3, $4, $5 - to_hours(t.i), 100, 'SUCCESS', 0 FROM range(0, 25) t(i)", NextIds(), id, name, collector, Naive(lastRunUtc));
        }

        await ExecuteAsync(@"
INSERT INTO index_object_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, object_id, schema_name, table_name, index_id, index_name, reserved_mb)
VALUES ($1, $2, $3, $4, 'QuietDb', 5, 1, 'dbo', 'QuietTable', 1, 'PK_QuietTable', 1)", NextIds(), Naive(lastRunUtc), id, name);
        return id;
    }

    private long NextIds() => _nextId += 1000;

    private async Task ExecuteAsync(string sql, params object[] values)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values) command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = value });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task<JsonObject> CallAsync(string tool, string server, params (string Name, object Value)[] also)
    {
        var arguments = new Dictionary<string, object?> { ["server_name"] = server };
        foreach (var (name, value) in also) arguments[name] = value;
        var text = McpInProcessHost.TextOf(await _host!.Client.CallToolAsync(tool, arguments, cancellationToken: TestContext.Current.CancellationToken));
        try
        {
            return JsonNode.Parse(text) as JsonObject ?? new JsonObject { ["text"] = text };
        }
        catch (JsonException)
        {
            return new JsonObject { ["text"] = text };
        }
    }

    private static bool NeedsOnlyServerName(JsonElement schema) =>
        schema.TryGetProperty("properties", out var properties) && properties.TryGetProperty("server_name", out _)
        && (!schema.TryGetProperty("required", out var required) || required.EnumerateArray().All(r => r.GetString() == "server_name"));

    private static bool SaysOffline(JsonObject answer, string server) =>
        (string?)answer["status"] == "unavailable"
        && (string?)answer["message"] is { } message
        && message.StartsWith($"{server} is offline: ", StringComparison.Ordinal)
        && message.Split(" is offline: ").Length == 2
        && (bool?)answer["hints"]?["server_offline"] == true;

    private static bool SaysOfflineAnywhere(JsonObject answer)
    {
        var text = answer.ToJsonString();
        return text.Contains("is offline", StringComparison.Ordinal) || text.Contains("server_offline", StringComparison.Ordinal);
    }

    private static string Short(JsonObject answer)
    {
        var text = answer.ToJsonString();
        return text[..Math.Min(300, text.Length)];
    }

    private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    private static string AsOf(DateTime utc) => utc.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
}
