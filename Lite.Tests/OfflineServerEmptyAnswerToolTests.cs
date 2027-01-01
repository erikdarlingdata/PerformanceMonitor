/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Reflection;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #7167: a Lite MCP read over a window that was never collected must not answer <c>empty</c>. A server with no successful
/// collection up to the window's end answers <c>unavailable</c> with the offline sentence first (the rule Darling's
/// <c>DarlingServerOfflineNote.EmptyAsync</c> applies), and a server collected a minute ago keeps its true-negative <c>empty</c>.
/// One theory case per tool family that reaches the helper: the shared window-notice wrappers, the event lists, the snapshot
/// lists, the config histories, the query trends and the Query Store regressions.
///
/// <para>Each case writes real <c>collection_log</c> rows into a throwaway DuckDB file (the shared fixture's temp folder) and
/// reads through the public tool method. The offline stamp is three days back, with a fresh ERROR row beside it: a server Lite
/// cannot reach logs failed runs every cycle, and they must not hold it "fresh".</para>
/// </summary>
public sealed class OfflineServerEmptyAnswerToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "OfflineEmptySrv";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private DuckDBConnection? _seedConn;
    private long _nextId = 910000;

    public OfflineServerEmptyAnswerToolTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-offlineempty-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    public static TheoryData<string> Families => new()
    {
        "memory_trend",
        "query_duration_trend",
        "deadlocks",
        "blocked_process_reports",
        "active_queries",
        "waiting_tasks",
        "server_config_changes",
        "default_trace_events",
        "long_query_completions",
        "memory_pressure_events",
        "plan_corrections",
        "cpu_by_database",
        "blocking_stats",
    };

    [Theory]
    [MemberData(nameof(Families))]
    public async Task ServerWithNoRecentSuccess_AnswersUnavailable_NotEmpty(string family)
    {
        await SeedAsync(DateTime.UtcNow.AddDays(-3));
        /* The server is being tried every cycle and failing: only SUCCESS counts as a collection. */
        await SeedCollectionLogAsync("wait_stats", DateTime.UtcNow.AddMinutes(-1), "ERROR");

        var root = JsonDocument.Parse(await ReadAsync(family)).RootElement;

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.StartsWith(ServerName + " is offline: the store has had no successful collection from it since ", message, StringComparison.Ordinal);
        Assert.DoesNotContain("genuinely", message, StringComparison.Ordinal);
        /* Darling's offline answer is the bare status and message, with no window keys (DarlingServerOfflineNote.OfflineInsteadOfEmpty). */
        Assert.Equal(new[] { "message", "status" }, root.EnumerateObject().Select(p => p.Name).OrderBy(n => n, StringComparer.Ordinal));
    }

    /// <summary>
    /// #7724: a server that went offline partway through a wide window. Its newest success is three days back, inside a 7-day window, so the
    /// empty reads and both trends say what was collected through that instant and that nothing after is known. None calls the window a genuine all-clear.
    /// </summary>
    [Theory]
    [InlineData("deadlocks")]
    [InlineData("blocked_process_reports")]
    [InlineData("blocking_trend")]
    [InlineData("deadlock_trend")]
    public async Task OfflineServer_WithACollectionInTheWindow_SaysWhatWasCollectedThrough(string family)
    {
        var last = DateTime.UtcNow.AddDays(-3);
        await SeedAsync(last, rows: 0);
        await SeedCollectionLogAsync("wait_stats", DateTime.UtcNow.AddMinutes(-1), "ERROR");

        var service = new LocalDataService(_duckDb);
        ServerResolver.WireOfflineLookups(service, _serverManager);
        var answer = family switch
        {
            "deadlocks" => await McpBlockingTools.GetDeadlocks(service, _serverManager, ServerName, 168),
            "blocked_process_reports" => await McpBlockingTools.GetBlockedProcessReports(service, _serverManager, ServerName, 168),
            "blocking_trend" => await McpBlockingTools.GetBlockingTrend(service, _serverManager, ServerName, 168),
            _ => await McpBlockingTools.GetDeadlockTrend(service, _serverManager, ServerName, 168),
        };

        var root = JsonDocument.Parse(answer).RootElement;
        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        /* The offline lead first (an MCP caller still learns the server is offline), then the sentence; the note is the sentence alone. */
        Assert.Contains(" is offline: ", message, StringComparison.Ordinal);
        Assert.Contains(". Nothing was recorded through the last collection at ", message, StringComparison.Ordinal);
        Assert.EndsWith(". Nothing after that is known.", message, StringComparison.Ordinal);
        Assert.StartsWith("Nothing was recorded through the last collection at ", root.GetProperty("collected_through_note").GetString(), StringComparison.Ordinal);
        var through = DateTime.Parse(root.GetProperty("collected_through").GetString()!, System.Globalization.CultureInfo.InvariantCulture,
            System.Globalization.DateTimeStyles.AdjustToUniversal | System.Globalization.DateTimeStyles.AssumeUniversal);
        Assert.InRange((through - last).TotalSeconds, -2, 2);
        Assert.DoesNotContain("genuine all-clear", answer, StringComparison.Ordinal);
    }

    /// <summary>#13447: a past range is explained by its own newest run, a range that ends now by the newest of all. Darling's twin has the same cases.</summary>
    [Theory]
    [InlineData("SUCCESS", "PERMISSIONS", 3, "empty")]
    [InlineData("PERMISSIONS", "SUCCESS", 3, "precondition")]
    [InlineData(null, "PERMISSIONS", 3, "unavailable")]
    [InlineData("SUCCESS", "PERMISSIONS", 0, "precondition")]
    [InlineData("SUCCESS", "PERMISSIONS", 3, "empty", "tempdb_stats")]
    [InlineData("PERMISSIONS", "SUCCESS", 3, "precondition", "tempdb_stats")]
    [InlineData("SUCCESS", "SUCCESS", 3, "empty", "deadlocks", "SESSION_MISSING")]
    [InlineData("SUCCESS", "PERMISSIONS", 3, "empty", "deadlocks", "PERMISSIONS", true)]
    public async Task APastRange_IsExplainedByItsOwnRuns_NotByTodays(string? then, string today, int endedDaysAgo, string status, string collector = "deadlocks",
        string? atItsEnd = null, bool readBackAfterIt = false)
    {
        var end = DateTime.UtcNow.AddDays(-endedDaysAgo).AddSeconds(-30);
        for (var minutes = 0; minutes <= 180; minutes += 15)
        {
            await SeedCollectionLogAsync("cpu_utilization", end.AddMinutes(-minutes), "SUCCESS", rows: 0);
            if (then is not null)
            {
                /* The refused end is longer than the gap the judge forgives. */
                await SeedCollectionLogAsync(collector, end.AddMinutes(-minutes), minutes <= 60 && atItsEnd is not null ? atItsEnd : then, rows: 0);
            }
        }

        if (readBackAfterIt)
        {
            await SeedCollectionLogAsync(collector, end.AddMinutes(5), "SUCCESS", rows: 0);
        }

        await SeedCollectionLogAsync(collector, DateTime.UtcNow, today, rows: 0);
        var asOf = endedDaysAgo == 0 ? null : end.ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture);

        var service = new LocalDataService(_duckDb);
        var answer = collector == "deadlocks"
            ? await McpBlockingTools.GetDeadlocks(service, _serverManager, ServerName, 2, as_of: asOf)
            : await McpHotspotTools.AnalyzeWindow(service, _serverManager, "tempdb", end.AddHours(-2).ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture), asOf!, ServerName);

        Assert.True(status == JsonDocument.Parse(answer).RootElement.GetProperty("status").GetString(), answer);
        Assert.Equal(then is null, answer.Contains("did not run in this range", StringComparison.Ordinal));
        Assert.Equal(atItsEnd is not null && !readBackAfterIt, answer.Contains(" was watched, and nothing was found in it.", StringComparison.Ordinal));
        Assert.Equal(status == "precondition" && endedDaysAgo != 0, answer.Contains("In this range ", StringComparison.Ordinal));
    }

    /// <summary>
    /// #13030: a good CPU run is no evidence about blocking. The offline answer names the collector that did not run, or the time blocking was
    /// last watched, through the event list and through a window wrapper, which adds no second notice.
    /// </summary>
    [Theory]
    [InlineData("blocked_process_reports", false)]
    [InlineData("blocked_process_reports", true)]
    [InlineData("memory_trend", false)]
    [InlineData("analysis_findings", false)]
    public async Task OfflineServer_WhoseOwnCollectorStoppedOrNeverRan_ClaimsOnlyWhatItWatched(string family, bool ranEarlier)
    {
        await SeedCollectionLogAsync("cpu_utilization", DateTime.UtcNow.AddHours(-3), "SUCCESS", rows: 0);
        await SeedMemoryAsync(DateTime.UtcNow.AddHours(-48));
        var ownRun = DateTime.UtcNow.AddHours(-10);
        if (ranEarlier)
        {
            await SeedCollectionLogAsync("blocked_process_report", ownRun, "SUCCESS", rows: 0);
        }

        var service = new LocalDataService(_duckDb);
        ServerResolver.WireOfflineLookups(service, _serverManager);
        var answer = family switch
        {
            "blocked_process_reports" => await McpBlockingTools.GetBlockedProcessReports(service, _serverManager, ServerName, 24),
            "analysis_findings" => await McpAnalysisTools.GetAnalysisFindings(new AnalysisService(_duckDb) { MinimumDataHours = 0 }, _serverManager, ServerName, 24),
            _ => await McpMemoryTools.GetMemoryTrend(service, _serverManager, ServerName, 24),
        };

        var root = JsonDocument.Parse(answer).RootElement;
        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.StartsWith(ServerName + " is offline: ", message, StringComparison.Ordinal);
        if (ranEarlier)
        {
            var at = ownRun.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
            Assert.EndsWith("Nothing was recorded through the last collection at " + at + ". Nothing after that is known.", message, StringComparison.Ordinal);
            return;
        }

        Assert.EndsWith("collector did not run in this range, so nothing was watched.", message, StringComparison.Ordinal);
        Assert.DoesNotContain("Nothing was recorded through", answer, StringComparison.Ordinal);
        Assert.False(root.TryGetProperty("collected_through", out _));
        Assert.DoesNotContain("window_truncated", answer, StringComparison.Ordinal);
    }

    private const string UnavailableEnvelope = "{\"status\":\"unavailable\",\"message\":\"The procedure stats collector has not run in this window.\"}";

    /// <summary>#7724: an <c>unavailable</c> answer for a server that is offline as of the window end gets the offline lead in front of its message, and stays <c>unavailable</c>.</summary>
    [Fact]
    public async Task WithOfflineLead_OfflineServer_PutsTheLeadBeforeTheMessage()
    {
        await SeedAsync(DateTime.UtcNow.AddDays(-3));
        await SeedCollectionLogAsync("wait_stats", DateTime.UtcNow.AddMinutes(-1), "ERROR");
        var service = new LocalDataService(_duckDb);
        ServerResolver.WireOfflineLookups(service, _serverManager);

        var answer = await McpQueryTools.WithOfflineLeadAsync(service, _serverId, DateTime.UtcNow, UnavailableEnvelope);

        var root = JsonDocument.Parse(answer).RootElement;
        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.StartsWith(ServerName + " is offline: the store has had no successful collection from it since ", message, StringComparison.Ordinal);
        Assert.EndsWith(" The procedure stats collector has not run in this window.", message, StringComparison.Ordinal);
        Assert.True(message.IndexOf(" is offline: ", StringComparison.Ordinal) < message.IndexOf("The procedure stats collector", StringComparison.Ordinal));
    }

    /// <summary>#7724: a server that is not offline gets its envelope back byte for byte.</summary>
    [Fact]
    public async Task WithOfflineLead_ServerCollectedJustNow_ReturnsTheAnswerUnchanged()
    {
        await SeedAsync(DateTime.UtcNow.AddMinutes(-1));
        var service = new LocalDataService(_duckDb);
        ServerResolver.WireOfflineLookups(service, _serverManager);

        Assert.Equal(UnavailableEnvelope, await McpQueryTools.WithOfflineLeadAsync(service, _serverId, DateTime.UtcNow, UnavailableEnvelope));
    }

    /// <summary>#7724: only an <c>unavailable</c> answer takes the lead. An <c>empty</c> answer, a data answer and an answer that does not parse or has no string message are left alone, offline server or not.</summary>
    [Theory]
    [InlineData("{\"status\":\"empty\",\"message\":\"No procedure ran.\"}")]
    [InlineData("{\"status\":\"ok\",\"message\":\"Top procedures.\",\"rows\":[]}")]
    [InlineData("{\"rows\":[]}")]
    [InlineData("{\"status\":\"unavailable\"}")]
    [InlineData("{\"status\":\"unavailable\",\"message\":42}")]
    [InlineData("{\"status\":\"unavailable\",\"message\":\"cut off")]
    [InlineData("not json at all")]
    [InlineData("")]
    public async Task WithOfflineLead_OfflineServer_LeavesEveryOtherAnswerUnchanged(string answer)
    {
        await SeedAsync(DateTime.UtcNow.AddDays(-3));
        await SeedCollectionLogAsync("wait_stats", DateTime.UtcNow.AddMinutes(-1), "ERROR");
        var service = new LocalDataService(_duckDb);
        ServerResolver.WireOfflineLookups(service, _serverManager);

        Assert.Equal(answer, await McpQueryTools.WithOfflineLeadAsync(service, _serverId, DateTime.UtcNow, answer));
    }

    /// <summary>#7724: the Top Procedures tool itself. A server offline as of the window end, with no procedure stats in the window, answers <c>unavailable</c> with the offline lead first.</summary>
    [Fact]
    public async Task TopProcedures_OnAnOfflineServerWithNoProcedureStats_OpensWithTheOfflineLead()
    {
        await SeedAsync(DateTime.UtcNow.AddDays(-3));
        await SeedCollectionLogAsync("wait_stats", DateTime.UtcNow.AddMinutes(-1), "ERROR");
        var service = new LocalDataService(_duckDb);
        ServerResolver.WireOfflineLookups(service, _serverManager);

        var root = JsonDocument.Parse(await McpQueryTools.GetTopProceduresByCpu(service, _serverManager, ServerName, 4)).RootElement;

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        Assert.StartsWith(ServerName + " is offline: ", root.GetProperty("message").GetString(), StringComparison.Ordinal);
    }

    [Theory]
    [MemberData(nameof(Families))]
    public async Task ServerCollectedJustNow_KeepsItsTrueNegativeEmpty(string family)
    {
        await SeedAsync(DateTime.UtcNow.AddMinutes(-1));

        var root = JsonDocument.Parse(await ReadAsync(family)).RootElement;

        Assert.Equal("empty", root.GetProperty("status").GetString());
    }

    /// <summary>An <c>as_of</c> window that ends inside collected history is a true negative even though the server has gone quiet since.</summary>
    [Fact]
    public async Task AsOfInsideCollectedHistory_StaysEmpty_WhileANewerWindowIsUnavailable()
    {
        var lastSuccess = DateTime.UtcNow.AddDays(-3);
        await SeedAsync(lastSuccess);
        for (var run = lastSuccess.AddMinutes(-315); run <= lastSuccess.AddHours(-1); run = run.AddMinutes(15))
        {
            await SeedCollectionLogAsync("deadlocks", run, "SUCCESS");
        }

        var service = new LocalDataService(_duckDb);

        var inside = JsonDocument.Parse(await McpBlockingTools.GetDeadlocks(
            service, _serverManager, ServerName, 4, as_of: lastSuccess.AddHours(-1).ToString("o"))).RootElement;
        var after = JsonDocument.Parse(await McpBlockingTools.GetDeadlocks(
            service, _serverManager, ServerName, 4, as_of: lastSuccess.AddHours(2).ToString("o"))).RootElement;

        Assert.Equal("empty", inside.GetProperty("status").GetString());
        Assert.Equal("unavailable", after.GetProperty("status").GetString());
    }

    /// <summary>#7459: "nothing collected in this window" says unavailable by itself, and on a server that has stopped being collected it still says why.</summary>
    [Fact]
    public async Task HeatmapWithNothingCollectedInTheWindow_OnAnOfflineServer_SaysItIsOffline()
    {
        await SeedAsync(DateTime.UtcNow.AddDays(-3));
        var service = new LocalDataService(_duckDb);
        ServerResolver.WireOfflineLookups(service, _serverManager);

        var root = JsonDocument.Parse(await McpQueryTools.GetQueryHeatmap(service, _serverManager, ServerName, 1)).RootElement;

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.StartsWith(ServerName + " is offline: ", message, StringComparison.Ordinal);
        Assert.DoesNotContain("Widen hours_back", message, StringComparison.Ordinal);
    }

    /// <summary>A server with no successful collection on record keeps the tools' own answers (never collected is not offline).</summary>
    [Fact]
    public async Task ServerNeverCollected_IsNotCalledOffline()
    {
        var root = JsonDocument.Parse(await ReadAsync("deadlocks")).RootElement;

        /* #10250: the tool's own answer for a collector that never ran is `unavailable` (not an all-clear), and it is not the offline lead. */
        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains("NOT an all-clear", message, StringComparison.Ordinal);
        Assert.DoesNotContain("is offline", message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A server that has only ever logged failed runs has no SUCCESS row to find, and its failed rows say the collectors have reached it
    /// and been refused (#8464): Darling reads it Offline whatever its registration's age, and Lite answers the same, <c>unavailable</c> with
    /// the lead that sends the reader to the collectors' errors, for a server added before the retention horizon and for one added minutes
    /// ago alike. A server with no row at all keeps the tools' own answer.
    /// </summary>
    [Theory]
    [InlineData(-400, "unavailable")]
    [InlineData(-0.01, "unavailable")]
    public async Task ServerNeverSucceeded_IsOffline_WhateverItsAge(double addedDaysAgo, string expected)
    {
        var name = "OfflineNeverSucceeded" + Guid.NewGuid().ToString("N")[..6];
        var server = new ServerConnection
        {
            Id = Guid.NewGuid().ToString(), ServerName = name, IsEnabled = true, CreatedDate = DateTime.Now.AddDays(addedDaysAgo),
        };
        _serverManager.AddServer(server);
        var id = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        await SeedCollectionLogAsync("wait_stats", DateTime.UtcNow.AddMinutes(-1), "ERROR", id, name);
        var service = new LocalDataService(_duckDb);
        ServerResolver.WireOfflineLookups(service, _serverManager);

        var root = JsonDocument.Parse(await McpBlockingTools.GetDeadlocks(service, _serverManager, name, 4)).RootElement;

        Assert.Equal(expected, root.GetProperty("status").GetString());
        if (expected == "unavailable")
        {
            Assert.StartsWith(name + " is offline: its collectors run and every collection fails", root.GetProperty("message").GetString(), StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The analysis reads run their window probe on a <see cref="LocalDataService"/> of their own, not the host's. A server with only failed
    /// runs must answer <c>unavailable</c> there too, as Darling's <c>get_analysis_findings</c> does, whether it was added 400 days ago or
    /// minutes ago (#8464).
    /// </summary>
    [Theory]
    [InlineData(-400, "unavailable")]
    [InlineData(-0.01, "unavailable")]
    public async Task AnalysisFindings_ForAServerThatNeverSucceeded_AreOffline_WhateverItsAge(double addedDaysAgo, string expected)
    {
        var name = "OfflineAnalysis" + Guid.NewGuid().ToString("N")[..6];
        var server = new ServerConnection
        {
            Id = Guid.NewGuid().ToString(), ServerName = name, IsEnabled = true, CreatedDate = DateTime.Now.AddDays(addedDaysAgo),
        };
        _serverManager.AddServer(server);
        var id = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        await SeedCollectionLogAsync("wait_stats", DateTime.UtcNow.AddMinutes(-1), "ERROR", id, name);

        var root = JsonDocument.Parse(await McpAnalysisTools.GetAnalysisFindings(
            new AnalysisService(_duckDb) { MinimumDataHours = 0 }, _serverManager, name, 4)).RootElement;

        Assert.Equal(expected, root.GetProperty("status").GetString());
        if (expected == "unavailable")
        {
            Assert.StartsWith(name + " is offline: its collectors run and every collection fails", root.GetProperty("message").GetString(), StringComparison.Ordinal);
        }
    }

    /// <summary>The host wires the registration lookup onto the data service it serves, so a tool call reaches it with no per-call setup.</summary>
    [Fact]
    public void McpHost_WiresTheRegistrationLookup_OntoItsDataService()
    {
        var service = new LocalDataService(_duckDb);
        Assert.Null(service.RegisteredAtUtcLookup);

        _ = new McpHostService(
            service, _serverManager, new MuteRuleService(new AlertWebhookCancelTests.NoMuteRules(), new AppLoggerAdapter<MuteRuleService>()),
            _duckDb, 0, DispatchProxy.Create<IInvestigationRequestStore, McpHostGateLiveTests.NoStore>(), "t", false);

        Assert.NotNull(service.RegisteredAtUtcLookup!(_serverId));
        Assert.Null(service.RegisteredAtUtcLookup(-1));
        Assert.Equal(ServerName, service.ServerDisplayNameLookup!(_serverId));
        Assert.Null(service.ServerDisplayNameLookup(-1));
    }

    /// <summary>
    /// #13036: a past range that nothing watched, or that the run history no longer covers, gets that fact alone. A server that never stored a
    /// plan correction row still says so first.
    /// </summary>
    [Theory]
    [InlineData("waiting_tasks", "waiting_tasks", true, false)]
    [InlineData("plan_corrections", "plan_correction", true, false)]
    [InlineData("waiting_tasks", "waiting_tasks", true, true)]
    [InlineData("plan_corrections", "plan_correction", true, true)]
    [InlineData("plan_corrections", "plan_correction", false, true)]
    public async Task ARangeNothingWatched_SaysOnlyThat_UnlessNoCycleWasEverStored(string family, string collector, bool stored, bool ranBefore)
    {
        var name = "OldRange" + Guid.NewGuid().ToString("N")[..6];
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = name, IsEnabled = true, CreatedDate = DateTime.Now.AddDays(-30) };
        _serverManager.AddServer(server);
        var id = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        var asOf = DateTime.UtcNow.AddDays(-3);
        await SeedCollectionLogAsync(collector, DateTime.UtcNow.AddHours(-1), "SUCCESS", id, name, rows: stored ? 5 : 0);
        if (ranBefore)
        {
            await SeedCollectionLogAsync(collector, asOf.AddHours(-24), "SUCCESS", id, name, rows: 0);
        }

        if (family == "plan_corrections" && stored)
        {
            using var readLock = _duckDb.AcquireReadLock();
            using var cmd = (await SeedConnectionAsync()).CreateCommand();
            cmd.CommandText = "INSERT INTO plan_correction (collection_id, collection_time, server_id, server_name, database_name) VALUES ($1, $2, $3, $4, 'AppDb')";
            cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
            cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified) });
            cmd.Parameters.Add(new DuckDBParameter { Value = id });
            cmd.Parameters.Add(new DuckDBParameter { Value = name });
            await cmd.ExecuteNonQueryAsync();
        }

        var service = new LocalDataService(_duckDb);
        ServerResolver.WireOfflineLookups(service, _serverManager);
        var past = asOf.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
        var answer = family == "waiting_tasks"
            ? await McpWaitTools.GetWaitingTasks(service, _serverManager, name, 4, as_of: past)
            : await McpPlanCorrectionTools.GetPlanCorrections(service, _serverManager, name, 4, as_of: past);

        var message = JsonDocument.Parse(answer).RootElement.GetProperty("message").GetString()!;
        var sentence = ranBefore
            ? $"The {collector} collector did not run in this range, so nothing was watched."
            : "The run history no longer covers this range, so it cannot show whether anything was watched.";
        if (stored)
        {
            Assert.Equal(sentence, message);
            return;
        }

        Assert.Contains("has not stored a cycle", message, StringComparison.Ordinal);
        Assert.EndsWith(" " + sentence, message, StringComparison.Ordinal);
    }

    private async Task<string> ReadAsync(string family)
    {
        var service = new LocalDataService(_duckDb);
        ServerResolver.WireOfflineLookups(service, _serverManager);
        return family switch
        {
            "memory_trend" => await McpMemoryTools.GetMemoryTrend(service, _serverManager, ServerName, 4),
            "query_duration_trend" => await McpQueryTools.GetQueryDurationTrend(service, _serverManager, ServerName, 4),
            "deadlocks" => await McpBlockingTools.GetDeadlocks(service, _serverManager, ServerName, 4),
            "blocked_process_reports" => await McpBlockingTools.GetBlockedProcessReports(service, _serverManager, ServerName, 4),
            "active_queries" => await McpSessionTools.GetActiveQueries(service, _serverManager, ServerName, 4),
            "waiting_tasks" => await McpWaitTools.GetWaitingTasks(service, _serverManager, ServerName, 4),
            "server_config_changes" => await McpConfigHistoryTools.GetServerConfigChanges(service, _serverManager, ServerName, 4),
            "default_trace_events" => await McpDefaultTraceTools.GetDefaultTraceEvents(service, _serverManager, ServerName, 4),
            "long_query_completions" => await McpLongQueryTools.GetLongQueryCompletions(service, _serverManager, ServerName, 4),
            "memory_pressure_events" => await McpMemoryTools.GetMemoryPressureEvents(service, _serverManager, ServerName, 4),
            "plan_corrections" => await McpPlanCorrectionTools.GetPlanCorrections(service, _serverManager, ServerName, 4),
            "cpu_by_database" => await McpWhoDroveItTools.GetCpuByDatabase(service, _serverManager, ServerName, 4),
            "blocking_stats" => await McpHealthTools.GetBlockingStats(service, _serverManager, ServerName, 4),
            _ => throw new ArgumentOutOfRangeException(nameof(family), family, null),
        };
    }

    /// <summary>
    /// The server's last successful run at <paramref name="lastSuccessUtc"/> for every collector the cases read, plus one row of
    /// memory and query history 48 hours back so the trend tools' "has been sampled before" answer (a quiet window) is the one in play.
    /// </summary>
    private async Task SeedAsync(DateTime lastSuccessUtc, long rows = 1)
    {
        foreach (var collector in new[]
        {
            "cpu_utilization", "memory_stats", "query_stats", "deadlocks", "blocked_process_report", "query_snapshots", "waiting_tasks",
            "server_config", "default_trace_events", "long_query_completions", "memory_pressure_events", "plan_correction", "wait_stats",
        })
        {
            await SeedCollectionLogAsync(collector, lastSuccessUtc, "SUCCESS", rows: rows);
        }

        await SeedMemoryAsync(DateTime.UtcNow.AddHours(-48));
        await SeedQueryAsync(DateTime.UtcNow.AddHours(-48));
    }

    private async Task SeedCollectionLogAsync(string collector, DateTime collectionTimeUtc, string status, int? serverId = null, string? serverName = null, long rows = 1)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, $4, $5, 10, $6, $7)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId ?? _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverName ?? ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = collector });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new DuckDBParameter { Value = status });
        cmd.Parameters.Add(new DuckDBParameter { Value = rows });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<DuckDBConnection> SeedConnectionAsync()
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        return _seedConn;
    }

    private async Task SeedMemoryAsync(DateTime collectionTimeUtc)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO memory_stats
    (collection_id, collection_time, server_id, server_name,
     total_physical_memory_mb, available_physical_memory_mb,
     target_server_memory_mb, total_server_memory_mb, buffer_pool_mb, plan_cache_mb)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = 65536.0 });
        cmd.Parameters.Add(new DuckDBParameter { Value = 8192.0 });
        cmd.Parameters.Add(new DuckDBParameter { Value = 49152.0 });
        cmd.Parameters.Add(new DuckDBParameter { Value = 40000.0 });
        cmd.Parameters.Add(new DuckDBParameter { Value = 35000.0 });
        cmd.Parameters.Add(new DuckDBParameter { Value = 5000.0 });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task SeedQueryAsync(DateTime collectionTimeUtc)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_hash, sql_handle, last_execution_time, delta_execution_count,
     delta_worker_time, delta_elapsed_time, query_text)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)";
        var naive = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified);
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = naive });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = "AppDb" });
        cmd.Parameters.Add(new DuckDBParameter { Value = "0xOFFLINEEMPTYHASH" });
        cmd.Parameters.Add(new DuckDBParameter { Value = "0xSQLH" });
        cmd.Parameters.Add(new DuckDBParameter { Value = naive });
        cmd.Parameters.Add(new DuckDBParameter { Value = 10L });
        cmd.Parameters.Add(new DuckDBParameter { Value = 10000L });
        cmd.Parameters.Add(new DuckDBParameter { Value = 20000L });
        cmd.Parameters.Add(new DuckDBParameter { Value = "SELECT * FROM Orders" });
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>#14491: a server that stopped arriving a month ago is offline, whatever its history is too short for.</summary>
    [Fact]
    public async Task AnalyzeServer_OnAServerLastCollectedAMonthAgo_AnswersUnavailable_WithTheOfflineHint()
    {
        var lastCollection = DateTime.UtcNow.AddDays(-30);
        await SeedCollectionLogAsync("wait_stats", lastCollection, "SUCCESS");

        using var answer = JsonDocument.Parse(await McpAnalysisTools.AnalyzeServer(
            new AnalysisService(_duckDb), _serverManager, cancellationToken: TestContext.Current.CancellationToken));
        var root = answer.RootElement;

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        Assert.Equal(ServerName, root.GetProperty("server").GetString());
        Assert.True(root.GetProperty("hints").GetProperty("server_offline").GetBoolean());
        Assert.Contains(
            lastCollection.ToString("yyyy-MM-dd HH:mm", System.Globalization.CultureInfo.InvariantCulture),
            root.GetProperty("message").GetString()!, StringComparison.Ordinal);

        /* The server is offline now, which is no answer about a past window. */
        using var past = JsonDocument.Parse(await McpAnalysisTools.AnalyzeServer(
            new AnalysisService(_duckDb), _serverManager, as_of: DateTime.UtcNow.AddDays(-5).ToString("o", System.Globalization.CultureInfo.InvariantCulture),
            cancellationToken: TestContext.Current.CancellationToken));
        Assert.Equal("insufficient_data", past.RootElement.GetProperty("status").GetString());
    }

    /// <summary>#14491: a server that is being collected and is only young keeps <c>insufficient_data</c>.</summary>
    [Fact]
    public async Task AnalyzeServer_OnACollectedServerWithTooLittleHistory_StaysInsufficientData()
    {
        await SeedCollectionLogAsync("wait_stats", DateTime.UtcNow.AddMinutes(-1), "SUCCESS");

        using var answer = JsonDocument.Parse(await McpAnalysisTools.AnalyzeServer(
            new AnalysisService(_duckDb), _serverManager, cancellationToken: TestContext.Current.CancellationToken));

        Assert.Equal("insufficient_data", answer.RootElement.GetProperty("status").GetString());
        Assert.False(answer.RootElement.TryGetProperty("hints", out _));
    }
}
