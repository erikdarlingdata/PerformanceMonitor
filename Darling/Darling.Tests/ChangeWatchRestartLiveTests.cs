/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.ChangeWatch;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.ChangeWatchLiveTests;

namespace Darling.Tests;

/// <summary>
/// #10253. A restart of the instance is a Change Watch change of its own, read from the <c>server_properties</c> snapshots and dated at the start time, with the
/// resize that came with it named in its text. A watch whose compared windows hold a restart compares nothing across it, so a cold plan cache cannot move a
/// duration measure, and a server setting found across a restart is dated at the restart in Change Watch only.
/// </summary>
/* #1776 own-store: the facts share one scratch database of this class, emptied before each (RunAsync), so the class is deliberately NOT [Collection("live-postgres")]. */
public sealed class ChangeWatchRestartLiveTests(SharedScratchStore shared) : IClassFixture<SharedScratchStore>
{
    /// <summary>Hides the imported RunAsync, which mints a database per call: this one empties the class's store first.</summary>
    private async Task RunAsync(bool agentRoute, Func<Harness, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the change watch live tests.");
        var ct = TestContext.Current.CancellationToken;
        await RunOnAsync(await shared.ResetAsync(baseConnectionString!, ct), agentRoute, body, ct);
    }

    /* A duration counts as moved only when it added 60 seconds in the after window, so the lab runs each query 1,000 times as often as its seed says. */
    private const long LabScale = 1_000;
    private const string MemorySetting = "max server memory (MB)";

    private static DateTime Naive(DateTime time) => ChangeWatchDetectionLiveTests.Naive(time);

    private static string Stamp(DateTime time) => ChangeWatchDetectionLiveTests.Stamp(time);

    private static Task ServerConfigAsync(NpgsqlConnection c, DateTime at, string name, long value, CancellationToken ct) =>
        ChangeWatchDetectionLiveTests.ServerConfigAsync(c, at, name, value, ct);

    /// <summary>One <c>server_properties</c> snapshot: captured at <paramref name="at"/>, the instance started at <paramref name="startLocal"/> on the server's own clock.</summary>
    private static Task PropertiesAsync(
        NpgsqlConnection c, DateTime at, DateTime startLocal, long memoryMb, int cpuCount, int utcOffsetMinutes, CancellationToken ct) =>
        SeedAsync(c, "server_properties", new Dictionary<string, object>
        {
            ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = Naive(at), ["sqlserver_start_time"] = Naive(startLocal),
            ["physical_memory_mb"] = memoryMb, ["cpu_count"] = cpuCount, ["utc_offset_minutes"] = utcOffsetMinutes,
        }, ct);

    /// <summary>Plan cache rows for one query hash: 30,000 executions in the hour before <paramref name="change"/> at <paramref name="beforeUs"/>, 30,000 in the hour after at <paramref name="afterUs"/>.</summary>
    private static async Task SeedPlanCacheAsync(NpgsqlConnection c, DateTime change, string queryHash, long beforeUs, long afterUs, CancellationToken ct)
    {
        for (var i = 0; i < 6; i++)
        {
            foreach (var (at, avgUs) in new[] { (change.AddMinutes(-55 + (i * 8)), beforeUs), (change.AddMinutes(5 + (i * 8)), afterUs) })
            {
                await SeedAsync(c, "query_stats", new Dictionary<string, object>
                {
                    ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = Naive(at), ["database_name"] = "Sales",
                    ["query_hash"] = queryHash, ["query_plan_hash"] = "0xP1", ["delta_execution_count"] = 5L * LabScale, ["delta_elapsed_time"] = 5L * LabScale * avgUs,
                }, ct);
            }
        }
    }

    private static ChangeWatchChange Setting(DateTime at) =>
        new($"server_config:{MemorySetting}:{Stamp(at)}", "server_config", at, $"server setting {MemorySetting}: Configured value changed from 4096 to 8192");

    private static ChangeWatchChange RestartChange(DateTime at) =>
        new($"restart:{Stamp(at)}", ChangeWatchRestarts.Kind, at, "SQL Server restarted (instance start time " + ChangeWatchRestart.Minute(at) + " UTC)");

    private static async Task<(string Result, long Requests, JsonElement Json)> ClosedWatchAsync(ChangeWatchLiveTests.Harness h, CancellationToken ct)
    {
        var result = (await TextAsync(h.Connection, "SELECT result FROM config.change_watches", ct))!;
        var requests = await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct);
        using var document = JsonDocument.Parse((await TextAsync(h.Connection, "SELECT result_json FROM config.change_watches", ct))!);
        return (result, requests, document.RootElement.Clone());
    }

    /// <summary>
    /// A restart between two config captures, as the field showed it: the instance restarted, memory and cores doubled with it, and the setting that moved with
    /// the resize was first captured minutes after. Detection finds ONE restart change dated at the start time that names the resize, and the setting dated at
    /// the restart with a text that says it was found across one. The watch holds the restart and records without opening a request. The shared diff and the
    /// config change tools still date the setting at its capture.
    /// </summary>
    [Fact]
    public async Task ARestartBetweenTwoConfigCaptures_IsOneChangeDatedAtTheStartTime_AndOpensNoRequest()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-6);
            var restart = h.Now.AddHours(-3);
            var secondCapture = restart.AddMinutes(5);
            await ServerConfigAsync(h.Connection, firstCapture, MemorySetting, 4096, ct);
            await ServerConfigAsync(h.Connection, secondCapture, MemorySetting, 8192, ct);
            await PropertiesAsync(h.Connection, firstCapture, firstCapture.AddDays(-3), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, secondCapture, restart, 131_072, 16, 0, ct);

            var found = await h.NewPass().ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct);

            var restartChange = Assert.Single(found, c => c.Kind == "restart");
            Assert.Equal("restart:" + Stamp(restart), restartChange.Key);
            Assert.Equal(restart, restartChange.ChangeTimeUtc);
            Assert.Contains("resized", restartChange.Description, StringComparison.Ordinal);
            var setting = Assert.Single(found, c => c.Kind == "server_config");
            Assert.Equal($"server_config:{MemorySetting}:{Stamp(secondCapture)}", setting.Key);
            Assert.Equal(restart, setting.ChangeTimeUtc);
            Assert.Contains("found across a restart", setting.Description, StringComparison.Ordinal);

            /* The shared diff, and so the config change tools, keep dating the setting at the capture that first holds it. */
            var snapshots = await DarlingConfigHistoryReader.GetServerConfigSnapshotsAsync(h.Source, ServerId, ct);
            var diffed = Assert.Single(ConfigChangeDiff.DiffServerConfigChanges(snapshots, Naive(firstCapture), Naive(h.Now)));
            Assert.Equal(secondCapture, diffed.ChangeTime);

            await h.Store.RecordChangesAsync(ServerId, ServerName, found, ct);
            await OnTimeRunsAsync(h, ct);
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal(0, requests);
            Assert.Equal("no_data", result);
            Assert.Equal(2, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watch_changes", ct));
            Assert.Equal(restart, (await h.Store.ListAsync(ServerId, null, 10, cancellationToken: ct)).Single().FirstChangeUtc);
            Assert.Equal(
                new[] { "avg_cpu_percent", "query_avg_duration_ms", "total_wait_ms_per_second" },
                json.GetProperty("not_measured").EnumerateArray().Select(n => n.GetProperty("measure").GetString()!).OrderBy(m => m, StringComparer.Ordinal).ToArray());
            Assert.All(json.GetProperty("not_measured").EnumerateArray(),
                n => Assert.Contains("restarted at " + ChangeWatchRestart.Minute(restart) + " UTC", n.GetProperty("reason").GetString(), StringComparison.Ordinal));
            Assert.Equal(0, json.GetProperty("measures").GetArrayLength());
        });
    }

    /// <summary>
    /// A duration that moved from 1 ms to 4 ms is measured and opens a request unless an instance restart lies in the windows the watch compares: the before
    /// window starts an hour before the change and the after window ends an hour after it. The restart here is only in the <c>server_properties</c> snapshots,
    /// not a change of the watch. It is inside the before window (30 minutes before the change), at the change, and inside the after window (30 minutes after
    /// it) and the watch measures nothing, and a restart before the before window (90 minutes before it) leaves the baseline wholly the new instance, so the
    /// watch compares as it does with no restart at all.
    /// </summary>
    [Theory]
    [InlineData(null, "request_opened", 1)]
    [InlineData(-90, "request_opened", 1)]
    [InlineData(-30, "no_data", 0)]
    [InlineData(0, "no_data", 0)]
    [InlineData(30, "no_data", 0)]
    public async Task ADurationThatMoved_IsNotMeasuredWhenARestartLiesInTheComparedWindows(int? restartMinutesFromChange, string expectedResult, int expectedRequests)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-150);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            if (restartMinutesFromChange is { } offset)
            {
                var restart = change.AddMinutes(offset);
                await PropertiesAsync(h.Connection, restart.AddHours(-6), restart.AddDays(-3), 65_536, 8, 0, ct);
                await PropertiesAsync(h.Connection, restart.AddMinutes(2), restart, 65_536, 8, 0, ct);
            }

            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);

            await OnTimeRunsAsync(h, ct);
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal(expectedRequests, requests);
            Assert.Equal(expectedResult, result);
            if (expectedResult == "no_data")
            {
                Assert.Equal(0, json.GetProperty("measures").GetArrayLength());
                Assert.Contains(json.GetProperty("not_measured").EnumerateArray(),
                    n => n.GetProperty("measure").GetString() == "query_avg_duration_ms" && n.GetProperty("reason").GetString()!.Contains("restarted at", StringComparison.Ordinal));
            }
            else
            {
                Assert.Contains(json.GetProperty("measures").EnumerateArray(), m => m.GetProperty("measure").GetString() == "query_avg_duration_ms:Sales:0xA1");
            }
        });
    }

    /// <summary>
    /// A restart the watch itself holds voids the comparison with no snapshot to read, so a watch still does not compare across a restart once the snapshots are
    /// gone. The restart alone (a watch of one restart) records without a request, and so does a setting a person changed twenty minutes before the restart.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARestartTheWatchHolds_IsNotComparedAcross_WithOrWithoutAnotherChange(bool withSetting)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-150);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            var changes = withSetting ? new[] { Setting(change), RestartChange(change.AddMinutes(20)) } : new[] { RestartChange(change) };
            await h.Store.RecordChangesAsync(ServerId, ServerName, changes, ct);

            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal(0, requests);
            Assert.Equal("no_data", result);
            Assert.Equal(0, json.GetProperty("measures").GetArrayLength());
            Assert.Equal(3, json.GetProperty("not_measured").GetArrayLength());
        });
    }

    /// <summary>
    /// One restart gives ONE change that names the resize when memory or cores moved with it, not one change per property. A restart that moved neither names
    /// no resize.
    /// </summary>
    [Theory]
    [InlineData(65_536L, 65_536L, 8, 8, "SQL Server restarted (instance start time", "resized")]
    [InlineData(65_536L, 131_072L, 8, 8, "and was resized: memory 65536 MB to 131072 MB", "cores")]
    [InlineData(131_072L, 65_536L, 16, 16, "and was resized: memory 131072 MB to 65536 MB", "cores")]
    [InlineData(65_536L, 65_536L, 8, 16, "and was resized: cores 8 to 16", "memory")]
    [InlineData(65_536L, 131_072L, 8, 16, "and was resized: memory 65536 MB to 131072 MB, cores 8 to 16", "zzz")]
    public async Task ARestartThatMovedMemoryOrCores_IsOneChange_ThatNamesTheResize(long memoryBefore, long memoryAfter, int coresBefore, int coresAfter, string expected, string absent)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-6);
            var restart = h.Now.AddHours(-3);
            await PropertiesAsync(h.Connection, firstCapture, firstCapture.AddDays(-3), memoryBefore, coresBefore, 0, ct);
            await PropertiesAsync(h.Connection, restart.AddMinutes(2), restart, memoryAfter, coresAfter, 0, ct);

            var found = await h.NewPass().ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct);

            var change = Assert.Single(found);
            Assert.Equal("restart", change.Kind);
            Assert.Equal("restart:" + Stamp(restart), change.Key);
            Assert.Contains(expected, change.Description, StringComparison.Ordinal);
            Assert.DoesNotContain(absent, change.Description, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// A setting that moved between two captures with NO restart between them (the start time is the same in both snapshots, or the server has no
    /// <c>server_properties</c> rows at all) is dated at its capture and says nothing about a restart, and no restart change is recorded.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ASettingWithNoRestart_IsDatedAtItsCapture_AndNoRestartIsRecorded(bool withSnapshots)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-6);
            var secondCapture = h.Now.AddHours(-3);
            await ServerConfigAsync(h.Connection, firstCapture, MemorySetting, 4096, ct);
            await ServerConfigAsync(h.Connection, secondCapture, MemorySetting, 8192, ct);
            if (withSnapshots)
            {
                await PropertiesAsync(h.Connection, firstCapture, firstCapture.AddDays(-3), 65_536, 8, 0, ct);
                await PropertiesAsync(h.Connection, secondCapture, firstCapture.AddDays(-3), 65_536, 8, 0, ct);
            }

            var found = await h.NewPass().ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct);

            var setting = Assert.Single(found);
            Assert.Equal("server_config", setting.Kind);
            Assert.Equal(secondCapture, setting.ChangeTimeUtc);
            Assert.DoesNotContain("restart", setting.Description, StringComparison.OrdinalIgnoreCase);
        });
    }

    /// <summary>
    /// <c>sqlserver_start_time</c> is the server's own wall clock, so a server five hours behind UTC that started at 22:00 its time started at 03:00 UTC, and the
    /// restart is dated there.
    /// </summary>
    [Fact]
    public async Task AStartTimeOnTheServersOwnClock_IsDatedInUtc()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-6);
            var restartUtc = h.Now.AddHours(-3);
            await PropertiesAsync(h.Connection, firstCapture, firstCapture.AddDays(-3).AddHours(-5), 65_536, 8, -300, ct);
            await PropertiesAsync(h.Connection, restartUtc.AddMinutes(2), restartUtc.AddHours(-5), 65_536, 8, -300, ct);

            var found = await h.NewPass().ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct);

            var change = Assert.Single(found);
            Assert.Equal(restartUtc, change.ChangeTimeUtc);
            Assert.Equal("restart:" + Stamp(restartUtc), change.Key);
        });
    }

    /// <summary>
    /// A start time older than the previous snapshot's is another node of the target answering (a listener behind replicas), never a restart: the instance that
    /// started later was already seen, so nothing records.
    /// </summary>
    [Fact]
    public async Task AStartTimeOlderThanThePreviousSnapshot_IsAnotherNodeAnswering_AndNoRestart()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-6);
            var secondCapture = h.Now.AddHours(-3);
            await PropertiesAsync(h.Connection, firstCapture, firstCapture.AddDays(-3), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, secondCapture, firstCapture.AddDays(-9), 131_072, 16, 0, ct);

            Assert.Empty(await h.NewPass().ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct));
        });
    }

    /// <summary>
    /// A start time that is past every one seen, yet not after the previous snapshot, is a restart of a node that was not answering (the previous snapshot came
    /// from the other node): one restart change dated at the capture that first showed it, which says when it was seen.
    /// </summary>
    [Fact]
    public async Task ARestartOfTheNodeThatWasNotAnswering_IsDatedAtTheCaptureThatShowedIt()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-6);
            var secondCapture = h.Now.AddHours(-3);
            var restart = firstCapture.AddHours(-1);
            await PropertiesAsync(h.Connection, firstCapture, firstCapture.AddDays(-9), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, secondCapture, restart, 65_536, 8, 0, ct);

            var found = await h.NewPass().ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct);

            var change = Assert.Single(found);
            Assert.Equal(secondCapture, change.ChangeTimeUtc);
            Assert.Equal("restart:" + Stamp(restart), change.Key);
            Assert.Contains("first seen at " + ChangeWatchRestart.Minute(secondCapture) + " UTC", change.Description, StringComparison.Ordinal);
        });
    }

    /// <summary>The restart is read once: two reads of the same snapshots give the same change key, so the second records nothing, and a mark past the snapshot finds nothing.</summary>
    [Fact]
    public async Task ARestartIsRecordedOnce_AndAMarkPastItsSnapshotFindsNothing()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-6);
            var restart = h.Now.AddHours(-3);
            var secondCapture = restart.AddMinutes(2);
            await PropertiesAsync(h.Connection, firstCapture, firstCapture.AddDays(-3), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, secondCapture, restart, 65_536, 8, 0, ct);

            var found = await h.NewPass().ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct);
            var readAgain = await h.NewPass().ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, found, ct);
            Assert.Null(await h.Store.RecordChangesAsync(ServerId, ServerName, readAgain, ct));

            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watch_changes WHERE change_kind = 'restart'", ct));
            Assert.Empty(await h.NewPass().ReadChangesAsync(ServerId, secondCapture, h.Now, ct));
        });
    }

    /// <summary>
    /// The marks of the sources are independent. A restart the properties mark has passed is not found again, and a server setting captured after the server
    /// config mark still finds the restart it straddles, so Change Watch dates it there.
    /// </summary>
    [Fact]
    public async Task ARestartThePropertiesMarkHasPassed_IsNotFoundAgain_YetASettingAcrossItIsStillDatedAtIt()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-6);
            var restart = h.Now.AddHours(-3);
            var secondCapture = restart.AddMinutes(5);
            await ServerConfigAsync(h.Connection, firstCapture, MemorySetting, 4096, ct);
            await ServerConfigAsync(h.Connection, secondCapture, MemorySetting, 8192, ct);
            await PropertiesAsync(h.Connection, firstCapture, firstCapture.AddDays(-3), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, secondCapture, restart, 65_536, 8, 0, ct);
            var marks = ChangeWatchStore.MarkSources.ToDictionary(s => s, _ => secondCapture.AddMinutes(1), StringComparer.Ordinal);
            marks["server_config"] = firstCapture.AddMinutes(1);

            var found = await h.NewPass().ReadChangesAsync(ServerId, marks, h.Now, ct);

            Assert.DoesNotContain(found, c => c.Kind == "restart");
            var setting = Assert.Single(found, c => c.Kind == "server_config");
            Assert.Equal(restart, setting.ChangeTimeUtc);
            Assert.Contains("found across a restart", setting.Description, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// A hot add: memory and cores moved between two snapshots that hold the SAME start time. It is ONE resize change dated at the capture that first showed it,
    /// naming what moved. Alone it opens no request even when a measure moved (a duration here goes from 1 ms to 4 ms), and a watch that mixes it with another
    /// change still opens one.
    /// </summary>
    [Theory]
    [InlineData(false, "moved_no_request", 0)]
    [InlineData(true, "request_opened", 1)]
    public async Task AResizeWithNoRestart_IsOneChangeDatedAtTheCapture_AndOpensNoRequestAlone(bool withSetting, string expectedResult, int expectedRequests)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-6);
            var resizeCapture = h.Now.AddMinutes(-150);
            var start = firstCapture.AddDays(-3);
            await PropertiesAsync(h.Connection, firstCapture, start, 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, resizeCapture, start, 131_072, 16, 0, ct);

            var found = await h.NewPass().ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct);

            var resize = Assert.Single(found);
            Assert.Equal(ChangeWatchRestarts.ResizeKind, resize.Kind);
            Assert.Equal("resize:" + Stamp(resizeCapture), resize.Key);
            Assert.Equal(resizeCapture, resize.ChangeTimeUtc);
            Assert.Contains("without a restart", resize.Description, StringComparison.Ordinal);
            Assert.Contains("memory 65536 MB to 131072 MB, cores 8 to 16", resize.Description, StringComparison.Ordinal);

            await SeedPlanCacheAsync(h.Connection, resizeCapture, "0xA1", 1_000, 4_000, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, withSetting ? new[] { resize, Setting(resizeCapture) } : new[] { resize }, ct);
            await OnTimeRunsAsync(h, ct);
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal(expectedResult, result);
            Assert.Equal(expectedRequests, requests);
            Assert.Contains(json.GetProperty("measures").EnumerateArray(),
                m => m.GetProperty("measure").GetString() == "query_avg_duration_ms:Sales:0xA1" && m.GetProperty("moved").GetBoolean());
        });
    }

    /// <summary>
    /// A hot add and then a restart are two changes, a resize dated at the capture that showed it and a restart dated at the start time. The restart names only
    /// what moved since the snapshot before it, so it names no resize when nothing moved with it and names the second resize when something did.
    /// </summary>
    [Theory]
    [InlineData(131_072L, 16, "SQL Server restarted (instance start time", "resized")]
    [InlineData(262_144L, 32, "and was resized: memory 131072 MB to 262144 MB, cores 16 to 32", "zzz")]
    public async Task AHotAddFollowedByARestart_IsTwoChanges_AResizeThenARestart(long memoryAfterRestart, int coresAfterRestart, string expected, string absent)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-8);
            var hotAdd = h.Now.AddHours(-5);
            var restart = h.Now.AddHours(-3);
            var start = firstCapture.AddDays(-3);
            await PropertiesAsync(h.Connection, firstCapture, start, 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, hotAdd, start, 131_072, 16, 0, ct);
            await PropertiesAsync(h.Connection, restart.AddMinutes(2), restart, memoryAfterRestart, coresAfterRestart, 0, ct);

            var found = await h.NewPass().ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct);

            Assert.Equal(2, found.Count);
            var resize = Assert.Single(found, c => c.Kind == ChangeWatchRestarts.ResizeKind);
            Assert.Equal(hotAdd, resize.ChangeTimeUtc);
            Assert.Contains("memory 65536 MB to 131072 MB, cores 8 to 16", resize.Description, StringComparison.Ordinal);
            var restartChange = Assert.Single(found, c => c.Kind == ChangeWatchRestarts.Kind);
            Assert.Equal(restart, restartChange.ChangeTimeUtc);
            Assert.Contains(expected, restartChange.Description, StringComparison.Ordinal);
            Assert.DoesNotContain(absent, restartChange.Description, StringComparison.Ordinal);
        });
    }

    private static async Task SeedAcrossAsync(NpgsqlConnection c, string kind, DateTime first, DateTime second, CancellationToken ct)
    {
        switch (kind)
        {
            case "trace_flag":
                await ChangeWatchDetectionLiveTests.TraceFlagAsync(c, first, 4199, ct);
                await ChangeWatchDetectionLiveTests.TraceFlagAsync(c, second, 4199, ct);
                await ChangeWatchDetectionLiveTests.TraceFlagAsync(c, second, 3226, ct);
                break;
            case "database_config":
                await ChangeWatchDetectionLiveTests.DatabaseConfigAsync(c, first, "Sales", 150, "FULL", ct);
                await ChangeWatchDetectionLiveTests.DatabaseConfigAsync(c, second, "Sales", 160, "FULL", ct);
                break;
            default:
                await ChangeWatchDetectionLiveTests.ScopedConfigAsync(c, first, "Sales", "MAXDOP", "0", ct);
                await ChangeWatchDetectionLiveTests.ScopedConfigAsync(c, second, "Sales", "MAXDOP", "4", ct);
                break;
        }
    }

    /// <summary>
    /// A trace flag, a database setting and a database-scoped setting whose two captures straddle a restart are dated at the restart in Change Watch, the way a
    /// server setting is, and say they were found across one. The key stays the capture's. With no restart between the captures each is dated at its capture and
    /// says nothing about a restart.
    /// </summary>
    [Theory]
    [InlineData("trace_flag", true)]
    [InlineData("trace_flag", false)]
    [InlineData("database_config", true)]
    [InlineData("database_config", false)]
    [InlineData("database_scoped_config", true)]
    [InlineData("database_scoped_config", false)]
    public async Task AChangeOfAnotherKindFoundAcrossARestart_IsDatedAtTheRestart(string kind, bool withRestart)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-6);
            var restart = h.Now.AddHours(-3);
            var secondCapture = restart.AddMinutes(5);
            var start = firstCapture.AddDays(-3);
            await SeedAcrossAsync(h.Connection, kind, firstCapture, secondCapture, ct);
            await PropertiesAsync(h.Connection, firstCapture, start, 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, secondCapture, withRestart ? restart : start, 65_536, 8, 0, ct);

            var found = await h.NewPass().ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct);

            var change = Assert.Single(found, c => c.Kind == kind);
            Assert.EndsWith(Stamp(secondCapture), change.Key, StringComparison.Ordinal);
            if (withRestart)
            {
                Assert.Equal(restart, change.ChangeTimeUtc);
                Assert.Contains($"found across a restart at {ChangeWatchRestart.Minute(restart)} UTC (first captured at {ChangeWatchRestart.Minute(secondCapture)} UTC)",
                    change.Description, StringComparison.Ordinal);
                Assert.Single(found, c => c.Kind == ChangeWatchRestarts.Kind);
            }
            else
            {
                Assert.Equal(secondCapture, change.ChangeTimeUtc);
                Assert.DoesNotContain("restart", change.Description, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain(found, c => c.Kind == ChangeWatchRestarts.Kind);
            }
        });
    }

    /// <summary>
    /// The week-earlier window. A duration that went from 1 ms to 4 ms is also 4 ms in the same hour a week earlier, so with that comparison measured the measure
    /// does not move and the watch is flat. A plain restart between that window and the hour before (three days before the change) leaves the comparison as it
    /// is, so the watch is still flat. A restart inside the week-earlier window, a restart that moved memory or cores after it, and a hot add after it began
    /// leave that comparison not measured with the event as the reason, and the measure then keeps its numbers against the hour before and is NOT counted as
    /// moved on them alone, so the watch is flat and opens no request. A restart at or before that window's start, even one first captured after the window
    /// began, or none, leaves the comparison as it is.
    /// </summary>
    [Theory]
    [InlineData(null, false, false, false)]
    [InlineData(-8 * 24 * 60, false, false, false)]
    [InlineData((-7 * 24 * 60) - 10, false, false, false)]
    [InlineData(-3 * 24 * 60, false, false, false)]
    [InlineData(-3 * 24 * 60, true, false, true)]
    [InlineData((-7 * 24 * 60) + 30, false, false, true)]
    [InlineData(-3 * 24 * 60, false, true, true)]
    [InlineData((-7 * 24 * 60) + 30, false, true, true)]
    public async Task AnInstanceEventUnderTheWeekEarlierWindow_LeavesThatComparisonNotMeasured_AndNeverLoosensTheVerdict(
        int? eventMinutesFromChange, bool restartMovesMemory, bool hotAdd, bool weekNotMeasured)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-150);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await SeedPlanCacheAsync(h.Connection, change.AddDays(-7), "0xA1", 4_000, 4_000, ct);
            DateTime? at = null;
            if (eventMinutesFromChange is { } offset)
            {
                at = change.AddMinutes(offset);
                if (hotAdd)
                {
                    var oldStart = at.Value.AddDays(-30);
                    await PropertiesAsync(h.Connection, at.Value.AddHours(-6), oldStart, 65_536, 8, 0, ct);
                    await PropertiesAsync(h.Connection, at.Value, oldStart, 131_072, 16, 0, ct);
                }
                else
                {
                    await PropertiesAsync(h.Connection, at.Value.AddHours(-6), at.Value.AddDays(-3), 65_536, 8, 0, ct);
                    await PropertiesAsync(h.Connection, at.Value.AddMinutes(offset == (-7 * 24 * 60) - 10 ? 15 : 2), at.Value, restartMovesMemory ? 131_072 : 65_536, 8, 0, ct);
                }
            }

            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);

            await OnTimeRunsAsync(h, ct);
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal("flat", result);
            Assert.Equal(0, requests);
            var weekEntries = json.GetProperty("not_measured").EnumerateArray()
                .Where(n => n.GetProperty("measure").GetString() == "query_avg_duration_ms (week earlier)").ToList();
            if (weekNotMeasured)
            {
                var entry = Assert.Single(weekEntries);
                Assert.Contains(hotAdd ? "resized without a restart" : "restarted at " + ChangeWatchRestart.Minute(at!.Value) + " UTC", entry.GetProperty("reason").GetString(), StringComparison.Ordinal);
                Assert.Contains("not counted as moved on the hour before alone", entry.GetProperty("reason").GetString(), StringComparison.Ordinal);
                var measure = Assert.Single(json.GetProperty("measures").EnumerateArray(), m => m.GetProperty("measure").GetString() == "query_avg_duration_ms:Sales:0xA1");
                Assert.Equal(JsonValueKind.Null, measure.GetProperty("week_earlier").ValueKind);
                Assert.False(measure.GetProperty("moved").GetBoolean());
            }
            else
            {
                Assert.Empty(weekEntries);
                Assert.Equal(0, json.GetProperty("measures").GetArrayLength());
            }
        });
    }

    /// <summary>
    /// Missing week-earlier data for any other reason keeps the rule it had: the measure is compared with the hour before alone and opens a request when it moved.
    /// </summary>
    [Fact]
    public async Task AWeekEarlierWindowWithNoRows_StillComparesWithTheHourBeforeAlone()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-150);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);

            await OnTimeRunsAsync(h, ct);
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal("request_opened", result);
            Assert.Equal(1, requests);
            Assert.DoesNotContain(json.GetProperty("not_measured").EnumerateArray(), n => n.GetProperty("measure").GetString()!.Contains("(week earlier)", StringComparison.Ordinal));
        });
    }

    /// <summary>One <c>cpu_utilization_stats</c> sample a minute over [start, start + 60 minutes] at <paramref name="percent"/>. The server's own clock is
    /// <paramref name="clockFastMinutes"/> fast.</summary>
    private static async Task SeedCpuAsync(NpgsqlConnection c, DateTime start, int percent, CancellationToken ct, int clockFastMinutes = 0)
    {
        for (var minute = 1; minute <= 60; minute++)
        {
            var stamp = Naive(start.AddMinutes(minute + clockFastMinutes));
            await SeedAsync(c, "cpu_utilization_stats", new Dictionary<string, object>
            {
                ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = Naive(start.AddMinutes(minute)),
                ["sample_time"] = stamp, ["sample_time_utc"] = stamp, ["sqlserver_cpu_utilization"] = percent,
            }, ct);
        }
    }

    /// <summary>A server whose clock is wrong by 40 minutes, with high CPU only after the change: each window averages the samples measured in it.</summary>
    [Theory]
    [InlineData(40)]
    [InlineData(-40)]
    public async Task CpuOnAServerWithAWrongClock_IsComparedAtTheTimeItWasMeasured(int clockFastMinutes)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-150);
            foreach (var hour in new[] { -2, -1, 0, 1 })
            {
                await SeedCpuAsync(h.Connection, change.AddHours(hour), hour < 0 ? 20 : 70, ct, clockFastMinutes);
            }

            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);

            await OnTimeRunsAsync(h, ct);
            await h.NewPass().EvaluateDueAsync(ct);

            var (_, _, json) = await ClosedWatchAsync(h, ct);
            var cpu = Assert.Single(json.GetProperty("measures").EnumerateArray(), m => m.GetProperty("measure").GetString() == "avg_cpu_percent");
            Assert.Equal((20.0, 70.0), (cpu.GetProperty("before").GetDouble(), cpu.GetProperty("after").GetDouble()));
        });
    }

    /// <summary>
    /// The week-earlier rule for the wait and CPU measures, which share it with the duration measure. Each moves against the hour before. With the week-earlier
    /// window measured and at the after level the measure does not move and the watch is flat, and at the before level it moves and a request opens (so the
    /// seed does move). A restart that moved memory after the week-earlier window began leaves that window not measured: the measure is recorded with its
    /// before-hour numbers, is NOT counted as moved on them alone, and the watch is flat with no request.
    /// </summary>
    [Theory]
    [InlineData("total_wait_ms_per_second", false, 1_000, "flat", 0, false)]
    [InlineData("total_wait_ms_per_second", false, 100, "request_opened", 1, false)]
    [InlineData("total_wait_ms_per_second", true, 100, "flat", 0, true)]
    [InlineData("avg_cpu_percent", false, 70, "flat", 0, false)]
    [InlineData("avg_cpu_percent", false, 20, "request_opened", 1, false)]
    [InlineData("avg_cpu_percent", true, 20, "flat", 0, true)]
    public async Task AWaitOrCpuMovedAgainstTheHourBefore_IsNotCountedAsMovedWhenTheWeekEarlierWindowIsNotMeasured(
        string measureName, bool restartMovesMemoryAfterTheWeekWindow, int weekLevel, string expectedResult, int expectedRequests, bool weekNotMeasured)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var wait = measureName == "total_wait_ms_per_second";
            var change = h.Now.AddMinutes(-150);
            async Task SeedLevelAsync(DateTime start, int level)
            {
                if (wait)
                {
                    await SeedWaitsAsync(h.Connection, start, level, ct);
                }
                else
                {
                    await SeedCpuAsync(h.Connection, start, level, ct);
                }
            }

            await SeedLevelAsync(change.AddMinutes(-60), wait ? 100 : 20);
            await SeedLevelAsync(change, wait ? 1_000 : 70);
            await SeedLevelAsync(change.AddDays(-7), weekLevel);
            if (restartMovesMemoryAfterTheWeekWindow)
            {
                var at = change.AddDays(-3);
                await PropertiesAsync(h.Connection, at.AddHours(-6), at.AddDays(-3), 65_536, 8, 0, ct);
                await PropertiesAsync(h.Connection, at.AddMinutes(2), at, 131_072, 8, 0, ct);
            }

            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);

            await OnTimeRunsAsync(h, ct);
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal(expectedResult, result);
            Assert.Equal(expectedRequests, requests);
            var weekEntries = json.GetProperty("not_measured").EnumerateArray()
                .Where(n => n.GetProperty("measure").GetString() == measureName + " (week earlier)").ToList();
            if (weekNotMeasured)
            {
                var entry = Assert.Single(weekEntries);
                Assert.Contains("not counted as moved on the hour before alone", entry.GetProperty("reason").GetString(), StringComparison.Ordinal);
                var measure = Assert.Single(json.GetProperty("measures").EnumerateArray(), m => m.GetProperty("measure").GetString() == measureName);
                Assert.Equal(JsonValueKind.Null, measure.GetProperty("week_earlier").ValueKind);
                Assert.False(measure.GetProperty("moved").GetBoolean());
            }
            else
            {
                Assert.Empty(weekEntries);
            }
        });
    }

    /// <summary>
    /// A server down for days, then a new start time, then the first capture. The restart, a server setting and a trace flag found across it are dated at the
    /// start time, not at the last capture before the outage nor at the first one after it, even when the detect's mark is stale and read from the lookback. A
    /// watch whose before window is inside the outage compares nothing and records no data, with the restart as the reason.
    /// </summary>
    [Fact]
    public async Task ARestartAfterALongOutage_AndTheSettingsFoundAcrossIt_AreDatedAtTheStartTime()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var lastBefore = h.Now.AddDays(-5);
            var start = h.Now.AddMinutes(-95);
            var firstAfter = h.Now.AddMinutes(-70);
            await ServerConfigAsync(h.Connection, lastBefore, MemorySetting, 4096, ct);
            await ServerConfigAsync(h.Connection, firstAfter, MemorySetting, 8192, ct);
            await ChangeWatchDetectionLiveTests.TraceFlagAsync(h.Connection, lastBefore, 4199, ct);
            await ChangeWatchDetectionLiveTests.TraceFlagAsync(h.Connection, firstAfter, 4199, ct);
            await ChangeWatchDetectionLiveTests.TraceFlagAsync(h.Connection, firstAfter, 3226, ct);
            await PropertiesAsync(h.Connection, lastBefore, lastBefore.AddDays(-9), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, firstAfter, start, 131_072, 16, 0, ct);
            var marks = ChangeWatchStore.MarkSources.ToDictionary(s => s, _ => h.Now - ChangeWatchPass.DetectLookback, StringComparer.Ordinal);

            var found = await h.NewPass().ReadChangesAsync(ServerId, marks, h.Now, ct);

            Assert.Equal(3, found.Count);
            Assert.All(found, c => Assert.Equal(start, c.ChangeTimeUtc));
            Assert.Equal("restart:" + Stamp(start), Assert.Single(found, c => c.Kind == ChangeWatchRestarts.Kind).Key);
            Assert.EndsWith(Stamp(firstAfter), Assert.Single(found, c => c.Kind == "server_config").Key, StringComparison.Ordinal);
            Assert.EndsWith(Stamp(firstAfter), Assert.Single(found, c => c.Kind == "trace_flag").Key, StringComparison.Ordinal);

            await h.Store.RecordChangesAsync(ServerId, ServerName, found, ct);
            await OnTimeRunsAsync(h, ct);
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal("no_data", result);
            Assert.Equal(0, requests);
            Assert.Equal(0, json.GetProperty("measures").GetArrayLength());
            Assert.Equal(start, (await h.Store.ListAsync(ServerId, null, 10, cancellationToken: ct)).Single().FirstChangeUtc);
            Assert.All(json.GetProperty("not_measured").EnumerateArray(),
                n => Assert.Contains("restarted at " + ChangeWatchRestart.Minute(start) + " UTC", n.GetProperty("reason").GetString(), StringComparison.Ordinal));
        });
    }

    private static readonly DateTime T0 = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    private static ChangeWatchRestarts.Snapshot Snap(DateTime at, DateTime startLocal, long memoryMb = 65_536, int cores = 8) =>
        new(at, startLocal, memoryMb, cores, 0, null);

    /// <summary>
    /// The server computes its start time from a tick counter, so two reads of one instance differ by a fraction of a second, in either direction. A move within
    /// <see cref="ObjectUsageWindow.StartTimeTolerance"/> is the same instance (no restart, and no resize either), a later start past it is a restart, and an
    /// earlier one past it is another node of the target that was already seen, so not a restart either.
    /// </summary>
    [Theory]
    [InlineData(0.4, 0)]
    [InlineData(-0.4, 0)]
    [InlineData(61, 1)]
    [InlineData(-61, 0)]
    public void AStartTimeThatMovesByLessThanTheTolerance_IsTheSameInstance(double seconds, int expectedRestarts)
    {
        var start = T0.AddDays(-3);
        var snapshots = new[] { Snap(T0, start), Snap(T0.AddHours(1), start.AddSeconds(seconds)) };

        Assert.Equal(expectedRestarts, ChangeWatchRestarts.Diff(snapshots).Count);
        Assert.Empty(ChangeWatchRestarts.DiffResizes(snapshots));
    }

    /// <summary>A hot add whose start time also wobbles is one resize and no restart: the wobble cannot turn it into a restart that names the resize.</summary>
    [Fact]
    public void AHotAddWhoseStartTimeWobbles_IsOneResize_AndNoRestart()
    {
        var start = T0.AddDays(-3);
        var snapshots = new[] { Snap(T0, start), Snap(T0.AddHours(1), start.AddSeconds(0.4), 131_072, 16) };

        Assert.Empty(ChangeWatchRestarts.Diff(snapshots));
        var resize = Assert.Single(ChangeWatchRestarts.DiffResizes(snapshots));
        Assert.Equal(T0.AddHours(1), resize.SeenUtc);
    }

    /// <summary>
    /// A clock change between two snapshots moves the UTC of one unchanged local start time by the offset step when the snapshots carry only their capture offset
    /// (no zone id, an engine before 2022). A restart is decided on the local start time, so the step is no restart and no resize, and a real restart across the same
    /// step is still found, dated at its start time. With a zone id the start time resolves through the zone's own rules and the step is no restart either way.
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData("America/New_York")]
    public void AClockChangeBetweenTwoSnapshots_IsNoRestart_AndARealRestartAcrossItIsStillFound(string? zoneId)
    {
        var startLocal = new DateTime(2026, 10, 20, 8, 0, 0, DateTimeKind.Unspecified);
        var summer = new ChangeWatchRestarts.Snapshot(new DateTime(2026, 10, 30, 12, 0, 0, DateTimeKind.Utc), startLocal, 65_536, 8, -240, zoneId);
        var winter = new ChangeWatchRestarts.Snapshot(new DateTime(2026, 11, 2, 12, 0, 0, DateTimeKind.Utc), startLocal, 65_536, 8, -300, zoneId);

        Assert.Empty(ChangeWatchRestarts.Diff([summer, winter]));
        Assert.Empty(ChangeWatchRestarts.DiffResizes([summer, winter]));

        var restartLocal = new DateTime(2026, 11, 2, 8, 30, 0, DateTimeKind.Unspecified);
        var after = new ChangeWatchRestarts.Snapshot(new DateTime(2026, 11, 2, 14, 0, 0, DateTimeKind.Utc), restartLocal, 65_536, 8, -300, zoneId);
        var restart = Assert.Single(ChangeWatchRestarts.Diff([summer, winter, after]));
        Assert.Equal(new DateTime(2026, 11, 2, 13, 30, 0, DateTimeKind.Utc), restart.StartUtc);
        Assert.Equal(restart.StartUtc, restart.DatedUtc);
    }

    /// <summary>
    /// <c>physical_memory_mb</c> is the OS-visible memory, which a guest whose hypervisor adjusts it moves by a few MB with no resize. A memory move under one
    /// percent of the earlier figure is no resize, beside a restart too (its text names none), a move of a percent or more is one, and any change of cores is one.
    /// </summary>
    [Theory]
    [InlineData(65_536L, 65_537L, 8, 8, false)]
    [InlineData(65_536L, 65_000L, 8, 8, false)]
    [InlineData(65_536L, 64_880L, 8, 8, true)]
    [InlineData(65_536L, 131_072L, 8, 8, true)]
    [InlineData(65_536L, 65_537L, 8, 16, true)]
    [InlineData(65_536L, 65_536L, 8, 7, true)]
    public void AMemoryMoveUnderOnePercent_IsNoResize_AndAnyCoreChangeIs(long memoryBefore, long memoryAfter, int coresBefore, int coresAfter, bool resized)
    {
        var start = T0.AddDays(-3);

        Assert.Equal(resized ? 1 : 0, ChangeWatchRestarts.DiffResizes([Snap(T0, start, memoryBefore, coresBefore), Snap(T0.AddHours(1), start, memoryAfter, coresAfter)]).Count);
        var restart = Assert.Single(ChangeWatchRestarts.Diff([Snap(T0, start, memoryBefore, coresBefore), Snap(T0.AddHours(1), T0.AddMinutes(30), memoryAfter, coresAfter)]));
        Assert.Equal(resized, restart.Resized is not null);
        Assert.Equal(resized, restart.Description.Contains("resized", StringComparison.Ordinal));
    }

    /// <summary>One snapshot has nothing to differ from, and two restarts between three snapshots are two changes dated at their own start times with their own keys.</summary>
    [Fact]
    public void ASingleSnapshotIsNoRestart_AndTwoRestartsInOneWindowAreTwoChanges()
    {
        var start = T0.AddDays(-3);
        Assert.Empty(ChangeWatchRestarts.Diff([Snap(T0, start)]));
        Assert.Empty(ChangeWatchRestarts.DiffResizes([Snap(T0, start)]));

        var restarts = ChangeWatchRestarts.Diff([Snap(T0, start), Snap(T0.AddMinutes(15), T0.AddMinutes(10)), Snap(T0.AddMinutes(30), T0.AddMinutes(20))]);

        Assert.Equal(new[] { T0.AddMinutes(10), T0.AddMinutes(20) }, restarts.Select(r => r.DatedUtc).ToArray());
        Assert.Equal(2, restarts.Select(r => r.Key).Distinct(StringComparer.Ordinal).Count());
    }

    /// <summary>
    /// A target whose snapshots alternate between two replicas behind a listener holds two start times, each its own node's. The alternation A, B, A, B, A, B
    /// records one restart at most whichever node answers first (the first B, whose start time is past the one seen), the same key from any later baseline,
    /// and no resize either, though the nodes differ in memory and cores.
    /// </summary>
    [Theory]
    [InlineData(true, 1)]
    [InlineData(false, 0)]
    public void AnAlternationBetweenTwoNodes_RecordsAtMostOneRestart(bool theOlderNodeAnswersFirst, int expectedRestarts)
    {
        var older = T0.AddDays(-9);
        var newer = T0.AddDays(-2);
        var (first, second) = theOlderNodeAnswersFirst ? (older, newer) : (newer, older);
        var snapshots = Enumerable.Range(0, 6)
            .Select(i => i % 2 == 0 ? Snap(T0.AddMinutes(i * 20), first) : Snap(T0.AddMinutes(i * 20), second, 131_072, 16))
            .ToArray();

        var restarts = ChangeWatchRestarts.Diff(snapshots);

        Assert.Equal(expectedRestarts, restarts.Count);
        Assert.Empty(ChangeWatchRestarts.DiffResizes(snapshots));
        if (theOlderNodeAnswersFirst)
        {
            Assert.Equal(restarts.Single().Key, Assert.Single(ChangeWatchRestarts.Diff(snapshots.Skip(2).Take(2).ToArray())).Key);
        }
    }

    /// <summary>A real restart of either node after the alternation has a start time past the mark, so it is recorded at its start time, and the node answering again after it is not a restart.</summary>
    [Fact]
    public void ARealRestartOfEitherNodeAfterTheAlternation_IsStillRecorded()
    {
        var a = T0.AddDays(-9);
        var b = T0.AddDays(-2);
        var restartOfA = T0.AddMinutes(150);
        var restartOfB = T0.AddMinutes(230);
        var snapshots = new[]
        {
            Snap(T0, a), Snap(T0.AddMinutes(20), b), Snap(T0.AddMinutes(40), a), Snap(T0.AddMinutes(60), b),
            Snap(T0.AddMinutes(160), restartOfA), Snap(T0.AddMinutes(180), b),
            Snap(T0.AddMinutes(240), restartOfB), Snap(T0.AddMinutes(260), restartOfA),
        };

        var restarts = ChangeWatchRestarts.Diff(snapshots);

        Assert.Equal(new[] { T0.AddMinutes(20), restartOfA, restartOfB }, restarts.Select(r => r.DatedUtc).ToArray());
        Assert.Equal(3, restarts.Select(r => r.Key).Distinct(StringComparer.Ordinal).Count());
    }

    /// <summary>
    /// The alternation read pass after pass: each pass reads from the snapshot before its mark, so its first pair is A then B on one pass and B then A on the next.
    /// The restart is recorded once and one watch opens, not one restart per flip.
    /// </summary>
    [Fact]
    public async Task AnAlternationAcrossPasses_RecordsOneRestart_AndOpensOneWatch()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var older = h.Now.AddDays(-9);
            var newer = h.Now.AddDays(-2);
            var first = h.Now.AddHours(-8);
            for (var i = 0; i < 8; i++)
            {
                await PropertiesAsync(h.Connection, first.AddHours(i), i % 2 == 0 ? older : newer, i % 2 == 0 ? 65_536 : 131_072, i % 2 == 0 ? 8 : 16, 0, ct);
            }

            for (var pass = 0; pass < 7; pass++)
            {
                var found = await h.NewPass().ReadChangesAsync(ServerId, first.AddHours(pass).AddMinutes(30), first.AddHours(pass + 1).AddMinutes(1), ct);
                await h.Store.RecordChangesAsync(ServerId, ServerName, found, ct);
            }

            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watch_changes WHERE change_kind = 'restart'", ct));
            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watches", ct));
        });
    }

    /// <summary>
    /// A failover pair behind one listener, read the way the detect reads it: node A, node B, A, B and on, one snapshot an hour, the start time of each node wobbling
    /// by a fraction of a second between reads, and one pass an hour whose read begins on A at one pass and on B at the next. The first B is the one restart (its
    /// start time is past every start time seen) and opens one watch. A pass that begins on A meets B's start time again, a few milliseconds off the first
    /// reading, and finds no restart in it: the read holds the snapshot with the newest start time before its baseline, so no second row is recorded under a key
    /// of another millisecond. The watch is evaluated and closes, the alternation goes on with no second watch, and a real restart of A afterwards is its own row
    /// and opens the second watch. The rows recorded are exactly those two keys.
    /// </summary>
    [Fact]
    public async Task AFailoverPairWithAWobblingStartTime_RecordsTheRestartOnce_AndOnlyARealRestartOpensTheSecondWatch()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var first = h.Now.AddHours(-30);
            var older = h.Now.AddDays(-9);
            var newer = h.Now.AddDays(-2);
            var restartOfA = first.AddHours(23).AddMinutes(30);
            TimeSpan Wobble(int i) => TimeSpan.FromMilliseconds((((i * 37) % 9) - 4) * 100 + ((i % 3) * 7));
            DateTime StartOf(int i) => (i == 24 || i == 26 ? restartOfA : i % 2 == 0 ? older : newer) + Wobble(i);
            for (var i = 0; i < 27; i++)
            {
                await PropertiesAsync(h.Connection, first.AddHours(i), StartOf(i), i % 2 == 0 ? 65_536 : 131_072, i % 2 == 0 ? 8 : 16, 0, ct);
            }

            async Task PassAsync(int pass)
            {
                var found = await h.NewPass().ReadChangesAsync(ServerId, first.AddHours(pass).AddMinutes(30), first.AddHours(pass + 1).AddMinutes(1), ct);
                await h.Store.RecordChangesAsync(ServerId, ServerName, found, ct);
            }

            for (var pass = 0; pass < 11; pass++)
            {
                await PassAsync(pass);
            }

            const string RestartKeys = "SELECT string_agg(change_key, ',' ORDER BY change_key) FROM config.change_watch_changes WHERE change_kind = 'restart'";
            Assert.Equal("restart:" + Stamp(StartOf(1)), await TextAsync(h.Connection, RestartKeys, ct));
            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watches", ct));

            await OnTimeRunsAsync(h, ct);
            await h.NewPass().EvaluateDueAsync(ct);
            Assert.Equal(("closed", "1"), await WatchStateAsync(h, ct));

            for (var pass = 11; pass < 23; pass++)
            {
                await PassAsync(pass);
            }

            Assert.Equal("restart:" + Stamp(StartOf(1)), await TextAsync(h.Connection, RestartKeys, ct));
            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watches", ct));

            await PassAsync(23);
            for (var pass = 24; pass < 26; pass++)
            {
                await PassAsync(pass);
            }

            Assert.Equal("restart:" + Stamp(StartOf(1)) + ",restart:" + Stamp(StartOf(24)), await TextAsync(h.Connection, RestartKeys, ct));
            Assert.Equal(2, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watches", ct));
            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watches WHERE state = 'open'", ct));

            await OnTimeRunsAsync(h, ct);
            await h.NewPass().EvaluateDueAsync(ct);
            Assert.Equal(2, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watches WHERE state = 'closed'", ct));
            Assert.Equal(0, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
        });
    }

    /// <summary>A snapshot with no start time is left out of the read, so one between two equal start times is not a restart, nor a resize.</summary>
    [Fact]
    public async Task ASnapshotWithNoStartTimeBetweenTwoEqualOnes_IsNoRestart()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var start = h.Now.AddDays(-3);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-6), start, 65_536, 8, 0, ct);
            await SeedAsync(h.Connection, "server_properties", new Dictionary<string, object>
            {
                ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = Naive(h.Now.AddHours(-4)), ["physical_memory_mb"] = 131_072L, ["cpu_count"] = 16,
            }, ct);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-2), start, 65_536, 8, 0, ct);

            Assert.Empty(await h.NewPass().ReadChangesAsync(ServerId, h.Now.AddHours(-7), h.Now, ct));
        });
    }

    /// <summary>
    /// A read of the restarts that fails fails the read of the server's changes with it, as a failed read of any other source does (the detect leaves every mark,
    /// see <see cref="ARestartReadThatFailsInThePass_LeavesEveryMark_AndTheRestartLandsOnTheNextPass"/>). The evaluator's own read fails closed: the watch is not
    /// closed on a comparison that might cross a restart it never saw, so it stays claimed with one attempt and no request, and a pass whose read works evaluates it
    /// once the claim is stale.
    /// </summary>
    [Fact]
    public async Task ARestartReadThatFails_FailsThePassRead_AndLeavesTheEvaluatorsWatchClaimedForTheRetry()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-6);
            var secondCapture = h.Now.AddHours(-3);
            await ServerConfigAsync(h.Connection, firstCapture, MemorySetting, 4096, ct);
            await ServerConfigAsync(h.Connection, secondCapture, MemorySetting, 8192, ct);
            Func<int, DateTime, DateTime, CancellationToken, Task<(List<ChangeWatchRestart>, List<ChangeWatchResize>)>> faulted =
                (_, _, _, _) => throw new InvalidOperationException("the server_properties read failed");

            var pass = h.NewPass();
            pass.RestartReader = faulted;
            await Assert.ThrowsAsync<InvalidOperationException>(() => pass.ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct));

            var change = h.Now.AddMinutes(-150);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);

            await OnTimeRunsAsync(h, ct);
            await pass.EvaluateDueAsync(ct);

            Assert.Equal(("evaluating", "1"), await WatchStateAsync(h, ct));
            Assert.Equal(0, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));

            h.SetStoreNow(h.Now.AddMinutes(11));
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, _) = await ClosedWatchAsync(h, ct);
            Assert.Equal("request_opened", result);
            Assert.Equal(1, requests);
            Assert.Equal("2", await TextAsync(h.Connection, "SELECT attempts::text FROM config.change_watches", ct));
        });
    }

    /// <summary>
    /// The check of the instance's start time fails closed too: a read of it that fails (here the snapshots' table is out of reach) claims the watch and counts the
    /// attempt, where reading it as checked would evaluate the watch with the restart just before its window's end unseen and open a request. Once the table is back
    /// and the claim is stale the next pass finds the restart and gives it as the reason, as the second attempt.
    /// </summary>
    [Fact]
    public async Task AStartTimeCheckThatFails_IsAnAttempt_AndTheRestartIsTheReasonOnceTheReadWorks()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-65);
            var windowEnd = change.AddHours(1);
            var restart = windowEnd.AddMinutes(-3);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await PropertiesAsync(h.Connection, change.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, windowEnd.AddMinutes(2), restart, 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(1), null, ct);

            await ExecuteAsync(h.Connection, "ALTER TABLE server_properties RENAME TO server_properties_out_of_reach", ct);
            var pass = h.NewPass();
            pass.RestartReader = (_, _, _, _) => Task.FromResult<(List<ChangeWatchRestart>, List<ChangeWatchResize>)>(([], []));
            await pass.EvaluateDueAsync(ct);

            Assert.Equal(("evaluating", "1"), await WatchStateAsync(h, ct));
            Assert.Equal(0, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));

            await ExecuteAsync(h.Connection, "ALTER TABLE server_properties_out_of_reach RENAME TO server_properties", ct);
            h.SetStoreNow(h.Now.AddMinutes(11));
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal("no_data", result);
            Assert.Equal(0, requests);
            Assert.Equal(3, json.GetProperty("not_measured").GetArrayLength());
            Assert.All(json.GetProperty("not_measured").EnumerateArray(),
                n => Assert.Contains("restarted at " + ChangeWatchRestart.Minute(restart) + " UTC", n.GetProperty("reason").GetString(), StringComparison.Ordinal));
            Assert.Equal("2", await TextAsync(h.Connection, "SELECT attempts::text FROM config.change_watches", ct));
        });
    }

    private static async Task ExecuteAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, c);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// A check of the instance's start time that never works. Its read of the schedules or of the runs fails on every tick (the schedule read fails closed, so a failed
    /// one is a fault and not the shipped schedules), and the check runs before the watch is claimed. The fault claims the watch and counts the attempt, so it is tried
    /// again at each stale claim and closes as failed at the cap (about 40 minutes of the 3 hours); an open watch would instead hold every later change of its server
    /// behind it until the change aged out of the detect look-back. The change made after the window is recorded, under the watch that follows, when the detect can still
    /// read: the detect reads the schedules table too (the retention horizon of the empty trace-flag runs), so with that table out of reach no change of the server is read
    /// at all, and the row for it holds the watch's own close alone.
    /// </summary>
    [Theory]
    [InlineData("collect.collection_log", true)]
    [InlineData("config.config_collector_schedules", false)]
    public async Task AStartTimeCheckThatNeverWorks_ClosesTheWatchFailedAtTheCap_AndTheChangeAfterTheWindowIsRecorded(string table, bool theDetectStillReads)
    {
        await RunAsync(true, async (h, ct) =>
        {
            await ChangeWatchDetectionLiveTests.AddServerAsync(h.Connection, ct);
            var clock = h.Now;
            var pass = h.NewPassAt(() => clock);
            var change = h.Now.AddMinutes(-70);
            var later = h.Now.AddMinutes(-6);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-20), h.Now.AddDays(-30), 65_536, 8, 0, ct);
            await ServerConfigAsync(h.Connection, h.Now.AddHours(-4), MemorySetting, 4096, ct);
            await ServerConfigAsync(h.Connection, later, MemorySetting, 8192, ct);
            await h.Store.SetMarksAsync(ServerId, ChangeWatchStore.MarkSources.ToDictionary(s => s, _ => h.Now.AddHours(-3), StringComparer.Ordinal), ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            await ExecuteAsync(h.Connection, "ALTER TABLE " + table + " RENAME TO " + table.Split('.')[1] + "_out_of_reach", ct);

            for (var tick = 0; tick < 50; tick++)
            {
                clock = h.Now.AddMinutes(tick * 3.6);
                h.SetStoreNow(clock);
                await pass.RunOnceAsync(ct);
            }

            Assert.Equal("failed:5", await TextAsync(h.Connection, "SELECT state || ':' || attempts FROM config.change_watches ORDER BY first_change_at LIMIT 1", ct));
            Assert.Equal(0, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watches WHERE state IN ('open', 'evaluating')", ct));
            Assert.Equal(0, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
            if (theDetectStillReads)
            {
                Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watch_changes WHERE change_key = '" + Setting(later).Key + "'", ct));
            }
        });
    }

    /// <summary>
    /// A check of the start time that fails on every pass says what it did when it did it. Attempts 1 to 4 each log one warning that names the watch, the server and the
    /// attempt counted, and that the watch is tried again once its claim goes stale. The fifth closes the watch as failed, so it logs no "tried again" and instead one warning
    /// that names the watch, the server, the cap it closed at and the last error (the error the watch stores).
    /// </summary>
    [Fact]
    public async Task AStartTimeCheckThatKeepsFailing_LogsEachAttemptItCounted_AndTheFifthNamesTheCloseAsFailed()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var logger = new CapturingTestLogger();
            var clock = h.Now;
            var pass = h.NewPassLogged(() => clock, logger);
            var change = h.Now.AddMinutes(-65);
            await PropertiesAsync(h.Connection, change.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            var watchId = (await TextAsync(h.Connection, "SELECT watch_id::text FROM config.change_watches", ct))!;
            await ExecuteAsync(h.Connection, "ALTER TABLE server_properties RENAME TO server_properties_out_of_reach", ct);

            for (var attempt = 1; attempt < ChangeWatchStore.MaxAttempts; attempt++)
            {
                clock = h.Now.AddMinutes(11 * (attempt - 1));
                h.SetStoreNow(clock);
                var seen = logger.Lines.Count;
                await pass.EvaluateDueAsync(ct);

                Assert.Equal($"evaluating:{attempt}", await TextAsync(h.Connection, "SELECT state || ':' || attempts FROM config.change_watches", ct));
                var line = Assert.Single(logger.Lines.Skip(seen));
                Assert.StartsWith("Warning: Change watch " + watchId + " on " + ServerName + ": ", line, StringComparison.Ordinal);
                Assert.Contains($"attempt {attempt} of {ChangeWatchStore.MaxAttempts} is counted", line, StringComparison.Ordinal);
                Assert.Contains("tried again once its claim goes stale", line, StringComparison.Ordinal);
            }

            clock = h.Now.AddMinutes(11 * (ChangeWatchStore.MaxAttempts - 1));
            h.SetStoreNow(clock);
            var before = logger.Lines.Count;
            await pass.EvaluateDueAsync(ct);

            Assert.Equal($"failed:{ChangeWatchStore.MaxAttempts}", await TextAsync(h.Connection, "SELECT state || ':' || attempts FROM config.change_watches", ct));
            var closed = Assert.Single(logger.Lines.Skip(before));
            var error = (await TextAsync(h.Connection, "SELECT (result_json::jsonb)->>'error' FROM config.change_watches", ct))!;
            Assert.StartsWith(
                "Warning: Change watch " + watchId + " on " + ServerName + $" is closed as failed at the cap of {ChangeWatchStore.MaxAttempts} attempts: ", closed, StringComparison.Ordinal);
            Assert.EndsWith(error, closed, StringComparison.Ordinal);
            Assert.DoesNotContain("tried again", closed, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// A check of the start time that fails while another pass has taken the watch counts no attempt and logs nothing of one: the claim returns null, the other pass holds the
    /// attempt it counted, and the watch is not this pass's to say anything about. The pass's clock is read after the watch is listed as due and before its claim, so the
    /// other pass takes the watch in between.
    /// </summary>
    [Fact]
    public async Task AStartTimeCheckThatFailsWhileAnotherPassHoldsTheWatch_LogsNoAttempt_AndCountsNone()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var logger = new CapturingTestLogger();
            var change = h.Now.AddMinutes(-65);
            await PropertiesAsync(h.Connection, change.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            await ExecuteAsync(h.Connection, "ALTER TABLE server_properties RENAME TO server_properties_out_of_reach", ct);

            var otherPassHasIt = false;
            var pass = h.NewPassLogged(() =>
            {
                if (!otherPassHasIt)
                {
                    otherPassHasIt = true;
                    using var take = new NpgsqlCommand("UPDATE config.change_watches SET state = 'evaluating', claimed_at = $1, attempts = attempts + 1", h.Connection);
                    take.Parameters.AddWithValue(h.Now);
                    take.ExecuteNonQuery();
                }

                return h.Now;
            }, logger);

            await pass.EvaluateDueAsync(ct);

            Assert.True(otherPassHasIt);
            Assert.Equal("evaluating:1", await TextAsync(h.Connection, "SELECT state || ':' || attempts FROM config.change_watches", ct));
            Assert.Empty(logger.Lines);
        });
    }

    /// <summary>
    /// A watch claimed past the cap without one of those claims ending in a recorded failure (the claimer kept dying) is closed as failed, and that close is logged like every
    /// other: one warning that names the watch, the server, the cap and the last error, which here says how often the watch was claimed.
    /// </summary>
    [Fact]
    public async Task AWatchClaimedPastTheCapWithoutFinishing_IsClosedAsFailed_AndTheWarningNamesTheWatchTheCapAndTheError()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var logger = new CapturingTestLogger();
            var change = h.Now.AddMinutes(-65);
            await PropertiesAsync(h.Connection, change.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            await OnTimeRunsAsync(h, ct);
            var watchId = (await TextAsync(h.Connection, "SELECT watch_id::text FROM config.change_watches", ct))!;
            await using (var stale = new NpgsqlCommand($"UPDATE config.change_watches SET state = 'evaluating', attempts = {ChangeWatchStore.MaxAttempts}, claimed_at = $1", h.Connection))
            {
                stale.Parameters.AddWithValue(h.Now.AddHours(-1));
                await stale.ExecuteNonQueryAsync(ct);
            }

            await h.NewPassLogged(() => h.Now, logger).EvaluateDueAsync(ct);

            Assert.Equal($"failed:{ChangeWatchStore.MaxAttempts + 1}", await TextAsync(h.Connection, "SELECT state || ':' || attempts FROM config.change_watches", ct));
            var closed = Assert.Single(logger.Lines);
            Assert.StartsWith(
                "Warning: Change watch " + watchId + " on " + ServerName + $" is closed as failed at the cap of {ChangeWatchStore.MaxAttempts} attempts: ", closed, StringComparison.Ordinal);
            Assert.EndsWith($"the watch was claimed {ChangeWatchStore.MaxAttempts + 1} times without finishing", closed, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// An evaluation that faults on every pass (the evaluator's read of the restarts throws) says what it did when it did it, as a failing start-time check does. Attempts 1
    /// to 4 each log one warning that the watch could not be evaluated and is tried again. The fifth closes the watch as failed, so it logs one warning, the close at the cap
    /// ending in the error, and no "tried again".
    /// </summary>
    [Fact]
    public async Task AnEvaluationThatKeepsFailing_SaysItIsTriedAgainBelowTheCap_AndTheFifthLogsOnlyTheCloseAsFailed()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var logger = new CapturingTestLogger();
            var clock = h.Now;
            var pass = h.NewPassLogged(() => clock, logger);
            pass.RestartReader = (_, _, _, _) => throw new InvalidOperationException("the server_properties read failed");
            var change = h.Now.AddMinutes(-65);
            await PropertiesAsync(h.Connection, change.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            await OnTimeRunsAsync(h, ct);
            var watchId = (await TextAsync(h.Connection, "SELECT watch_id::text FROM config.change_watches", ct))!;

            for (var attempt = 1; attempt < ChangeWatchStore.MaxAttempts; attempt++)
            {
                clock = h.Now.AddMinutes(11 * (attempt - 1));
                h.SetStoreNow(clock);
                var seen = logger.Lines.Count;
                await pass.EvaluateDueAsync(ct);

                Assert.Equal($"evaluating:{attempt}", await TextAsync(h.Connection, "SELECT state || ':' || attempts FROM config.change_watches", ct));
                var line = Assert.Single(logger.Lines.Skip(seen));
                Assert.StartsWith("Warning: Change watch " + watchId + " on " + ServerName + " could not be evaluated; it is tried again", line, StringComparison.Ordinal);
            }

            clock = h.Now.AddMinutes(11 * (ChangeWatchStore.MaxAttempts - 1));
            h.SetStoreNow(clock);
            var before = logger.Lines.Count;
            await pass.EvaluateDueAsync(ct);

            Assert.Equal($"failed:{ChangeWatchStore.MaxAttempts}", await TextAsync(h.Connection, "SELECT state || ':' || attempts FROM config.change_watches", ct));
            var closed = Assert.Single(logger.Lines.Skip(before));
            var error = (await TextAsync(h.Connection, "SELECT (result_json::jsonb)->>'error' FROM config.change_watches", ct))!;
            Assert.Contains("the server_properties read failed", error, StringComparison.Ordinal);
            Assert.StartsWith(
                "Warning: Change watch " + watchId + " on " + ServerName + $" is closed as failed at the cap of {ChangeWatchStore.MaxAttempts} attempts: ", closed, StringComparison.Ordinal);
            Assert.EndsWith(error, closed, StringComparison.Ordinal);
            Assert.DoesNotContain("tried again", closed, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// A request open that fails on every pass (the request table refuses the row) is logged the same way: attempts 1 to 4 each log that the request could not be opened
    /// and is tried again, and the fifth, which closes the watch as failed, logs the close at the cap alone.
    /// </summary>
    [Fact]
    public async Task ARequestOpenThatKeepsFailing_SaysItIsTriedAgainBelowTheCap_AndTheFifthLogsOnlyTheCloseAsFailed()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var logger = new CapturingTestLogger();
            var clock = h.Now;
            var pass = h.NewPassLogged(() => clock, logger);
            var change = h.Now.AddMinutes(-150);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            await OnTimeRunsAsync(h, ct);
            var watchId = (await TextAsync(h.Connection, "SELECT watch_id::text FROM config.change_watches", ct))!;
            await ExecuteAsync(h.Connection,
                "CREATE FUNCTION config.refuse_request() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'the request row was refused'; END $$", ct);
            await ExecuteAsync(h.Connection,
                "CREATE TRIGGER refuse_request BEFORE INSERT ON config.investigation_requests FOR EACH ROW EXECUTE FUNCTION config.refuse_request()", ct);
            var prefix = "Warning: Change watch " + watchId + " on " + ServerName;

            for (var attempt = 1; attempt < ChangeWatchStore.MaxAttempts; attempt++)
            {
                clock = h.Now.AddMinutes(11 * (attempt - 1));
                h.SetStoreNow(clock);
                var seen = logger.Lines.Count;
                await pass.EvaluateDueAsync(ct);

                Assert.Equal($"evaluating:{attempt}", await TextAsync(h.Connection, "SELECT state || ':' || attempts FROM config.change_watches", ct));
                var line = Assert.Single(logger.Lines.Skip(seen), l => l.StartsWith(prefix, StringComparison.Ordinal));
                Assert.StartsWith(prefix + ": the request could not be opened; it is tried again", line, StringComparison.Ordinal);
            }

            clock = h.Now.AddMinutes(11 * (ChangeWatchStore.MaxAttempts - 1));
            h.SetStoreNow(clock);
            var before = logger.Lines.Count;
            await pass.EvaluateDueAsync(ct);

            Assert.Equal($"failed:{ChangeWatchStore.MaxAttempts}", await TextAsync(h.Connection, "SELECT state || ':' || attempts FROM config.change_watches", ct));
            var closed = Assert.Single(logger.Lines.Skip(before), l => l.StartsWith(prefix, StringComparison.Ordinal));
            Assert.StartsWith(prefix + $" is closed as failed at the cap of {ChangeWatchStore.MaxAttempts} attempts: ", closed, StringComparison.Ordinal);
            Assert.DoesNotContain("tried again", closed, StringComparison.Ordinal);
            Assert.Equal(0, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests", ct));
        });
    }

    /// <summary>
    /// Both collectors that read the start time run every 12 hours, and nothing has read it since the window ended. A change made a minute after the window's end is held
    /// back behind the open watch, and detect reads no further back than its look-back. The watch waits at most <see cref="ChangeWatchPass.StartTimeMaxWait"/> (the
    /// look-back less the mark slack) and closes as not checked while the change is still readable, so the change is recorded; a wait of a day, or of the whole look-back
    /// with no slack, would let it age out unread. The passes run a minute apart over the stretch the bound decides, so the slack is one the test can tell.
    /// </summary>
    [Fact]
    public async Task ASlowSchedule_ClosesTheWatchInsideTheDetectLookback_SoAChangeAfterTheWindowIsRecorded()
    {
        await RunAsync(true, async (h, ct) =>
        {
            await ChangeWatchDetectionLiveTests.AddServerAsync(h.Connection, ct);
            var clock = h.Now;
            var pass = h.NewPassAt(() => clock);
            var change = h.Now.AddMinutes(-70);
            var windowEnd = change.AddHours(1);
            var later = windowEnd.AddMinutes(1);
            await SeedScheduleAsync(h.Connection, "wait_stats", 720, true, ct);
            await SeedScheduleAsync(h.Connection, "cpu_utilization", 720, true, ct);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-20), h.Now.AddDays(-30), 65_536, 8, 0, ct);
            await ServerConfigAsync(h.Connection, h.Now.AddHours(-4), MemorySetting, 4096, ct);
            await ServerConfigAsync(h.Connection, later, MemorySetting, 8192, ct);
            await h.Store.SetMarksAsync(ServerId, ChangeWatchStore.MarkSources.ToDictionary(s => s, _ => h.Now.AddHours(-3), StringComparer.Ordinal), ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);

            /* Ten minutes apart while the watch waits, then every minute across the stretch where the bound closes it (115 minutes after the window's end, 105 after the first pass). */
            for (var minute = 0; minute <= 125; minute += minute < 90 ? 10 : 1)
            {
                clock = h.Now.AddMinutes(minute);
                h.SetStoreNow(clock);
                await pass.RunOnceAsync(ct);
            }

            Assert.Equal("closed:no_data", await TextAsync(h.Connection, "SELECT state || ':' || result FROM config.change_watches ORDER BY first_change_at LIMIT 1", ct));
            Assert.Contains("start time was not checked after the window ended",
                await TextAsync(h.Connection, "SELECT result_json::text FROM config.change_watches ORDER BY first_change_at LIMIT 1", ct), StringComparison.Ordinal);
            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watch_changes WHERE change_key = '" + Setting(later).Key + "'", ct));
        });
    }

    /// <summary>
    /// A setting captured two minutes before the window's end is held (it is inside <see cref="ChangeWatchPass.MarkSlack"/> of the pass that reads it), and the watch then
    /// waits one pass for the instance's start time to be read. The pass after the run that reads it detects first and adds the held setting to the watch before the watch
    /// is evaluated, so the changes of one window stay one watch and the setting is not recorded after the close as a watch of its own.
    /// </summary>
    [Fact]
    public async Task ASettingHeldAtTheWindowsEnd_WhileTheWatchWaits_JoinsThatWatch_AndOpensNoSecond()
    {
        await RunAsync(true, async (h, ct) =>
        {
            await ChangeWatchDetectionLiveTests.AddServerAsync(h.Connection, ct);
            var clock = h.Now;
            var pass = h.NewPassAt(() => clock);
            var change = h.Now.AddMinutes(-58);
            var windowEnd = change.AddHours(1);
            var held = windowEnd.AddMinutes(-2);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-20), h.Now.AddDays(-30), 65_536, 8, 0, ct);
            await ServerConfigAsync(h.Connection, h.Now.AddHours(-4), MemorySetting, 4096, ct);
            await ServerConfigAsync(h.Connection, held, MemorySetting, 8192, ct);
            await h.Store.SetMarksAsync(ServerId, ChangeWatchStore.MarkSources.ToDictionary(s => s, _ => h.Now.AddHours(-3), StringComparer.Ordinal), ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            var heldCount = "SELECT count(*) FROM config.change_watch_changes WHERE change_key = '" + Setting(held).Key + "'";

            clock = windowEnd.AddMinutes(-1);
            h.SetStoreNow(clock);
            await pass.RunOnceAsync(ct);
            Assert.Equal(0, await CountAsync(h.Connection, heldCount, ct));

            clock = windowEnd.AddMinutes(1);
            h.SetStoreNow(clock);
            await pass.RunOnceAsync(ct);
            Assert.Equal(0, await CountAsync(h.Connection, heldCount, ct));
            Assert.Equal("open", await TextAsync(h.Connection, "SELECT state FROM config.change_watches", ct));

            await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(2), null, ct);
            for (var minute = 4; minute <= 10; minute++)
            {
                clock = windowEnd.AddMinutes(minute);
                h.SetStoreNow(clock);
                await pass.RunOnceAsync(ct);
            }

            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watches", ct));
            Assert.Equal(1, await CountAsync(h.Connection, heldCount, ct));
            Assert.Equal(2, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watch_changes", ct));
        });
    }

    /// <summary>
    /// The same held setting with a run that started ten seconds after the window's end, the usual state on a one-minute schedule: the start time is read, so the
    /// watch would be evaluated on the first pass after the end. It waits for the held setting instead (not claimed, no attempt counted), the setting joins it once
    /// the hold ends, and no second watch opens after the hold.
    /// </summary>
    [Fact]
    public async Task ASettingHeldAtTheWindowsEnd_WhenARunAlreadyStartedAfterTheEnd_KeepsTheWatchWaiting_AndJoinsIt()
    {
        await RunAsync(true, async (h, ct) =>
        {
            await ChangeWatchDetectionLiveTests.AddServerAsync(h.Connection, ct);
            var clock = h.Now;
            var pass = h.NewPassAt(() => clock);
            var change = h.Now.AddMinutes(-58);
            var windowEnd = change.AddHours(1);
            var held = windowEnd.AddMinutes(-2);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-20), h.Now.AddDays(-30), 65_536, 8, 0, ct);
            await ServerConfigAsync(h.Connection, h.Now.AddHours(-4), MemorySetting, 4096, ct);
            await ServerConfigAsync(h.Connection, held, MemorySetting, 8192, ct);
            await h.Store.SetMarksAsync(ServerId, ChangeWatchStore.MarkSources.ToDictionary(s => s, _ => h.Now.AddHours(-3), StringComparer.Ordinal), ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            var heldCount = "SELECT count(*) FROM config.change_watch_changes WHERE change_key = '" + Setting(held).Key + "'";

            clock = windowEnd.AddMinutes(-1);
            h.SetStoreNow(clock);
            await pass.RunOnceAsync(ct);

            await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddSeconds(10), null, ct);
            for (var minute = 1; minute <= 10; minute++)
            {
                clock = windowEnd.AddMinutes(minute);
                h.SetStoreNow(clock);
                await pass.RunOnceAsync(ct);
            }

            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watches", ct));
            Assert.Equal(1, await CountAsync(h.Connection, heldCount, ct));
            Assert.Equal(2, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watch_changes", ct));
            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(DISTINCT watch_id) FROM config.change_watch_changes", ct));
            Assert.Equal("open|0", await TextAsync(h.Connection, "SELECT state || '|' || attempts FROM config.change_watches", ct));
        });
    }

    /// <summary>
    /// The read of the restarts fails once during a detect: nothing is recorded and every mark stays where it was, so the span is read again. The pass after the
    /// backoff finds the restart, records it dated at its start, and dates the setting first captured across it at the restart, as it would have without the fault.
    /// </summary>
    [Fact]
    public async Task ARestartReadThatFailsInThePass_LeavesEveryMark_AndTheRestartLandsOnTheNextPass()
    {
        await RunAsync(true, async (h, ct) =>
        {
            await ChangeWatchDetectionLiveTests.AddServerAsync(h.Connection, ct);
            var clock = h.Now;
            var pass = h.NewPassAt(() => clock);
            await ServerConfigAsync(h.Connection, h.Now.AddHours(-2), MemorySetting, 4096, ct);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-2), h.Now.AddDays(-3), 65_536, 8, 0, ct);
            await pass.DetectAsync(ct);
            var marks = await h.Store.GetMarksAsync(ServerId, ct);

            var restart = h.Now.AddMinutes(20);
            await PropertiesAsync(h.Connection, restart.AddMinutes(2), restart, 131_072, 16, 0, ct);
            await ServerConfigAsync(h.Connection, h.Now.AddMinutes(25), MemorySetting, 8192, ct);
            var reads = 0;
            pass.RestartReader = (serverId, after, upTo, token) =>
                ++reads == 1
                    ? throw new InvalidOperationException("the server_properties read failed")
                    : ChangeWatchRestarts.ReadBothAsync(h.Source, serverId, after, upTo, 30, token);

            clock = h.Now.AddMinutes(61);
            await pass.DetectAsync(ct);

            Assert.Equal(1, reads);
            Assert.Equal(0, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watch_changes", ct));
            var kept = await h.Store.GetMarksAsync(ServerId, ct);
            Assert.Equal(marks.Count, kept.Count);
            Assert.All(marks, m => Assert.Equal(m.Value, kept[m.Key]));

            clock = h.Now.AddMinutes(67);
            await pass.DetectAsync(ct);

            Assert.Equal(2, reads);
            var watch = (await h.Store.ListAsync(ServerId, null, 10, cancellationToken: ct)).Single();
            Assert.Equal(restart, watch.FirstChangeUtc);
            Assert.Contains(watch.Changes, c => c.Kind == ChangeWatchRestarts.Kind && c.ChangeTimeUtc == restart);
            Assert.Contains(watch.Changes, c => c.Kind == "server_config" && c.ChangeTimeUtc == restart
                && c.Description.Contains("found across a restart", StringComparison.Ordinal));
        });
    }

    /// <summary>
    /// A setting captured seconds before its restart's snapshot lands. The detect that runs in between does not record it (it was captured in the last
    /// <see cref="ChangeWatchPass.MarkSlack"/>, the marks stay), and the detect after the slack records it dated at the restart, saying it was found across one.
    /// </summary>
    [Fact]
    public async Task ASettingCapturedBeforeTheRestartsSnapshotLands_IsHeld_AndThenDatedAtTheRestart()
    {
        await RunAsync(true, async (h, ct) =>
        {
            await ChangeWatchDetectionLiveTests.AddServerAsync(h.Connection, ct);
            var clock = h.Now;
            var pass = h.NewPassAt(() => clock);
            var oldStart = h.Now.AddDays(-3);
            await ServerConfigAsync(h.Connection, h.Now.AddHours(-2), MemorySetting, 4096, ct);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-2), oldStart, 65_536, 8, 0, ct);
            await pass.DetectAsync(ct);

            var restart = h.Now.AddMinutes(55);
            var capture = h.Now.AddMinutes(58);
            await ServerConfigAsync(h.Connection, capture, MemorySetting, 8192, ct);
            clock = h.Now.AddMinutes(61);
            await pass.DetectAsync(ct);

            Assert.Equal(0, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watch_changes", ct));
            Assert.Equal(h.Now, (await h.Store.GetMarksAsync(ServerId, ct))["server_config"]);

            await PropertiesAsync(h.Connection, capture.AddSeconds(5), restart, 65_536, 8, 0, ct);
            clock = h.Now.AddMinutes(64);
            await pass.DetectAsync(ct);

            Assert.Equal(2, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watch_changes", ct));
            var watch = (await h.Store.ListAsync(ServerId, null, 10, cancellationToken: ct)).Single();
            Assert.Equal(restart, watch.FirstChangeUtc);
            Assert.Contains(watch.Changes, c => c.Kind == "server_config" && c.ChangeTimeUtc == restart
                && c.Description.Contains("found across a restart", StringComparison.Ordinal));
            Assert.Contains(watch.Changes, c => c.Kind == ChangeWatchRestarts.Kind && c.ChangeTimeUtc == restart);
        });
    }

    /// <summary>
    /// A setting is found across a restart when the new start time lies between its previous capture and its capture, whenever the restart's snapshot was taken.
    /// Here the snapshot is taken seconds AFTER the setting's capture and shows a start time older than the snapshot before it, so the restart is dated at that
    /// later capture and the setting is still dated at the start time.
    /// </summary>
    [Fact]
    public async Task ASettingIsFoundAcrossAStartTime_WhenTheRestartsSnapshotIsTakenAfterTheSettingsCapture()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-6);
            var capture = h.Now.AddHours(-3);
            var start = capture.AddMinutes(-90);
            await ServerConfigAsync(h.Connection, firstCapture, MemorySetting, 4096, ct);
            await ServerConfigAsync(h.Connection, capture, MemorySetting, 8192, ct);
            await PropertiesAsync(h.Connection, capture.AddHours(-1), capture.AddDays(-3), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, capture.AddSeconds(5), start, 65_536, 8, 0, ct);

            var found = await h.NewPass().ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct);

            var setting = Assert.Single(found, c => c.Kind == "server_config");
            Assert.Equal(start, setting.ChangeTimeUtc);
            Assert.Contains("found across a restart", setting.Description, StringComparison.Ordinal);
            Assert.Equal(capture.AddSeconds(5), Assert.Single(found, c => c.Kind == ChangeWatchRestarts.Kind).ChangeTimeUtc);
        });
    }

    /// <summary>
    /// A store from before restarts were read: every source has a mark and the properties source does not. The first detect sets that mark to now and records no
    /// restart from before it. A restart after it, and a setting first captured after that restart, are recorded by a later detect dated at the start time, and
    /// the watch they open, whose windows hold the restart, is evaluated with nothing compared and no request.
    /// </summary>
    [Fact]
    public async Task AnUpgradedStore_MarksTheRestartSourceAtNow_AndAWatchOpenAcrossALaterRestartCompareNothing()
    {
        await RunAsync(true, async (h, ct) =>
        {
            await ChangeWatchDetectionLiveTests.AddServerAsync(h.Connection, ct);
            var clock = h.Now;
            var pass = h.NewPassAt(() => clock);
            var earlyRestart = h.Now.AddHours(-3);
            await ServerConfigAsync(h.Connection, h.Now.AddHours(-6), MemorySetting, 4096, ct);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-6), h.Now.AddDays(-30), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, earlyRestart.AddMinutes(2), earlyRestart, 65_536, 8, 0, ct);
            await h.Store.SetMarksAsync(ServerId, ChangeWatchStore.MarkSources.Where(s => s != "server_properties").ToDictionary(s => s, _ => h.Now.AddMinutes(-30), StringComparer.Ordinal), ct);

            await pass.DetectAsync(ct);

            Assert.Equal(h.Now, (await h.Store.GetMarksAsync(ServerId, ct))["server_properties"]);
            Assert.Equal(0, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watch_changes", ct));

            var restart = h.Now.AddMinutes(20);
            await PropertiesAsync(h.Connection, restart.AddMinutes(2), restart, 131_072, 16, 0, ct);
            await ServerConfigAsync(h.Connection, h.Now.AddMinutes(25), MemorySetting, 8192, ct);
            clock = h.Now.AddMinutes(61);
            await pass.DetectAsync(ct);

            var watch = (await h.Store.ListAsync(ServerId, null, 10, cancellationToken: ct)).Single();
            Assert.Equal(restart, watch.FirstChangeUtc);
            Assert.Equal(new[] { ChangeWatchRestarts.Kind, "server_config" }, watch.Changes.Select(c => c.Kind).OrderBy(k => k, StringComparer.Ordinal).ToArray());

            clock = h.Now.AddMinutes(95);
            h.SetStoreNow(clock);
            await OnTimeRunsAsync(h, ct);
            await pass.EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal("no_data", result);
            Assert.Equal(0, requests);
            Assert.Equal(0, json.GetProperty("measures").GetArrayLength());
        });
    }

    /// <summary>
    /// A plan force or unforce and a Query Store hint are changes to one query that Query Store keeps across a restart. Found beside a restart they stay dated at
    /// their own time (the ledger's action time, the capture that shows them) and say nothing about a restart.
    /// </summary>
    [Fact]
    public async Task APlanForceAndAHintFoundBesideARestart_StayDatedAtTheirOwnTime()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var restart = h.Now.AddHours(-3);
            var first = restart.AddMinutes(-10);
            var second = restart.AddMinutes(5);
            await ChangeWatchDetectionLiveTests.ForcedPlanCaptureAsync(h.Connection, first, "Sales", ct);
            await ChangeWatchDetectionLiveTests.ForcedPlanCaptureAsync(h.Connection, second, "Sales", ct, (1, 10));
            await ChangeWatchDetectionLiveTests.LedgerAsync(h.Connection, restart.AddMinutes(2), "Sales", 3, 30, "force", ct);
            await SeedAsync(h.Connection, "query_store_hints", new Dictionary<string, object>
            {
                ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = Naive(first), ["database_name"] = "Sales",
            }, ct);
            await SeedAsync(h.Connection, "query_store_hints", new Dictionary<string, object>
            {
                ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = Naive(second), ["database_name"] = "Sales",
            }, ct);
            await SeedAsync(h.Connection, "query_store_hints", new Dictionary<string, object>
            {
                ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = Naive(second), ["database_name"] = "Sales",
                ["query_hint_id"] = 1L, ["query_id"] = 42L, ["query_hint_text"] = "OPTION (MAXDOP 4)", ["source_desc"] = "USER",
            }, ct);
            await PropertiesAsync(h.Connection, first, first.AddDays(-3), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, second, restart, 65_536, 8, 0, ct);

            var found = await h.NewPass().ReadChangesAsync(ServerId, first.AddMinutes(-1), h.Now, ct);

            Assert.Single(found, c => c.Kind == ChangeWatchRestarts.Kind);
            var plans = found.Where(c => c.Kind == "plan_force").ToList();
            Assert.Equal(2, plans.Count);
            Assert.Contains(plans, c => c.ChangeTimeUtc == second);
            Assert.Contains(plans, c => c.ChangeTimeUtc == restart.AddMinutes(2));
            Assert.Equal(second, Assert.Single(found, c => c.Kind == "query_store_hint").ChangeTimeUtc);
            Assert.All(found.Where(c => c.Kind != ChangeWatchRestarts.Kind),
                c => Assert.DoesNotContain("found across a restart", c.Description, StringComparison.Ordinal));
        });
    }

    /// <summary>
    /// The texts a reader gets. A server with no watch is told a restart or a resize opens one. A watch of only a resize that moved a measure closes as
    /// moved_no_request and carries the line that says nothing in it could open a request, in the result detail the tool serves, so it is not read as a measure
    /// that moved with no route.
    /// </summary>
    [Fact]
    public async Task TheToolTexts_NameARestartAndAResize_AndTellAResizeOnlyWatchApart()
    {
        await RunAsync(true, async (h, ct) =>
        {
            await ChangeWatchDetectionLiveTests.AddServerAsync(h.Connection, ct);
            var empty = await DarlingMcpChangeWatchTools.GetChangeWatches(h.Source, ServerName, null, 20, cancellationToken: ct);
            Assert.Contains("an instance restart or an instance resize", empty, StringComparison.Ordinal);

            var resizeCapture = h.Now.AddMinutes(-150);
            var start = h.Now.AddDays(-3);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-6), start, 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, resizeCapture, start, 131_072, 16, 0, ct);
            await SeedPlanCacheAsync(h.Connection, resizeCapture, "0xA1", 1_000, 4_000, ct);
            var found = await h.NewPass().ReadChangesAsync(ServerId, h.Now.AddHours(-7), h.Now, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, found, ct);
            await OnTimeRunsAsync(h, ct);
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal("moved_no_request", result);
            Assert.Equal(0, requests);
            Assert.Contains(json.GetProperty("notes").EnumerateArray(), n => n.GetString() == ChangeWatchEvaluator.ResizeOnlyNote);
            var served = await DarlingMcpChangeWatchTools.GetChangeWatches(h.Source, ServerName, "closed", 20, cancellationToken: ct);
            Assert.Contains("an instance resize with no restart", served, StringComparison.Ordinal);
        });
    }

    /// <summary>The note a run carries when it saw the instance's start time move.</summary>
    private const string MovedNote = PerformanceMonitor.Collectors.ServerEpoch.IdentityChangesMeasurement + "=1";

    /// <summary>One successful run of <paramref name="collector"/>, logged (at its end) at <paramref name="loggedAt"/> after running for 100 ms, with the note the run carries (null for a run that saw nothing move).</summary>
    private static Task CollectorRunAsync(NpgsqlConnection c, string collector, DateTime loggedAt, string? note, CancellationToken ct) =>
        CollectorRunAsync(c, collector, loggedAt, 100, note, ct);

    /// <summary>One successful run of <paramref name="collector"/>, logged (at its end) at <paramref name="loggedAt"/> after running for <paramref name="durationMs"/>, so it started that long before.</summary>
    private static Task CollectorRunAsync(NpgsqlConnection c, string collector, DateTime loggedAt, int durationMs, string? note, CancellationToken ct) =>
        SeedAsync(c, "collection_log", new Dictionary<string, object>
        {
            ["log_id"] = PerformanceMonitor.Collectors.CollectionIdGenerator.Next(), ["server_id"] = ServerId, ["server_name"] = ServerName,
            ["collector_name"] = collector, ["collection_time"] = Naive(loggedAt), ["duration_ms"] = durationMs, ["status"] = "SUCCESS", ["rows_collected"] = 10,
            ["error_message"] = (object?)note ?? DBNull.Value,
        }, ct);

    /// <summary>
    /// A run of a collector that reads the start time, one minute after the end of every open watch's window and with nothing moved: the evidence that the start
    /// time was read after the window ended, which a restart-class fact that evaluates a watch with snapshots in the store needs beside it.
    /// </summary>
    private static async Task OnTimeRunsAsync(ChangeWatchLiveTests.Harness h, CancellationToken ct)
    {
        var ends = new List<DateTime>();
        await using (var command = new NpgsqlCommand("SELECT window_ends_at FROM config.change_watches WHERE state = 'open'", h.Connection))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                ends.Add(reader.GetDateTime(0));
            }
        }

        foreach (var end in ends)
        {
            await CollectorRunAsync(h.Connection, "wait_stats", end.AddMinutes(1), null, ct);
        }
    }

    private static async Task<(string State, string Attempts)> WatchStateAsync(ChangeWatchLiveTests.Harness h, CancellationToken ct) =>
        ((await TextAsync(h.Connection, "SELECT state FROM config.change_watches", ct))!, (await TextAsync(h.Connection, "SELECT attempts::text FROM config.change_watches", ct))!);

    /// <summary>
    /// A restart in the last collector interval of the window, whose snapshot lands one pass later. The pass that runs before the snapshot exists sees a run that saw
    /// the start time move and no snapshot after it, so it leaves the watch open (it would otherwise compare a duration across the restart and open a request). The
    /// pass after the snapshot has landed evaluates it, and the restart is the reason every measure is not measured.
    /// </summary>
    [Fact]
    public async Task ARestartInTheLastInterval_WhoseSnapshotLandsOnePassLater_LeavesTheWatchOpenOnePass_ThenGivesTheRestartAsTheReason()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-65);
            var windowEnd = change.AddHours(1);
            var restart = windowEnd.AddMinutes(-3);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await PropertiesAsync(h.Connection, change.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(1), MovedNote, ct);

            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(("open", "0"), await WatchStateAsync(h, ct));
            Assert.Equal(0, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));

            await PropertiesAsync(h.Connection, windowEnd.AddMinutes(2), restart, 65_536, 8, 0, ct);
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal("no_data", result);
            Assert.Equal(0, requests);
            Assert.Equal(0, json.GetProperty("measures").GetArrayLength());
            Assert.Equal(3, json.GetProperty("not_measured").GetArrayLength());
            Assert.All(json.GetProperty("not_measured").EnumerateArray(),
                n => Assert.Contains("restarted at " + ChangeWatchRestart.Minute(restart) + " UTC", n.GetProperty("reason").GetString(), StringComparison.Ordinal));
            Assert.Equal("1", await TextAsync(h.Connection, "SELECT attempts::text FROM config.change_watches", ct));
        });
    }

    /// <summary>
    /// No collector run that reads the start time and no snapshot after the window ended. The watch waits while the bound (30 minutes after the window's end) has not
    /// passed, then every measure is not measured with the unread start time as the reason, the watch had no data and opens no request. A run before the window's
    /// end, a run that was logged after it but started before it (the start time was read before the window ended) and a run of a collector that does not read the
    /// start time (query_stats) after it are no evidence.
    /// </summary>
    [Theory]
    [InlineData(10, "open", "")]
    [InlineData(29, "open", "")]
    [InlineData(31, "closed", "no_data")]
    public async Task NoRunSinceTheWindowEnded_WaitsUntilTheBound_ThenIsNotMeasuredForThatReason(int minutesPastWindowEnd, string expectedState, string expectedResult)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-(60 + minutesPastWindowEnd));
            var windowEnd = change.AddHours(1);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await PropertiesAsync(h.Connection, change.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(-2), null, ct);
            await CollectorRunAsync(h.Connection, "query_stats", windowEnd.AddMinutes(1), null, ct);
            await CollectorRunAsync(h.Connection, "cpu_utilization", windowEnd.AddMinutes(1), 180_000, null, ct);

            await h.NewPass().EvaluateDueAsync(ct);

            var (state, attempts) = await WatchStateAsync(h, ct);
            Assert.Equal(expectedState, state);
            Assert.Equal(0, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
            if (expectedState == "open")
            {
                Assert.Equal("0", attempts);
                return;
            }

            var (result, _, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal(expectedResult, result);
            Assert.Equal(0, json.GetProperty("measures").GetArrayLength());
            Assert.Equal(
                new[] { "avg_cpu_percent", "query_avg_duration_ms", "total_wait_ms_per_second" },
                json.GetProperty("not_measured").EnumerateArray().Select(n => n.GetProperty("measure").GetString()!).OrderBy(m => m, StringComparer.Ordinal).ToArray());
            Assert.All(json.GetProperty("not_measured").EnumerateArray(), n =>
            {
                var reason = n.GetProperty("reason").GetString();
                Assert.Contains("start time was not checked after the window ended", reason, StringComparison.Ordinal);
                Assert.Contains("at or after " + ChangeWatchRestart.Minute(windowEnd) + " UTC", reason, StringComparison.Ordinal);
            });
        });
    }

    /// <summary>
    /// A run that saw the start time move re-arms the snapshot, which lands on the next sweep. Until a snapshot exists after that run the watch waits, even with an
    /// unmarked run after the window's end, and once one does (here it shows the restart) the watch is evaluated and the restart is the reason.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunThatSawTheStartTimeMove_HoldsTheWatchUntilASnapshotLandsAfterIt(bool snapshotFollows)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-70);
            var windowEnd = change.AddHours(1);
            var restart = windowEnd.AddMinutes(-12);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await PropertiesAsync(h.Connection, change.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            await CollectorRunAsync(h.Connection, "cpu_utilization", windowEnd.AddMinutes(-10), MovedNote, ct);
            await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(1), null, ct);
            if (snapshotFollows)
            {
                await PropertiesAsync(h.Connection, windowEnd.AddMinutes(-8), restart, 65_536, 8, 0, ct);
            }

            await h.NewPass().EvaluateDueAsync(ct);

            if (!snapshotFollows)
            {
                Assert.Equal(("open", "0"), await WatchStateAsync(h, ct));
                return;
            }

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal("no_data", result);
            Assert.Equal(0, requests);
            Assert.Contains(json.GetProperty("not_measured").EnumerateArray(),
                n => n.GetProperty("reason").GetString()!.Contains("restarted at " + ChangeWatchRestart.Minute(restart) + " UTC", StringComparison.Ordinal));
        });
    }

    /// <summary>
    /// A quiet server holds its snapshot from the day before, and its collectors ran on time: the watch is evaluated at once and gives the verdict it gave before the
    /// check (a duration that moved opens its request), whichever of the two collectors that read the start time ran.
    /// </summary>
    [Theory]
    [InlineData("wait_stats")]
    [InlineData("cpu_utilization")]
    public async Task AQuietServerWithAnOnTimeRun_GivesTodaysVerdict(string collector)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-150);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-20), h.Now.AddDays(-30), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            await CollectorRunAsync(h.Connection, collector, change.AddHours(1).AddMinutes(1), null, ct);

            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal("request_opened", result);
            Assert.Equal(1, requests);
            Assert.Contains(json.GetProperty("measures").EnumerateArray(), m => m.GetProperty("measure").GetString() == "query_avg_duration_ms:Sales:0xA1");
        });
    }

    /// <summary>
    /// A wait is not an attempt. The check runs before the claim, so a watch that waits across more passes than <see cref="ChangeWatchStore.MaxAttempts"/> is still open
    /// with no attempt counted, is not failed, and is evaluated once the evidence exists, as its first and only attempt.
    /// </summary>
    [Fact]
    public async Task AWatchThatWaits_IsNotCountedAsAnAttempt_AndIsEvaluatedOnceTheEvidenceExists()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-70);
            var windowEnd = change.AddHours(1);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await PropertiesAsync(h.Connection, change.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);

            for (var pass = 0; pass < ChangeWatchStore.MaxAttempts + 2; pass++)
            {
                await h.NewPass().EvaluateDueAsync(ct);
                Assert.Equal(("open", "0"), await WatchStateAsync(h, ct));
            }

            await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(1), null, ct);
            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(("closed", "1"), await WatchStateAsync(h, ct));
            Assert.Equal("request_opened", (await ClosedWatchAsync(h, ct)).Result);
        });
    }

    /// <summary>
    /// A snapshot taken at or after the window's end shows every restart before it, so it is enough with no collector run at all: a server whose collectors that
    /// read the start time are off is evaluated at once, as it was before the check.
    /// </summary>
    [Fact]
    public async Task ASnapshotTakenAfterTheWindowEnded_IsEnoughWithNoRun()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-70);
            var windowEnd = change.AddHours(1);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await PropertiesAsync(h.Connection, change.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, windowEnd.AddMinutes(1), change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);

            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, _) = await ClosedWatchAsync(h, ct);
            Assert.Equal("request_opened", result);
            Assert.Equal(1, requests);
        });
    }

    /// <summary>
    /// A watch that holds a restart in the windows it compares is evaluated at once, with no run and no snapshot after the window ended and the bound long past: its
    /// result is that restart, and the unread start time must not replace it with a weaker reason.
    /// </summary>
    [Fact]
    public async Task AWatchThatHoldsARestart_IsEvaluatedAtOnce_AndGivesTheRestartAsTheReason()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-150);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await PropertiesAsync(h.Connection, change.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { RestartChange(change) }, ct);

            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal("no_data", result);
            Assert.Equal(0, requests);
            Assert.Equal(3, json.GetProperty("not_measured").GetArrayLength());
            Assert.All(json.GetProperty("not_measured").EnumerateArray(),
                n => Assert.Contains("restarted at " + ChangeWatchRestart.Minute(change) + " UTC", n.GetProperty("reason").GetString(), StringComparison.Ordinal));
        });
    }

    /// <summary>
    /// The two collectors that read the start time run once an hour on this server. Forty minutes after the window ended with no run since, the previous run was 20
    /// minutes before the end and the next is still to come, so the server is not silent: the bound follows the slower schedule and the watch waits (a constant
    /// 30 minutes would close it unchecked). The run lands and the watch is evaluated and gives the verdict it gave before the check.
    /// </summary>
    [Fact]
    public async Task ASlowSchedule_WaitsForItsNextRun_AndThenGivesTodaysVerdict()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-100);
            var windowEnd = change.AddHours(1);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await PropertiesAsync(h.Connection, change.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            await using (var schedule = new NpgsqlCommand(
                "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes) VALUES ($1, 'wait_stats', 60), ($1, 'cpu_utilization', 60)", h.Connection))
            {
                schedule.Parameters.AddWithValue(ServerId);
                await schedule.ExecuteNonQueryAsync(ct);
            }

            await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(-20), null, ct);

            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(("open", "0"), await WatchStateAsync(h, ct));

            await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(39), null, ct);
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal("request_opened", result);
            Assert.Equal(1, requests);
            Assert.Contains(json.GetProperty("measures").EnumerateArray(), m => m.GetProperty("measure").GetString() == "query_avg_duration_ms:Sales:0xA1");
        });
    }

    /// <summary>
    /// One server, one open watch whose window has ended, and a change found after the window (deferred behind the watch). Read tick by tick, the target is read
    /// again once the watch has been evaluated, not on every tick the watch waits for the start time to be read: the reads over the same ticks are no more than
    /// when the watch is evaluated on the first tick. The deferred change is recorded once the watch is closed, so nothing is lost.
    /// </summary>
    [Fact]
    public async Task AWatchThatWaits_CostsTheTargetNoMoreReadsThanAWatchThatCloses()
    {
        var closed = await ReadsOverTheTicksAsync(runOnTime: true);
        var waiting = await ReadsOverTheTicksAsync(runOnTime: false);

        Assert.True(closed >= 1, $"the closing watch's target was read {closed} times");
        Assert.True(waiting <= closed, $"a waiting watch's target was read {waiting} times over the ticks, a closing one's {closed}");
    }

    /// <summary>The restart reads (one per read of the server's changes) over 50 one-minute ticks, which span the whole wait of a watch (at most the 30-minute bound after its window end), with the watch evaluated on time or waiting for a run.</summary>
    private async Task<int> ReadsOverTheTicksAsync(bool runOnTime)
    {
        var reads = 0;
        await RunAsync(true, async (h, ct) =>
        {
            await ChangeWatchDetectionLiveTests.AddServerAsync(h.Connection, ct);
            var clock = h.Now;
            var pass = h.NewPassAt(() => clock);
            pass.RestartReader = (serverId, after, upTo, token) =>
            {
                reads++;
                return ChangeWatchRestarts.ReadBothAsync(h.Source, serverId, after, upTo, 30, token);
            };

            var change = h.Now.AddMinutes(-70);
            var windowEnd = change.AddHours(1);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-20), h.Now.AddDays(-30), 65_536, 8, 0, ct);
            await ServerConfigAsync(h.Connection, h.Now.AddHours(-4), MemorySetting, 4096, ct);
            await ServerConfigAsync(h.Connection, h.Now.AddMinutes(-6), MemorySetting, 8192, ct);
            await h.Store.SetMarksAsync(ServerId, ChangeWatchStore.MarkSources.ToDictionary(s => s, _ => h.Now.AddHours(-3), StringComparer.Ordinal), ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            if (runOnTime)
            {
                await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(1), null, ct);
            }

            for (var tick = 0; tick < 50; tick++)
            {
                clock = h.Now.AddMinutes(tick);
                h.SetStoreNow(clock);
                await pass.RunOnceAsync(ct);
            }

            Assert.Equal(2, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watches", ct));
            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watches WHERE state = 'closed'", ct));
        });
        return reads;
    }

    private static async Task SeedScheduleAsync(NpgsqlConnection c, string collector, int? minutes, bool enabled, CancellationToken ct)
    {
        if (minutes is not { } frequency)
        {
            return;
        }

        await using var command = new NpgsqlCommand("INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, enabled) VALUES ($1, $2, $3, $4)", c);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(collector);
        command.Parameters.AddWithValue(frequency);
        command.Parameters.AddWithValue(enabled);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// How long a watch waits for the start time to be read follows the slower of the two collectors that read it, from the server's own schedule rows as the worker
    /// resolves them, and never passes <see cref="ChangeWatchPass.StartTimeMaxWait"/> (115 minutes: the detect look-back less the mark slack): a schedule of 0 (on-load only,
    /// read as a day) or a slow interval would otherwise hold the watch past the point where a change made just after its window ages out of the detect look-back.
    /// wait_stats is a delta collector, so an interval of its own past the delta cap is not honoured (the row of 525,600 minutes keeps the shipped one-minute schedule). A
    /// collector the server has switched off never runs, so its schedule is left out, and with both off the bound is the 30-minute floor. The rows at 40 and 60 minutes
    /// are the two sides of the cap (the capture gap limit of 40 is 85 minutes and is kept, that of 60 is 125 and is held to 115).
    /// </summary>
    [Theory]
    [InlineData(null, null, true, true, 30)]
    [InlineData(0, 1, true, true, 115)]
    [InlineData(1, 525_600, true, true, 115)]
    [InlineData(525_600, 1, true, true, 30)]
    [InlineData(0, 1, false, true, 30)]
    [InlineData(1, 525_600, true, false, 30)]
    [InlineData(0, 525_600, false, false, 30)]
    [InlineData(20, 10, true, true, 45)]
    [InlineData(1, 40, true, true, 85)]
    [InlineData(1, 60, true, true, 115)]
    [InlineData(1, 720, true, true, 115)]
    public async Task TheStartTimeBound_FollowsTheEnabledSchedules_AndNeverPassesTheDetectLookbackLessTheSlack(int? waitMinutes, int? cpuMinutes, bool waitEnabled, bool cpuEnabled, int expectedMinutes)
    {
        await RunAsync(true, async (h, ct) =>
        {
            await SeedScheduleAsync(h.Connection, "wait_stats", waitMinutes, waitEnabled, ct);
            await SeedScheduleAsync(h.Connection, "cpu_utilization", cpuMinutes, cpuEnabled, ct);

            var bound = await new ChangeWatchEvaluator(h.Source, 30).StartTimeBoundAsync(ServerId, ct);

            Assert.Equal(TimeSpan.FromMinutes(expectedMinutes), bound);
        });
    }

    /// <summary>
    /// A fleet-wide schedule row (no server id) is layered in for a server that has no row of its own, and the server's own row wins over it: the fleet row holds
    /// cpu_utilization at 720 minutes, which gives the cap for a server with no row and the 30-minute floor for one whose own row is the shipped one minute.
    /// </summary>
    [Theory]
    [InlineData(null, 115)]
    [InlineData(1, 30)]
    public async Task TheStartTimeBound_TakesTheFleetWideRow_UnlessTheServerHasItsOwn(int? ownCpuMinutes, int expectedMinutes)
    {
        await RunAsync(true, async (h, ct) =>
        {
            await using (var fleet = new NpgsqlCommand(
                "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, enabled) VALUES (NULL, 'cpu_utilization', 720, true)", h.Connection))
            {
                await fleet.ExecuteNonQueryAsync(ct);
            }

            await SeedScheduleAsync(h.Connection, "cpu_utilization", ownCpuMinutes, true, ct);

            Assert.Equal(TimeSpan.FromMinutes(expectedMinutes), await new ChangeWatchEvaluator(h.Source, 30).StartTimeBoundAsync(ServerId, ct));
        });
    }

    /// <summary>
    /// A schedule read that fails fails the bound: it is not read as the shipped schedules, which would close a watch on a slow schedule as not checked after 30 minutes on a
    /// fault that says nothing about the server. The pass counts the fault as an attempt (<see cref="AStartTimeCheckThatNeverWorks_ClosesTheWatchFailedAtTheCap_AndTheChangeAfterTheWindowIsRecorded"/>).
    /// </summary>
    [Fact]
    public async Task AFailedScheduleRead_FailsTheBound_AndIsNotReadAsTheShippedSchedules()
    {
        await RunAsync(true, async (h, ct) =>
        {
            await SeedScheduleAsync(h.Connection, "cpu_utilization", 20, true, ct);
            var evaluator = new ChangeWatchEvaluator(h.Source, 30);
            Assert.Equal(TimeSpan.FromMinutes(45), await evaluator.StartTimeBoundAsync(ServerId, ct));

            await ExecuteAsync(h.Connection, "ALTER TABLE config.config_collector_schedules RENAME TO config_collector_schedules_out_of_reach", ct);

            await Assert.ThrowsAnyAsync<PostgresException>(() => evaluator.StartTimeBoundAsync(ServerId, ct));
        });
    }

    /// <summary>
    /// The one-row read of the runs gives the verdicts of reading every run: no run since the window's end waits, a run that started after it with nothing moved is
    /// checked, a note that only names the measurement (a count of 0) is no move, a marked run with moves after the newest snapshot waits for the snapshot that
    /// follows it, and a marked run logged before the newest snapshot is already followed by one.
    /// </summary>
    [Theory]
    [InlineData("no runs", "Waiting")]
    [InlineData("an unmarked run after the end", "Checked")]
    [InlineData("a run that names the marker with a count of 0", "Checked")]
    [InlineData("a marked run with moves after the newest snapshot", "Waiting")]
    [InlineData("a marked run with moves before the newest snapshot", "Checked")]
    public async Task TheRunCheck_GivesTheVerdictOfEveryRun(string runs, string expected)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-65);
            var windowEnd = change.AddHours(1);
            var snapshotAt = runs == "a marked run with moves before the newest snapshot" ? windowEnd.AddMinutes(-10) : windowEnd.AddHours(-6);
            await PropertiesAsync(h.Connection, snapshotAt, change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            var count0 = PerformanceMonitor.Collectors.ServerEpoch.IdentityChangesMeasurement + "=0";
            switch (runs)
            {
                case "an unmarked run after the end":
                    await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(1), null, ct);
                    break;
                case "a run that names the marker with a count of 0":
                    await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(1), count0, ct);
                    break;
                case "a marked run with moves after the newest snapshot":
                    await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(1), MovedNote, ct);
                    break;
                case "a marked run with moves before the newest snapshot":
                    await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(-11), MovedNote, ct);
                    await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(1), null, ct);
                    break;
            }

            var watch = (await h.Store.DueAsync(ct)).Single();
            var check = await new ChangeWatchEvaluator(h.Source, 30).CheckStartTimeAfterWindowAsync(watch, DateTime.SpecifyKind(windowEnd.AddMinutes(10), DateTimeKind.Utc), ct);

            Assert.Equal(expected, check.Readiness.ToString());
        });
    }

    /// <summary>#13139: the schedule read never waits for the check's own connection: the check answers on a pool of one.</summary>
    [Fact]
    public async Task OnAPoolOfOneConnection_TheStartTimeCheckAnswers()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-65);
            var windowEnd = change.AddHours(1);
            await PropertiesAsync(h.Connection, windowEnd.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(1), null, ct);
            var watch = (await h.Store.DueAsync(ct)).Single();
            await using var one = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(h.ConnectionString) { Pooling = true, MaxPoolSize = 1, Timeout = 15 }.ConnectionString);

            var check = await new ChangeWatchEvaluator(one, 30).CheckStartTimeAfterWindowAsync(watch, DateTime.SpecifyKind(windowEnd.AddMinutes(10), DateTimeKind.Utc), ct);

            Assert.Equal("Checked", check.Readiness.ToString());
        });
    }

    /// <summary>
    /// A snapshot whose start time is later than its own capture (read through that snapshot's clock) shows a wrong clock. It is no restart and it does not raise the
    /// mark, so the real restart after it is still found. A start only seconds ahead of its capture is skew between the two clocks and counts as a start.
    /// </summary>
    [Fact]
    public void AStartTimeLaterThanItsOwnCapture_IsLeftOutOfTheMark_AndALaterRealRestartIsStillFound()
    {
        var start = T0.AddDays(-3);
        var future = T0.AddDays(3);
        var realRestart = T0.AddMinutes(90);
        var snapshots = new[] { Snap(T0, start), Snap(T0.AddHours(1), future), Snap(T0.AddHours(2), realRestart) };

        var restart = Assert.Single(ChangeWatchRestarts.Diff(snapshots));
        Assert.Equal(realRestart, restart.StartUtc);
        Assert.Equal(realRestart, restart.DatedUtc);

        var skewed = new[] { Snap(T0, start), Snap(T0.AddHours(1), T0.AddHours(1).AddMinutes(2)) };
        var skew = Assert.Single(ChangeWatchRestarts.Diff(skewed));
        Assert.Equal(T0.AddHours(1), skew.DatedUtc);
    }

    /// <summary>
    /// The future-start rule reads the start time through the offset of its own capture (a server ten hours ahead of UTC here), in the diff and in the SQL read alike: a start
    /// 4 minutes 59 seconds ahead of the capture is skew and counts as a start, one 5 minutes 1 second ahead is a wrong clock and is left out. The SQL read is asserted on the
    /// snapshots it returns, before <see cref="ChangeWatchRestarts.Diff"/> sees them (which drops such a snapshot too), so a tolerance above 300 seconds in the SQL fails.
    /// </summary>
    [Theory]
    [InlineData(299, 2, 1)]
    [InlineData(301, 1, 0)]
    public async Task TheFutureStartRule_ReadsTheOffsetOfTheCapture_InTheDiffAndInTheSqlRead(int secondsAhead, int expectedSnapshots, int expectedRestarts)
    {
        const int offsetMinutes = 600;
        var second = T0.AddHours(1);
        var oldStart = T0.AddDays(-3).AddMinutes(offsetMinutes);
        var newStart = second.AddMinutes(offsetMinutes).AddSeconds(secondsAhead);
        var snapshots = new[]
        {
            new ChangeWatchRestarts.Snapshot(T0, oldStart, 65_536, 8, offsetMinutes, null),
            new ChangeWatchRestarts.Snapshot(second, newStart, 65_536, 8, offsetMinutes, null),
        };

        Assert.Equal(expectedRestarts, ChangeWatchRestarts.Diff(snapshots).Count);

        await RunAsync(true, async (h, ct) =>
        {
            await PropertiesAsync(h.Connection, T0, oldStart, 65_536, 8, offsetMinutes, ct);
            await PropertiesAsync(h.Connection, second, newStart, 65_536, 8, offsetMinutes, ct);

            Assert.Equal(expectedSnapshots, (await ChangeWatchRestarts.ReadSnapshotsAsync(h.Connection, ServerId, T0, second.AddMinutes(1), 30, ct)).Count);

            var read = await ChangeWatchRestarts.ReadAsync(h.Connection, ServerId, T0, second.AddMinutes(1), 30, ct);

            Assert.Equal(expectedRestarts, read.Count);
        });
    }

    /// <summary>
    /// A resize across a snapshot from a wrong clock is not lost: that snapshot is neither end of a pair (the rule <see cref="ChangeWatchRestarts.Diff"/> keeps), so the pair is
    /// the snapshots on each side of it, which hold the same start time and different memory and cores.
    /// </summary>
    [Fact]
    public void AResizeAcrossAWrongClockSnapshot_IsStillOneResize_AndNoRestart()
    {
        var start = T0.AddDays(-3);
        var snapshots = new[] { Snap(T0, start), Snap(T0.AddHours(1), T0.AddDays(3)), Snap(T0.AddHours(2), start, 131_072, 16) };

        var resize = Assert.Single(ChangeWatchRestarts.DiffResizes(snapshots));
        Assert.Equal(T0.AddHours(2), resize.SeenUtc);
        Assert.Empty(ChangeWatchRestarts.Diff(snapshots));
    }

    /// <summary>
    /// A snapshot from a wrong clock is never the baseline or the seed of the restart read. A start time days ahead of its capture landed (W) before the mark, and the
    /// instance restarted after it (R2): the read from the mark begins at the newest snapshot that shows a start (the restart R1 that came before W), not at W, so R2 has
    /// a snapshot to differ from and is found, once.
    /// </summary>
    [Fact]
    public async Task AWrongClockSnapshotBeforeTheMark_IsNeitherTheBaselineNorTheSeed_AndTheRestartAfterItIsFound()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstStart = h.Now.AddDays(-10);
            var r1Start = h.Now.AddHours(-9).AddMinutes(-2);
            var r2Start = h.Now.AddHours(-2).AddMinutes(-3);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-10), firstStart, 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-9), r1Start, 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-6), h.Now.AddHours(-6).AddDays(3), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-2), r2Start, 65_536, 8, 0, ct);
            var mark = h.Now.AddHours(-5);

            var restart = Assert.Single(await ChangeWatchRestarts.ReadAsync(h.Connection, ServerId, mark, h.Now, 30, ct));

            Assert.Equal(r2Start, restart.StartUtc);
            Assert.Equal(r2Start, restart.DatedUtc);

            var found = await h.NewPass().ReadChangesAsync(ServerId, mark, h.Now, ct);
            Assert.Single(found, c => c.Kind == ChangeWatchRestarts.Kind);
        });
    }

    /// <summary>
    /// The seed of the restart read leaves out a snapshot from a wrong clock apart from the baseline. The history before the mark alternates between two nodes (S1 on node B,
    /// whose start is the newer, then S2 on node A, whose start is older), then a snapshot whose start is days ahead of its capture (W), then S3 on node B again. The baseline
    /// is S2, the newest snapshot that shows a plausible start, and the seed is S1, the plausible snapshot with the newest start, so the read holds node B's start as seen and
    /// S3 is no restart. Were W the seed (it holds the newest start of all), the outer rule would drop it, the high-water mark would fall to node A's start, and S3 would read
    /// as a restart of node B.
    /// </summary>
    [Fact]
    public async Task AWrongClockSnapshotBeforeTheMark_IsNotTheSeed_SoTheNewestStartTheHistoryHeldStaysTheMark()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var nodeB = h.Now.AddDays(-5);
            var nodeA = h.Now.AddDays(-20);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-12), nodeB, 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-11), nodeA, 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-6), h.Now.AddHours(-6).AddDays(3), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, h.Now.AddHours(-2), nodeB, 65_536, 8, 0, ct);
            var mark = h.Now.AddHours(-5);

            Assert.Empty(await ChangeWatchRestarts.ReadAsync(h.Connection, ServerId, mark, h.Now, 30, ct));
            Assert.DoesNotContain(await h.NewPass().ReadChangesAsync(ServerId, mark, h.Now, ct), c => c.Kind == ChangeWatchRestarts.Kind);
        });
    }

    /// <summary>
    /// The check that the start time was read after the window ended leaves out a snapshot from a wrong clock, as every read of the snapshots does: the restart reads drop
    /// such a snapshot, so it is no evidence the start time was read, and a restart whose first snapshot it is would be judged across unseen. Here the first snapshot after a
    /// restart is stamped by a host clock more than five minutes behind the server's, so the check waits (nothing else was read since the window ended); a snapshot that
    /// follows with a plausible start time is the evidence.
    /// </summary>
    [Theory]
    [InlineData(false, "Waiting")]
    [InlineData(true, "Checked")]
    public async Task ASnapshotFromAWrongClockAfterTheWindow_IsNoEvidenceTheStartTimeWasRead(bool aPlausibleSnapshotFollows, string expected)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-65);
            var windowEnd = change.AddHours(1);
            await PropertiesAsync(h.Connection, windowEnd.AddHours(-6), change.AddDays(-3), 65_536, 8, 0, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);
            await PropertiesAsync(h.Connection, windowEnd.AddMinutes(1), windowEnd.AddMinutes(7), 65_536, 8, 0, ct);
            if (aPlausibleSnapshotFollows)
            {
                await PropertiesAsync(h.Connection, windowEnd.AddMinutes(8), windowEnd.AddMinutes(-2), 65_536, 8, 0, ct);
            }

            var watch = (await h.Store.DueAsync(ct)).Single();
            var check = await new ChangeWatchEvaluator(h.Source, 30).CheckStartTimeAfterWindowAsync(watch, DateTime.SpecifyKind(windowEnd.AddMinutes(10), DateTimeKind.Utc), ct);

            Assert.Equal(expected, check.Readiness.ToString());
        });
    }

    /// <summary>
    /// A restart in the repeated hour of a fall-back (New York, 1 November 2026, 06:00 UTC): the instance starts at 01:55 daylight time (05:55 UTC) and its first snapshot is
    /// captured ten minutes later at the standard offset (-300). The SQL rule reads the start through that offset, an hour late and so ahead of its capture, and leaves the
    /// snapshot out; the exact rule reads it through the zone and keeps it. A setting changes at that capture and a collector run lands on time after the window. The newest
    /// snapshot the SQL reads is the one before the restart, so the run alone would read as checked and the watch would be compared across the restart. The snapshot the SQL
    /// leaves out is a move with no snapshot: the check waits, then the watch closes not compared.
    /// </summary>
    [Fact]
    public async Task ARestartInTheRepeatedHourOfAFallBack_IsAMoveTheCheckWaitsFor_AndTheWatchIsNotComparedAcrossIt()
    {
        await RunAsync(true, async (h, ct) =>
        {
            const string zone = "America/New_York";
            var capture = new DateTime(2026, 11, 1, 6, 5, 0, DateTimeKind.Utc);
            var windowEnd = capture.AddHours(1);
            await SeedAsync(h.Connection, "server_properties", new Dictionary<string, object>
            {
                ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = Naive(capture.AddDays(-1)), ["sqlserver_start_time"] = Naive(new DateTime(2026, 10, 20, 8, 0, 0)),
                ["physical_memory_mb"] = 65_536L, ["cpu_count"] = 8, ["utc_offset_minutes"] = -240, ["time_zone_id"] = zone,
            }, ct);
            var restarted = new ChangeWatchRestarts.Snapshot(capture, new DateTime(2026, 11, 1, 1, 55, 0), 65_536, 8, -300, zone);
            Assert.False(ChangeWatchRestarts.StartsAfterCapture(restarted));
            await SeedAsync(h.Connection, "server_properties", new Dictionary<string, object>
            {
                ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = Naive(capture), ["sqlserver_start_time"] = Naive(restarted.StartLocal),
                ["physical_memory_mb"] = 65_536L, ["cpu_count"] = 8, ["utc_offset_minutes"] = -300, ["time_zone_id"] = zone,
            }, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(capture) }, ct);
            await CollectorRunAsync(h.Connection, "wait_stats", windowEnd.AddMinutes(1), null, ct);

            h.SetStoreNow(windowEnd.AddMinutes(10));
            var watch = (await h.Store.DueAsync(ct)).Single();
            var evaluator = new ChangeWatchEvaluator(h.Source, 30);
            Assert.Equal("Waiting", (await evaluator.CheckStartTimeAfterWindowAsync(watch, windowEnd.AddMinutes(10), ct)).Readiness.ToString());
            Assert.Equal("Unchecked", (await evaluator.CheckStartTimeAfterWindowAsync(watch, windowEnd.AddHours(3), ct)).Readiness.ToString());

            var clock = windowEnd.AddHours(3);
            h.SetStoreNow(clock);
            await h.NewPassAt(() => clock).EvaluateDueAsync(ct);

            var (result, requests, _) = await ClosedWatchAsync(h, ct);
            Assert.Equal("no_data", result);
            Assert.Equal(0, requests);
        });
    }
}
