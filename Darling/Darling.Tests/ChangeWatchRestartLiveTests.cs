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
/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres (RunAsync), so the class is deliberately NOT [Collection("live-postgres")]. */
public sealed class ChangeWatchRestartLiveTests
{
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
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal(0, requests);
            Assert.Equal("no_data", result);
            Assert.Equal(2, await CountAsync(h.Connection, "SELECT count(*) FROM config.change_watch_changes", ct));
            Assert.Equal(restart, (await h.Store.ListAsync(ServerId, null, 10, null, ct)).Single().FirstChangeUtc);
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
    /// A start time that is not after the previous snapshot cannot be this instance's restart (the old instance was alive at that snapshot), such as the other
    /// node of a failover that has been up longer. It is one restart change dated at the capture that first showed it, and says when it was seen.
    /// </summary>
    [Fact]
    public async Task AStartTimeOlderThanThePreviousSnapshot_IsDatedAtTheCaptureThatShowedIt()
    {
        await RunAsync(true, async (h, ct) =>
        {
            var firstCapture = h.Now.AddHours(-6);
            var secondCapture = h.Now.AddHours(-3);
            await PropertiesAsync(h.Connection, firstCapture, firstCapture.AddDays(-3), 65_536, 8, 0, ct);
            await PropertiesAsync(h.Connection, secondCapture, firstCapture.AddDays(-9), 65_536, 8, 0, ct);

            var found = await h.NewPass().ReadChangesAsync(ServerId, firstCapture.AddMinutes(1), h.Now, ct);

            var change = Assert.Single(found);
            Assert.Equal(secondCapture, change.ChangeTimeUtc);
            Assert.Equal("restart:" + Stamp(secondCapture), change.Key);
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
    /// does not move and the watch is flat. A restart after the week-earlier window began (three days before the change, or inside that window) and not in the
    /// hour before or after leaves that comparison not measured with the restart as the reason: the measure is compared with the hour before alone, as it is
    /// when the week-earlier window holds no rows, and it moves. A restart at or before that window's start, even one first captured after the window began, or
    /// none, leaves the comparison as it is.
    /// </summary>
    [Theory]
    [InlineData(null, 2, "flat", 0, false)]
    [InlineData(-8 * 24 * 60, 2, "flat", 0, false)]
    [InlineData((-7 * 24 * 60) - 10, 15, "flat", 0, false)]
    [InlineData(-3 * 24 * 60, 2, "request_opened", 1, true)]
    [InlineData((-7 * 24 * 60) + 30, 2, "request_opened", 1, true)]
    public async Task ARestartInTheWeekEarlierSpan_LeavesThatComparisonNotMeasured_AndTheHourBeforeStillCompares(
        int? restartMinutesFromChange, int capturedMinutesAfterRestart, string expectedResult, int expectedRequests, bool weekNotMeasured)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-150);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await SeedPlanCacheAsync(h.Connection, change.AddDays(-7), "0xA1", 4_000, 4_000, ct);
            DateTime? restart = null;
            if (restartMinutesFromChange is { } offset)
            {
                restart = change.AddMinutes(offset);
                await PropertiesAsync(h.Connection, restart.Value.AddHours(-6), restart.Value.AddDays(-3), 65_536, 8, 0, ct);
                await PropertiesAsync(h.Connection, restart.Value.AddMinutes(capturedMinutesAfterRestart), restart.Value, 65_536, 8, 0, ct);
            }

            await h.Store.RecordChangesAsync(ServerId, ServerName, new[] { Setting(change) }, ct);

            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal(expectedResult, result);
            Assert.Equal(expectedRequests, requests);
            var weekEntries = json.GetProperty("not_measured").EnumerateArray()
                .Where(n => n.GetProperty("measure").GetString() == "query_avg_duration_ms (week earlier)").ToList();
            if (weekNotMeasured)
            {
                var entry = Assert.Single(weekEntries);
                Assert.Contains("restarted at " + ChangeWatchRestart.Minute(restart!.Value) + " UTC", entry.GetProperty("reason").GetString(), StringComparison.Ordinal);
                var measure = Assert.Single(json.GetProperty("measures").EnumerateArray(), m => m.GetProperty("measure").GetString() == "query_avg_duration_ms:Sales:0xA1");
                Assert.Equal(JsonValueKind.Null, measure.GetProperty("week_earlier").ValueKind);
                Assert.True(measure.GetProperty("moved").GetBoolean());
            }
            else
            {
                Assert.Empty(weekEntries);
                Assert.Equal(0, json.GetProperty("measures").GetArrayLength());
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
            await h.NewPass().EvaluateDueAsync(ct);

            var (result, requests, json) = await ClosedWatchAsync(h, ct);
            Assert.Equal("no_data", result);
            Assert.Equal(0, requests);
            Assert.Equal(0, json.GetProperty("measures").GetArrayLength());
            Assert.Equal(start, (await h.Store.ListAsync(ServerId, null, 10, null, ct)).Single().FirstChangeUtc);
            Assert.All(json.GetProperty("not_measured").EnumerateArray(),
                n => Assert.Contains("restarted at " + ChangeWatchRestart.Minute(start) + " UTC", n.GetProperty("reason").GetString(), StringComparison.Ordinal));
        });
    }
}
