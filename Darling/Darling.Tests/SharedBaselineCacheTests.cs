/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3941: the process's shared baseline tier. Every scheduled pass built a fresh <see cref="DarlingAnalysisService"/>,
/// whose providers' bucket cache died with the pass, so every pass recomputed every 30-day baseline and the MCP and web
/// hosts paid for them again. <see cref="BaselineCache"/> is the second tier the three hosts share; these pin the rule
/// that decides when one of its entries answers (hour, engine, TTL, success only) and the wiring that hands the ONE
/// instance to every host.
/// </summary>
public sealed class SharedBaselineCacheTests
{
    private static readonly DateTime Hour = new(2026, 9, 22, 6, 0, 0, DateTimeKind.Unspecified);

    private static PgBaselineProvider.CachedBaseline Entry(DateTime analysisHour, DateTime realTime) => new()
    {
        ComputedAt = analysisHour,
        RealTime = realTime,
        Buckets = new Dictionary<(int HourOfDay, int DayOfWeek), BaselineBucket>(),
        Clock = LocalClockWindow.Utc(analysisHour),
    };

    [Fact]
    public void AnEntry_AnswersOnlyItsOwnHourAndEngine_AndOnlyInsideTheTtl()
    {
        var cache = new BaselineCache();
        var entry = Entry(Hour, DateTime.UtcNow);
        cache.Put("sql", 7, "7:cpu", entry);

        Assert.True(cache.TryGet("sql", 7, "7:cpu", Hour, out var hit));
        Assert.Same(entry, hit);

        /* The next analysis hour is a different window: never this entry. */
        Assert.False(cache.TryGet("sql", 7, "7:cpu", Hour.AddHours(1), out _));
        /* Another engine's provider, the same server id and cache key: never this entry. */
        Assert.False(cache.TryGet("pg", 7, "7:cpu", Hour, out _));
        /* Another series or server. */
        Assert.False(cache.TryGet("sql", 7, "7:waits", Hour, out _));
        Assert.False(cache.TryGet("sql", 8, "7:cpu", Hour, out _));

        /* A compute a full TTL old is dead whatever its hour. */
        cache.Put("sql", 7, "7:io", Entry(Hour, DateTime.UtcNow - PgBaselineProvider.CacheTtl - TimeSpan.FromSeconds(1)));
        Assert.False(cache.TryGet("sql", 7, "7:io", Hour, out _));
    }

    [Fact]
    public void TheSweep_DropsOnlyTheEntriesNoLookupCanTake()
    {
        var cache = new BaselineCache();
        var now = DateTime.UtcNow;
        cache.Put("sql", 1, "1:cpu", Entry(Hour, now - PgBaselineProvider.CacheTtl - TimeSpan.FromMinutes(1)));
        cache.Put("sql", 1, "1:waits", Entry(Hour, now));
        cache.Put("pg", 2, "2:pg_statement_share:42", Entry(Hour.AddHours(-3), now - TimeSpan.FromHours(5)));
        Assert.Equal(3, cache.Count);

        /* Not due yet: the tier was built moments ago, and a sweep runs at most once per quarter TTL. */
        cache.SweepIfDue(now);
        Assert.Equal(3, cache.Count);

        cache.SweepIfDue(now + PgBaselineProvider.CacheTtl / 3);
        Assert.Equal(1, cache.Count);
        Assert.True(cache.TryGet("sql", 1, "1:waits", Hour, out _));
    }

    [Fact]
    public void Invalidate_DropsEveryEntryForTheServer_OfEveryEngineAndHour()
    {
        var cache = new BaselineCache();
        var now = DateTime.UtcNow;
        cache.Put("sql", 1, "1:cpu", Entry(Hour, now));
        cache.Put("pg", 1, "1:pg_tps", Entry(Hour.AddHours(-1), now));
        cache.Put("pg", 12, "12:pg_tps", Entry(Hour, now));

        cache.Invalidate(1);

        Assert.Equal(1, cache.Count);
        Assert.True(cache.TryGet("pg", 12, "12:pg_tps", Hour, out _));
    }

    /// <summary>The sweep's two halves, shared by the tier and every provider's own cache: the gate opens once per quarter
    /// TTL, to one caller; the removal takes exactly the entries no lookup can take.</summary>
    [Fact]
    public void TheSweepGate_OpensOncePerQuarterTtl_AndRemoveDead_TakesOnlyTheDead()
    {
        var now = DateTime.UtcNow;
        var lastSweep = now.Ticks;
        Assert.False(BaselineCache.SweepIsDue(ref lastSweep, now + PgBaselineProvider.CacheTtl / 5));
        Assert.True(BaselineCache.SweepIsDue(ref lastSweep, now + PgBaselineProvider.CacheTtl / 3));
        Assert.False(BaselineCache.SweepIsDue(ref lastSweep, now + PgBaselineProvider.CacheTtl / 3));

        var map = new ConcurrentDictionary<string, PgBaselineProvider.CachedBaseline>(StringComparer.Ordinal)
        {
            ["1:cpu"] = Entry(Hour, now),
            ["1:pg_statement_share:42"] = Entry(Hour, now - PgBaselineProvider.CacheTtl),
            ["1:pg_statement_share:43"] = Entry(Hour.AddHours(-2), now - TimeSpan.FromHours(3)),
        };
        Assert.Equal(2, BaselineCache.RemoveDead(map, now));
        Assert.Equal(["1:cpu"], map.Keys);
    }

    /// <summary>
    /// The wiring, resolved from the service's own container (#5950): ONE <see cref="BaselineCache"/> per process, and the
    /// worker, the MCP host and the web host each hold THAT instance. A host that fell back to a private cache would quietly
    /// reopen the gap (a scheduled pass cannot warm an MCP call it does not share with). The container is built by
    /// <c>DarlingProcessServices.Add</c>, the registration Program.cs runs.
    /// </summary>
    [Fact]
    public async Task TheContainer_HandsTheOneBaselineCacheToTheWorkerAndBothHosts()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        DarlingProcessServices.Add(services, stoppedMarkerPath: null);
        await using var provider = services.BuildServiceProvider();

        var shared = provider.GetRequiredService<BaselineCache>();
        var hosted = provider.GetServices<IHostedService>().ToList();
        var worker = hosted.OfType<DarlingWorker>().Single();
        var mcp = hosted.OfType<DarlingMcpHostService>().Single();
        var web = hosted.OfType<DarlingWebHostService>().Single();

        Assert.Same(shared, provider.GetRequiredService<BaselineCache>());
        Assert.Same(shared, worker.SharedBaselineCache);
        Assert.Same(shared, mcp.SharedBaselineCache);
        Assert.Same(shared, web.SharedBaselineCache);
    }
}

/// <summary>
/// The statements Npgsql executed inside a call, off its own tracing activities (source <c>Npgsql</c>, the text in
/// <c>db.query.text</c>), kept only when they descend from the call's own root activity — so statements other tests
/// run concurrently are never counted. The #3901 equivalence test's capture, shared here for the baseline count.
/// </summary>
internal static class CommandCapture
{
    /// <summary>A baseline COMPUTE: every bucket statement keys on the target's local clock through the one shared
    /// spelling (<see cref="BaselineLocalClock.LocalCollectionTimeSql"/>, which <c>LocalClockBucketKeyTests</c> holds
    /// every arm to), and nothing else the pass runs does, except B's tiled window reads (#3653), which key their
    /// tiles through WindowTiles.LocalHourSql and are excluded by name.</summary>
    internal static bool IsBaselineRead(string sql) =>
        sql.Contains(BaselineLocalClock.LocalCollectionTimeSql, StringComparison.Ordinal)
        && !sql.Contains(WindowTiles.LocalHourSql, StringComparison.Ordinal);

    internal static async Task<(T Result, int BaselineReads)> CountBaselineReadsAsync<T>(Func<Task<T>> body)
    {
        var (result, commands) = await CaptureAsync(body);
        return (result, commands.Count(IsBaselineRead));
    }

    internal static async Task<(T Result, List<string> Commands)> CaptureAsync<T>(Func<Task<T>> body)
    {
        using var source = new ActivitySource("Darling.Tests.3941");
        var captured = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == "Npgsql" || s.Name == source.Name,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = captured.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);

        T result;
        ActivityTraceId trace;
        using (var root = source.StartActivity("shared-baseline-probe"))
        {
            Assert.NotNull(root);
            trace = root!.TraceId;
            result = await body();
        }

        var commands = captured
            .Where(a => a.Source.Name == "Npgsql" && a.TraceId == trace)
            .Select(a => a.TagObjects.Select(t => t.Value as string).FirstOrDefault(v => v is not null && v.Contains("SELECT", StringComparison.OrdinalIgnoreCase)))
            .Where(text => text is not null)
            .Select(text => text!)
            .ToList();
        return (result, commands);
    }
}
