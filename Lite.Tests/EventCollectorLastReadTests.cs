/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// With no stored event, the event collectors cut off from the last successful read, not from the collection time less the
/// first-run window (#12635). The deadlock case is in <see cref="DeadlocksCollectorDefinitionTests"/>.
/// </summary>
public sealed class EventCollectorLastReadTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();
    private static readonly DateTime s_firstRead = new(2026, 7, 2, 11, 45, 0, DateTimeKind.Utc);

    private sealed record Collector(
        IReadOnlyList<string> StateKeys,
        Func<CollectorContext, CollectorQuery> Build,
        Func<CollectorContext, FakeCollectorDataReader, Task> Read);

    private static Collector Wrap<TRow>(CollectorDefinitionBase<TRow> definition) => new(
        definition.StateKeys,
        definition.BuildQuery,
        async (context, reader) => await definition.ReadAsync(reader, context, CancellationToken.None));

    private static Collector Of(string name) => name switch
    {
        "attention" => Wrap(AttentionCollector.Instance),
        "blocked_process_report" => Wrap(BlockedProcessReportCollector.Instance),
        "long_query_completions" => Wrap(LongQueryCompletionsCollector.Instance),
        "system_health_events" => Wrap(SystemHealthEventsCollector.Instance),
        _ => throw new ArgumentOutOfRangeException(nameof(name)),
    };

    private static CollectorContext Context(
        DateTime collectionTime, IReadOnlyDictionary<string, string>? state = null, string? database = null,
        bool attention = false)
        => new()
        {
            ServerId = 42,
            ServerName = "test-server",
            CollectionTime = collectionTime,
            Deltas = s_deltas,
            Target = new CollectorTargetInfo { IsAzureSqlDb = database is not null, SqlMajorVersion = 16 },
            State = state ?? CollectorContext.NoState,
            CurrentDatabaseName = database,
            AlwaysOnSessionName = attention ? "PerformanceMonitor_Lite_0a1b2c3d_Attention" : null,
            LongQuerySessionName = LongQueryCompletionsCollector.XeSessionNameFor(LongQueryCompletionsCollector.LiteProduct, "0a1b2c3d"),
        };

    private static object? Cutoff(Collector collector, CollectorContext context)
        => collector.Build(context).Parameters.Single(p => p.Name == "@cutoff_time").Value;

    /* System health never runs per database, so it has the server form only. */
    [Theory]
    [InlineData("attention", null)]
    [InlineData("attention", "zeta")]
    [InlineData("blocked_process_report", null)]
    [InlineData("blocked_process_report", "zeta")]
    [InlineData("long_query_completions", null)]
    [InlineData("long_query_completions", "zeta")]
    [InlineData("system_health_events", null)]
    public async Task NoStoredEvent_CutsOffFromTheLastSuccessfulRead(string name, string? database)
    {
        var collector = Of(name);
        var first = Context(s_firstRead, database: database, attention: name == "attention");
        Assert.Equal(s_firstRead - CollectorContext.EventFallbackWindow, Cutoff(collector, first));

        using var reader = new FakeCollectorDataReader();
        await collector.Read(first, reader);
        Assert.Empty(first.PendingState);
        first.LandStagedItemState();

        var next = Context(s_firstRead.AddMinutes(15), first.PendingState, database, name == "attention");

        Assert.Equal(s_firstRead - CollectorContext.EventFallbackWindow, Cutoff(collector, next));
        Assert.Contains(LastReadState.StateKey, collector.StateKeys);
    }

    /* What a file read that stopped at the cap returns when every event it reached is older than the cutoff. */
    private static FakeCollectorDataReader CappedReadOfOldEvents()
    {
        var n = DBNull.Value;
        return FakeCollectorDataReader.WithResultSets(
            Array.Empty<object[]>(),
            new[] { new object[] { n, n, n, n, n, n, "system_health_0_1.xel", 4096L } });
    }

    /* #14261: the first read's time is the only record of where its window started, so a capped one is kept too. */
    [Fact]
    public async Task SystemHealth_ACappedFirstRead_KeepsItsWindowForTheNextRead()
    {
        var collector = Of("system_health_events");
        var first = Context(s_firstRead);
        var firstCutoff = (DateTime)Cutoff(collector, first)!;
        using var reader = CappedReadOfOldEvents();
        await collector.Read(first, reader);
        first.LandStagedItemState();

        var next = Context(s_firstRead.AddMinutes(5), first.PendingState);

        var eventTime = firstCutoff.AddMinutes(2);
        Assert.True((DateTime)Cutoff(collector, next)! < eventTime, "the second read's cutoff skips an event of the first read's window");
        Assert.Equal(4096L, collector.Build(next).Parameters.Single(p => p.Name == "@bookmark_offset").Value);
    }

    /* A file read that stopped at the cap has not reached the newest events, so the next cutoff must stay behind them. */
    [Fact]
    public async Task SystemHealth_ACappedRead_DoesNotMoveTheLastRead()
    {
        var context = Context(s_firstRead, new Dictionary<string, string>
        {
            [LastReadState.StateKey] = s_firstRead.AddMinutes(-15).ToString("o"),
        });
        using var reader = CappedReadOfOldEvents();

        await SystemHealthEventsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);
        context.LandStagedItemState();

        Assert.DoesNotContain(LastReadState.StateKey, context.PendingState.Keys);
    }
}
