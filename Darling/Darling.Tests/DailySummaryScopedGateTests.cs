/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10098: a coverage probe that measures only the floors a caller reads (<see cref="TimescaleSupport.DailySummaryFloorViews"/>)
/// leaves the other cold views unmeasured and unqueued, so its answer is pending for an all-views caller and complete for the scoped one.
/// The gate under the daily-summary reader caches the scoped caller's answer once the floors it reads are measured, as it cached the
/// answer of a probe that measured every view inline, and never hands that answer to a caller that reads the rest. These tests run
/// on fake probes, no store, and cover every pair of what is pending (nothing, a view outside the scope, a view inside it, an unnamed
/// one) with who asks (the scoped reader, an all-views caller).
/// </summary>
public sealed class DailySummaryScopedGateTests
{
    public enum Pending
    {
        Nothing,
        OutsideTheScope,
        InsideTheScope,
        Unnamed,
    }

    private static NpgsqlDataSource Pool() => NpgsqlDataSource.Create("Host=unused.invalid;Database=none");

    private static (RollupAvailability Rollups, RollupCoverage Coverage) Answer(Pending state)
    {
        var none = Array.Empty<string>();
        var named = state switch
        {
            Pending.OutsideTheScope => new[] { TimescaleSupport.QueryStatsDbDailyView },
            Pending.InsideTheScope => new[] { TimescaleSupport.QueryStatsIntervalDailyView },
            _ => none,
        };

        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All,
            new Dictionary<string, DateTime>(StringComparer.Ordinal))
        {
            FloorsPending = state != Pending.Nothing,
            PendingViews = named,
        };
        return (RollupAvailability.All, coverage);
    }

    private sealed class Probe
    {
        private int _calls;
        private readonly (RollupAvailability Rollups, RollupCoverage Coverage) _answer;

        public Probe(Pending state) => _answer = Answer(state);

        public int Calls => Volatile.Read(ref _calls);

        public Task<(RollupAvailability Rollups, RollupCoverage Coverage)> Run(NpgsqlDataSource pool, CancellationToken token)
        {
            Interlocked.Increment(ref _calls);
            return Task.FromResult(_answer);
        }
    }

    [Theory]
    [InlineData(Pending.Nothing, true, 1)]
    [InlineData(Pending.OutsideTheScope, true, 1)]
    [InlineData(Pending.InsideTheScope, true, 2)]
    [InlineData(Pending.Unnamed, true, 2)]
    [InlineData(Pending.Nothing, false, 1)]
    [InlineData(Pending.OutsideTheScope, false, 2)]
    [InlineData(Pending.InsideTheScope, false, 2)]
    [InlineData(Pending.Unnamed, false, 2)]
    public async Task TwoReadsOverOneDataSource_ProbeAgainOnlyWhenTheAnswerLacksAFloorTheCallerReads(Pending state, bool scoped, int expectedProbes)
    {
        await using var pool = Pool();
        var probe = new Probe(state);
        var scope = scoped ? TimescaleSupport.DailySummaryFloorViews : null;

        await ComposeStoreAvailability.GetMeasuredRollupsAsync(pool, probe.Run, scope, CancellationToken.None);
        await ComposeStoreAvailability.GetMeasuredRollupsAsync(pool, probe.Run, scope, CancellationToken.None);

        Assert.Equal(expectedProbes, probe.Calls);
    }

    [Theory]
    [InlineData(Pending.Nothing, 1)]
    [InlineData(Pending.OutsideTheScope, 1)]
    [InlineData(Pending.InsideTheScope, 2)]
    [InlineData(Pending.Unnamed, 2)]
    public async Task AFreshStoreGate_InFrontOfAnAnswerTheDataSourceHolds_DoesNotProbeAgain(Pending state, int expectedProbes)
    {
        await using var pool = Pool();
        var store = new object();
        var probe = new Probe(state);
        var now = new DateTime(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);
        var scope = TimescaleSupport.DailySummaryFloorViews;

        await ComposeStoreAvailability.GetMeasuredRollupsForStoreAsync(store, pool, probe.Run, CancellationToken.None, () => now, new ComposeStoreAvailability.StoreGates(), scope);

        /* The service's gate forgotten between two reads of one store: what ResetStoreGatesForTests does for a test, and a restart of
           the gate does for nothing else. The data source's own answer is what the second read finds. */
        await ComposeStoreAvailability.GetMeasuredRollupsForStoreAsync(store, pool, probe.Run, CancellationToken.None, () => now.AddMinutes(1), new ComposeStoreAvailability.StoreGates(), scope);

        Assert.Equal(expectedProbes, probe.Calls);
    }

    [Fact]
    public async Task AScopedAnswer_IsNeverHandedToAnAllViewsCaller()
    {
        await using var pool = Pool();
        var scopedProbe = new Probe(Pending.OutsideTheScope);
        var allViewsProbe = new Probe(Pending.Nothing);

        await ComposeStoreAvailability.GetMeasuredRollupsAsync(pool, scopedProbe.Run, TimescaleSupport.DailySummaryFloorViews, CancellationToken.None);
        var all = await ComposeStoreAvailability.GetMeasuredRollupsAsync(pool, allViewsProbe.Run, null, CancellationToken.None);

        Assert.Equal(1, scopedProbe.Calls);
        Assert.Equal(1, allViewsProbe.Calls);
        Assert.False(all.Coverage.FloorsPending, "the all-views caller got its own probe's answer");
    }

    [Fact]
    public async Task AFreshAllViewsAnswer_ServesAScopedCaller()
    {
        await using var pool = Pool();
        var allViewsProbe = new Probe(Pending.Nothing);
        var scopedProbe = new Probe(Pending.Nothing);

        await ComposeStoreAvailability.GetMeasuredRollupsAsync(pool, allViewsProbe.Run, null, CancellationToken.None);
        await ComposeStoreAvailability.GetMeasuredRollupsAsync(pool, scopedProbe.Run, TimescaleSupport.DailySummaryFloorViews, CancellationToken.None);

        Assert.Equal(1, allViewsProbe.Calls);
        Assert.Equal(0, scopedProbe.Calls);
    }

    [Theory]
    [InlineData(Pending.Nothing, false)]
    [InlineData(Pending.OutsideTheScope, false)]
    [InlineData(Pending.InsideTheScope, true)]
    [InlineData(Pending.Unnamed, true)]
    public void FloorsPendingFor_IsTrueOnlyWhenAViewOfTheSetIsPending(Pending state, bool expected)
        => Assert.Equal(expected, Answer(state).Coverage.FloorsPendingFor(TimescaleSupport.DailySummaryFloorViews));
}
