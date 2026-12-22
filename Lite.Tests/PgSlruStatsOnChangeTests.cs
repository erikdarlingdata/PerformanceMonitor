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
/// #12302: <see cref="PgSlruStatsCollector"/> stores a cache's row only when the cache changed, is new, follows a service start, or is due a refresh row.
/// Each test drives the collector with a fixture reader and the state the host would have saved, so no server and no wall clock is involved.
/// </summary>
public sealed class PgSlruStatsOnChangeTests
{
    private static readonly DateTime T0 = new(2026, 9, 18, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Boot = new(2026, 9, 1, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Reset = new(2026, 9, 10, 0, 0, 0, DateTimeKind.Unspecified);

    private static CollectorContext MakeContext(IReadOnlyDictionary<string, string>? state, DateTime at) =>
        new()
        {
            ServerId = 42,
            ServerName = "test-server",
            CollectionTime = at,
            Deltas = new RecordingCollectorDeltaCalculator(),
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = 16,
                PostgresVersionNum = 160000,
            },
            State = state ?? new Dictionary<string, string>(),
        };

    private static object N(long? value) => value is null ? DBNull.Value : (object)value.Value;

    private static object D(DateTime? value) => value is null ? DBNull.Value : (object)value.Value;

    /// <summary>One pg_stat_slru row as the collector's query returns it.</summary>
    private static object[] Cache(
        string name, long? hit, long? read = 0, long? flushes = 0, DateTime? statsReset = null, DateTime? postmasterStart = null) =>
        [name, N(0), N(hit), N(read), N(0), N(0), N(flushes), N(0), D(statsReset), D(postmasterStart ?? Boot)];

    /// <summary>What the host has stored for the collector after a cycle: the loaded state with the cycle's pending state upserted over it.</summary>
    private static Dictionary<string, string> Stored(IReadOnlyDictionary<string, string>? before, CollectorContext ran)
    {
        var saved = before is null ? new Dictionary<string, string>() : new Dictionary<string, string>(before);
        foreach (var (key, value) in ran.PendingState)
        {
            saved[key] = value;
        }

        return saved;
    }

    private static async Task<(List<PgSlruStatsCollector.Row> Rows, CollectorContext Context)> Cycle(
        IReadOnlyDictionary<string, string>? stored, DateTime at, params object[][] caches)
    {
        var context = MakeContext(stored, at);
        var rows = await PgSlruStatsCollector.Instance.ReadAsync(new FakeCollectorDataReader(caches), context, CancellationToken.None);
        return (rows, context);
    }

    private static string[] Names(IEnumerable<PgSlruStatsCollector.Row> rows) => rows.Select(r => r.Name).OrderBy(n => n, StringComparer.Ordinal).ToArray();

    /// <summary>
    /// The state of a service run other than this one: every single-token entry (the run token, not the table of stored samples) replaced.
    /// A real restart keeps the stored table and brings a new token.
    /// </summary>
    private static Dictionary<string, string> AsAnotherServiceRun(IReadOnlyDictionary<string, string> stored)
    {
        var tokenKeys = stored.Where(kv => !kv.Value.Contains('\t')).Select(kv => kv.Key).ToList();
        Assert.NotEmpty(tokenKeys);
        var copy = new Dictionary<string, string>(stored);
        foreach (var key in tokenKeys)
        {
            copy[key] = "a-service-run-that-is-not-this-one";
        }

        return copy;
    }

    [Fact]
    public async Task TwoSamplesWithTheSameCounters_StoreNoRowTheSecondTime_AndSaveNoState()
    {
        var first = await Cycle(null, T0, Cache("Subtrans", 100, 5), Cache("Xact", 900));
        Assert.Equal(new[] { "Subtrans", "Xact" }, Names(first.Rows));

        var second = await Cycle(Stored(null, first.Context), T0.AddMinutes(5), Cache("Subtrans", 100, 5), Cache("Xact", 900));

        Assert.Empty(second.Rows);
        Assert.Empty(second.Context.PendingState);
    }

    [Fact]
    public async Task OneCachesCounterMoving_StoresOnlyThatCachesRow_AndTheStoredSampleAdvances()
    {
        var first = await Cycle(null, T0, Cache("Subtrans", 100, 5), Cache("Xact", 900));
        var stored = Stored(null, first.Context);

        var second = await Cycle(stored, T0.AddMinutes(5), Cache("Subtrans", 101, 5), Cache("Xact", 900));
        Assert.Equal("Subtrans", Assert.Single(second.Rows).Name);
        Assert.Equal(101, Assert.Single(second.Rows).BlksHit);

        /* The moved cache is compared with the row just stored, the quiet one with the row it was stored with. */
        var third = await Cycle(Stored(stored, second.Context), T0.AddMinutes(10), Cache("Subtrans", 101, 5), Cache("Xact", 900));
        Assert.Empty(third.Rows);
    }

    [Fact]
    public async Task AStatsResetThatMoved_WithEqualCounters_StoresTheRow()
    {
        var first = await Cycle(null, T0, Cache("Subtrans", 100, 5), Cache("Xact", 900));
        var stored = Stored(null, first.Context);

        var second = await Cycle(stored, T0.AddMinutes(5), Cache("Subtrans", 100, 5), Cache("Xact", 900, statsReset: Reset));
        var row = Assert.Single(second.Rows);
        Assert.Equal("Xact", row.Name);
        Assert.Equal(Reset, row.StatsReset);

        var third = await Cycle(Stored(stored, second.Context), T0.AddMinutes(10), Cache("Subtrans", 100, 5), Cache("Xact", 900, statsReset: Reset));
        Assert.Empty(third.Rows);
    }

    [Fact]
    public async Task APostmasterStartTimeThatMoved_WithEqualCounters_StoresTheRow()
    {
        var first = await Cycle(null, T0, Cache("Subtrans", 100, 5), Cache("Xact", 900));
        var stored = Stored(null, first.Context);
        var rebooted = Boot.AddDays(3);

        var second = await Cycle(stored, T0.AddMinutes(5), Cache("Subtrans", 100, 5, postmasterStart: rebooted), Cache("Xact", 900, postmasterStart: rebooted));
        Assert.Equal(new[] { "Subtrans", "Xact" }, Names(second.Rows));

        var third = await Cycle(Stored(stored, second.Context), T0.AddMinutes(10), Cache("Subtrans", 100, 5, postmasterStart: rebooted), Cache("Xact", 900, postmasterStart: rebooted));
        Assert.Empty(third.Rows);
    }

    [Fact]
    public async Task ANullCounterIsKeptAsNull_AndAnythingElseAgainstItIsADifference()
    {
        var first = await Cycle(null, T0, Cache("Xact", 900, flushes: null));
        var stored = Stored(null, first.Context);

        var same = await Cycle(stored, T0.AddMinutes(5), Cache("Xact", 900, flushes: null));
        Assert.Empty(same.Rows);

        var zero = await Cycle(stored, T0.AddMinutes(10), Cache("Xact", 900, flushes: 0));
        Assert.Null(first.Rows.Single().Flushes);
        Assert.Equal(0, Assert.Single(zero.Rows).Flushes);

        var back = await Cycle(Stored(stored, zero.Context), T0.AddMinutes(15), Cache("Xact", 900, flushes: null));
        Assert.Null(Assert.Single(back.Rows).Flushes);
    }

    [Fact]
    public async Task ACacheTheServerNamesForTheFirstTime_IsStored_WhileTheCachesWithARowAreNot()
    {
        var first = await Cycle(null, T0, Cache("Xact", 900));
        var stored = Stored(null, first.Context);

        var second = await Cycle(stored, T0.AddMinutes(5), Cache("Xact", 900), Cache("Notify", 0));
        Assert.Equal("Notify", Assert.Single(second.Rows).Name);

        var third = await Cycle(Stored(stored, second.Context), T0.AddMinutes(10), Cache("Xact", 900), Cache("Notify", 0));
        Assert.Empty(third.Rows);
    }

    [Fact]
    public async Task TheFirstSampleAfterAServiceStart_StoresEveryCache_EvenWhenTheStateHoldsEqualRows()
    {
        var first = await Cycle(null, T0, Cache("Subtrans", 100, 5), Cache("Xact", 900));
        var restarted = AsAnotherServiceRun(Stored(null, first.Context));

        var afterStart = await Cycle(restarted, T0.AddHours(2), Cache("Subtrans", 100, 5), Cache("Xact", 900));
        Assert.Equal(new[] { "Subtrans", "Xact" }, Names(afterStart.Rows));

        /* One stored row per cache is all the start needs: the next sample of the same run is compared as usual. */
        var next = await Cycle(Stored(restarted, afterStart.Context), T0.AddHours(2).AddMinutes(5), Cache("Subtrans", 100, 5), Cache("Xact", 900));
        Assert.Empty(next.Rows);
    }

    [Fact]
    public async Task ARowAsOldAsTheRefreshInterval_IsStoredAgain_WithEqualCounters_AndOneAMinuteYoungerIsNot()
    {
        var refresh = TimeSpan.FromHours(PgSlruStatsCollector.RefreshHours);
        var first = await Cycle(null, T0, Cache("Subtrans", 100, 5), Cache("Xact", 900));
        var stored = Stored(null, first.Context);

        var justInside = await Cycle(stored, T0 + refresh - TimeSpan.FromMinutes(1), Cache("Subtrans", 100, 5), Cache("Xact", 900));
        Assert.Empty(justInside.Rows);

        var atTheInterval = await Cycle(stored, T0 + refresh, Cache("Subtrans", 100, 5), Cache("Xact", 900));
        Assert.Equal(new[] { "Subtrans", "Xact" }, Names(atTheInterval.Rows));

        var after = await Cycle(Stored(stored, atTheInterval.Context), T0 + refresh + TimeSpan.FromMinutes(5), Cache("Subtrans", 100, 5), Cache("Xact", 900));
        Assert.Empty(after.Rows);
    }

    [Fact]
    public async Task StateThatDoesNotParse_ReadsAsNoLastSample_AndStoresTheCache()
    {
        var first = await Cycle(null, T0, Cache("Subtrans", 100, 5), Cache("Xact", 900));
        var stored = Stored(null, first.Context);

        /* One cache's line is damaged and the other's is intact: only the damaged one has no last sample. The service run token is this run's, so nothing else stores. */
        var lines = stored[PgSlruStatsCollector.LastStoredStateKey].Split('\n', StringSplitOptions.RemoveEmptyEntries);
        var damagedLine = new Dictionary<string, string>(stored)
        {
            [PgSlruStatsCollector.LastStoredStateKey] = string.Join("\n", lines.Select(l => l.StartsWith("Xact\t", StringComparison.Ordinal) ? "Xact\tnot-a-time\tx" : l)) + "\n",
        };
        var oneDamaged = await Cycle(damagedLine, T0.AddMinutes(5), Cache("Subtrans", 100, 5), Cache("Xact", 900));
        Assert.Equal("Xact", Assert.Single(oneDamaged.Rows).Name);

        var wholeTextDamaged = new Dictionary<string, string>(stored) { [PgSlruStatsCollector.LastStoredStateKey] = "this is not a stored sample" };
        var allDamaged = await Cycle(wholeTextDamaged, T0.AddMinutes(5), Cache("Subtrans", 100, 5), Cache("Xact", 900));
        Assert.Equal(new[] { "Subtrans", "Xact" }, Names(allDamaged.Rows));

        /* The stored row replaces the damaged state, so the next sample compares as usual. */
        var next = await Cycle(Stored(damagedLine, oneDamaged.Context), T0.AddMinutes(10), Cache("Subtrans", 100, 5), Cache("Xact", 900));
        Assert.Empty(next.Rows);
    }

    [Fact]
    public async Task AClockThatSteppedBack_PutsTheLastStoredRowInTheFuture_AndStoresTheCache()
    {
        var first = await Cycle(null, T0.AddHours(1), Cache("Subtrans", 100, 5), Cache("Xact", 900));
        var stored = Stored(null, first.Context);

        var steppedBack = await Cycle(stored, T0, Cache("Subtrans", 100, 5), Cache("Xact", 900));
        Assert.Equal(new[] { "Subtrans", "Xact" }, Names(steppedBack.Rows));

        /* The row stored at the earlier time is the one later samples are measured against. */
        var next = await Cycle(Stored(stored, steppedBack.Context), T0.AddMinutes(5), Cache("Subtrans", 100, 5), Cache("Xact", 900));
        Assert.Empty(next.Rows);
    }

    [Fact]
    public async Task ACacheMissingFromOneReadAndBackInTheNext_IsStoredWhenItReturns()
    {
        var first = await Cycle(null, T0, Cache("Subtrans", 100, 5), Cache("Xact", 900));
        var stored = Stored(null, first.Context);

        /* Subtrans moves while Xact is absent, so the state saved after that read holds no sample of Xact. */
        var withoutXact = await Cycle(stored, T0.AddMinutes(5), Cache("Subtrans", 101, 5));
        Assert.Equal("Subtrans", Assert.Single(withoutXact.Rows).Name);

        var returned = await Cycle(Stored(stored, withoutXact.Context), T0.AddMinutes(10), Cache("Subtrans", 101, 5), Cache("Xact", 900));
        Assert.Equal("Xact", Assert.Single(returned.Rows).Name);

        var after = await Cycle(Stored(Stored(stored, withoutXact.Context), returned.Context), T0.AddMinutes(15), Cache("Subtrans", 101, 5), Cache("Xact", 900));
        Assert.Empty(after.Rows);
    }
}
