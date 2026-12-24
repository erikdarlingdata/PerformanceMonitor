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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11841: the shared rollup availability gate serves its answer at once after the re-probe interval while one probe replaces it, for the
/// readers of <see cref="ComposeStoreAvailability.GetRollupsAsync(NpgsqlDataSource, CancellationToken)"/>, and never serves a failed answer as a
/// measured one. The first four tests run on fake probes and a fake clock, no store. The last runs the tag rollup routing on a real TimescaleDB
/// store, scoped to the floors it reads and then over every view, and the routes must be the same.
///
/// <para><b>#1776 own-store</b>: the live test mints its own database through <see cref="ScratchPostgres"/> and works only inside it.</para>
/// </summary>
public sealed class ComposeStoreAvailabilityStaleServeTests
{
    /// <summary>The server <see cref="DailySummaryColdFloorProbeLiveTests.SeedAsync"/> registers.</summary>
    private const int SeededServerId = -100981;

    private static readonly DateTime T0 = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    private sealed class Clock
    {
        public DateTime Now = T0;

        public DateTime Read() => Now;
    }

    private static (RollupAvailability Rollups, RollupCoverage Coverage) Answer(RollupAvailability rollups, string[]? pendingViews = null)
    {
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            rollups,
            new Dictionary<string, DateTime>(StringComparer.Ordinal))
        {
            FloorsPending = pendingViews is not null,
            PendingViews = pendingViews ?? Array.Empty<string>(),
        };
        return (rollups, coverage);
    }

    /// <summary>A probe the test finishes by hand: each call takes the next gate, and the call returns while its gate is open.</summary>
    private sealed class HeldProbe
    {
        private readonly List<TaskCompletionSource<(RollupAvailability Rollups, RollupCoverage Coverage)>> _gates = new();

        public int Calls
        {
            get
            {
                lock (_gates)
                {
                    return _gates.Count;
                }
            }
        }

        private readonly Dictionary<int, TaskCompletionSource> _reached = new();

        /// <summary>Completes when the probe has been called <paramref name="call"/> + 1 times.</summary>
        public Task Reached(int call)
        {
            lock (_gates)
            {
                if (_gates.Count > call)
                {
                    return Task.CompletedTask;
                }

                if (!_reached.TryGetValue(call, out var source))
                {
                    source = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _reached[call] = source;
                }

                return source.Task;
            }
        }

        public Task<(RollupAvailability Rollups, RollupCoverage Coverage)> Run(NpgsqlDataSource pool, CancellationToken token)
        {
            lock (_gates)
            {
                var gate = new TaskCompletionSource<(RollupAvailability Rollups, RollupCoverage Coverage)>(TaskCreationOptions.RunContinuationsAsynchronously);
                _gates.Add(gate);
                if (_reached.TryGetValue(_gates.Count - 1, out var source))
                {
                    source.TrySetResult();
                }

                return gate.Task;
            }
        }

        public void Finish(int call, (RollupAvailability Rollups, RollupCoverage Coverage) answer)
        {
            lock (_gates)
            {
                _gates[call].SetResult(answer);
            }
        }

        public void Fail(int call)
        {
            lock (_gates)
            {
                _gates[call].SetException(new InvalidOperationException("the store did not answer"));
            }
        }
    }

    private static NpgsqlDataSource Pool() => NpgsqlDataSource.Create("Host=unused.invalid;Database=none");

    [Fact]
    public async Task ACallerAfterTheInterval_GetsTheOldAnswerWithoutWaiting_AndOneProbeReplacesIt_WhileAMeasuredCallerStillWaitsForTheProbe()
    {
        await using var pool = Pool();
        var clock = new Clock();
        var probe = new HeldProbe();
        var old = Answer(RollupAvailability.All);
        var fresh = Answer(RollupAvailability.None);

        var cold = ComposeStoreAvailability.GetRollupsAsync(pool, probe.Run, null, clock.Read, CancellationToken.None).AsTask();
        probe.Finish(0, old);
        Assert.Equal(old.Rollups, (await cold).Rollups);

        clock.Now = T0.AddMinutes(6);
        var first = ComposeStoreAvailability.GetRollupsAsync(pool, probe.Run, null, clock.Read, CancellationToken.None);
        var second = ComposeStoreAvailability.GetRollupsAsync(pool, probe.Run, null, clock.Read, CancellationToken.None);

        /* Both callers found the answer old, and neither waits for the probe the first started and the gate still holds. */
        Assert.True(first.IsCompletedSuccessfully, "the caller after the interval waited for the probe");
        Assert.True(second.IsCompletedSuccessfully, "the second caller waited for the probe");
        Assert.Equal(old.Rollups, (await first).Rollups);
        Assert.Equal(2, probe.Calls);

        /* A reader that needs the measured answer is not served the old one: it waits for the probe that is running. */
        var measured = ComposeStoreAvailability.GetMeasuredRollupsAsync(pool, probe.Run, null, CancellationToken.None).AsTask();
        Assert.False(measured.IsCompleted);
        probe.Finish(1, fresh);
        Assert.Equal(RollupAvailability.None, (await measured).Rollups);

        var after = ComposeStoreAvailability.GetRollupsAsync(pool, probe.Run, null, clock.Read, CancellationToken.None);
        Assert.True(after.IsCompletedSuccessfully);
        Assert.Equal(RollupAvailability.None, (await after).Rollups);
        Assert.Equal(2, probe.Calls);
    }

    [Fact]
    public async Task AnAnswerPastTheStaleLimit_IsAwaitedFromAProbe_NotServed()
    {
        await using var pool = Pool();
        var clock = new Clock();
        var probe = new HeldProbe();

        var cold = ComposeStoreAvailability.GetRollupsAsync(pool, probe.Run, null, clock.Read, CancellationToken.None).AsTask();
        probe.Finish(0, Answer(RollupAvailability.All));
        await cold;

        clock.Now = T0 + ComposeStoreAvailability.RoutedStaleServeLimit + TimeSpan.FromMinutes(1);
        var late = ComposeStoreAvailability.GetRollupsAsync(pool, probe.Run, null, clock.Read, CancellationToken.None).AsTask();

        Assert.False(late.IsCompleted, "an answer older than the limit was served");
        probe.Finish(1, Answer(RollupAvailability.None));
        Assert.Equal(RollupAvailability.None, (await late).Rollups);
    }

    [Fact]
    public async Task AFailedProbe_ThatReplacedAnOldAnswer_IsNeverServedAsAMeasuredOne()
    {
        await using var pool = Pool();
        var clock = new Clock();
        var probe = new HeldProbe();
        var good = Answer(RollupAvailability.All);

        var cold = ComposeStoreAvailability.GetRollupsAsync(pool, probe.Run, null, clock.Read, CancellationToken.None).AsTask();
        probe.Finish(0, good);
        await cold;

        clock.Now = T0.AddMinutes(6);
        var stale = ComposeStoreAvailability.GetRollupsAsync(pool, probe.Run, null, clock.Read, CancellationToken.None);
        Assert.True(stale.IsCompletedSuccessfully);

        var measured = ComposeStoreAvailability.GetMeasuredRollupsAsync(pool, probe.Run, null, CancellationToken.None).AsTask();
        probe.Fail(1);

        /* The refresh failed. The measured reader gets a probe of its own and the answer of that, not the raw fallback the failure left. */
        await probe.Reached(2);
        probe.Finish(2, good);
        Assert.Equal(RollupAvailability.All, (await measured).Rollups);
    }

    [Fact]
    public async Task AScopedAnswer_IsNeverHandedToACallerThatReadsEveryView_AndIsServedStaleOnItsOwn()
    {
        await using var pool = Pool();
        var clock = new Clock();
        var scopedProbe = new HeldProbe();
        var allProbe = new HeldProbe();
        var scope = TimescaleSupport.QueryTagFloorViews;

        var scoped = ComposeStoreAvailability.GetRollupsAsync(pool, scopedProbe.Run, scope, clock.Read, CancellationToken.None).AsTask();
        scopedProbe.Finish(0, Answer(RollupAvailability.All, new[] { TimescaleSupport.QueryStatsDbDailyView }));
        Assert.True((await scoped).Coverage.FloorsPending, "the scoped answer names the view outside its scope as pending");

        var all = ComposeStoreAvailability.GetRollupsAsync(pool, allProbe.Run, null, clock.Read, CancellationToken.None).AsTask();
        Assert.Equal(1, allProbe.Calls);
        allProbe.Finish(0, Answer(RollupAvailability.All));
        Assert.False((await all).Coverage.FloorsPending, "the all-views caller was handed the scoped answer");

        /* The scoped entry ages on its own: its caller is served the old answer at once while its own probe runs. */
        clock.Now = T0.AddMinutes(6);
        var again = ComposeStoreAvailability.GetRollupsAsync(pool, scopedProbe.Run, scope, clock.Read, CancellationToken.None);
        Assert.True(again.IsCompletedSuccessfully);
        Assert.Equal(2, scopedProbe.Calls);
    }

    [Fact]
    public async Task TheTagRollupRoutes_OnALiveStore_AreTheSameWhenItsFloorsAreScopedAsWhenEveryViewIsMeasured_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11841 route test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await DailySummaryColdFloorProbeLiveTests.SeedAsync(scratch.ConnectionString, ct);

            /* Two data sources on one store: each has its own availability answer, and the floor cache underneath is the store's. The
               scoped caller goes first, so it finds every view outside its scope cold and leaves it so. */
            await using var scopedPool = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using var allPool = NpgsqlDataSource.Create(scratch.ConnectionString);
            var end = DateTime.UtcNow;
            var windows = new[] { end.AddHours(-3), end.AddDays(-2), end.AddDays(-30) };

            foreach (var start in windows)
            {
                var scoped = await DarlingQueryTagRollupRouting.ChooseStatsRoutesAsync(
                    scopedPool, new[] { SeededServerId }, start, end, TimescaleSupport.QueryTagFloorViews, ct);
                var all = await DarlingQueryTagRollupRouting.ChooseStatsRoutesAsync(
                    allPool, new[] { SeededServerId }, start, end, ct);

                Assert.Equal(Describe(all.Plan), Describe(scoped.Plan));
                Assert.Equal(Describe(all.Procedures), Describe(scoped.Procedures));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
        }
    }

    private static string Describe(DarlingQueryTagRollupRouting.StatsRoute route)
        => $"hourly={route.Hourly};ceiling={route.Ceiling:O};"
           + string.Join(";", route.Disclosure.OrderBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => $"{kv.Key}={kv.Value}"));
}
