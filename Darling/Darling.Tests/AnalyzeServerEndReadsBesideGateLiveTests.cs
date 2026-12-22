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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12014: an on-demand pass starts the prior weeks' findings read and the mute rules read with the pass, beside the engine and
/// history gate, and uses their answers where it always has (the labels at step 3.8, the mute filter at step 4). Each read is held
/// by an exclusive table lock another session takes, and the pass's last instant is fired by hand, so nothing here waits on a
/// clock. The two reads do not depend on each other at the end, and every one ends on every way out of the pass.
/// </summary>
[Collection("live-postgres")]
public sealed class AnalyzeServerEndReadsBesideGateLiveTests
{
    private static AnalysisContext Pass(int serverId, string serverName, CancellationToken passEnd, CancellationToken ct) => new()
    {
        ServerId = serverId,
        ServerName = serverName,
        TimeRangeStart = DateTime.UtcNow.AddHours(-4),
        TimeRangeEnd = DateTime.UtcNow,
        ServerUtcOffset = TimeSpan.Zero,
        PassEndDeadline = passEnd,
        PassEndBudget = StageTimeBudget.OnDemandPassEnd,
        ReadTimeline = new ReadTimeline(AnalysisPassClock.Start().StartTimestamp),
        CancellationToken = ct
    };

    private static ReadTiming? Beside(DarlingAnalysisService service, string name) =>
        service.LastReadTimeline?.Snapshot().SingleOrDefault(t => t.Stage == ReadTimeline.BesideStage && t.Name == name);

    private static async Task<long> WaitingAsync(NpgsqlConnection watcher, CancellationToken ct)
    {
        using var waiting = new NpgsqlCommand(
            "SELECT COUNT(*) FROM pg_locks WHERE NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())", watcher);
        return (long)(await waiting.ExecuteScalarAsync(ct))!;
    }

    /// <summary>Returns once at least <paramref name="atLeast"/> sessions wait for a lock, or, with zero, once none does.</summary>
    private static async Task WaitForWaitersAsync(NpgsqlConnection watcher, int atLeast, CancellationToken ct)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
        limit.CancelAfter(TimeBudgetStore.Limit);
        while (true)
        {
            var waiters = await WaitingAsync(watcher, limit.Token);
            if (atLeast == 0 ? waiters == 0 : waiters >= atLeast)
                return;
            await Task.Delay(TimeSpan.FromMilliseconds(20), limit.Token);
        }
    }

    /// <summary>A table another session holds an exclusive lock on, until it is disposed.</summary>
    private sealed class HeldTable : IAsyncDisposable
    {
        private readonly NpgsqlConnection _locker;
        private readonly NpgsqlTransaction _held;

        private HeldTable(NpgsqlConnection locker, NpgsqlTransaction held)
        {
            _locker = locker;
            _held = held;
        }

        public static async Task<HeldTable> LockAsync(NpgsqlDataSource postgres, string table, CancellationToken ct)
        {
            var locker = await postgres.OpenConnectionAsync(ct);
            var held = await locker.BeginTransactionAsync(ct);
            using var lockTable = new NpgsqlCommand("LOCK TABLE " + table + " IN ACCESS EXCLUSIVE MODE", locker, held);
            await lockTable.ExecuteNonQueryAsync(ct);
            return new HeldTable(locker, held);
        }

        public async ValueTask DisposeAsync()
        {
            await _held.RollbackAsync();
            await _held.DisposeAsync();
            await _locker.DisposeAsync();
        }
    }

    /// <summary>Returns once the pass has closed the phase, so it has reached the step after it (the reads it waits for are then the only thing left).</summary>
    internal static async Task WaitForPhaseAsync(AnalysisPhaseSplit phases, string phase, CancellationToken ct)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
        limit.CancelAfter(TimeBudgetStore.Limit);
        while (true)
        {
            var phaseList = phases.Phases;
            for (var at = 0; at < phaseList.Count; at++)
            {
                if (phaseList[at].Name == phase)
                    return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(5), limit.Token);
        }
    }

    private static TimeBudgetFamilies Free() => new(holds: static _ => false, onlyTheHeldFamilyReadsUnderTheDeadline: false);

    [Fact]
    public async Task BothReads_StartWhileTheHistoryGateIsStillHeld_AndTheFindingsComeBackOnceItIsLetGo()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            await using var watcher = await postgres.OpenConnectionAsync(ct);
            var families = Free();
            var service = TimeBudgetStore.ServiceOver(postgres, families, TimeBudgetStore.Generous);
            using var passEnd = new CancellationTokenSource();
            var context = Pass(TimeBudgetStore.SqlServerId, TimeBudgetStore.SqlServerName, passEnd.Token, ct);

            Task<List<AnalysisFinding>> pass;
            var gate = await HeldTable.LockAsync(postgres, "wait_stats", ct);
            await using (gate)
            {
                pass = service.AnalyzeAsync(context);
                await WaitForWaitersAsync(watcher, atLeast: 1, ct);

                /* The gate is waiting on its lock, so no family has started. Both reads have. */
                while (Beside(service, "prior occurrences") is not { Started: true } || Beside(service, "mute rules") is not { Started: true })
                {
                    Assert.False(pass.IsCompleted, "The pass ended before both reads were seen to start.");
                    await Task.Delay(5, ct).WaitAsync(TimeBudgetStore.Limit, ct);
                }

                Assert.False(families.FactPassStarted.Task.IsCompleted);
                Assert.False(pass.IsCompleted);
            }

            var findings = await pass.WaitAsync(TimeBudgetStore.Limit, ct);
            Assert.NotEmpty(findings);
            Assert.Empty(context.ReadsLeftOutForTime);
            Assert.False(service.IsAnalyzing);
        });
    }

    [Fact]
    public async Task APriorOccurrencesRead_HeldPastThePassEnd_LeavesOutOnlyTheLabels_AndTheFindingsStillComeBack()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            await using var watcher = await postgres.OpenConnectionAsync(ct);
            var service = TimeBudgetStore.ServiceOver(postgres, Free(), TimeBudgetStore.Generous);
            using var passEnd = new CancellationTokenSource();
            var context = Pass(TimeBudgetStore.SqlServerId, TimeBudgetStore.SqlServerName, passEnd.Token, ct);

            List<AnalysisFinding> findings;
            await using (await HeldTable.LockAsync(postgres, "analysis_findings", ct))
            {
                var phases = new AnalysisPhaseSplit();
                var pass = service.AnalyzeAsync(context, false, phases);
                await WaitForWaitersAsync(watcher, atLeast: 1, ct);
                await WaitForPhaseAsync(phases, "graph", ct);

                /* The mute rules read is free: it must have answered before the instant, or the pass would rightly show nothing. */
                await WaitUntilReadEndedAsync(service, "mute rules", ct);
                Assert.False(pass.IsCompleted);
                passEnd.Cancel();

                /* The pass returns with the lock still held, and no read is left waiting behind it. */
                findings = await pass.WaitAsync(TimeBudgetStore.Limit, ct);
                await WaitForWaitersAsync(watcher, atLeast: 0, ct);
            }

            Assert.NotEmpty(findings);
            Assert.Equal([StageTimeBudget.RecurrenceLabels], context.ReadsLeftOutForTime);
            Assert.False(service.LastStageCuts.EndedWithoutAnAnswer);
            Assert.True(Beside(service, "prior occurrences")!.StoppedAtDeadline);
            Assert.False(Beside(service, "mute rules")!.StoppedAtDeadline);
        });
    }

    [Fact]
    public async Task AMuteRulesRead_HeldPastThePassEnd_ShowsNoFindings_AndNamesTheRead()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            await using var watcher = await postgres.OpenConnectionAsync(ct);
            var service = TimeBudgetStore.ServiceOver(postgres, Free(), TimeBudgetStore.Generous);
            using var passEnd = new CancellationTokenSource();
            var context = Pass(TimeBudgetStore.SqlServerId, TimeBudgetStore.SqlServerName, passEnd.Token, ct);

            List<AnalysisFinding> findings;
            await using (await HeldTable.LockAsync(postgres, "analysis_muted", ct))
            {
                var phases = new AnalysisPhaseSplit();
                var pass = service.AnalyzeAsync(context, false, phases);
                await WaitForWaitersAsync(watcher, atLeast: 1, ct);
                await WaitForPhaseAsync(phases, "prior occurrences", ct);
                Assert.False(pass.IsCompleted);
                passEnd.Cancel();

                findings = await pass.WaitAsync(TimeBudgetStore.Limit, ct);
                await WaitForWaitersAsync(watcher, atLeast: 0, ct);
            }

            Assert.Empty(findings);
            Assert.Equal([StageTimeBudget.MuteFilter], context.ReadsLeftOutForTime);
            Assert.True(service.LastStageCuts.EndedWithoutAnAnswer);
            Assert.True(Beside(service, "mute rules")!.StoppedAtDeadline);
        });
    }

    [Fact]
    public async Task AMuteRulesAnswerThatArrivedBeforeThePassEnd_IsUsedAfterTheInstantHasPassed()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var families = new TimeBudgetFamilies(holds: static _ => true, onlyTheHeldFamilyReadsUnderTheDeadline: false);
            var service = TimeBudgetStore.ServiceOver(postgres, families, TimeBudgetStore.Generous);
            using var passEnd = new CancellationTokenSource();
            var context = Pass(TimeBudgetStore.SqlServerId, TimeBudgetStore.SqlServerName, passEnd.Token, ct);

            /* A family is held, so both reads finish while the fact pass is still out. The instant then passes, and the family ends. */
            var pass = service.AnalyzeAsync(context);
            await families.HeldReadStarted.Task.WaitAsync(TimeBudgetStore.Limit, ct);
            await WaitUntilReadEndedAsync(service, "prior occurrences", ct);
            await WaitUntilReadEndedAsync(service, "mute rules", ct);

            passEnd.Cancel();
            families.Release.TrySetResult();
            var findings = await pass.WaitAsync(TimeBudgetStore.Limit, ct);

            Assert.NotEmpty(findings);
            Assert.Empty(context.ReadsLeftOutForTime);
        });
    }

    /// <summary>A finished read keeps a fixed elapsed time on the timeline: two snapshots apart that agree say it has ended.</summary>
    internal static async Task WaitUntilReadEndedAsync(DarlingAnalysisService service, string name, CancellationToken ct)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
        limit.CancelAfter(TimeBudgetStore.Limit);
        while (true)
        {
            var first = Beside(service, name)?.ElapsedMs;
            await Task.Delay(50, limit.Token);
            var second = Beside(service, name)?.ElapsedMs;
            if (first is not null && first == second)
                return;
        }
    }

    [Fact]
    public async Task AMutedStory_StaysMuted_OnTheNewPath()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var service = TimeBudgetStore.ServiceOver(postgres, Free(), TimeBudgetStore.Generous);
            using var passEnd = new CancellationTokenSource();

            var before = await service.AnalyzeAsync(Pass(TimeBudgetStore.SqlServerId, TimeBudgetStore.SqlServerName, passEnd.Token, ct)).WaitAsync(TimeBudgetStore.Limit, ct);
            Assert.NotEmpty(before);
            var muted = before[0];
            Assert.Equal(MuteRegistration.Registered, (await service.MuteFindingAsync(muted, "test")).Registration);

            var after = await service.AnalyzeAsync(Pass(TimeBudgetStore.SqlServerId, TimeBudgetStore.SqlServerName, passEnd.Token, ct)).WaitAsync(TimeBudgetStore.Limit, ct);
            Assert.DoesNotContain(after, finding => finding.StoryPathHash == muted.StoryPathHash);
            Assert.Equal(before.Count - before.Count(f => f.StoryPathHash == muted.StoryPathHash), after.Count);
        });
    }

    [Fact]
    public async Task AnInsufficientHistoryExit_LeavesNeitherReadRunning_AndDoesNotWaitForThem()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            await using var watcher = await postgres.OpenConnectionAsync(ct);
            var service = TimeBudgetStore.ServiceOver(postgres, Free(), TimeBudgetStore.Generous);
            using var passEnd = new CancellationTokenSource();
            var context = Pass(TimeBudgetStore.PgServerId, TimeBudgetStore.PgServerName, passEnd.Token, ct);

            Task<List<AnalysisFinding>> pass;
            await using (var findingsTable = await HeldTable.LockAsync(postgres, "analysis_findings", ct))
            await using (var mutedTable = await HeldTable.LockAsync(postgres, "analysis_muted", ct))
            {
                /* The PostgreSQL target holds ten minutes of history, so the gate says insufficient. Hold the gate until both reads wait. */
                var gate = await HeldTable.LockAsync(postgres, "pg_database_stats", ct);
                await using (gate)
                {
                    pass = service.AnalyzeAsync(context);
                    await WaitForWaitersAsync(watcher, atLeast: 3, ct);
                    Assert.False(pass.IsCompleted);
                }

                /* The gate is let go: the pass exits with both reads still held, and does not wait for either. */
                var findings = await pass.WaitAsync(TimeBudgetStore.Limit, ct);
                Assert.Empty(findings);
                Assert.NotNull(service.InsufficientDataMessage);
                await WaitForWaitersAsync(watcher, atLeast: 0, ct);
            }

            Assert.False(service.IsAnalyzing);
            Assert.True(Beside(service, "prior occurrences")!.Started);
            Assert.True(Beside(service, "mute rules")!.Started);
        });
    }
}
