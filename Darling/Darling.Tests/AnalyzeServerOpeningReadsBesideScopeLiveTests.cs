/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11989: an on-demand pass starts its scope reads (the stored engine edition read behind the separately monitored
/// databases, the secondary replica copies) and the engine and history gate side by side, because the gate uses neither
/// answer. The scope read here is held by hand, so the test needs no clock: the gate can only finish while the scope read is
/// still out if the two were started together. The pass applies the scope answers before its first family and waits for them
/// on every exit.
/// </summary>
[Collection("live-postgres")]
public sealed class AnalyzeServerOpeningReadsBesideScopeLiveTests
{
    private static ReadTiming? Gate(DarlingAnalysisService service) =>
        service.LastReadTimeline?.Snapshot().SingleOrDefault(t => t.Stage == ReadTimeline.PrefixStage && t.Name == "engine and history gate");

    private static async Task WaitForTheGateToEndAsync(DarlingAnalysisService service, Task pass, CancellationToken ct)
    {
        async Task Poll()
        {
            while (Gate(service) is not { Started: true, ElapsedMs: not null })
            {
                Assert.False(pass.IsCompleted, "The pass ended before the gate was seen to end.");
                await Task.Delay(5, ct);
            }
        }

        await Poll().WaitAsync(TimeBudgetStore.Limit, ct);
    }

    [Fact]
    public async Task TheEngineAndHistoryGate_EndsWhileTheScopeReadIsStillOut_AndTheFamiliesStartOnceItIsAnswered()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var scopeAsked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var scopeAnswer = new TaskCompletionSource<System.Collections.Generic.IReadOnlyList<string>?>(TaskCreationOptions.RunContinuationsAsynchronously);
            var families = new TimeBudgetFamilies(holds: static _ => false, onlyTheHeldFamilyReadsUnderTheDeadline: false);
            var service = TimeBudgetStore.ServiceOver(postgres, families, TimeBudgetStore.Generous);
            service.SeparatelyMonitoredResolver = (_, _) =>
            {
                scopeAsked.TrySetResult();
                return scopeAnswer.Task;
            };

            var pass = service.AnalyzeAsync(TimeBudgetStore.SqlServerId, TimeBudgetStore.SqlServerName, 4, ct);
            try
            {
                await scopeAsked.Task.WaitAsync(TimeBudgetStore.Limit, ct);
                await WaitForTheGateToEndAsync(service, pass, ct);

                /* The gate is done and the scope read is not: the pass waits for it, and the fact pass has not started. */
                Assert.False(pass.IsCompleted);
                Assert.False(families.FactPassStarted.Task.IsCompleted);
            }
            finally
            {
                scopeAnswer.TrySetResult(["SeparateDb"]);
                await pass.WaitAsync(TimeBudgetStore.Limit, ct);
            }

            /* The fact pass started with the scope answer on its context. */
            Assert.True(families.FactPassStarted.Task.IsCompleted);
            Assert.Equal(new[] { "SeparateDb" }, families.SeparatelyMonitoredWhenTheFactPassStarted);
            Assert.Null(service.InsufficientDataMessage);
            Assert.False(service.IsAnalyzing);
        });
    }

    [Fact]
    public async Task AnInsufficientHistoryExit_WaitsForTheScopeRead_BeforeItReturns()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var scopeAsked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var scopeAnswer = new TaskCompletionSource<System.Collections.Generic.IReadOnlyList<string>?>(TaskCreationOptions.RunContinuationsAsynchronously);
            var families = new TimeBudgetFamilies(holds: static _ => false, onlyTheHeldFamilyReadsUnderTheDeadline: false);
            var service = TimeBudgetStore.ServiceOver(postgres, families, TimeBudgetStore.Generous);
            service.SeparatelyMonitoredResolver = (_, _) =>
            {
                scopeAsked.TrySetResult();
                return scopeAnswer.Task;
            };

            /* The PostgreSQL target holds ten minutes of history, so the gate says insufficient. */
            var pass = service.AnalyzeAsync(TimeBudgetStore.PgServerId, TimeBudgetStore.PgServerName, 4, ct);
            try
            {
                await scopeAsked.Task.WaitAsync(TimeBudgetStore.Limit, ct);
                await WaitForTheGateToEndAsync(service, pass, ct);
                Assert.False(pass.IsCompleted);
            }
            finally
            {
                scopeAnswer.TrySetResult(null);
                await pass.WaitAsync(TimeBudgetStore.Limit, ct);
            }

            Assert.NotNull(service.InsufficientDataMessage);
            Assert.False(service.IsAnalyzing);
        });
    }
}
