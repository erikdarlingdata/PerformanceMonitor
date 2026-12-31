/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10653: the Viewer's PerfCast read takes a saved projection guardrail read that fails or times out as unavailable (no guardrail and an
/// assumption that says so, so the projection still shows with the quiet answer off), while the caller's own cancellation propagates. The
/// whole read over a store is in <see cref="PerfCastGuardrailParityLiveTests"/>.
/// </summary>
public sealed class PerfCastGuardrailUnavailableTests
{
    [Fact]
    public async Task AGuardrailReadThatTimesOut_IsUnavailable_WithTheAssumptionThatSaysSo()
    {
        var (guardrail, gap) = await ViewerDataService.GuardrailOrUnavailableAsync(
            _ => Task.FromException<PerfCastGuardrailResult>(new NpgsqlException("guardrail read", new TimeoutException())),
            "srv-a", 30, CancellationToken.None);

        Assert.Null(guardrail);
        Assert.NotNull(gap);
        Assert.Equal(ViewerDataService.GuardrailUnavailableKey, gap.Key);
        Assert.Contains("timed out after 30 s", gap.Sentence, StringComparison.Ordinal);
        Assert.Contains("the quiet answer is off", gap.Sentence, StringComparison.Ordinal);

        /* A read that fails another way is unavailable too, with the failed wording. */
        var (failedGuardrail, failedGap) = await ViewerDataService.GuardrailOrUnavailableAsync(
            _ => Task.FromException<PerfCastGuardrailResult>(new InvalidOperationException("store read failed")),
            "srv-a", 30, CancellationToken.None);
        Assert.Null(failedGuardrail);
        Assert.Contains("its store read failed", failedGap!.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheCallersCancellation_Propagates_NeverAnUnavailableGuardrail()
    {
        using var caller = new CancellationTokenSource();
        caller.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => ViewerDataService.GuardrailOrUnavailableAsync(
            token => Task.FromCanceled<PerfCastGuardrailResult>(token), "srv-a", 30, caller.Token));
    }

    [Fact]
    public async Task AGuardrailThatReads_IsPassedOn_WithNoAssumption()
    {
        var read = PerfCastGuardrail.Evaluate([true, true, true, true, true, true], 2);
        var (guardrail, gap) = await ViewerDataService.GuardrailOrUnavailableAsync(_ => Task.FromResult(read), "srv-a", 30, CancellationToken.None);
        Assert.Same(read, guardrail);
        Assert.Null(gap);
    }
}
