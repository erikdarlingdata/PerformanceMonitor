/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12320: the viewer's query detail gate. A part with no row must say why: <c>not_collected</c> when the engine never collects it, <c>precondition</c>
/// when the collector's latest run was a named skip, <c>empty</c> only when the collector ran in the window, <c>unavailable</c> when it did not. Without a
/// gate every one of them read <c>empty</c>, an all-clear for a collector that never looked.
/// </summary>
public sealed class ViewerPgQueryDetailGateTests
{
    private const string Server = "pg-viewer";

    private static readonly CollectorRunFacts NoRun = CollectorRunFacts.None;
    private static readonly CollectorRunFacts RanTwice = new(2, 2, null, null, DateTime.UtcNow.AddMinutes(-20), 0);

    private static Func<Task<T>> Throws<T>(string read) => () => throw new InvalidOperationException($"{read} must not be read here");

    private static Func<Task<T>> Returns<T>(T value) => () => Task.FromResult(value);

    private static Task<(string Status, string Message)?> DecideAsync(
        string collector, string? engineNote = null, string? precondition = null, CollectorRunFacts? facts = null, bool analysisRan = false) =>
        ViewerPgQueryDetailGate.DecideAsync(
            collector, Server, 2, engineNote,
            Returns(precondition), facts is null ? Throws<CollectorRunFacts>("run facts") : Returns(facts), Returns(analysisRan));

    [Fact]
    public async Task EngineGap_IsNotCollected_AndNothingElseIsRead()
    {
        var verdict = await ViewerPgQueryDetailGate.DecideAsync(
            "pg_kernel_stats", Server, 2, "pg_kernel_stats is not collected on this engine.",
            Throws<string?>("the precondition"), Throws<CollectorRunFacts>("run facts"), Throws<bool>("the analysis pass"));

        Assert.Equal(PgQueryDetailStatus.NotCollected, verdict!.Value.Status);
        Assert.Equal("pg_kernel_stats is not collected on this engine.", verdict.Value.Message);
    }

    [Fact]
    public async Task NamedSkip_IsPrecondition_BeforeTheRunFactsAreAsked()
    {
        var verdict = await DecideAsync("pg_kernel_stats", precondition: "pg_stat_kcache is not installed.");

        Assert.Equal(PgQueryDetailStatus.Precondition, verdict!.Value.Status);
        Assert.Equal("pg_stat_kcache is not installed.", verdict.Value.Message);
    }

    [Fact]
    public async Task NoSuccessfulRunInTheWindow_IsUnavailable_NeverEmpty()
    {
        var verdict = await DecideAsync("pg_wait_sampling", facts: NoRun);

        Assert.Equal(PgQueryDetailStatus.Unavailable, verdict!.Value.Status);
        Assert.Contains("pg_wait_sampling", verdict.Value.Message);
        Assert.Contains(Server, verdict.Value.Message);
    }

    [Fact]
    public async Task RunInTheWindow_IsEmpty_AndSaysTheCollectorRan()
    {
        var verdict = await DecideAsync("pg_wait_sampling", facts: RanTwice);

        Assert.Equal(PgQueryDetailStatus.Empty, verdict!.Value.Status);
        Assert.Contains("pg_wait_sampling ran 2 times", verdict.Value.Message);
    }

    [Fact]
    public async Task AnalysisPass_UsesThePassCheck_AndNeverTheCollectorRunFacts()
    {
        var withoutPass = await DecideAsync(PgQueryDetailRead.AnalysisPassCollector, analysisRan: false);
        Assert.Equal(PgQueryDetailStatus.Unavailable, withoutPass!.Value.Status);

        var withPass = await DecideAsync(PgQueryDetailRead.AnalysisPassCollector, analysisRan: true);
        Assert.Null(withPass);
    }
}
