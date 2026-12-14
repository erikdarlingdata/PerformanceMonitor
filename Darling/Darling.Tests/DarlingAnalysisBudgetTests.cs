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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #2430. Darling's scheduled analysis had Lite's #2412 defect in the same shape: the per-pass timeout
/// raced a <c>Task.Delay</c> and cancelled nothing, while the in-flight marker was released only on
/// true completion — so a pass that never finished left that server skipped, silently, for the life of
/// the service.
///
/// <para><b>Why the fix could not be a transplant, which is what these tests are really about.</b> Arming
/// the pass token with the budget is one line. But <c>DarlingAnalysisService</c> classifies its abandon
/// arm from that token, and the classifier's question was "are we shutting down?". Arm the token and the
/// answer becomes yes on every ordinary overrun of a perfectly healthy service — so each one would report
/// itself as "abandoned at shutdown", at Information, on precisely the signal a person would use to
/// decide the budget needs raising. A wrong answer that reads as a calm one is worse than a loud wrong
/// answer, and it is the same mistake review caught on #2419's first round.</para>
///
/// <para>These run offline and in milliseconds: the token is observed before any socket work, so a data
/// source pointed at a closed port never dials it. That is deliberate — the behaviour under test is a
/// classification, and making it depend on a live store would have made it a source pin instead.</para>
/// </summary>
public sealed class DarlingAnalysisBudgetTests
{
    /// <summary>
    /// A data source that will never connect. Nothing here reaches the network: every case cancels
    /// before the first read, which is the whole point — the classification happens on the way out.
    /// </summary>
    private static NpgsqlDataSource DeadStore() =>
        new NpgsqlDataSourceBuilder("Host=127.0.0.1;Port=1;Username=none;Password=none;Database=none;Timeout=2")
            .Build();

    private sealed class CapturedLog : ILogger
    {
        public List<(LogLevel Level, string Message)> Lines { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) =>
            Lines.Add((logLevel, formatter(state, exception)));

        public (LogLevel Level, string Message) Only(string containing)
        {
            var matches = Lines.Where(l => l.Message.Contains(containing, StringComparison.Ordinal)).ToList();
            Assert.True(matches.Count == 1,
                $"expected exactly one log line containing '{containing}', got {matches.Count}: "
                    + string.Join(" | ", Lines.Select(l => l.Level + ": " + l.Message)));
            return matches[0];
        }
    }

    /// <summary>
    /// The defect the port would have introduced. The pass token has fired and the host is NOT stopping,
    /// which after this change is the ordinary case — a server whose analysis outgrew its budget — and it
    /// must not be reported as a clean stop.
    /// </summary>
    [Fact]
    public async Task ABudgetCancellationIsNotReportedAsAShutdown()
    {
        var log = new CapturedLog();
        await using var store = DeadStore();
        var service = new DarlingAnalysisService(store, planFetcher: null, logger: log);

        using var fired = new CancellationTokenSource();
        await fired.CancelAsync();

        var findings = await service.AnalyzeAsync(new AnalysisContext
        {
            ServerId = 1,
            ServerName = "budget-only",
            TimeRangeStart = DateTime.UtcNow.AddHours(-4),
            TimeRangeEnd = DateTime.UtcNow,
            CancellationToken = fired.Token

            /* ShutdownToken deliberately left unset: nothing is stopping. */
        });

        Assert.Empty(findings);
        Assert.DoesNotContain(log.Lines, l => l.Message.Contains("abandoned at shutdown", StringComparison.Ordinal));

        var reported = log.Only("cancelled at its per-pass budget");
        Assert.Equal(LogLevel.Warning, reported.Level);

        /* And the answer leaves the pass, so the scheduler reads it instead of inferring one. */
        Assert.Equal(AnalysisAbandonKind.Timeout, service.EndedEarlyAs);
    }

    /// <summary>
    /// The other direction, and the one #2299 bought: a genuine stop still collapses to ONE Information
    /// line. If this goes red, the split has been made by quieting shutdown rather than by separating it,
    /// and a clean Stop-Service is back to reading as an incident.
    /// </summary>
    [Fact]
    public async Task AShutdownIsStillOneQuietLine()
    {
        var log = new CapturedLog();
        await using var store = DeadStore();
        var service = new DarlingAnalysisService(store, planFetcher: null, logger: log);

        using var fired = new CancellationTokenSource();
        await fired.CancelAsync();

        var findings = await service.AnalyzeAsync(new AnalysisContext
        {
            ServerId = 1,
            ServerName = "stopping",
            TimeRangeStart = DateTime.UtcNow.AddHours(-4),
            TimeRangeEnd = DateTime.UtcNow,
            CancellationToken = fired.Token,
            ShutdownToken = fired.Token
        });

        Assert.Empty(findings);

        var reported = log.Only("Analysis abandoned at shutdown");
        Assert.Equal(LogLevel.Information, reported.Level);
        Assert.Equal(AnalysisAbandonKind.Shutdown, service.EndedEarlyAs);
    }

    /// <summary>
    /// The entry point the worker actually calls. Dropping the fifth argument at that one call site would
    /// leave the context's shutdown token unset and put every real stop back on the timeout wording — a
    /// one-token omission with no compiler consequence, so it is pinned by behaviour rather than by shape:
    /// the same cancelled token produces two different lines depending only on whether it was also
    /// declared to be a shutdown.
    /// </summary>
    [Fact]
    public async Task TheShutdownTokenArgumentIsWhatDecidesTheWording()
    {
        using var fired = new CancellationTokenSource();
        await fired.CancelAsync();

        var asTimeout = new CapturedLog();
        await using (var store = DeadStore())
        {
            await new DarlingAnalysisService(store, planFetcher: null, logger: asTimeout)
                .AnalyzeAsync(1, "four-args", hoursBack: 4, cancellationToken: fired.Token);
        }

        var asShutdown = new CapturedLog();
        await using (var store = DeadStore())
        {
            await new DarlingAnalysisService(store, planFetcher: null, logger: asShutdown)
                .AnalyzeAsync(1, "five-args", hoursBack: 4, cancellationToken: fired.Token, shutdownToken: fired.Token);
        }

        Assert.Equal(LogLevel.Warning, asTimeout.Only("cancelled at its per-pass budget").Level);
        Assert.Equal(LogLevel.Information, asShutdown.Only("Analysis abandoned at shutdown").Level);
    }
}

