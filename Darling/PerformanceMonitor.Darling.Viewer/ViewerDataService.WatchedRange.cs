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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

public sealed partial class ViewerDataService
{
    /// <summary>
    /// Whether an empty read of <paramref name="collectorName"/> over the range is a real all-clear (#12948). With
    /// <paramref name="orCollectorName"/>, either collector is enough: a surface that reads both tables shows an event from either.
    /// </summary>
    internal async Task<WatchVerdict> JudgeWatchedRangeAsync(
        int serverId, string collectorName, string? orCollectorName, DateTime startUtc, DateTime endUtc, Func<DateTime, string> formatTime)
    {
        var verdict = await JudgeAsync(collectorName);
        return verdict.IsAllClear || orCollectorName is null
            ? verdict
            : WatchVerdict.Either(verdict, await JudgeAsync(orCollectorName));

        Task<WatchVerdict> JudgeAsync(string collector) => CollectorWatchReader.JudgeAsync(
            _dataSource, serverId, null, collector, startUtc, endUtc, formatTime,
            onFailure: ex => ViewerLogger.Warn("ViewerDataService", $"The {collector} watched-range read failed | {ex.GetType().Name}: {ex.Message}"),
            cancellationToken: ViewerReadScope.Effective(default));
    }

    /// <summary>Over the rows of a cloud events grid: what a read that left a part of the events unread says, or null (#13386).</summary>
    internal Task<string?> GetEventsPartReadNoteAsync(int serverId, string collectorName, DateTime startUtc, DateTime endUtc, Func<DateTime, string> formatTime) =>
        CollectorWatchReader.PartReadNoteAsync(
            _dataSource, serverId, collectorName, startUtc, endUtc, formatTime,
            onFailure: ex => ViewerLogger.Warn("ViewerDataService", $"The {collectorName} partly read runs could not be read | {ex.GetType().Name}: {ex.Message}"),
            cancellationToken: ViewerReadScope.Effective(default));

    /// <summary>The newest failed run in the range that no later read made up for, or null (#13452). A failed look is logged and gives null.</summary>
    internal async Task<CollectorWatchReader.FailedRun?> GetEventsFailedRunAsync(int serverId, string collectorName, DateTime startUtc, DateTime endUtc)
    {
        try
        {
            return await CollectorWatchReader.NewestFailedRunAsync(_dataSource, serverId, collectorName, startUtc, endUtc, ViewerReadScope.Effective(default)) is { } run
                && !run.MadeUpFor(await JudgeWatchedRangeAsync(serverId, collectorName, null, startUtc, endUtc, WatchedRange.DefaultTime))
                ? run : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("ViewerDataService", $"The {collectorName} failed runs could not be read | {ex.GetType().Name}: {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// What an empty surface of a capture-session collector says in place of <paramref name="ownText"/>, or null to keep it (#13066): the
    /// watched-range sentence alone, else <see cref="LossSentenceAsync"/>.
    /// </summary>
    internal async Task<string?> UnwatchedOrLossAsync(
        int serverId, string collectorName, string? orCollectorName, string ownText, DateTime startUtc, DateTime endUtc, Func<DateTime, string> formatTime) =>
        (await JudgeWatchedRangeAsync(serverId, collectorName, orCollectorName, startUtc, endUtc, formatTime)).Sentence
            ?? await LossSentenceAsync(serverId, collectorName, ownText, startUtc, endUtc, formatTime);

    /// <summary>
    /// <paramref name="text"/> with the sentence that blocked process reports are off, or null when they are not known to be off over the
    /// range (<see cref="BlockedProcessReportsOffReader"/>). A failed read is logged and gives null.
    /// </summary>
    internal async Task<string?> ReportsOffTextAsync(int serverId, string text, DateTime startUtc, DateTime endUtc, bool isCloudSql)
    {
        var cancel = ViewerReadScope.Effective(default);
        try
        {
            return await BlockedProcessReportsOffReader.ReadAsync(_dataSource, serverId, startUtc, endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancel)
                ? BlockedProcessThresholdOffNote.EmptyText(text, endUtc, isCloudSql)
                : null;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancel.IsCancellationRequested))
        {
            ViewerLogger.Warn("ViewerDataService", $"The blocked process threshold read failed | {ex.GetType().Name}: {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// <paramref name="ownText"/> with the loss clause when the collector's runs over the range logged lost events or could not be read
    /// (#14235), else null (#13066).
    /// </summary>
    internal async Task<string?> LossSentenceAsync(
        int serverId, string collectorName, string ownText, DateTime startUtc, DateTime endUtc, Func<DateTime, string> formatTime) =>
        await LossAsync(serverId, collectorName, startUtc, endUtc) is { } window ? RingBufferLossAnswer.EmptyText(ownText, window, formatTime) : null;

    /// <summary>
    /// <see cref="LossSentenceAsync"/> for the empty Overview Blocking lane, which draws both capture sessions: one sentence for the losses
    /// of the two (#14176). Each read holds <paramref name="gate"/>.
    /// </summary>
    internal async Task<string?> BlockingLaneLossSentenceAsync(
        int serverId, string ownText, DateTime startUtc, DateTime endUtc, Func<DateTime, string> formatTime, SemaphoreSlim gate)
    {
        var losses = await Task.WhenAll(
            GatedAsync(gate, () => LossAsync(serverId, "blocked_process_report", startUtc, endUtc)),
            GatedAsync(gate, () => LossAsync(serverId, "deadlocks", startUtc, endUtc)));
        return RingBufferLossAnswer.Combine(losses[0], losses[1]) is { } window ? RingBufferLossAnswer.EmptyText(ownText, window, formatTime) : null;
    }

    private static async Task<T> GatedAsync<T>(SemaphoreSlim gate, Func<Task<T>> read)
    {
        await gate.WaitAsync();
        try
        {
            return await read();
        }
        finally
        {
            gate.Release();
        }
    }

    private Task<RingBufferLossNote.LossWindow?> LossAsync(int serverId, string collectorName, DateTime startUtc, DateTime endUtc) =>
        CollectorLossReader.ReadAsync(
            _dataSource, serverId, collectorName, startUtc, endUtc,
            ex => ViewerLogger.Warn("ViewerDataService", $"The {collectorName} lost-events read failed | {ex.GetType().Name}: {ex.Message}"),
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(default));

    /// <summary>
    /// The "No Block Chain" message. A range with no blocking rows that neither blocking collector watched says so (#13021). A range with
    /// rows keeps the plain text, because the sentence says nothing was found.
    /// </summary>
    internal async Task<string> NoBlockChainTextAsync(int serverId, int spid, int pairRows, DateTime startUtc, DateTime endUtc, Func<DateTime, string> formatTime)
    {
        var unwatched = pairRows > 0
            ? null
            : (await JudgeWatchedRangeAsync(serverId, "blocked_process_report", "dmv_blocking_snapshot", startUtc, endUtc, formatTime)).Sentence;
        return $"No reconstructable blocking chain for SPID {spid} in this window.\n\n" +
            (unwatched ?? "The session may not have been blocked (or blocking) in any captured blocked-process " +
                "report or DMV blocking snapshot in this window.");
    }

    /// <summary>
    /// The sentence for an empty Overview lane whose range was not watched to its end, or null (#13021). Each of <paramref name="sides"/>
    /// is a series the lane draws, and its zero needs them all. A collector the server's engine does not run is not judged. The sides are
    /// judged at the same time, each holding <paramref name="gate"/>.
    /// </summary>
    internal async Task<string?> EmptyLaneSentenceAsync(
        DarlingServer? server, int serverId, DateTime startUtc, DateTime endUtc, Func<DateTime, string> formatTime,
        SemaphoreSlim gate, params (string Collector, string? OrCollector)[] sides)
    {
        List<Task<WatchVerdict>> judging = [];
        foreach (var (collector, orCollector) in sides)
        {
            string[] runs = [.. new[] { collector, orCollector }.OfType<string>().Where(name => server is null
                || ViewerServerTab.EngineGapNote(server.DisplayName, server.EngineEdition, server.EngineKind, name, server.AwsRdsKind, server.SqlMajorVersion ?? 0) is null)];
            if (runs.Length == 0)
            {
                continue;
            }

            judging.Add(GatedAsync(gate, () => JudgeWatchedRangeAsync(serverId, runs[0], runs.Length > 1 ? runs[1] : null, startUtc, endUtc, formatTime)));
        }

        var verdicts = await Task.WhenAll(judging);
        return verdicts.Length == 0 ? null : verdicts.Aggregate(WatchVerdict.Both).Sentence;
    }

    /// <summary>
    /// Why the Blocking Stats figures with no rows are not zeros (#12948), or null for figures that have rows or were watched to the end.
    /// The blocking figures read the reports and the DMV snapshots, so either collector watches them.
    /// </summary>
    internal async Task<(string? Blocking, string? Deadlocks)> BlockingStatsUnwatchedAsync(
        int serverId, bool hasBlocking, bool hasDeadlocks, DateTime startUtc, DateTime endUtc, Func<DateTime, string> formatTime) =>
        (hasBlocking ? null : (await JudgeWatchedRangeAsync(serverId, "blocked_process_report", "dmv_blocking_snapshot", startUtc, endUtc, formatTime)).Sentence,
         hasDeadlocks ? null : (await JudgeWatchedRangeAsync(serverId, "deadlocks", null, startUtc, endUtc, formatTime)).Sentence);

    /// <summary><see cref="BlockingStatsUnwatchedAsync"/> for the two Current Waits charts, which both read <c>waiting_tasks</c>. An empty
    /// Blocked Sessions chart of a watched range says that nothing was blocked (#13802).</summary>
    internal async Task<(string? Duration, string? Blocked)> CurrentWaitsUnwatchedAsync(
        int serverId, bool hasDuration, bool hasBlocked, DateTime startUtc, DateTime endUtc, Func<DateTime, string> formatTime, bool databasesPicked = false)
    {
        if (hasDuration && hasBlocked)
        {
            return (null, null);
        }

        var sentence = (await JudgeWatchedRangeAsync(serverId, "waiting_tasks", null, startUtc, endUtc, formatTime)).Sentence;
        return (hasDuration ? null : sentence, hasBlocked ? null : sentence ?? PerformanceMonitor.Ui.BlockedSessionsEmptyText.For(databasesPicked));
    }
}
