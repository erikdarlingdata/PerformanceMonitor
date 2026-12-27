/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

public partial class ViewerServerTab
{
    /// <summary>Test seam: answers the lock statistics read in place of the store.</summary>
    internal Func<Task<List<DarlingPgLockStatsReader.PgLockStatRow>>>? PgLockStatsReadOverride { get; set; }

    /// <summary>Test seam: answers the watched range read, given the range's start, in place of the store.</summary>
    internal Func<DateTime, Task<WatchVerdict>>? PgWatchedReadOverride { get; set; }

    /// <summary>
    /// #12948: whether the collector behind an empty panel watched the range. Null when nothing is asked: the panel has rows, or an
    /// engine gap or an offline server answers first. A load superseded during the read stops here (#8549).
    /// </summary>
    private async Task<WatchVerdict?> PgWatchedAsync(string collectorName, int rowCount, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        if (rowCount > 0 || _pgOffline || PgCollectorGap(collectorName, rowCount) is not null)
        {
            return null;
        }

        var verdict = await Timed(timer, $"{collectorName} watched range read", PgWatchedReadOverride is { } read
            ? read(startUtc)
            : _dataService.JudgePgWatchedAsync(collectorName, _server.ServerId, startUtc, endUtc, BannerTime));
        ViewerReadScope.Current.ThrowIfCancellationRequested();
        return verdict;
    }

    /// <summary>Why an empty maintenance list is no count of none: the run that stored the snapshot was refused or failed, or no run is known for it
    /// (#13143). Null when the run read the list.
    /// A long note shows only its first sentence, so the answer is a clause that ends it. The reason after it is in the hover (#13135).</summary>
    private async Task<string?> PgMaintenanceNotReadAsync(DateTime snapshotUtc, DateTime endUtc, ViewerLoadTimer? timer, bool isSqlServer = false)
    {
        var collector = isSqlServer ? "instance_cloud_state" : "pg_instance_cluster";
        try
        {
            var run = await Timed(timer, $"{collector} snapshot run read", _dataService.GetPgInstanceClusterRunAsync(_server.ServerId, snapshotUtc, isSqlServer));
            ViewerReadScope.Current.ThrowIfCancellationRequested();
            if (run is null)
            {
                return "it is not known whether the queued maintenance was read. No finished run is on record for this snapshot.";
            }

            return run.ReadMaintenance
                ? null
                : "the queued maintenance was not read. " + (CollectorHealthClassifier.DidNotLookReason(run.ErrorMessage)
                    ?? (WatchedRange.EndsInThePast(endUtc, DateTime.UtcNow) ? null : CollectorOutcomeNote(_server.DisplayName, collector, run.Status, run.ErrorMessage, run.LoggedUtc))
                    ?? $"The run that stored this snapshot ended as {run.Status} at {BannerTime(run.LoggedUtc)}: {run.ErrorMessage}");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("Instance Cluster", $"{collector} snapshot run read failed: {ex.Message}");
            return "it is not known whether the queued maintenance was read. The run that stored this snapshot could not be read.";
        }
    }

    /// <summary>#12948: a healthy note's short and full text, both replaced by the judge's sentence when the range was not watched to its end.</summary>
    internal static (string Short, string Full) PgRangeNote(WatchVerdict? watched, string shortText, string fullText) =>
        watched?.Sentence is { } sentence ? (sentence, sentence) : (shortText, fullText);

    /// <summary>#13055: no run succeeded and the newest was refused for a missing extension or grant. A panel whose own text names that setup step keeps it.</summary>
    internal static bool PgSetupIsMissing(WatchVerdict? watched) =>
        watched is { Kind: WatchKind.EveryRunFailed, LastStatus: "EXTENSION_MISSING" or "PERMISSIONS" };

    /// <summary>#12948: <see cref="PanelNoteParts"/> for a panel whose healthy sentence speaks for the whole range.
    /// <paramref name="setupInText"/>: the panel's own text names its missing extension or grant (<see cref="PgSetupIsMissing"/>). A range shorter than
    /// the time between two refused runs holds none of them, so there the hover keeps that text after the sentence. That text names what is missing now,
    /// so a range that ended in the past gets the sentence alone (#13447).</summary>
    private async Task<PanelNoteText> WatchedPanelNotePartsAsync(
        string collectorName, int rowCount, string shortText, string fullText, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer,
        bool setupInText = false)
    {
        var watched = await PgWatchedAsync(collectorName, rowCount, startUtc, endUtc, timer);
        setupInText = setupInText && !WatchedRange.EndsInThePast(endUtc, DateTime.UtcNow);
        var (shortNote, fullNote) = PgRangeNote(setupInText && PgSetupIsMissing(watched) ? null : watched, shortText, fullText);
        if (setupInText && watched is { Kind: WatchKind.NotWatched, Sentence: { } sentence })
        {
            fullNote = sentence + " " + fullText;
        }

        return PanelNoteParts(collectorName, rowCount, shortNote, fullNote);
    }

    /// <summary>#12948: <see cref="WatchedPanelNotePartsAsync"/> for a panel with one sentence.</summary>
    private async Task<string> WatchedPanelNoteAsync(
        string collectorName, int rowCount, string healthyEmptyText, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer) =>
        (await WatchedPanelNotePartsAsync(collectorName, rowCount, healthyEmptyText, healthyEmptyText, startUtc, endUtc, timer)).Text;

    /// <summary>The autovacuum panel's verdict and its range, which the Recommendations panel loaded after it takes over (#13021).</summary>
    private (DateTime StartUtc, DateTime EndUtc, WatchVerdict? Watched) _pgAutovacuumWatched;

    /// <summary>#13021: what the Recommendations note says with no advice. The advice is built from the autovacuum collector's rows.</summary>
    private async Task<string> VacuumAdviceEmptyTextAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var known = _pgAutovacuumWatched.StartUtc == startUtc && _pgAutovacuumWatched.EndUtc == endUtc ? _pgAutovacuumWatched.Watched : null;
        var watched = known ?? await PgWatchedAsync("pg_autovacuum_stats", 0, startUtc, endUtc, timer);
        var (text, _) = PgRangeNote(watched, PgDisplay.NoVacuumAdviceText, string.Empty);
        return PanelNoteParts("pg_autovacuum_stats", 0, text, string.Empty).Text;
    }

    /// <summary>#12948: the empty standby grid's note. Aurora never lists a standby there, watched or not, so its explanation stands.</summary>
    private async Task<string> ReplicationStatsEmptyNoteAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var healthy = PgDisplay.ReplicationStatsEmptyNote(_server.EngineKind);
        return MonitoredEngineKind.IsAurora(_server.EngineKind)
            ? healthy
            : await WatchedPanelNoteAsync("pg_replication_stats", 0, healthy, startUtc, endUtc, timer);
    }
}
