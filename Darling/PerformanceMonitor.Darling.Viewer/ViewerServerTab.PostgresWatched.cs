/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Viewer;

public partial class ViewerServerTab
{
    /// <summary>
    /// #12948: <see cref="PanelNoteParts"/> for a panel whose healthy sentence speaks for the whole range. An empty panel asks whether
    /// its collector watched the range and shows the judge's sentence when it did not. An engine gap and an offline server answer first.
    /// </summary>
    private async Task<PanelNoteText> WatchedPanelNotePartsAsync(
        string collectorName, int rowCount, string shortText, string fullText, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        if (rowCount == 0 && !_pgOffline && PgCollectorGap(collectorName, rowCount) is null)
        {
            var verdict = await Timed(timer, $"{collectorName} watched range read",
                _dataService.JudgePgWatchedAsync(collectorName, _server.ServerId, startUtc, endUtc, BannerTime));
            ViewerReadScope.Current.ThrowIfCancellationRequested();
            if (verdict.Sentence is { } sentence)
            {
                (shortText, fullText) = (sentence, sentence);
            }
        }

        return PanelNoteParts(collectorName, rowCount, shortText, fullText);
    }

    /// <summary>#12948: <see cref="WatchedPanelNotePartsAsync"/> for a panel with one sentence.</summary>
    private async Task<string> WatchedPanelNoteAsync(
        string collectorName, int rowCount, string healthyEmptyText, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer) =>
        (await WatchedPanelNotePartsAsync(collectorName, rowCount, healthyEmptyText, healthyEmptyText, startUtc, endUtc, timer)).Text;

    /// <summary>#12948: the empty standby grid's note. Aurora never lists a standby there, watched or not, so its explanation stands.</summary>
    private async Task<string> ReplicationStatsEmptyNoteAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var healthy = PgDisplay.ReplicationStatsEmptyNote(_server.EngineKind);
        return MonitoredEngineKind.IsAurora(_server.EngineKind)
            ? healthy
            : await WatchedPanelNoteAsync("pg_replication_stats", 0, healthy, startUtc, endUtc, timer);
    }
}
