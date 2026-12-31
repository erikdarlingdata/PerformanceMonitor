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
using System.Threading.Tasks;
using System.Windows;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab
{
    /// <summary>
    /// #6651 (#5633): the Top Procedures grid's read. With no database chosen the ranking leaves out DROPPED databases (in the
    /// statement, so they don't fill the top-N), as get_top_procedures_by_cpu does. A named database is read as asked, and an
    /// unknown set leaves out nothing. A past window is anchored at its end, so a database dropped since still ranks for it.
    /// #7725: leftover limit is filled from left-out databases, marked "(dropped)", and the banner names only those with no row.
    /// </summary>
    private async Task<(List<ProcedureStatsRow> Rows, IReadOnlyList<string>? LeftOut)> ReadTopProceduresAsync(
        int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var (startUtc, endUtc) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        var chosen = SelectedDatabaseFilter;
        /* Both reads run on the pool (#5457), so this is awaited from the UI thread directly. */
        var leftOut = await Task.Run(() => _dataService.GetDatabasesLeftOutOfRankingAsync(_serverId, chosen, startUtc, endUtc));
        var rows = await Task.Run(() => QueryTagGrid.ReadAsync(_dataService, _serverId, _queryTagChoice, async tags =>
            await DroppedDatabaseMark.FillAsync(
                await _dataService.GetTopProceduresByCpuAsync(_serverId, hoursBack, 50, fromDate, toDate, ServerClock, chosen, excludeDatabaseNames: leftOut, tags: tags),
                50, leftOut,
                (dropped, fillTop) => _dataService.GetTopProceduresByCpuAsync(_serverId, hoursBack, fillTop, fromDate, toDate, ServerClock, dropped, tags: tags),
                row => row.IsDropped = true)));
        return (rows, DroppedDatabaseMark.WithoutRows(leftOut, rows.Select(row => (string?)row.DatabaseName)));
    }

    /// <summary>
    /// #7725: the Top Queries grid's read, in the Top Procedures grid's order. With no database chosen the databases the server
    /// still lists rank first (dropped ones are excluded in the statement), and the limit's remainder is filled from the dropped
    /// ones, marked IsDropped ("(dropped)"). A named database is read as asked. The window is anchored as Top Procedures anchors it.
    /// </summary>
    private async Task<List<QueryStatsRow>> ReadTopQueriesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var (startUtc, endUtc) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        var chosen = SelectedDatabaseFilter;
        var leftOut = await Task.Run(() => _dataService.GetDatabasesLeftOutOfRankingAsync(_serverId, chosen, startUtc, endUtc));
        return await Task.Run(() => QueryTagGrid.ReadAsync(_dataService, _serverId, _queryTagChoice, async tags =>
            await DroppedDatabaseMark.FillAsync(
                await _dataService.GetTopQueriesByCpuAsync(_serverId, hoursBack, 50, fromDate, toDate, ServerClock, chosen, tags: tags, excludeDatabaseNames: leftOut),
                50, leftOut,
                (dropped, fillTop) => _dataService.GetTopQueriesByCpuAsync(_serverId, hoursBack, fillTop, fromDate, toDate, ServerClock, dropped, tags: tags),
                row => row.IsDropped = true)));
    }

    /// <summary>
    /// #6651: says what the Top Procedures read left out, in the words the Darling Viewer, the web page and get_top_procedures_by_cpu
    /// use. An EMPTY page says only that no procedure ran in a database the server still has, from the collector's run history, never
    /// "nothing was recorded". Collapsed when nothing was left out.
    /// </summary>
    private async Task UpdateProcStatsLeftOutBannerAsync(int rowCount, IReadOnlyList<string>? leftOut, DateTime startUtc, DateTime endUtc, StripGridReads.Ticket mine)
    {
        CollectorRunFacts? facts = null;
        WatchVerdict? watched = null;
        if (rowCount == 0 && leftOut is { Count: > 0 })
        {
            facts = await Task.Run(() => _dataService.GetCollectorRunFactsAsync(_serverId, "procedure_stats", window: (startUtc, endUtc)));
            /* #13750: too few runs can be a new collector or a pruned run history. */
            watched = facts.HasDeltaBaseline ? null : await JudgeCollectorAsync("procedure_stats", startUtc, endUtc);
        }

        if (!mine.IsNewest)
        {
            return;
        }

        var text = DatabasesLeftOut.ProcedureBanner(leftOut, rowCount, facts, (int)Math.Max(1, Math.Round((endUtc - startUtc).TotalHours)), watched);
        ProcStatsLeftOutBanner.Text = text ?? "";
        ProcStatsLeftOutBanner.Visibility = text is null ? Visibility.Collapsed : Visibility.Visible;
    }
}
