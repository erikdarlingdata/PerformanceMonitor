/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    private async void CompareToCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        /* #5371: a Compare-to change made while a refresh pass is running used to be dropped here (`_isRefreshing`), so the
           combo showed the new baseline while the grids kept the old one. It goes through the coordinator like the tab
           switch and the range change: remembered when a pass is running (latest wins) and replayed when it ends, the
           replay reading the combo's selection at its own start. The overview and the visible Top Queries / Top Procedures /
           Query Store grid read the combo in that pass (#4284's UTC window per grid, #2933's per-grid generations in
           _loads), and a grid that is not showing reads it when its sub-tab is switched to. A change the program
           makes (UpdateCompareDropdownState resetting the combo on a tab with no comparison) sets
           _suppressRangeRefresh and starts nothing: the tab switch that caused it is already loading. */
        if (!IsLoaded || _suppressRangeRefresh) return;

        BeginPickedComparison();
        await RefreshVisibleTabOnlyAsync();
    }

    /// <summary>
    /// #4284: day-shift for the Compare-to selection (Yesterday 1, Last week and Same day last week 7, None (index &lt;= 0)
    /// none). A fixed duration, so it works in UTC or server-local basis. When the window is longer than the shift, the
    /// baseline ends where the window starts, or the window would compare mostly with itself. Static for tests (as #4279
    /// did for <see cref="LocalDataService.GetQueriesTabWindowUtc"/>).
    /// </summary>
    internal static (DateTime From, DateTime To)? ShiftComparisonRange(int selectedIndex, DateTime currentStart, DateTime currentEnd)
    {
        var shiftDays = selectedIndex switch
        {
            1 => 1,   // Yesterday
            2 => 7,   // Last week
            3 => 7,   // Same day last week
            _ => 0
        };
        if (shiftDays == 0) return null;

        var to = currentEnd.AddDays(-shiftDays);
        return (currentStart.AddDays(-shiftDays), to < currentStart ? to : currentStart);
    }

    /// <summary>
    /// #4284: comparison baseline for the Queries tab's three comparison reads, which compare bounds against UTC
    /// collection_time with no offset conversion. <paramref name="currentStartUtc"/> and <paramref name="currentEndUtc"/>
    /// MUST be the UTC window the grid read (<see cref="LocalDataService.GetQueriesTabWindowUtc"/>, or a slicer's
    /// <c>SlicerRangeEventArgs.StartUtc</c>/<c>EndUtc</c>): a server-local pair shifts the baseline by the UTC offset.
    /// Null when "None" is selected.
    /// <para>Not used by <c>RefreshOverviewAsync</c>: the correlated lanes use
    /// <see cref="CorrelatedTimelineLanesControl.GetOverviewComparisonRange"/>.</para>
    /// </summary>
    private (DateTime From, DateTime To)? GetComparisonRange(DateTime currentStartUtc, DateTime currentEndUtc)
        => CompareToCombo == null ? null : ShiftComparisonRange(CompareToCombo.SelectedIndex, currentStartUtc, currentEndUtc);

    /* #2933: CompareToCombo_SelectionChanged used to set no in-flight flag, so two Compare changes overlap and
       the LATER-STARTING read can land first, leaving the grid showing the baseline the operator moved
       off. The grids are on screen while that happens, so no visibility change comes along to repaint
       them. A scope re-verify cannot separate Yesterday -> Last week -> Yesterday: the third read's
       range equals the first's, so the first still compares current and lands last. Each comparison
       grid gets its own generation instead, which compares identity rather than range.

       Only the comparison loaders take this. ServerTab's main-tab Refresh*Async loaders are deliberately
       NOT here: their races used to route through the bail-only _isRefreshing, where the user-visible half
       was the DROPPED trigger (a time-range change mid-pass left the charts on the old window while the
       combo showed the new one), and a generation cannot fix a load that never started. #5371 gave them
       the viewer's coalescing replay instead (RefreshCoordinator, ServerTab.Refresh.cs), with the
       event-suppression duty split off into _suppressRangeRefresh. */
    private readonly PerformanceMonitor.Ui.ScopedLoadGenerations _loads = new();

    /// <summary>
    /// The baseline banner's text (#4766): both ends of the baseline window in <paramref name="zone"/>, the tab's own display zone
    /// (<see cref="GetPickerZone"/>), never the active server's clock, since a tab refreshing while another is selected would
    /// word its banner in the wrong zone.
    /// </summary>
    internal static string BaselineBannerText((DateTime From, DateTime To) baseline, TimeZoneInfo zone) =>
        $"Comparing against baseline: {DisplayZone.Format(baseline.From, zone, BaselineTimeFormat)} → {DisplayZone.Format(baseline.To, zone, BaselineTimeFormat)}";

    private const string BaselineTimeFormat = "yyyy-MM-dd HH:mm:ss";

    /// <summary>#13342: the banner of a comparison over finished intervals. It starts with what the window leaves out.</summary>
    internal static string FinishedBannerText(QueryStoreFinishedIntervals.Window window, (DateTime From, DateTime To) baseline, TimeZoneInfo zone) =>
        (window.Describe(end => DisplayZone.Format(end, zone, BaselineTimeFormat)) + " " + (window.HasInterval ? BaselineBannerText(baseline, zone) : "")).Trim();

    /// <summary>
    /// #13021: what a comparison grid with no row in either period says: an engine gap or nothing collected, else how much of the
    /// current window was watched, else that neither period has a row. The baseline banner stays.
    /// </summary>
    private async System.Threading.Tasks.Task<string> EmptyComparisonTextAsync(
        string collectorName, Func<System.Threading.Tasks.Task<WatchVerdict?>> judge, string own = ComparisonBaselineNote.NoRowsInEither)
    {
        var text = EmptyPanelText(collectorName, 0, own);
        if (text != own)
        {
            return text;
        }

        return (await JudgeOrUnknownAsync(judge))?.Sentence ?? text;
    }

    private async Task<WatchVerdict?> JudgeOrUnknownAsync(Func<Task<WatchVerdict?>> judge)
    {
        try
        {
            return await judge();
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] the watched range read failed: {ex.Message}");
            return WatchVerdict.Unknown;
        }
    }

    /// <summary>
    /// #13253: the verdict on a baseline that came back with no rows, and where its data starts. The verdict is null, and nothing is asked, when
    /// the baseline has rows. For one that is wholly gone the start is the oldest row stored after it (#13313).
    /// </summary>
    private async Task<(WatchVerdict? Verdict, DateTime? Start)> JudgeEmptyBaselineAsync(
        System.Collections.Generic.IReadOnlyCollection<ComparisonItemBase> items, string collectorName, QueryWindowRelation relation,
        (DateTime From, DateTime To) baseline, Task<DateTime?> dataStart)
    {
        if (!ComparisonBaselineNote.HasNoBaselineData(items))
        {
            return (null, await dataStart);
        }

        var zone = GetPickerZone();
        var verdict = await JudgeOrUnknownAsync(() => Task.Run(async () => (WatchVerdict?)await _dataService.JudgeWatchedRangeAsync(
            _serverId, collectorName, baseline.From, baseline.To, t => DisplayZone.Format(t, zone, "yyyy-MM-dd HH:mm:ss"), needsGridRow: true,
            spokenName: ComparisonBaselineNote.SpokenCollector(collectorName))));
        var start = await dataStart;
        try
        {
            return (verdict, await Task.Run(() => _dataService.GetEmptyBaselineStartAsync(relation, _serverId, verdict, baseline.To, start)));
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] the oldest stored {relation} row read failed: {ex.Message}");
            return (verdict, null);
        }
    }

    /// <summary>
    /// #13201: starts the read of where <paramref name="relation"/>'s data starts for the baseline, beside the comparison read and over the same
    /// view (<see cref="LocalDataService.GetQueryWindowFloorAsync"/>). Null when it fails or the baseline is too short to report.
    /// </summary>
    private Task<DateTime?> StartBaselineDataStart(QueryWindowRelation relation, (DateTime From, DateTime To) baseline) =>
        ProbeWindowFloorOrNullAsync(
            () => Task.Run(() => _dataService.GetQueryWindowFloorAsync(relation, _serverId, baseline.From, baseline.To)),
            $"[{_server.DisplayName}] {relation} baseline", baseline.From, baseline.To);

    /// <summary>#13437: <see cref="StartBaselineDataStart"/> for whole Query Store intervals: where the first counted one starts.</summary>
    private async Task<DateTime?> StartQueryStoreCountedFrom(
        QueryStoreFinishedIntervals.Window window, (DateTime From, DateTime To) baseline, System.Collections.Generic.IReadOnlyList<string>? databases)
    {
        var floor = await StartBaselineDataStart(QueryWindowRelation.QueryStoreStats, baseline);
        return await ProbeWindowFloorOrNullAsync(
            () => Task.Run(() => _dataService.GetQueryStoreCountedFromAsync(_serverId, floor, baseline.From, window, databases)),
            $"[{_server.DisplayName}] {QueryWindowRelation.QueryStoreStats} baseline intervals", baseline.From, baseline.To);
    }

    /// <summary>
    /// #13201: a baseline held only in part gets its note on the banner and its held length on the rows
    /// (<see cref="ComparisonBaselineNote.StampHeldPart"/>). One with no rows says why, and its rows are NEW only when it was watched and is
    /// still stored (<see cref="ComparisonBaselineNote.NoteEmpty"/>, #13253). Call it after the rows are bound, so a slow read holds back
    /// neither the grid nor the banner.
    /// </summary>
    private void NoteBaseline(
        DateTime? start, WatchVerdict? emptyBaseline, System.Collections.Generic.IReadOnlyCollection<ComparisonItemBase> items, (DateTime From, DateTime To) current,
        (DateTime From, DateTime To) baseline, DataGrid grid, TextBlock banner, bool wholeIntervals = false)
    {
        var zone = GetPickerZone();
        string Format(DateTime time) => DisplayZone.Format(time, zone, BaselineTimeFormat);
        static bool IsTruncated(DateTime? floor, DateTime from) => McpQueryTools.IsWindowTruncated(floor, from);
        var note = emptyBaseline is { } verdict
            ? ComparisonBaselineNote.NoteEmpty(items, verdict, baseline, start, IsTruncated, Format)
            : ComparisonBaselineNote.StampHeldPart(items, current, baseline, start, IsTruncated, Format, wholeIntervals);
        if (note is not null)
        {
            banner.Text += note;
            grid.Items.Refresh();
        }
    }

    /// <summary>#13522: how much of one period of a comparison was watched. Null, and nothing is asked, when neither period has a row.</summary>
    private async Task<WatchVerdict?> JudgeComparedAsync(
        System.Collections.Generic.IReadOnlyCollection<ComparisonItemBase> items, string collectorName, (DateTime From, DateTime To) range, bool overRows)
    {
        if (items.Count == 0)
        {
            return null;
        }

        var zone = GetPickerZone();
        return await JudgeOrUnknownAsync(() => Task.Run(async () => (WatchVerdict?)await _dataService.JudgeWatchedRangeAsync(
            _serverId, collectorName, range.From, range.To, t => DisplayZone.Format(t, zone, BaselineTimeFormat), overRows,
            spokenName: ComparisonBaselineNote.SpokenCollector(collectorName)))) ?? WatchVerdict.Unknown;
    }

    /// <summary>#13988: how much of the held part of a baseline with rows was watched, and that part. Null, and nothing is asked, when no row has a
    /// baseline.</summary>
    private async Task<(WatchVerdict Verdict, (DateTime From, DateTime To) Range)?> JudgeBaselineAsync(
        System.Collections.Generic.IReadOnlyCollection<ComparisonItemBase> items, string collectorName, (DateTime From, DateTime To) baseline, Task<DateTime?> dataStart)
    {
        if (ComparisonBaselineNote.HasNoBaselineData(items))
        {
            return null;
        }

        var held = ComparedQueryStores.HeldBaseline(baseline, await dataStart);
        return await JudgeComparedAsync(items, collectorName, held, overRows: true) is { } verdict
            ? (verdict, (ComparisonWatch.JudgedFrom(verdict, held.From, held != baseline), held.To))
            : null;
    }

    /// <summary>#13665: the Query Stores that stopped in either period, for the databases the grid shows. Null, and nothing is asked, when neither period
    /// has a row. The baseline is asked from its first stored row on, whose read is already under way.</summary>
    private async Task<ComparedQueryStores?> ReadComparedQueryStoresAsync(
        System.Collections.Generic.List<QueryStatsComparisonItem> items, (DateTime From, DateTime To) current, (DateTime From, DateTime To) baseline, Task<DateTime?> dataStart)
    {
        if (items.Count == 0)
        {
            return null;
        }

        var databases = items.Select(i => i.DatabaseName).Distinct(StringComparer.Ordinal).ToList();
        var now = Task.Run(() => _dataService.GetQueryStoreStopsAsync(_serverId, current.From, current.To, databases));
        var held = ComparedQueryStores.HeldBaseline(baseline, await dataStart);
        var before = Task.Run(() => _dataService.GetQueryStoreStopsAsync(_serverId, held.From, held.To, databases));
        await Task.WhenAll(now, before);
        return new ComparedQueryStores(await now, await before);
    }

    /// <summary>
    /// #13522: a period that was not watched as a whole gets its note on the banner. The rows without executions in the current range are GONE only when
    /// it was, and those without a baseline are NEW only when <paramref name="baseline"/> was (#13988,
    /// <see cref="ComparisonBaselineNote.NoteCurrent"/>). Call it after the rows are bound, as <see cref="NoteBaseline"/>.
    /// </summary>
    private static void NoteCurrent(
        WatchVerdict? watched, System.Collections.Generic.IReadOnlyCollection<ComparisonItemBase> items, string collectorName, (DateTime From, DateTime To) current,
        (WatchVerdict Verdict, (DateTime From, DateTime To) Range)? baseline, DataGrid grid, TextBlock banner, ComparedQueryStores? stores = null, Func<DateTime, string>? format = null)
    {
        if (watched is { } verdict)
        {
            banner.Text += ComparisonBaselineNote.NoteCurrent(items, verdict, collectorName, current, stores, format, baseline);
            grid.Items.Refresh();
        }
    }

    private ComparisonPanel? _queryStatsComparison;
    private ComparisonPanel QueryStatsComparison => _queryStatsComparison ??= new(QueryStatsGrid, QueryStatsComparisonGrid, QueryStatsComparisonBanner, QueryStatsComparisonEmptyText, QueryStatsEmptyMessage, QueryStatsComparisonStripNote);
    private ComparisonPanel? _procStatsComparison;
    private ComparisonPanel ProcStatsComparison => _procStatsComparison ??= new(ProcedureStatsGrid, ProcStatsComparisonGrid, ProcStatsComparisonBanner, ProcStatsComparisonEmptyText, ProcStatsEmptyMessage, ProcStatsComparisonStripNote);
    private ComparisonPanel? _queryStoreComparison;
    private ComparisonPanel QueryStoreComparison => _queryStoreComparison ??= new(QueryStoreGrid, QueryStoreComparisonGrid, QueryStoreComparisonBanner, QueryStoreComparisonEmptyText, QueryStoreEmptyMessage, QueryStoreComparisonStripNote);

    /// <summary>#13800: the comparison of one load or strip pick, with the choice it is for. <paramref name="Waiting"/> is its generation when it put the
    /// grid on "Loading...", so its failure ends that text and no newer load's.</summary>
    private readonly record struct BegunComparison(ComparisonPanel Panel, string Surface, ComparisonChoice Choice, int? Waiting);

    /// <summary>
    /// #13800: call it when a load of the grid on <paramref name="subTab"/> starts, before its first read. An earlier comparison read still under way
    /// draws nothing after it, and without a comparison the plain grid is back. After a failure of the load call <see cref="FailComparison"/>.
    /// </summary>
    private BegunComparison BeginComparison(int subTab, DateTime startUtc, DateTime endUtc, ComparisonStart start = ComparisonStart.Load)
    {
        var (panel, surface) = subTab switch
        {
            TopQueriesByDurationSubTabIndex => (QueryStatsComparison, nameof(RefreshQueryStatsComparisonAsync)),
            3 => (ProcStatsComparison, nameof(RefreshProcStatsComparisonAsync)),
            _ => (QueryStoreComparison, nameof(RefreshQueryStoreComparisonAsync)),
        };
        var choice = CurrentComparisonChoice;
        var baseline = GetComparisonRange(startUtc, endUtc);
        var wasShown = panel.IsShown;
        var waits = panel.Begin(
            baseline is null ? null : new ComparisonPeriod(choice, startUtc, endUtc),
            baseline is { } range ? BaselineBannerText(range, GetPickerZone()) : null, start);
        int? generation = waits || (baseline is null && wasShown) ? _loads.Claim(surface) : null;
        return new BegunComparison(panel, surface, choice, waits ? generation : null);
    }

    /// <inheritdoc cref="BeginComparison(int, DateTime, DateTime, ComparisonStart)"/>
    private BegunComparison BeginComparison(int subTab, Controls.SlicerRangeEventArgs pick) =>
        BeginComparison(subTab, pick.StartUtc, pick.EndUtc, pick.Carried ? ComparisonStart.CarriedPick : ComparisonStart.Pick);

    private ComparisonChoice CurrentComparisonChoice => ComparisonChoice.Of(CompareToCombo.SelectedIndex, RangePicker.Value, SelectedDatabaseFilter, _queryTagChoice);

    /// <summary>#13800: a new Compare entry, range or filter shows on its grid at once, also while a refresh pass runs and the new read waits for its end.</summary>
    internal void BeginPickedComparison()
    {
        if (MainTabControl.SelectedIndex != QueriesTabIndex || !IsComparisonSupportedOnCurrentTab()) return;

        var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();
        var (startUtc, endUtc) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        BeginComparison(QueriesSubTabControl.SelectedIndex, startUtc, endUtc);
    }

    /// <summary>
    /// #13800: a load awaits a strip with a selection before its comparison. The selection the strip carries over takes the grid from the load, which then
    /// compares nothing and waits for that read. The strip outlives a superseded pass, and this wait ends with the pass. Without a selection both reads run at once.
    /// </summary>
    private static async Task StripBeforeComparisonAsync(BegunComparison begun, StripGridReads.Ticket mine, TimeRangeSlicerControl strip, Task stripLoad, CancellationToken ct = default)
    {
        if (begun.Choice.Compare <= 0 || !strip.IsNarrowed) return;

        await stripLoad.WaitAsync(ReadScope.Effective(ct));
        await NewerPickAsync(begun, mine, ct);
    }

    /// <summary>#13800: keeps the pass open while a pick that took over from its load compares. Otherwise the next auto-refresh starts over, and a comparison
    /// slower than the interval never lands.</summary>
    private static async Task NewerPickAsync(BegunComparison? begun, StripGridReads.Ticket? mine, CancellationToken ct = default)
    {
        if (begun is not { Choice.Compare: > 0 } || mine is null) return;

        var token = ReadScope.Effective(ct);
        while (mine.NewerPick is { IsCompleted: false } pick)
        {
            await pick.WaitAsync(token);
        }

        token.ThrowIfCancellationRequested();
    }

    private void FailComparison(BegunComparison? begun, string failure)
    {
        if (begun is { Waiting: { } generation } mine && mine.Panel.IsWaiting && !_loads.Superseded(mine.Surface, generation))
        {
            mine.Panel.Fail(failure);
        }
    }

    /// <summary>#13800: awaits a read of a comparison. A failed one says so in the grid, unless a newer load has it.</summary>
    private async Task<T> ComparisonReadAsync<T>(ComparisonPanel panel, string surface, int generation, Task<T> read)
    {
        try
        {
            return await read;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled && !_loads.Superseded(surface, generation))
        {
            panel.Fail(ReadFailedText("the comparison", ex));
            throw;
        }
    }

    /// <summary>Reads and draws the comparison <paramref name="begun"/> stands for. One whose choice is no longer the picked one stops here (#13800), and
    /// without a comparison <see cref="BeginComparison(int, DateTime, DateTime, ComparisonStart)"/> has given the plain grid back.</summary>
    private async System.Threading.Tasks.Task RefreshQueryStatsComparisonAsync(BegunComparison begun, DateTime currentStart, DateTime currentEnd)
    {
        var baselineRange = GetComparisonRange(currentStart, currentEnd);
        if (begun.Choice != CurrentComparisonChoice || baselineRange == null) return;

        var gen = _loads.Claim(nameof(RefreshQueryStatsComparisonAsync));
        QueryStatsComparison.Show(new(begun.Choice, currentStart, currentEnd), BaselineBannerText(baselineRange.Value, GetPickerZone()));

        var (databases, tagChoice) = (SelectedDatabaseFilter, _queryTagChoice);
        var read = Task.Run(async () => await _dataService.GetQueryStatsComparisonAsync(
            _serverId, currentStart, currentEnd,
            baselineRange.Value.From, baselineRange.Value.To, databases, await QueryTagGrid.ScopeAsync(_dataService, _serverId, tagChoice)));
        var dataStart = StartBaselineDataStart(QueryWindowRelation.QueryStats, baselineRange.Value);
        var items = await ComparisonReadAsync(QueryStatsComparison, nameof(RefreshQueryStatsComparisonAsync), gen, StripReadAsync("QueryStatsComparison", currentStart, () => read));
        if (_loads.Superseded(nameof(RefreshQueryStatsComparisonAsync), gen)) return;

        /* #11995: the lengths of the window and of the baseline that was really read, so Exec Delta compares executions per hour when they differ. */
        ComparisonItemBase.StampWindows(items, currentStart, currentEnd, baselineRange.Value.From, baselineRange.Value.To);

        // Sort: NEW first, then by duration delta descending, GONE last
        var sorted = items
            .OrderBy(x => x.SortGroup)
            .ThenByDescending(x => x.SortableDurationDelta)
            .ToList();

        QueryStatsComparison.UpdateData(sorted, ComparisonBaselineNote.Bind(BaselineBannerText(baselineRange.Value, GetPickerZone()), items));
        if (sorted.Count > 0)
        {
            ComparisonBaselineNote.ShowEmpty(QueryStatsComparisonEmptyText, QueryStatsEmptyMessage, QueryStatsComparisonStripNote, null, hasRows: true, ComparisonBaselineNote.RangeHasRows(items));
        }
        else
        {
            ComparisonBaselineNote.ShowEmpty(QueryStatsComparisonEmptyText, QueryStatsEmptyMessage, QueryStatsComparisonStripNote, " ", hasRows: false);
            var emptyText = await EmptyComparisonTextAsync("query_stats", () => JudgeCollectorAsync("query_stats", currentStart, currentEnd));
            if (_loads.Superseded(nameof(RefreshQueryStatsComparisonAsync), gen)) return;
            ComparisonBaselineNote.ShowEmpty(QueryStatsComparisonEmptyText, QueryStatsEmptyMessage, QueryStatsComparisonStripNote, emptyText, hasRows: false);
        }

        var judgingBaseline = JudgeBaselineAsync(items, "query_stats", baselineRange.Value, dataStart);
        var watched = await JudgeComparedAsync(items, "query_stats", (currentStart, currentEnd), ComparisonBaselineNote.RangeHasRows(items));
        var watchedBaseline = await judgingBaseline;
        if (_loads.Superseded(nameof(RefreshQueryStatsComparisonAsync), gen)) return;
        NoteCurrent(watched, items, "query_stats", (currentStart, currentEnd), watchedBaseline, QueryStatsComparisonGrid, QueryStatsComparisonBanner);

        var (emptyBaseline, start) = await JudgeEmptyBaselineAsync(items, "query_stats", QueryWindowRelation.QueryStats, baselineRange.Value, dataStart);
        if (_loads.Superseded(nameof(RefreshQueryStatsComparisonAsync), gen)) return;
        NoteBaseline(start, emptyBaseline, items, (currentStart, currentEnd), baselineRange.Value, QueryStatsComparisonGrid, QueryStatsComparisonBanner);
    }

    /// <inheritdoc cref="RefreshQueryStatsComparisonAsync"/>
    private async System.Threading.Tasks.Task RefreshProcStatsComparisonAsync(BegunComparison begun, DateTime currentStart, DateTime currentEnd)
    {
        var baselineRange = GetComparisonRange(currentStart, currentEnd);
        if (begun.Choice != CurrentComparisonChoice || baselineRange == null) return;

        var gen = _loads.Claim(nameof(RefreshProcStatsComparisonAsync));
        ProcStatsComparison.Show(new(begun.Choice, currentStart, currentEnd), BaselineBannerText(baselineRange.Value, GetPickerZone()));

        var (databases, tagChoice) = (SelectedDatabaseFilter, _queryTagChoice);
        var read = Task.Run(async () => await _dataService.GetProcedureStatsComparisonAsync(
            _serverId, currentStart, currentEnd,
            baselineRange.Value.From, baselineRange.Value.To, databases, await QueryTagGrid.ScopeAsync(_dataService, _serverId, tagChoice)));
        var dataStart = StartBaselineDataStart(QueryWindowRelation.ProcedureStats, baselineRange.Value);
        var items = await ComparisonReadAsync(ProcStatsComparison, nameof(RefreshProcStatsComparisonAsync), gen, StripReadAsync("ProcStatsComparison", currentStart, () => read));
        if (_loads.Superseded(nameof(RefreshProcStatsComparisonAsync), gen)) return;

        /* #11995: the lengths of the window and of the baseline that was really read, so Exec Delta compares executions per hour when they differ. */
        ComparisonItemBase.StampWindows(items, currentStart, currentEnd, baselineRange.Value.From, baselineRange.Value.To);

        var sorted = items
            .OrderBy(x => x.SortGroup)
            .ThenByDescending(x => x.SortableDurationDelta)
            .ToList();

        ProcStatsComparison.UpdateData(sorted, ComparisonBaselineNote.Bind(BaselineBannerText(baselineRange.Value, GetPickerZone()), items));
        if (sorted.Count > 0)
        {
            ComparisonBaselineNote.ShowEmpty(ProcStatsComparisonEmptyText, ProcStatsEmptyMessage, ProcStatsComparisonStripNote, null, hasRows: true, ComparisonBaselineNote.RangeHasRows(items));
        }
        else
        {
            ComparisonBaselineNote.ShowEmpty(ProcStatsComparisonEmptyText, ProcStatsEmptyMessage, ProcStatsComparisonStripNote, " ", hasRows: false);
            var emptyText = await EmptyComparisonTextAsync("procedure_stats", () => JudgeRelationForBannerAsync(QueryWindowRelation.ProcedureStats, currentStart, currentEnd, overRows: false));
            if (_loads.Superseded(nameof(RefreshProcStatsComparisonAsync), gen)) return;
            ComparisonBaselineNote.ShowEmpty(ProcStatsComparisonEmptyText, ProcStatsEmptyMessage, ProcStatsComparisonStripNote, emptyText, hasRows: false);
        }

        var judgingBaseline = JudgeBaselineAsync(items, "procedure_stats", baselineRange.Value, dataStart);
        var watched = await JudgeComparedAsync(items, "procedure_stats", (currentStart, currentEnd), ComparisonBaselineNote.RangeHasRows(items));
        var watchedBaseline = await judgingBaseline;
        if (_loads.Superseded(nameof(RefreshProcStatsComparisonAsync), gen)) return;
        NoteCurrent(watched, items, "procedure_stats", (currentStart, currentEnd), watchedBaseline, ProcStatsComparisonGrid, ProcStatsComparisonBanner);

        var (emptyBaseline, start) = await JudgeEmptyBaselineAsync(items, "procedure_stats", QueryWindowRelation.ProcedureStats, baselineRange.Value, dataStart);
        if (_loads.Superseded(nameof(RefreshProcStatsComparisonAsync), gen)) return;
        NoteBaseline(start, emptyBaseline, items, (currentStart, currentEnd), baselineRange.Value, ProcStatsComparisonGrid, ProcStatsComparisonBanner);
    }

    /// <inheritdoc cref="RefreshQueryStatsComparisonAsync"/>
    private async System.Threading.Tasks.Task RefreshQueryStoreComparisonAsync(BegunComparison begun, DateTime currentStart, DateTime currentEnd)
    {
        var baselineRange = GetComparisonRange(currentStart, currentEnd);
        if (begun.Choice != CurrentComparisonChoice || baselineRange == null) return;

        var gen = _loads.Claim(nameof(RefreshQueryStoreComparisonAsync));
        QueryStoreComparison.Show(new(begun.Choice, currentStart, currentEnd), BaselineBannerText(baselineRange.Value, GetPickerZone()));

        /* #13342: both windows hold finished intervals only, so the border is read before the rows. */
        var pick = CompareToCombo.SelectedIndex;
        var (pickedStart, pickedEnd, databases) = (currentStart, currentEnd, SelectedDatabaseFilter);
        var shiftDays = (currentStart - baselineRange.Value.From).Days;
        var finished = await ComparisonReadAsync(QueryStoreComparison, nameof(RefreshQueryStoreComparisonAsync), gen,
            Task.Run(() => _dataService.ResolveFinishedQueryStoreWindowAsync(_serverId, pickedStart, pickedEnd, databases, shiftDays)));
        if (_loads.Superseded(nameof(RefreshQueryStoreComparisonAsync), gen)) return;

        (currentStart, currentEnd) = (finished.Start, finished.End);
        baselineRange = ShiftComparisonRange(pick, currentStart, currentEnd)!.Value;
        var bannerText = FinishedBannerText(finished, baselineRange.Value, GetPickerZone());
        if (QueryStoreComparison.IsWaiting)
        {
            QueryStoreComparisonBanner.Text = bannerText;
        }

        if (!finished.HasInterval)
        {
            QueryStoreComparison.UpdateData(Array.Empty<QueryStatsComparisonItem>(), bannerText);
            await ShowEmptyTextAsync(finished.NoIntervalText);
            return;
        }

        var tagChoice = _queryTagChoice;
        var read = Task.Run(async () => await _dataService.GetFinishedQueryStoreComparisonAsync(
            _serverId, finished, (start, end) => ShiftComparisonRange(pick, start, end)!.Value, databases, await QueryTagGrid.ScopeAsync(_dataService, _serverId, tagChoice)));
        var dataStart = StartQueryStoreCountedFrom(finished, baselineRange.Value, databases);
        var items = await ComparisonReadAsync(QueryStoreComparison, nameof(RefreshQueryStoreComparisonAsync), gen, read);
        if (_loads.Superseded(nameof(RefreshQueryStoreComparisonAsync), gen)) return;

        var sorted = items
            .OrderBy(x => x.SortGroup)
            .ThenByDescending(x => x.SortableDurationDelta)
            .ToList();

        QueryStoreComparison.UpdateData(sorted, ComparisonBaselineNote.Bind(bannerText, items, readsQueryStore: true));
        if (sorted.Count > 0)
        {
            ComparisonBaselineNote.ShowEmpty(QueryStoreComparisonEmptyText, QueryStoreEmptyMessage, QueryStoreComparisonStripNote, null, hasRows: true, ComparisonBaselineNote.RangeHasRows(items));
        }
        else
        {
            await ShowEmptyTextAsync(ComparisonBaselineNote.NoRowsInEither);
            if (_loads.Superseded(nameof(RefreshQueryStoreComparisonAsync), gen)) return;
        }

        var judging = JudgeComparedAsync(items, "query_store", (currentStart, currentEnd), ComparisonBaselineNote.RangeHasRows(items));
        var judgingBaseline = JudgeBaselineAsync(items, "query_store", baselineRange.Value, dataStart);
        var stores = await ReadComparedQueryStoresAsync(items, (currentStart, currentEnd), baselineRange.Value, dataStart);
        var watched = await judging;
        var watchedBaseline = await judgingBaseline;
        if (_loads.Superseded(nameof(RefreshQueryStoreComparisonAsync), gen)) return;
        NoteCurrent(watched, items, "query_store", (currentStart, currentEnd), watchedBaseline, QueryStoreComparisonGrid, QueryStoreComparisonBanner,
            stores, time => DisplayZone.Format(time, GetPickerZone(), BaselineTimeFormat));

        var (emptyBaseline, start) = await JudgeEmptyBaselineAsync(items, "query_store", QueryWindowRelation.QueryStoreStats, baselineRange.Value, dataStart);
        if (_loads.Superseded(nameof(RefreshQueryStoreComparisonAsync), gen)) return;
        NoteBaseline(start, emptyBaseline, items, (currentStart, currentEnd), baselineRange.Value, QueryStoreComparisonGrid, QueryStoreComparisonBanner, wholeIntervals: true);

        /* How much of the picked range was watched: the compared window ends where the watching did. */
        async System.Threading.Tasks.Task ShowEmptyTextAsync(string own)
        {
            ComparisonBaselineNote.ShowEmpty(QueryStoreComparisonEmptyText, QueryStoreEmptyMessage, QueryStoreComparisonStripNote, " ", hasRows: false);
            var text = await EmptyComparisonTextAsync("query_store", () => JudgeCollectorAsync("query_store", pickedStart, pickedEnd), own);
            if (_loads.Superseded(nameof(RefreshQueryStoreComparisonAsync), gen)) return;
            ComparisonBaselineNote.ShowEmpty(QueryStoreComparisonEmptyText, QueryStoreEmptyMessage, QueryStoreComparisonStripNote, text, hasRows: false);
        }
    }

    /// <summary>
    /// What the disabled Compare box says when the pointer rests on it (walk finding V10b: it was greyed with a tooltip that WPF never
    /// showed on a disabled control, so nobody could tell why). It names the tabs <see cref="IsComparisonSupportedOnCurrentTab"/> accepts.
    /// </summary>
    internal const string CompareUnavailableToolTip =
        "Compare works on the Overview tab and on the Top Queries, Top Procedures and Query Store sub-tabs of Queries. It is off on this tab.";

    private bool IsComparisonSupportedOnCurrentTab()
    {
        return MainTabControl.SelectedIndex switch
        {
            0 => true, // Overview — correlated timeline lanes
            QueriesTabIndex => QueriesSubTabControl.SelectedIndex is 2 or 3 or 4, // Top Queries / Top Procedures / Query Store
            _ => false
        };
    }

    private void UpdateCompareDropdownState()
    {
        var supported = IsComparisonSupportedOnCurrentTab();

        if (supported)
        {
            CompareToCombo.IsEnabled = true;
            CompareToCombo.Opacity = 1.0;
            CompareToCombo.ToolTip = "Compare current period against a baseline";
        }
        else
        {
            /* The program writes the combo here, not the user: no refresh from it (see CompareToCombo_SelectionChanged).
               The flag's old value is put back, not cleared, because the drill-down holds it across a tab switch. */
            var wasSuppressed = _suppressRangeRefresh;
            _suppressRangeRefresh = true;
            try
            {
                CompareToCombo.SelectedIndex = 0;
            }
            finally
            {
                _suppressRangeRefresh = wasSuppressed;
            }

            CompareToCombo.IsEnabled = false;
            CompareToCombo.Opacity = 0.5;
            CompareToCombo.ToolTip = CompareUnavailableToolTip;
        }
    }
}
