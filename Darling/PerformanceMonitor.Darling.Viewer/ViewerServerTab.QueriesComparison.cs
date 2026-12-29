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
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Queries-tab comparison overlay, ported from Lite's <c>ServerTab.Comparison.cs</c>. The "Compare:" combo above the
/// sub-tabs picks a baseline period (Yesterday / Last week / Same day last week), and each sub-tab then shows a comparison grid
/// bound to <see cref="PerformanceMonitor.Ui.ComparisonItemBase"/> derivatives (delta % and NEW/GONE badges), sorted NEW-first
/// then by duration delta descending. The baseline is a straight shift of the current window and its banner renders the window
/// in the viewer machine's local time.
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>
    /// Reloads the active Queries sub-tab through the overlap guard so <see cref="LoadQueriesAsync"/> re-applies the comparison.
    /// Gated on <see cref="System.Windows.FrameworkElement.IsLoaded"/> so the SelectedIndex="0" set at build time is ignored.
    /// </summary>
    private async void CompareToCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!IsLoaded || _suppressCompareRefresh) return;

        BeginPickedComparison();
        await RefreshActiveInnerTabAsync();
    }

    /// <summary>
    /// What the disabled Compare box says when the pointer rests on it (walk finding V10b: the old tooltip was never shown on a
    /// disabled control). It names the sub-tabs <see cref="IsComparisonSupported"/> accepts.
    /// </summary>
    internal const string CompareUnavailableToolTip =
        "Compare works on the Top Queries, Top Procedures and Query Store sub-tabs of Queries. It is off on this tab.";

    /// <summary>
    /// Comparison overlays only the three grid sub-tabs of Queries (Top Queries / Top Procedures / Query Store). Every other inner
    /// tab and Queries sub-tab has no baseline overlay. Lite's Overview tab also draws a comparison, and the Viewer's does not.
    /// </summary>
    internal static bool IsComparisonSupported(int innerTabIndex, int queriesSubTabIndex) =>
        innerTabIndex == QueriesInnerTabIndex
        && queriesSubTabIndex is TopQueriesSubTabIndex or TopProceduresSubTabIndex or QueryStoreSubTabIndex;

    /// <summary>
    /// Where there is no comparison the Compare combo is reset to None and disabled (Lite's <c>UpdateCompareDropdownState</c>).
    /// Called on every inner-tab and Queries sub-tab change and once at init for the default (Overview) state.
    /// </summary>
    private void UpdateCompareDropdownState()
    {
        var supported = IsComparisonSupported(InnerTabs.SelectedIndex, QueriesSubTabControl.SelectedIndex);

        if (supported)
        {
            CompareToCombo.IsEnabled = true;
            CompareToCombo.Opacity = 1.0;
            CompareToCombo.ToolTip = "Compare the current window against a baseline period";
        }
        else
        {
            /* The program writes the combo here, not the user: no reload from it. The inner-tab or sub-tab switch that called
               this loads the tab already, and a second load for the reset would be a wasted read. */
            SetCompareSelectionWithoutReload(0); /* None: no comparison here */

            CompareToCombo.IsEnabled = false;
            CompareToCombo.Opacity = 0.5;
            CompareToCombo.ToolTip = CompareUnavailableToolTip;
        }
    }

    private bool _suppressCompareRefresh;

    /// <summary>
    /// The baseline window for a Compare selection: Yesterday is one day back, Last week and Same day last week are seven days
    /// back, None (index &lt;= 0) is no comparison. When the window is longer than the shift (a 7-day window compared with
    /// Yesterday) the baseline ends where the current window starts, because a straight shift overlaps all but one day and every
    /// row would read as unchanged. The comparison reads per-execution averages, so a shorter baseline still compares like with
    /// like. Static, as Lite's <c>ServerTab.ShiftComparisonRange</c> is, so a test can drive it without the WPF control.
    /// </summary>
    internal static (DateTime From, DateTime To)? ShiftComparisonRange(int selectedIndex, DateTime currentStart, DateTime currentEnd)
    {
        var shiftDays = selectedIndex switch
        {
            1 => 1,   // Yesterday
            2 => 7,   // Last week
            3 => 7,   // Same day last week
            _ => 0,
        };
        if (shiftDays == 0) return null;

        var to = currentEnd.AddDays(-shiftDays);
        return (currentStart.AddDays(-shiftDays), to < currentStart ? to : currentStart);
    }

    /// <summary>
    /// The baseline window for the current Compare selection (<see cref="ShiftComparisonRange"/> over the combo's
    /// index). Null when Compare is "None".
    /// </summary>
    private (DateTime From, DateTime To)? GetComparisonRange(DateTime currentStart, DateTime currentEnd)
        => CompareToCombo == null ? null : ShiftComparisonRange(CompareToCombo.SelectedIndex, currentStart, currentEnd);

    private readonly Dictionary<DataGrid, ComparisonPanel> _comparisonPanels = [];

    private ComparisonPanel PanelOf(DataGrid comparisonGrid)
    {
        if (!_comparisonPanels.TryGetValue(comparisonGrid, out var panel))
        {
            _comparisonPanels[comparisonGrid] = panel =
                ReferenceEquals(comparisonGrid, QueryStatsComparisonGrid)
                    ? new(QueryStatsGrid, comparisonGrid, QueryStatsComparisonBanner, QueryStatsComparisonEmptyText, QueryStatsEmptyMessage, QueryStatsComparisonStripNote)
                : ReferenceEquals(comparisonGrid, ProcStatsComparisonGrid)
                    ? new(ProcedureStatsGrid, comparisonGrid, ProcStatsComparisonBanner, ProcStatsComparisonEmptyText, ProcStatsEmptyMessage, ProcStatsComparisonStripNote)
                    : new(QueryStoreGrid, comparisonGrid, QueryStoreComparisonBanner, QueryStoreComparisonEmptyText, QueryStoreEmptyMessage, QueryStoreComparisonStripNote);
        }

        return panel;
    }

    private void ShowComparison<T>(DataGrid comparisonGrid, ComparisonRead<T> comparison)
    {
        _comparisonLoads[comparisonGrid] = new object();
        PanelOf(comparisonGrid).Show(new(CurrentComparisonChoice, comparison.CurrentStart, comparison.CurrentEnd), BaselineBannerText((comparison.BaselineFrom, comparison.BaselineTo)));
    }

    private void HideComparison(DataGrid normalGrid, DataGrid comparisonGrid)
    {
        _comparisonLoads[comparisonGrid] = new object();
        PanelOf(comparisonGrid).Hide();
        ComparisonBaselineNote.HideStripSentenceOverRows(StripMessageOf(comparisonGrid), normalGrid);
    }

    /// <summary>
    /// #13800: call it when a load of the grid starts, before its first read (<see cref="ComparisonPanel.Begin"/>). Null when nothing has to wait.
    /// After a failure of the load call <see cref="FailComparison"/> with the answer.
    /// </summary>
    private object? BeginComparison(DataGrid normalGrid, DataGrid comparisonGrid, DateTime startUtc, DateTime endUtc, ComparisonStart start = ComparisonStart.Load)
    {
        var panel = PanelOf(comparisonGrid);
        if (GetComparisonRange(startUtc, endUtc) is not { } baseline)
        {
            if (panel.IsShown)
            {
                HideComparison(normalGrid, comparisonGrid);
            }

            return null;
        }

        return panel.Begin(new ComparisonPeriod(CurrentComparisonChoice, startUtc, endUtc), BaselineBannerText(baseline), start)
            ? _comparisonLoads[comparisonGrid] = new object()
            : null;
    }

    /// <inheritdoc cref="BeginComparison(DataGrid, DataGrid, DateTime, DateTime, ComparisonStart)"/>
    private object? BeginComparison(DataGrid normalGrid, DataGrid comparisonGrid, SlicerRangeEventArgs pick) =>
        BeginComparison(normalGrid, comparisonGrid, pick.StartUtc, pick.EndUtc, pick.Carried ? ComparisonStart.CarriedPick : ComparisonStart.Pick);

    private ComparisonChoice CurrentComparisonChoice => ComparisonChoice.Of(CompareToCombo.SelectedIndex, RangePicker.Value, SelectedDatabaseFilter, _queryTagChoice);

    /// <summary>#13800: a new Compare entry, range or filter shows on its grid at once, also while an older load runs and the new one waits for its end.</summary>
    internal void BeginPickedComparison()
    {
        if (!IsComparisonSupported(InnerTabs.SelectedIndex, QueriesSubTabControl.SelectedIndex))
        {
            return;
        }

        var (startUtc, endUtc) = GetWindowUtc();
        var (normalGrid, comparisonGrid) = QueriesSubTabControl.SelectedIndex switch
        {
            TopQueriesSubTabIndex => (QueryStatsGrid, QueryStatsComparisonGrid),
            TopProceduresSubTabIndex => (ProcedureStatsGrid, ProcStatsComparisonGrid),
            _ => (QueryStoreGrid, QueryStoreComparisonGrid),
        };
        BeginComparison(normalGrid, comparisonGrid, startUtc, endUtc);
    }

    /// <summary>#13800: says that the range did not load where <paramref name="begun"/> still waits for it.</summary>
    private void FailComparison(DataGrid comparisonGrid, object? begun)
    {
        if (begun is not null && PanelOf(comparisonGrid).IsWaiting && ReferenceEquals(_comparisonLoads[comparisonGrid], begun))
        {
            PanelOf(comparisonGrid).Fail(GridNotLoadedText);
        }
    }

    /// <summary>#13800: runs a load of the tab's range with its comparison on "Loading..." from the start. A cancelled load leaves it to the next one.</summary>
    private async Task WithComparisonAsync(DataGrid normalGrid, DataGrid comparisonGrid, DateTime startUtc, DateTime endUtc, Func<Task> load)
    {
        var begun = BeginComparison(normalGrid, comparisonGrid, startUtc, endUtc);
        try
        {
            await load();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            FailComparison(comparisonGrid, begun);
            throw;
        }
    }

    /// <summary>#13800: false once another choice was made after <paramref name="comparison"/> started: the load for that choice draws.</summary>
    private bool IsPicked<T>(ComparisonRead<T>? comparison) =>
        comparison is null ? CompareToCombo.SelectedIndex <= 0 : comparison.Choice is not { } choice || choice == CurrentComparisonChoice;

    private static string BaselineBannerText((DateTime From, DateTime To) baseline) =>
        $"Comparing against baseline: {ViewerTimeHelper.FormatForDisplay(baseline.From, "yyyy-MM-dd HH:mm")} → {ViewerTimeHelper.FormatForDisplay(baseline.To, "yyyy-MM-dd HH:mm")}";

    /// <summary>#13342: the banner of a comparison over finished intervals. It starts with what the window leaves out.</summary>
    internal static string FinishedBannerText(QueryStoreFinishedIntervals.Window window, (DateTime From, DateTime To) baseline, Func<DateTime, string> format) =>
        (window.Describe(format) + " " + (window.HasInterval ? BaselineBannerText(baseline) : "")).Trim();

    /* #13021: the newest load of each comparison grid, so a note that lands late never words a newer load's rows. */
    private readonly Dictionary<DataGrid, object> _comparisonLoads = [];

    private TextBlock StripMessageOf(DataGrid comparisonGrid) =>
        ReferenceEquals(comparisonGrid, QueryStatsComparisonGrid) ? QueryStatsEmptyMessage
        : ReferenceEquals(comparisonGrid, ProcStatsComparisonGrid) ? ProcStatsEmptyMessage
        : QueryStoreEmptyMessage;

    private TextBlock ComparisonEmptyTextOf(DataGrid comparisonGrid) =>
        ReferenceEquals(comparisonGrid, QueryStatsComparisonGrid) ? QueryStatsComparisonEmptyText
        : ReferenceEquals(comparisonGrid, ProcStatsComparisonGrid) ? ProcStatsComparisonEmptyText
        : QueryStoreComparisonEmptyText;

    private void ShowComparisonEmptyText(DataGrid comparisonGrid, string? text, bool hasRows = false, bool rangeHasRows = false)
    {
        var (message, stripMessage, stripNote) =
            ReferenceEquals(comparisonGrid, QueryStatsComparisonGrid) ? (QueryStatsComparisonEmptyText, QueryStatsEmptyMessage, QueryStatsComparisonStripNote)
            : ReferenceEquals(comparisonGrid, ProcStatsComparisonGrid) ? (ProcStatsComparisonEmptyText, ProcStatsEmptyMessage, ProcStatsComparisonStripNote)
            : (QueryStoreComparisonEmptyText, QueryStoreEmptyMessage, QueryStoreComparisonStripNote);
        ComparisonBaselineNote.ShowEmpty(message, stripMessage, stripNote, text, hasRows, rangeHasRows);
    }

    /// <summary>
    /// #13021: a comparison with no row in either period says how much of the current window was watched, or that neither period has a
    /// row. The note the strip above read for the same window is used again. Call it right after the rows are bound.
    /// </summary>
    private async Task WordEmptyComparisonAsync<T>(
        ComparisonRead<T> comparison, DataGrid comparisonGrid, List<T> items, string collectorName, bool readRaw, string own = ComparisonBaselineNote.NoRowsInEither)
        where T : ComparisonItemBase
    {
        if (items.Count > 0)
        {
            ShowComparisonEmptyText(comparisonGrid, null, hasRows: true, ComparisonBaselineNote.RangeHasRows(items));
            return;
        }

        var load = _comparisonLoads[comparisonGrid];
        ShowComparisonEmptyText(comparisonGrid, " ");
        var note = _stripRangeNote is { } read && read.Collector == collectorName && read.StartUtc == comparison.CurrentStart && read.EndUtc == comparison.CurrentEnd
            ? read.Sentence
            : await ReadRangeNoteAsync(collectorName, comparison.CurrentStart, comparison.CurrentEnd, readRaw, timer: null);
        if (ReferenceEquals(_comparisonLoads[comparisonGrid], load))
        {
            ShowComparisonEmptyText(comparisonGrid, note ?? own);
        }
    }

    /// <summary>
    /// #13201: once the read of where the baseline's data starts is done, a baseline held only in part gets its note on the banner and its
    /// held length on the rows (<see cref="ComparisonBaselineNote.StampHeldPart"/>). Call it after the rows are bound: until then, and when
    /// that read fails, the grid and the banner stay as they are. A baseline with no rows says why, and its rows are NEW only when
    /// it was watched and is held in full (<see cref="ComparisonBaselineNote.NoteEmpty"/>, #13253). The load does not wait for it (#13344), so it
    /// never throws, and it writes nothing once another load or pick has the grid. The current range and a baseline with rows are judged too, and
    /// named when they were not watched as a whole (<see cref="ComparisonBaselineNote.NoteCurrent"/>, #13522, #13988).
    /// </summary>
    private async Task NoteBaselineAsync<T>(
        ComparisonRead<T> comparison, List<T> items, DataGrid comparisonGrid, TextBlock banner, string collectorName, StripGridReads.Ticket mine)
        where T : ComparisonItemBase
    {
        try
        {
            await AddBaselineNoteAsync(comparison, items, comparisonGrid, banner, collectorName, mine);
        }
        catch (OperationCanceledException)
        {
            /* The user left the sub-tab while the load still ran, and the next load of it reads the note again. */
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("Viewer", $"{collectorName} comparison baseline note failed: {ex.Message}");
        }
    }

    /// <summary>The newest baseline note, done once it is on the banner or dropped. Read by tests only.</summary>
    internal Task BaselineNoteLanded { get; private set; } = Task.CompletedTask;

    private async Task AddBaselineNoteAsync<T>(
        ComparisonRead<T> comparison, List<T> items, DataGrid comparisonGrid, TextBlock banner, string collectorName, StripGridReads.Ticket mine)
        where T : ComparisonItemBase
    {
        if (!mine.IsNewest)
        {
            return;
        }

        /* Judged by this object and not by the ticket: when a newer load fails before it takes the grid, this comparison stays and keeps its note. */
        var load = _comparisonLoads[comparisonGrid];
        var started = comparison.BaselineDataStart?.Invoke();
        var baseline = comparison.BaselineRange;
        var emptyBaseline = ComparisonBaselineNote.HasNoBaselineData(items)
            ? QueriesReadsOverride?.EmptyBaseline?.Invoke(baseline.From, baseline.To)
                ?? _dataService.JudgeEmptyBaselineAsync(
                    _server.ServerId, collectorName, baseline.From, baseline.To, started, ViewerReadScope.Current)
            : null;
        if (items.Count > 0)
        {
            var stores = collectorName == "query_store" ? ReadComparedQueryStoresAsync(comparison, items, started) : null;
            var judgedBaseline = JudgeBaselineAsync(comparison, items, collectorName, started);
            try
            {
                var range = comparison.CurrentRange;
                var current = await (QueriesReadsOverride?.ComparedRange?.Invoke(range.From, range.To)
                    ?? _dataService.JudgeComparedRangeAsync(_server.ServerId, collectorName, range.From, range.To,
                        comparison.CurrentReadsRaw(), ComparisonBaselineNote.RangeHasRows(items), ViewerReadScope.Current));
                var stopped = stores is null ? null : await stores;
                var before = await judgedBaseline;
                if (!ReferenceEquals(_comparisonLoads[comparisonGrid], load))
                {
                    _ = emptyBaseline is null ? null : ViewerDataService.ObserveAsync(emptyBaseline);
                    return;
                }

                banner.Text += ComparisonBaselineNote.NoteCurrent(items, current, collectorName, range, stopped, BannerTime, before);
                comparisonGrid.Items.Refresh();
            }
            catch
            {
                _ = stores is null ? null : ViewerDataService.ObserveAsync(stores);
                _ = ViewerDataService.ObserveAsync(judgedBaseline);
                _ = emptyBaseline is null ? null : ViewerDataService.ObserveAsync(emptyBaseline);
                throw;
            }
        }

        if (emptyBaseline is not null)
        {
            var (verdict, start) = await emptyBaseline;
            if (!ReferenceEquals(_comparisonLoads[comparisonGrid], load))
            {
                return;
            }

            if (collectorName == "query_store")
            {
                start = StoredStartAsShown(start, _queryStoreShownStart, baseline.To);
            }

            banner.Text += ComparisonBaselineNote.NoteEmpty(items, verdict, baseline, start, RawWindowFloor.IsTruncated, BannerTime);
            comparisonGrid.Items.Refresh();
            return;
        }

        if (started is not { } read)
        {
            return;
        }

        var dataStart = await DataStartOrNullAsync(read, "Compare baseline");
        if (!ReferenceEquals(_comparisonLoads[comparisonGrid], load))
        {
            return;
        }

        if (ComparisonBaselineNote.StampHeldPart(items, comparison.CurrentRange, baseline,
                dataStart, RawWindowFloor.IsTruncated, BannerTime, wholeIntervals: comparison.Finished is not null) is { } note)
        {
            banner.Text += note;
            comparisonGrid.Items.Refresh();
        }
    }

    /// <summary>#13855: the oldest row's time and the start the grid's banner names are one start when they lie within
    /// <see cref="DurationTrendRouting.TruncationSlack"/> of each other, so the page names the banner's.</summary>
    internal static DateTime? StoredStartAsShown(DateTime? stored, DateTime? shown, DateTime baselineEnd) =>
        shown >= baselineEnd && shown < stored && stored - shown <= DurationTrendRouting.TruncationSlack ? shown : stored;

    /// <summary>#13988: how much of the held part of a baseline with rows was watched, and that part. Null, and nothing is asked, when no row has a
    /// baseline. Its source holds the rows, so only the runs are judged.</summary>
    private async Task<(WatchVerdict Verdict, (DateTime From, DateTime To) Range)?> JudgeBaselineAsync<T>(
        ComparisonRead<T> comparison, List<T> items, string collectorName, Task<DateTime?>? dataStart)
        where T : ComparisonItemBase
    {
        if (ComparisonBaselineNote.HasNoBaselineData(items))
        {
            return null;
        }

        var scope = ViewerReadScope.Current;
        var baseline = comparison.BaselineRange;
        var held = ComparedQueryStores.HeldBaseline(baseline, dataStart is null ? null : await DataStartOrNullAsync(dataStart, "Compare baseline"));
        var verdict = await (QueriesReadsOverride?.ComparedRange?.Invoke(held.From, held.To)
            ?? _dataService.JudgeComparedRangeAsync(_server.ServerId, collectorName, held.From, held.To, readRaw: false, overRows: true, scope));
        return (verdict, (ComparisonWatch.JudgedFrom(verdict, held.From, held != baseline), held.To));
    }

    /// <summary>#13665: the Query Stores that stopped in either period, for the databases the grid shows. The baseline is asked from its first stored
    /// row on, whose read is already under way.</summary>
    private async Task<ComparedQueryStores> ReadComparedQueryStoresAsync<T>(ComparisonRead<T> comparison, List<T> items, Task<DateTime?>? dataStart)
        where T : ComparisonItemBase
    {
        var databases = items.Select(i => i.DatabaseName).Distinct(StringComparer.Ordinal).ToList();
        var scope = ViewerReadScope.Current;
        Task<IReadOnlyList<QueryStoreStop>?> ReadAsync((DateTime From, DateTime To) period) =>
            QueriesReadsOverride?.QueryStoreStops?.Invoke(period.From, period.To)
                ?? _dataService.ReadQueryStoreStopsAsync(_server.ServerId, period.From, period.To, databases, scope);
        async Task<IReadOnlyList<QueryStoreStop>?> ReadBaselineAsync() =>
            await ReadAsync(ComparedQueryStores.HeldBaseline(comparison.BaselineRange, dataStart is null ? null : await DataStartOrNullAsync(dataStart, "Compare baseline")));

        var current = ReadAsync(comparison.CurrentRange);
        var baseline = ReadBaselineAsync();
        await Task.WhenAll(current, baseline);
        return new ComparedQueryStores(await current, await baseline);
    }

    /// <summary>
    /// #11995: stamps the lengths of the window and of the baseline that was really read (<see cref="ShiftComparisonRange"/>'s
    /// answer, not the nominal pick) on every row, so Exec Delta compares executions per hour when they differ. <paramref name="rangesRead"/>
    /// answers the ranges the rows come from, once the read is done, when they can differ from these (#13522).
    /// </summary>
    internal static async Task<List<T>> WithWindowLengths<T>(DateTime currentStart, DateTime currentEnd, (DateTime From, DateTime To) baseline, Task<List<T>> read,
        Func<((DateTime From, DateTime To) Current, (DateTime From, DateTime To) Baseline)?>? rangesRead = null)
        where T : ComparisonItemBase
    {
        var items = await read;
        var ranges = rangesRead?.Invoke() ?? ((currentStart, currentEnd), baseline);
        ComparisonItemBase.StampWindows(items, ranges.Current.From, ranges.Current.To, ranges.Baseline.From, ranges.Baseline.To);
        return items;
    }

    /// <summary>
    /// #11493: a comparison read already under way, with the baseline it was started for. The Compare choice and the window are read
    /// once, when the read starts, so the rows and the banner that follow name the same baseline even if the combo moves meanwhile.
    /// </summary>
    internal sealed record ComparisonRead<T>(DateTime CurrentStart, DateTime CurrentEnd, DateTime BaselineFrom, DateTime BaselineTo, Task<List<T>> Read)
    {
        /// <summary>#13010: where raw starts, once <see cref="Read"/> is done, when raw answered windows it holds only part of.</summary>
        public Func<DateTime?>? RawStart { get; init; }

        /// <summary>#13800: the choice the read was started for. Null when it is not known.</summary>
        public ComparisonChoice? Choice { get; init; }

        /// <summary>This read, for a <paramref name="choice"/> taken before the first await of its load or pick, so a newer choice ends it.</summary>
        public ComparisonRead<T> For(ComparisonChoice choice) => this with { Choice = choice };

        /// <summary>#13201: the read of where the baseline's source starts, once <see cref="Read"/> is done. Null when none was started.</summary>
        public Func<Task<DateTime?>?>? BaselineDataStart { get; init; }

        /// <summary>#13522: whether raw rows alone answered the current window, once <see cref="Read"/> is done.</summary>
        public Func<bool> CurrentReadsRaw { get; init; } = () => true;

        /// <summary>#13522: the ranges the rows come from, once <see cref="Read"/> is done. Null when they are the picked ones.</summary>
        public Func<((DateTime From, DateTime To) Current, (DateTime From, DateTime To) Baseline)?>? RangesRead { get; init; }

        /// <summary>The current range the rows come from: whole hours for a range past raw history.</summary>
        public (DateTime From, DateTime To) CurrentRange => RangesRead?.Invoke()?.Current ?? (CurrentStart, CurrentEnd);

        /// <inheritdoc cref="CurrentRange"/>
        public (DateTime From, DateTime To) BaselineRange => RangesRead?.Invoke()?.Baseline ?? (BaselineFrom, BaselineTo);

        /// <summary>#13342: the windows of finished intervals <see cref="Read"/> covered, once it is done. Null for a read that covers the picked windows.</summary>
        public Func<(QueryStoreFinishedIntervals.Window Window, (DateTime From, DateTime To) Baseline)?>? Finished { get; init; }

        /// <summary>Awaits the read for its fault only, so a read nobody will apply (the grid beside it threw) is not left unobserved.</summary>
        public Task Observe() => ViewerDataService.ObserveAsync(Read);
    }

    /// <summary>
    /// #11493: starts the Top Queries comparison read, or returns null when Compare is None (no read starts). A load starts it beside the
    /// grid and slicer reads, since nothing in it uses their answers, and applies it with <see cref="ApplyQueryStatsComparisonAsync"/>.
    /// </summary>
    private ComparisonRead<QueryStatsComparisonItem>? StartQueryStatsComparison(DateTime currentStart, DateTime currentEnd, QueryTagFilter? tags, ViewerLoadTimer? timer = null)
    {
        if (GetComparisonRange(currentStart, currentEnd) is not { } baseline)
        {
            return null;
        }

        var databases = SelectedDatabaseFilter;
        Task<DateTime?>? dataStart = null;
        var fromRollup = false;
        ((DateTime From, DateTime To) Current, (DateTime From, DateTime To) Baseline)? ranges = null;
        return new ComparisonRead<QueryStatsComparisonItem>(currentStart, currentEnd, baseline.From, baseline.To, WithWindowLengths(currentStart, currentEnd, baseline, Timed(timer, "comparison read",
            QueriesReadsOverride?.QueryStatsComparison?.Invoke(currentStart, currentEnd, baseline.From, baseline.To)
            ?? _dataService.GetQueryStatsComparisonAsync(_server.ServerId, currentStart, currentEnd, baseline.From, baseline.To, databaseNames: databases,
                sourceNote: note => timer?.NotePhase("comparison read", note), baselineDataStart: read => dataStart = read, currentReadsRollup: hourly => fromRollup = hourly, tags: tags,
                rangesRead: (current, before) => ranges = (current, before))), () => ranges))
        {
            BaselineDataStart = () => dataStart,
            CurrentReadsRaw = () => !fromRollup,
            RangesRead = () => ranges,
        };
    }

    private async Task ApplyQueryStatsComparisonAsync(ComparisonRead<QueryStatsComparisonItem>? comparison, StripGridReads.Ticket mine)
    {
        if (!mine.IsNewest || !IsPicked(comparison))
        {
            _ = comparison?.Observe();
            return;
        }

        if (comparison == null)
        {
            HideComparison(QueryStatsGrid, QueryStatsComparisonGrid);
            return;
        }

        ShowComparison(QueryStatsComparisonGrid, comparison);

        var items = await AwaitComparisonAsync(comparison, QueryStatsGrid, QueryStatsComparisonGrid, mine);
        if (items is null || !mine.IsNewest || !IsPicked(comparison))
        {
            return;
        }

        PanelOf(QueryStatsComparisonGrid).UpdateData(
            items.OrderBy(x => x.SortGroup).ThenByDescending(x => x.SortableDurationDelta).ToList(),
            ComparisonBaselineNote.Bind(BaselineBannerText(comparison.BaselineRange), items));
        await WordEmptyComparisonAsync(comparison, QueryStatsComparisonGrid, items, "query_stats", readRaw: !_queryStatsSlicerReadsRollup);
        BaselineNoteLanded = NoteBaselineAsync(comparison, items, QueryStatsComparisonGrid, QueryStatsComparisonBanner, "query_stats", mine);
    }

    /// <summary>
    /// #11952: awaits a comparison read. A read that ran past its time limit leaves comparison mode, so the grid beside it shows the
    /// rows it was read with, the status line says the comparison timed out and how to ask again, and the result is null. Any other
    /// failure leaves comparison mode too and propagates to the loader's own "did not load" line. When <paramref name="mine"/> says a
    /// newer read has the grids, a failure leaves them alone (#13010).
    /// </summary>
    private async Task<List<T>?> AwaitComparisonAsync<T>(ComparisonRead<T> comparison, DataGrid normalGrid, DataGrid comparisonGrid, StripGridReads.Ticket mine)
    {
        try
        {
            return await comparison.Read;
        }
        catch (Exception ex) when (ViewerRefreshFailure.IsReadTimeout(ex))
        {
            var seconds = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            _ = ViewerRefreshFailure.Report($"{_server.DisplayName}: Queries", "comparison read", seconds * 1000L, ex, hasRange: true);
            if (!mine.IsNewest || !IsPicked(comparison))
            {
                return null;
            }

            HideComparison(normalGrid, comparisonGrid);
            _partialFailureText = "The comparison timed out, pick it again to retry.";
            StatusChanged?.Invoke(RefreshedStatus(_server.DisplayName, _partialFailureText, ViewerTimeHelper.RefreshedStamp()));
            return null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException && mine.IsNewest && IsPicked(comparison))
        {
            HideComparison(normalGrid, comparisonGrid);
            throw;
        }
    }

    /// <summary>#11493: <see cref="StartQueryStatsComparison"/> for the Top Procedures grid.</summary>
    private ComparisonRead<ProcedureStatsComparisonItem>? StartProcStatsComparison(DateTime currentStart, DateTime currentEnd, QueryTagFilter? tags, ViewerLoadTimer? timer = null)
    {
        if (GetComparisonRange(currentStart, currentEnd) is not { } baseline)
        {
            return null;
        }

        var databases = SelectedDatabaseFilter;
        Task<DateTime?>? dataStart = null;
        var fromRollup = false;
        ((DateTime From, DateTime To) Current, (DateTime From, DateTime To) Baseline)? ranges = null;
        return new ComparisonRead<ProcedureStatsComparisonItem>(currentStart, currentEnd, baseline.From, baseline.To, WithWindowLengths(currentStart, currentEnd, baseline, Timed(timer, "comparison read",
            QueriesReadsOverride?.ProcStatsComparison?.Invoke(currentStart, currentEnd, baseline.From, baseline.To)
            ?? _dataService.GetProcedureStatsComparisonAsync(_server.ServerId, currentStart, currentEnd, baseline.From, baseline.To, databaseNames: databases,
                sourceNote: note => timer?.NotePhase("comparison read", note), baselineDataStart: read => dataStart = read, currentReadsRollup: hourly => fromRollup = hourly, tags: tags,
                rangesRead: (current, before) => ranges = (current, before))), () => ranges))
        {
            BaselineDataStart = () => dataStart,
            CurrentReadsRaw = () => !fromRollup,
            RangesRead = () => ranges,
        };
    }

    private async Task ApplyProcStatsComparisonAsync(ComparisonRead<ProcedureStatsComparisonItem>? comparison, StripGridReads.Ticket mine)
    {
        if (!mine.IsNewest || !IsPicked(comparison))
        {
            _ = comparison?.Observe();
            return;
        }

        if (comparison == null)
        {
            HideComparison(ProcedureStatsGrid, ProcStatsComparisonGrid);
            return;
        }

        ShowComparison(ProcStatsComparisonGrid, comparison);

        var items = await AwaitComparisonAsync(comparison, ProcedureStatsGrid, ProcStatsComparisonGrid, mine);
        if (items is null || !mine.IsNewest || !IsPicked(comparison))
        {
            return;
        }

        PanelOf(ProcStatsComparisonGrid).UpdateData(
            items.OrderBy(x => x.SortGroup).ThenByDescending(x => x.SortableDurationDelta).ToList(),
            ComparisonBaselineNote.Bind(BaselineBannerText(comparison.BaselineRange), items));
        await WordEmptyComparisonAsync(comparison, ProcStatsComparisonGrid, items, "procedure_stats", readRaw: !_procStatsSlicerReadsRollup);
        BaselineNoteLanded = NoteBaselineAsync(comparison, items, ProcStatsComparisonGrid, ProcStatsComparisonBanner, "procedure_stats", mine);
    }

    /// <summary>#11493: <see cref="StartQueryStatsComparison"/> for the Query Store grid.</summary>
    private ComparisonRead<QueryStatsComparisonItem>? StartQueryStoreComparison(DateTime currentStart, DateTime currentEnd, QueryTagFilter? tags, ViewerLoadTimer? timer = null)
    {
        if (GetComparisonRange(currentStart, currentEnd) is not { } baseline)
        {
            return null;
        }

        var databases = SelectedDatabaseFilter;
        var pick = CompareToCombo.SelectedIndex;
        DateTime? rawStart = null;
        Task<DateTime?>? dataStart = null;
        QueryStoreFinishedIntervals.Window? finished = null;

        /* #13342: both windows hold finished intervals only, so the border is read before the rows. */
        Task<List<QueryStatsComparisonItem>> ReadFinishedAsync() => ReadFinishedComparisonAsync(
            timer,
            () => _dataService.ResolveFinishedQueryStoreWindowAsync(_server.ServerId, currentStart, currentEnd, (currentStart - baseline.From).Days, databases),
            window => finished = window,
            window => _dataService.GetFinishedQueryStoreComparisonAsync(
                _server.ServerId, window, (start, end) => ShiftComparisonRange(pick, start, end)!.Value, databases, at => rawStart = at, default, read => dataStart = read, tags));

        return new ComparisonRead<QueryStatsComparisonItem>(currentStart, currentEnd, baseline.From, baseline.To,
            QueriesReadsOverride?.QueryStoreComparison is { } overridden
                ? Timed(timer, "comparison read", WithWindowLengths(currentStart, currentEnd, baseline, overridden(currentStart, currentEnd, baseline.From, baseline.To)))
                : ReadFinishedAsync())
        {
            RawStart = () => rawStart,
            BaselineDataStart = () => dataStart,
            Finished = () => finished is { } window ? (window, ShiftComparisonRange(pick, window.Start, window.End)!.Value) : null,
        };
    }

    /// <summary>#13853: finds the window of finished intervals, then reads its rows. The slow-load line times each under its own name.</summary>
    internal static async Task<List<QueryStatsComparisonItem>> ReadFinishedComparisonAsync(
        ViewerLoadTimer? timer, Func<Task<QueryStoreFinishedIntervals.Window>> resolve, Action<QueryStoreFinishedIntervals.Window> resolved,
        Func<QueryStoreFinishedIntervals.Window, Task<List<QueryStatsComparisonItem>>> read)
    {
        var window = await Timed(timer, "comparison window read", resolve());
        resolved(window);
        return window.HasInterval ? await Timed(timer, "comparison read", read(window)) : [];
    }

    private async Task ApplyQueryStoreComparisonAsync(ComparisonRead<QueryStatsComparisonItem>? comparison, StripGridReads.Ticket mine)
    {
        if (!mine.IsNewest || !IsPicked(comparison))
        {
            _ = comparison?.Observe();
            return;
        }

        if (comparison == null)
        {
            HideComparison(QueryStoreGrid, QueryStoreComparisonGrid);
            return;
        }

        ShowComparison(QueryStoreComparisonGrid, comparison);

        var items = await AwaitComparisonAsync(comparison, QueryStoreGrid, QueryStoreComparisonGrid, mine);
        if (items is null || !mine.IsNewest || !IsPicked(comparison))
        {
            return;
        }

        /* An empty grid says how much of the picked range was watched: the compared window ends where the watching did. */
        var picked = comparison;
        var readRaw = _queryStoreSlicerPlan is null;
        var bannerText = BaselineBannerText((comparison.BaselineFrom, comparison.BaselineTo));
        if (comparison.Finished?.Invoke() is { } cut)
        {
            bannerText = FinishedBannerText(cut.Window, cut.Baseline, BannerTime);
            if (!cut.Window.HasInterval)
            {
                PanelOf(QueryStoreComparisonGrid).UpdateData(Array.Empty<QueryStatsComparisonItem>(), bannerText);
                await WordEmptyComparisonAsync(picked, QueryStoreComparisonGrid, [], "query_store", readRaw, cut.Window.NoIntervalText);
                return;
            }

            comparison = comparison with { CurrentStart = cut.Window.Start, CurrentEnd = cut.Window.End, BaselineFrom = cut.Baseline.From, BaselineTo = cut.Baseline.To, CurrentReadsRaw = () => readRaw };
        }

        bannerText = ComparisonBaselineNote.Bind(bannerText, items, readsQueryStore: true);
        /* #13201: a raw start inside the baseline is named by the note NoteBaselineAsync adds, so the banner never names two starts. */
        if (comparison.RawStart?.Invoke() is { } since
            && ComparisonBaselineNote.HeldFrom(true, (comparison.BaselineFrom, comparison.BaselineTo), since, RawWindowFloor.IsTruncated) is null)
        {
            bannerText += $" · Showing since {BannerTime(since)}";
        }

        PanelOf(QueryStoreComparisonGrid).UpdateData(items.OrderBy(x => x.SortGroup).ThenByDescending(x => x.SortableDurationDelta).ToList(), bannerText);
        await WordEmptyComparisonAsync(picked, QueryStoreComparisonGrid, items, "query_store", readRaw);
        BaselineNoteLanded = NoteBaselineAsync(comparison, items, QueryStoreComparisonGrid, QueryStoreComparisonBanner, "query_store", mine);
    }

    /// <summary>
    /// #11493: writes the Compare combo as the program, not the user: no reload follows. The same step <see cref="UpdateCompareDropdownState"/>
    /// takes for the reset to None, and what a test uses to pick a baseline without starting a load of the tab.
    /// </summary>
    internal void SetCompareSelectionWithoutReload(int selectedIndex)
    {
        var wasSuppressed = _suppressCompareRefresh;
        _suppressCompareRefresh = true;
        try
        {
            CompareToCombo.SelectedIndex = selectedIndex;
        }
        finally
        {
            _suppressCompareRefresh = wasSuppressed;
        }
    }
}
