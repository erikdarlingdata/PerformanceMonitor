/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.Globalization;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Media;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// A navigable month heatmap of composite daily health bands, shared by Lite and the Viewer. The host supplies
    /// <see cref="Days"/> and the displayed month and handles <see cref="MonthChanged"/>. Clicking a day opens the day-detail
    /// panel, whose drill buttons raise <see cref="DayDrillRequested"/>.
    /// </summary>
    public partial class PerformanceCalendar : UserControl
    {
        private const int DaysPerWeek = 7;

        public PerformanceCalendar()
        {
            InitializeComponent();
            BuildWeekdayHeaders();
            RebuildCells();
        }

        /// <summary>#12805: true while the month shows as a table. It lasts as long as the control, across months.</summary>
        private bool _asTable;

        /// <summary>The month changed and the host has not yet handed over its days, so an empty table is not yet "nothing".</summary>
        private bool _awaitingDays;

        private const string NoCollectedDaysText = "No collected days in this month.";

        /// <summary>The host's CSV list separator, for the table's export.</summary>
        public string CsvSeparator { get; set; } = ",";

        /// <summary>The banded days to render (one per collected day in the displayed month).</summary>
        public static readonly DependencyProperty DaysProperty = DependencyProperty.Register(
            nameof(Days), typeof(IEnumerable<PerformanceCalendarDay>), typeof(PerformanceCalendar),
            new PropertyMetadata(null, OnVisualInputChanged));
        public IEnumerable<PerformanceCalendarDay>? Days
        {
            get => (IEnumerable<PerformanceCalendarDay>?)GetValue(DaysProperty);
            set => SetValue(DaysProperty, value);
        }

        /// <summary>
        /// #8647: true from the moment the host picks the calendar's tab until its first month read returns. The cells dim and
        /// <c>Loading...</c> sits over them. The host sets it back to false when the read returns, with rows or without.
        /// </summary>
        public static readonly DependencyProperty IsLoadingProperty = DependencyProperty.Register(
            nameof(IsLoading), typeof(bool), typeof(PerformanceCalendar),
            new PropertyMetadata(false, OnIsLoadingChanged));
        public bool IsLoading
        {
            get => (bool)GetValue(IsLoadingProperty);
            set => SetValue(IsLoadingProperty, value);
        }

        private static void OnIsLoadingChanged(DependencyObject d, DependencyPropertyChangedEventArgs e)
        {
            var calendar = (PerformanceCalendar)d;
            var loading = (bool)e.NewValue;
            calendar.DayCells.Opacity = loading ? 0.3 : 1.0;
            calendar.DayTable.Opacity = calendar.DayCells.Opacity;
            calendar.ShowOverlayText();
            calendar.RebuildTable();
        }

        private const string LoadingText = "Loading...";
        private string? _notLoadedText;

        /// <summary>#13846: takes every day out and says <paramref name="text"/> in their place. Null, or the next <see cref="Days"/>, takes the text away.</summary>
        public void ShowNotLoaded(string? text)
        {
            if (text is null && _notLoadedText is null)
            {
                return;
            }

            if (text is not null)
            {
                IsLoading = false;
                Days = null;
            }

            _notLoadedText = text;
            ShowOverlayText();
            RebuildCells();
        }

        /// <summary>The text over the cells: the loading text, or why the month has no days.</summary>
        private void ShowOverlayText()
        {
            EmptyState.SetMessage(CalendarLoadingText, IsLoading ? LoadingText : _notLoadedText ?? LoadingText);
            CalendarLoadingText.IsHitTestVisible = CalendarLoadingText.ToolTip is not null; // a tooltip needs the mouse
            CalendarLoadingText.Visibility = IsLoading || (_notLoadedText is not null && !_asTable) ? Visibility.Visible : Visibility.Collapsed;
        }

        /// <summary>The month to display (any day within it; normalized to the first). Defaults to the current
        /// UTC month — the calendar operates in UTC day-space to match the collected data (naive-UTC collection times).</summary>
        public static readonly DependencyProperty DisplayMonthProperty = DependencyProperty.Register(
            nameof(DisplayMonth), typeof(DateTime), typeof(PerformanceCalendar),
            new PropertyMetadata(FirstOfMonth(DateTime.UtcNow), OnVisualInputChanged));
        public DateTime DisplayMonth
        {
            get => (DateTime)GetValue(DisplayMonthProperty);
            set => SetValue(DisplayMonthProperty, value);
        }

        /// <summary>The currently selected/drilled day, framed with an accent ring. Null when none.</summary>
        public static readonly DependencyProperty SelectedDateProperty = DependencyProperty.Register(
            nameof(SelectedDate), typeof(DateTime?), typeof(PerformanceCalendar),
            new PropertyMetadata(null, OnSelectedDateChanged));
        public DateTime? SelectedDate
        {
            get => (DateTime?)GetValue(SelectedDateProperty);
            set => SetValue(SelectedDateProperty, value);
        }

        /// <summary>Raised when the user navigates to a different month (prev / next / Today), carrying the new month's first day.</summary>
        public event EventHandler<PerformanceCalendarMonthEventArgs>? MonthChanged;

        /// <summary>Raised when the user clicks a drill button in the day-detail panel (View Deadlocks /
        /// Blocking / Top Queries), carrying the day + which grid to jump to. The host scopes its
        /// toolbar to that day's window and switches to the target tab.</summary>
        public event EventHandler<PerformanceCalendarDrillEventArgs>? DayDrillRequested;

        /// <summary>The weekday column headers in the current culture's week order.</summary>
        public ObservableCollection<string> WeekdayHeaders { get; } = new();

        /// <summary>The rendered day cells: the weeks the month spans (four to six), seven cells each.</summary>
        public ObservableCollection<PerformanceCalendarCell> Cells { get; } = new();

        /// <summary>The supplied days indexed by date, for O(1) day-detail-panel lookup on click. Rebuilt
        /// alongside the cells whenever <see cref="Days"/> changes.</summary>
        private Dictionary<DateTime, PerformanceCalendarDay> _daysByDate = new();

        /// <summary>The date the day-detail panel is currently showing (drives the drill buttons). Null when hidden.</summary>
        private DateTime? _detailDate;

        /// <summary>The in-month day the left button went down on, held until the button comes up. A click selects
        /// a day only when it goes down and comes up on that day. Null between clicks, and for the second press of a
        /// double-click, whose release therefore selects nothing.</summary>
        private DateTime? _pressedDate;

        private static DateTime FirstOfMonth(DateTime value) => new(value.Year, value.Month, 1);

        private static void OnVisualInputChanged(DependencyObject d, DependencyPropertyChangedEventArgs e)
        {
            var calendar = (PerformanceCalendar)d;
            if (e.Property == DaysProperty)
            {
                calendar._awaitingDays = false;
                calendar._notLoadedText = null;
                calendar.ShowOverlayText();
            }

            var wasOpen = calendar.DayDetailPanel?.Visibility == Visibility.Visible;
            calendar.RebuildCells();

            // A month change that returns to the selected day opens its panel again, so it is brought into view.
            // A refreshed Days list finds the panel open and leaves the scroll position alone.
            if (!wasOpen)
            {
                calendar.ScrollDayDetailIntoView();
            }
        }

        private static void OnSelectedDateChanged(DependencyObject d, DependencyPropertyChangedEventArgs e)
        {
            var calendar = (PerformanceCalendar)d;
            calendar.RebuildCells();
            calendar.ScrollDayDetailIntoView();
        }

        /// <summary>
        /// Scrolls the calendar so the selected day's detail panel is in view (#8532): the whole panel when the view can hold
        /// it, else from its top edge. It runs on a day click, a selected-day change, a month change that reopens the panel
        /// and a shorter view. It does not run on a refreshed <see cref="Days"/>, so a refresh keeps the user's scroll
        /// position. It does nothing while the panel is closed.
        /// </summary>
        private void ScrollDayDetailIntoView()
        {
            if (CalendarScroll == null || DayDetailPanel == null || DayDetailPanel.Visibility != Visibility.Visible)
            {
                return;
            }

            // The panel's place is known only once the rows above it are laid out.
            UpdateLayout();
            if (!DayDetailPanel.IsDescendantOf(CalendarScroll))
            {
                return;
            }

            // The presenter holds the view's height and offset as the last arrange left them. The scroll viewer
            // copies them only once layout has finished, which is too late for a caller inside a layout pass.
            var presenter = CalendarScroll.Template?.FindName("PART_ScrollContentPresenter", CalendarScroll) as ScrollContentPresenter;
            var measured = presenter is { ViewportHeight: > 0 };
            var viewHeight = measured ? presenter!.ViewportHeight : CalendarScroll.ViewportHeight;
            var offset = measured ? presenter!.VerticalOffset : CalendarScroll.VerticalOffset;
            if (viewHeight <= 0)
            {
                return;
            }

            var view = presenter ?? (Visual)CalendarScroll;
            var panel = DayDetailPanel.TransformToAncestor(view).TransformBounds(new Rect(DayDetailPanel.RenderSize));
            double shift;
            if (panel.Height > viewHeight || panel.Top < 0)
            {
                shift = panel.Top;
            }
            else if (panel.Bottom > viewHeight)
            {
                shift = panel.Bottom - viewHeight;
            }
            else
            {
                return;
            }

            CalendarScroll.ScrollToVerticalOffset(offset + shift);
            UpdateLayout();
        }

        private void BuildWeekdayHeaders()
        {
            WeekdayHeaders.Clear();
            var culture = CultureInfo.CurrentCulture;
            var firstDay = (int)culture.DateTimeFormat.FirstDayOfWeek;
            var names = culture.DateTimeFormat.AbbreviatedDayNames; // index 0 = Sunday
            for (var i = 0; i < DaysPerWeek; i++)
            {
                WeekdayHeaders.Add(names[(firstDay + i) % DaysPerWeek]);
            }
        }

        private void RebuildCells()
        {
            // MonthLabel/Cells may be referenced before the template is applied during construction.
            var month = FirstOfMonth(DisplayMonth);
            if (MonthLabel != null)
            {
                MonthLabel.Text = month.ToString("MMMM yyyy", CultureInfo.CurrentCulture);
            }

            // Index the supplied days by date for O(1) lookup (cells + day-detail panel).
            var byDate = new Dictionary<DateTime, PerformanceCalendarDay>();
            if (Days != null)
            {
                foreach (var day in Days)
                {
                    byDate[day.Date.Date] = day;
                }
            }
            _daysByDate = byDate;

            var today = DateTime.UtcNow.Date; // calendar days are UTC-bucketed; highlight the UTC "today"
            var selected = SelectedDate?.Date;

            // The grid starts on the first day-of-week on or before the 1st of the month.
            var firstDayOfWeek = (int)CultureInfo.CurrentCulture.DateTimeFormat.FirstDayOfWeek;
            var offset = ((int)month.DayOfWeek - firstDayOfWeek + DaysPerWeek) % DaysPerWeek;
            var gridStart = month.AddDays(-offset);

            // Only the weeks the month spans: a week row that holds no day of the month is not drawn.
            var weeks = (offset + DateTime.DaysInMonth(month.Year, month.Month) + DaysPerWeek - 1) / DaysPerWeek;

            Cells.Clear();
            for (var i = 0; i < weeks * DaysPerWeek; i++)
            {
                var date = gridStart.AddDays(i);
                var inMonth = date.Year == month.Year && date.Month == month.Month;

                var band = DailyHealthBand.NoData;
                var tooltip = string.Empty;
                if (inMonth && byDate.TryGetValue(date, out var day))
                {
                    band = day.Band;
                    tooltip = day.Tooltip;
                }
                else if (inMonth)
                {
                    tooltip = _notLoadedText is null ? "No data collected." : EmptyState.ShownText(_notLoadedText);
                }

                Cells.Add(new PerformanceCalendarCell(
                    date,
                    inMonth,
                    isToday: date == today,
                    isSelected: selected.HasValue && date == selected.Value,
                    band,
                    tooltip));
            }

            RebuildTable();
            UpdateDayDetailPanel();
        }

        /// <summary>#12805: the shown month's collected days, newest first.</summary>
        private void RebuildTable()
        {
            if (DayTable == null || !_asTable)
            {
                return;
            }

            var month = FirstOfMonth(DisplayMonth);
            var rows = _daysByDate.Values
                .Where(d => FirstOfMonth(d.Date) == month)
                .OrderByDescending(d => d.Date)
                .Select(d => new PerformanceCalendarTableRow(d))
                .ToList();

            var sorts = DayTable.Items.SortDescriptions.ToList();
            DayTable.ItemsSource = rows;
            foreach (var sort in sorts.Where(s => !DayTable.Items.SortDescriptions.Contains(s)))
            {
                DayTable.Items.SortDescriptions.Add(sort);
            }

            var saysEmpty = rows.Count == 0 && !IsLoading && !_awaitingDays;
            EmptyState.Show(DayTable, saysEmpty, _notLoadedText ?? NoCollectedDaysText);
        }

        private void TableButton_Click(object sender, RoutedEventArgs e)
        {
            _asTable = !_asTable;
            TableButton.Content = _asTable ? "Show as calendar" : "Show as table";
            TableButton.ToolTip = _asTable ? "Show the month as a calendar" : "Show the month as a table";
            WeekdayRow.Visibility = DayCells.Visibility = _asTable ? Visibility.Collapsed : Visibility.Visible;
            DayTable.Visibility = _asTable ? Visibility.Visible : Visibility.Collapsed;

            // The table scrolls itself, so it needs the view's height; the calendar scrolls as a whole (#8532).
            CalendarScroll.VerticalScrollBarVisibility = _asTable ? ScrollBarVisibility.Disabled : ScrollBarVisibility.Auto;
            ShowOverlayText();
            RebuildTable();
            UpdateDayDetailPanel();
        }

        private void CopyCell_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyCell(sender);

        private void CopyRow_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyRow(sender);

        private void CopyAllRows_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyAllRows(sender);

        private void ExportToCsv_Click(object sender, RoutedEventArgs e) =>
            DataGridExport.ExportToCsv(sender, "daily_health", CsvSeparator);

        private void PrevMonthButton_Click(object sender, RoutedEventArgs e) =>
            NavigateToMonth(FirstOfMonth(DisplayMonth).AddMonths(-1));

        private void NextMonthButton_Click(object sender, RoutedEventArgs e) =>
            NavigateToMonth(FirstOfMonth(DisplayMonth).AddMonths(1));

        private void TodayButton_Click(object sender, RoutedEventArgs e) =>
            NavigateToMonth(FirstOfMonth(DateTime.UtcNow));

        private void NavigateToMonth(DateTime month)
        {
            _awaitingDays = month != FirstOfMonth(DisplayMonth);
            DisplayMonth = month; // triggers RebuildCells via the DP callback
            MonthChanged?.Invoke(this, new PerformanceCalendarMonthEventArgs(month));
        }

        /// <summary>A press anywhere in the calendar starts a new click, so a day pressed earlier and released
        /// outside the cells is forgotten before a cell's own handler sees this press.</summary>
        protected override void OnPreviewMouseLeftButtonDown(MouseButtonEventArgs e)
        {
            _pressedDate = null;
            base.OnPreviewMouseLeftButtonDown(e);
        }

        private void Cell_MouseLeftButtonDown(object sender, MouseButtonEventArgs e)
        {
            // Only the first press of a click sequence picks a day. The first click of a double-click can scroll
            // the rows, which puts another day under the pointer for the second press; that press picks nothing.
            _pressedDate = e.ClickCount == 1
                && sender is FrameworkElement { DataContext: PerformanceCalendarCell { IsInDisplayMonth: true } cell }
                ? cell.Date
                : null;
        }

        private void Cell_MouseLeftButtonUp(object sender, MouseButtonEventArgs e)
        {
            var pressed = _pressedDate;
            _pressedDate = null;

            if (sender is FrameworkElement { DataContext: PerformanceCalendarCell cell } && cell.IsInDisplayMonth
                && pressed == cell.Date)
            {
                // Setting SelectedDate reframes the accent ring and (via the DP callback -> RebuildCells ->
                // UpdateDayDetailPanel) shows the day-detail panel for this day.
                SelectedDate = cell.Date;

                // A click on the day that is already selected changes no property, and still asks for its detail.
                ScrollDayDetailIntoView();
            }
        }

        private void CalendarScroll_SizeChanged(object sender, SizeChangedEventArgs e)
        {
            // A shorter view can leave an open panel below its bottom edge.
            if (e.HeightChanged && e.NewSize.Height < e.PreviousSize.Height)
            {
                ScrollDayDetailIntoView();
            }
        }

        /// <summary>#12805: the store's retention horizon, so a day with no row before it reads as purged, not as never collected.</summary>
        public DateTime? RetentionHorizon { get; set; }

        /// <summary>#12805: the server name the purged-day sentence names.</summary>
        public string ServerName { get; set; } = string.Empty;

        /// <summary>
        /// (Re)populates the day-detail panel for <see cref="SelectedDate"/> from <see cref="DailyHealthBandCalculator"/>.
        /// Hidden when no day is selected or the selection is outside the displayed month. A selected day with no collection
        /// (absent from <see cref="Days"/>) shows a No-Data panel.
        /// </summary>
        private void UpdateDayDetailPanel()
        {
            if (DayDetailPanel == null)
            {
                return; // template not applied yet (early construction)
            }

            var selected = SelectedDate?.Date;
            var month = FirstOfMonth(DisplayMonth);
            var inMonth = selected.HasValue && selected.Value.Year == month.Year && selected.Value.Month == month.Month;
            if (!inMonth || _asTable || _notLoadedText is not null)
            {
                DayDetailPanel.Visibility = Visibility.Collapsed;
                _detailDate = null;
                return;
            }

            _detailDate = selected!.Value;

            // A day absent from the supplied set had no collection -> render it as a No-Data day.
            _daysByDate.TryGetValue(selected.Value, out var day);
            var band = day?.Band ?? DailyHealthBand.NoData;
            var signals = day?.Signals ?? default; // default => HasData == false
            var hasData = signals.HasData;
            var bandLabel = DailyHealthBandCalculator.Label(band);

            DayDetailHeader.Text = $"{selected.Value:dddd, MMM d} — {bandLabel}";
            DayDetailHeader.SetResourceReference(TextBlock.ForegroundProperty, DailyHealthBandCalculator.BrushKey(band));

            DayDetailWhyLabel.Text = $"Why this day is {bandLabel}:";
            DayDetailReasons.ItemsSource = DailyHealthBandCalculator.BuildReasons(signals, day?.PeakBlockMs ?? 0);
            DayDetailWhyLabel.Visibility = Visibility.Visible;

            /* A day's note says which part was watched only when its state is about that, so the sentence joins any other note here. */
            var note = day?.DataNote;
            if (day?.WatchSentence is { } watched && note?.Contains(watched, StringComparison.Ordinal) != true)
            {
                note = note is null ? watched : note + " " + watched;
            }

            var shortNote = day?.ShortDataNote ?? note;
            var purged = day?.Purged ?? (RetentionHorizon is { } horizon
                && DailySummaryRetention.StateFor(selected.Value, 0, 0, horizon) == DailySummaryDataState.Purged);
            if (purged)
            {
                DayDetailWhyLabel.Visibility = Visibility.Collapsed;
                DayDetailReasons.ItemsSource = null;
                note = DailySummaryRetention.PurgedDayMessage(selected.Value, ServerName, RetentionHorizon);
                shortNote = DailySummaryRetention.ShortNote(DailySummaryDataState.Purged);
            }

            EmptyState.SetShortened(DayDetailNote, shortNote ?? string.Empty, note == shortNote ? null : note);
            DayDetailNote.Visibility = note == null ? Visibility.Collapsed : Visibility.Visible;

            // Key metrics only make sense for a collected day.
            if (hasData)
            {
                DayDetailMetrics.Text = DailyHealthBandCalculator.BuildKeyMetricsLine(
                    day!.TopWaitType, signals.HighCpuEvents, day.TotalWaitSeconds, day.UniqueQueries);
                DayDetailMetrics.Visibility = Visibility.Visible;
            }
            else
            {
                DayDetailMetrics.Visibility = Visibility.Collapsed;
            }

            var drills = DailyHealthBandCalculator.AvailableDrills(signals);
            DeadlocksDrillButton.Visibility = drills.Contains(DayDrillTarget.Deadlocks) ? Visibility.Visible : Visibility.Collapsed;
            BlockingDrillButton.Visibility = drills.Contains(DayDrillTarget.Blocking) ? Visibility.Visible : Visibility.Collapsed;
            TopQueriesDrillButton.Visibility = drills.Contains(DayDrillTarget.TopQueries) ? Visibility.Visible : Visibility.Collapsed;

            DayDetailPanel.Visibility = Visibility.Visible;
        }

        private void DeadlocksDrillButton_Click(object sender, RoutedEventArgs e) => RaiseDrill(DayDrillTarget.Deadlocks);

        private void BlockingDrillButton_Click(object sender, RoutedEventArgs e) => RaiseDrill(DayDrillTarget.Blocking);

        private void TopQueriesDrillButton_Click(object sender, RoutedEventArgs e) => RaiseDrill(DayDrillTarget.TopQueries);

        private void RaiseDrill(DayDrillTarget target)
        {
            if (_detailDate is DateTime date)
            {
                DayDrillRequested?.Invoke(this, new PerformanceCalendarDrillEventArgs(date, target));
            }
        }
    }

    /// <summary>
    /// The render model for one calendar cell. Immutable, so no change notification is needed. Opacities and label are
    /// derived from the band here to keep the cell template declarative.
    /// </summary>
    public sealed class PerformanceCalendarCell
    {
        public PerformanceCalendarCell(
            DateTime date, bool isInDisplayMonth, bool isToday, bool isSelected,
            DailyHealthBand band, string tooltip)
        {
            Date = date;
            IsInDisplayMonth = isInDisplayMonth;
            IsToday = isToday;
            IsSelected = isSelected;
            Band = band;
            Tooltip = tooltip;
            DayNumber = date.Day.ToString(CultureInfo.CurrentCulture);

            if (!isInDisplayMonth)
            {
                WashOpacity = 0.0;
                NumberOpacity = 0.45;
            }
            else if (band == DailyHealthBand.NoData)
            {
                WashOpacity = 0.14;
                NumberOpacity = 0.55;
            }
            else
            {
                WashOpacity = 0.55;
                NumberOpacity = 1.0;
            }

            // A textual band label on non-healthy in-month days aids at-a-glance scanning and color-blind
            // legibility; healthy / no-data cells stay uncluttered (color and emptiness carry the meaning).
            BandLabel = isInDisplayMonth && (band == DailyHealthBand.Warning || band == DailyHealthBand.Critical)
                ? DailyHealthBandCalculator.Label(band)
                : string.Empty;
        }

        public DateTime Date { get; }
        public bool IsInDisplayMonth { get; }
        public bool IsToday { get; }
        public bool IsSelected { get; }
        public DailyHealthBand Band { get; }
        public string Tooltip { get; }
        public string DayNumber { get; }
        public string BandLabel { get; }

        /// <summary>#11229: what a screen reader says for the cell: the full date, then the band label when the cell shows one.</summary>
        public string AccessibleName => string.IsNullOrEmpty(BandLabel)
            ? Date.ToString("D", CultureInfo.CurrentCulture)
            : Date.ToString("D", CultureInfo.CurrentCulture) + ", " + BandLabel;
        public double WashOpacity { get; }
        public double NumberOpacity { get; }
    }
}
