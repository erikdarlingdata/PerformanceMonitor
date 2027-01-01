/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Media;
using System.Windows.Shapes;
using PerformanceMonitor.Common;
// The DisplayZone property below hides the type's simple name inside this class.
using UiDisplayZone = PerformanceMonitor.Ui.DisplayZone;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The time-range strip above a grid, in Lite and in the Darling Viewer. Bucket times and the <see cref="RangeChanged"/> payload are
/// naive UTC, like the stores' collection_time. Only the axis labels and the range caption are worded in <see cref="DisplayZone"/>.
/// </summary>
public partial class TimeRangeSlicerControl : UserControl, ITimeStrip
{
    private List<TimeSliceBucket> _data = new();
    private List<(int Start, int Count)> _runs = new();

    /// <summary>The pieces the line and area are drawn in after the last LoadData (see <see cref="StripGaps.RunsOverFilledBuckets"/>).</summary>
    internal IReadOnlyList<(int Start, int Count)> DrawnRuns => _runs;

    private DateTime? _requestedStartUtc;
    private DateTime? _requestedEndUtc;
    /// <summary>The width of the strip's buckets, as the host passed it to <see cref="LoadData"/>: the width of the read that grouped the rows, so the
    /// fill, the end of the span and the selection's snap all land on its stamps. An hour unless the host says otherwise.</summary>
    private int _bucketMinutes = 60;
    private string _metricLabel = "Sessions";
    private bool _isExpanded = true;
    private string? _emptyText;
    private string? _emptyDetail;

    // Overlay: per-item trend drawn on top of the aggregate area chart
    private List<(DateTime TimeUtc, double Value)>? _overlayData;
    private string? _overlayLabel;

    // Range as normalised [0..1] positions within the data span
    private double _rangeStart;
    private double _rangeEnd = 1.0;

    private const double HandleWidthPx = 8;
    private const double HandleGripWidthPx = 20;
    /// <summary>The strip's height in a normal window, and in a short one (<see cref="ShortWindow"/>). 70 leaves 34 for the chart between the 16 and 20 paddings.</summary>
    internal const double FullHeight = 130;
    internal const double CompactHeight = 70;
    private const double ChartPaddingTop = 16;
    private const double ChartPaddingBottom = 20;

    private enum DragMode { None, MoveRange, DragStart, DragEnd }
    private DragMode _dragMode = DragMode.None;

    private enum HandleHover { None, Start, End }
    private HandleHover _hoveredHandle = HandleHover.None;
    private double _dragOriginX;
    private double _dragOriginRangeStart;
    private double _dragOriginRangeEnd;
    private (DateTime StartUtc, DateTime EndUtc) _dragOrigin;

    /// <summary>
    /// Fired when the user finishes adjusting the slicer handles.
    /// StartUtc/EndUtc are in UTC (matching the store's collection_time).
    /// </summary>
    public event EventHandler<SlicerRangeEventArgs>? RangeChanged;

    /// <summary>
    /// The zone the time axis labels and range caption are worded in (#4766), read on each draw. The data and selection are
    /// naive-UTC instants and never move with it. The host tab sets it. Left null, it is UTC.
    /// </summary>
    public Func<TimeZoneInfo>? DisplayZone { get; set; }

    public TimeRangeSlicerControl()
    {
        InitializeComponent();
        SlicerBorder.SizeChanged += (_, _) => Redraw();
        SlicerCanvas.LostMouseCapture += (_, _) => EndDrag();
        // #8219: a short window (900x600) gets the compact strip; the handles and the time labels keep their room (the paddings below).
        ShortWindow.Track(this, () => SlicerBorder.Height = ShortWindow.IsShort(this) ? CompactHeight : FullHeight);
        IsVisibleChanged += (_, _) => { if (IsVisible) Redraw(); };
    }

    public bool IsExpanded
    {
        get => _isExpanded;
        set
        {
            _isExpanded = value;
            SlicerBorder.Visibility = _isExpanded ? Visibility.Visible : Visibility.Collapsed;
            ToggleIcon.Text = _isExpanded ? "▾" : "▸";
        }
    }

    /// <summary>
    /// Loads slicer data. All timestamps must be UTC. requestedStartUtc/requestedEndUtc define the full window so the slicer shows
    /// the correct span when data is sparse, with zero-value buckets for empty hours. Selection defaults to the full range. A
    /// narrowed selection survives a reload (<see cref="SlicerReloadSelection.Carry"/>) and is sent to the host again through
    /// <see cref="RangeChanged"/>, so the grid, loaded for the whole window, reads the range the highlight shows.
    /// <paramref name="collectedUtc"/> holds the collector's runs over the window. A strip of minutes breaks only where it has none (unless <paramref name="byIntervalStart"/>), and any strip ends at the last good run when the newest failed.
    /// <paramref name="storedStartUtc"/> is where the stored rows start when that is later than the window: a strip of hours has no line before it.
    /// <paramref name="byIntervalStart"/> says that the read places a row at its interval's start, not its collection time: a strip of minutes then has only the minutes with a row (#13905).
    /// </summary>
    public void LoadData(List<TimeSliceBucket> data, string metricLabel,
        DateTime? requestedStartUtc = null, DateTime? requestedEndUtc = null, int bucketMinutes = 60, StripRuns? collectedUtc = null, DateTime? storedStartUtc = null, bool byIntervalStart = false)
    {
        if (IsOlderAnswer()) return;

        // A narrowed selection is kept across a reload (auto-refresh) as its two instants, re-placed on the new span below.
        DateTime? prevStart = null, prevEnd = null;
        if (IsNarrowed)
        {
            (prevStart, prevEnd) = Selected;
        }

        _requestedStartUtc = requestedStartUtc;
        _requestedEndUtc = requestedStartUtc is { } from && requestedEndUtc is { } to ? StripSelection.WindowEnd(from, to, DateTime.UtcNow) : requestedEndUtc;
        _bucketMinutes = bucketMinutes;
        _data = FillEmptyBuckets(data, _requestedStartUtc, _requestedEndUtc, _bucketMinutes);
        _runs = StripGaps.RunsOverFilledBuckets(_data.Select(d => d.BucketTime).ToList(), data.Select(d => d.BucketTime).ToList(), _bucketMinutes, collectedUtc?.Looked, collectedUtc?.All, _requestedEndUtc, storedStartUtc, byIntervalStart ? _requestedStartUtc : null,
            byIntervalStart ? PerformanceMonitor.Collectors.WatermarkPolicy.MaxCatchup : null);
        _emptyText = null;
        ShowSlicer();
        _metricLabel = metricLabel;

        var carried = _data.Count >= 2 ? SlicerReloadSelection.Carry(prevStart, prevEnd, DataStartUtc, DataEndUtc) : null;
        if (carried is { } selection)
        {
            _rangeStart = selection.Start;
            _rangeEnd = selection.End;
        }
        if (carried is null || !IsNarrowed)
        {
            _rangeStart = 0;
            _rangeEnd = 1.0;
        }

        UpdateRangeLabel();
        Redraw();

        /* The host loads its grid for the whole window before it loads the slicer, so a carried selection goes to the grid the
           way the handles send one: the grid then reads the range the highlight shows. */
        if (carried is not null && IsNarrowed)
            FireRangeChanged(carried: true);
    }

    /// <summary>
    /// The window came back empty: drops the previous bars and selection and says so over the chart area
    /// only. The text is drawn on the canvas, so it hides with the canvas when the user collapses the slicer.
    /// </summary>
    public void ShowEmpty(string text, string? detail = null)
    {
        if (IsOlderAnswer()) return;

        _data = new List<TimeSliceBucket>();
        _runs = new List<(int Start, int Count)>();
        _overlayData = null;
        _requestedStartUtc = null;
        _requestedEndUtc = null;
        _rangeStart = 0;
        _rangeEnd = 1.0;
        _emptyText = text;
        _emptyDetail = detail;
        HandOverEmptyText();
        UpdateRangeLabel();
        Redraw();
    }

    private bool _asked;
    private object? _askedChoice;
    private bool _isLoading;

    /// <summary>#13885: true while the strip says "Loading...": on a first read, or in place of the bars of another choice.</summary>
    public bool IsShowingLoading => _isLoading;

    /// <inheritdoc/>
    public void ShowLoadingUntilRead(object? choice)
    {
        var another = _asked && !Equals(_askedChoice, choice);
        (_asked, _askedChoice) = (true, choice);
        /* #13957: a strip that holds neither bars nor a sentence is on its first read, and says so too. */
        if (!another && (_data.Count > 0 || _emptyText is not null)) return;

        _isLoading = true;
        if (_emptyText is { } text && EmptyMessage is { } host)
        {
            Visibility = Visibility.Visible; // it stood collapsed while the host showed its sentence
            /* Only this strip's own sentence goes: a comparison writes to the same element. */
            if (host.Text == EmptyState.ShownText(text))
            {
                host.Visibility = Visibility.Collapsed;
            }
        }

        UpdateRangeLabel();
        Redraw();
    }

    /// <inheritdoc/>
    public void EndUnread()
    {
        if (!_isLoading) return;
        _isLoading = false;
        ShowEmpty(ComparisonBaselineNote.StripNotLoaded);
    }

    /// <summary>True for an answer to a choice that another pick replaced, and for a sort, which redraws the data the strip has: "Loading..."
    /// stays. The read of the picked choice ends it.</summary>
    private bool IsOlderAnswer()
    {
        if (_isLoading && !ReadChoice.IsCurrent) return true;
        _isLoading = false;
        return false;
    }

    /// <summary>#8197: with a message host the sentence shows once in the grid area and the slicer band goes. Without one the slicer draws it itself.</summary>
    private void HandOverEmptyText()
    {
        if (_emptyText is not { } text || EmptyMessage is not { } host) return;
        EmptyState.SetShortened(host, text, _emptyDetail);
        host.Visibility = Visibility.Visible;
        Visibility = Visibility.Collapsed;
    }

    /// <summary>
    /// #8197: the <c>EmptyHint</c> text in the grid area that shows the empty-window sentence instead of this slicer, which collapses while the
    /// window is empty. Bound by element name, so a slicer without one keeps drawing its own sentence.
    /// </summary>
    public static readonly DependencyProperty EmptyMessageProperty =
        DependencyProperty.Register(nameof(EmptyMessage), typeof(TextBlock), typeof(TimeRangeSlicerControl),
            /* #13694: WPF can resolve the element name after the first load called ShowEmpty. */
            new PropertyMetadata(null, static (d, _) => ((TimeRangeSlicerControl)d).HandOverEmptyText()));

    public TextBlock? EmptyMessage
    {
        get => (TextBlock?)GetValue(EmptyMessageProperty);
        set => SetValue(EmptyMessageProperty, value);
    }

    /// <summary>Data is back: the slicer shows again and its message host goes away.</summary>
    private void ShowSlicer()
    {
        Visibility = Visibility.Visible;
        if (EmptyMessage is { } host)
        {
            host.Visibility = Visibility.Collapsed;
        }
    }

    /// <summary>The empty-window text (null when the slicer holds data); exposed for the tests.</summary>
    public string? EmptyText => _emptyText;

    /// <summary>Whether the strip holds buckets for the loaded window: the grid beside it words its own empty state from this.</summary>
    public bool HasData => _data.Count > 0;

    private void DrawText(string? text)
    {
        if (text is null) return;
        var w = SlicerBorder.ActualWidth;
        var h = SlicerBorder.ActualHeight;
        if (w <= 0 || h <= 0) return;

        var tb = new TextBlock
        {
            Text = CollectorWords.InWords(text),
            FontSize = 12,
            TextAlignment = TextAlignment.Center,
            TextWrapping = TextWrapping.Wrap,
            MaxWidth = Math.Max(40, w - 16),
            IsHitTestVisible = false,
        };
        UseThemeBrush(tb, TextBlock.ForegroundProperty, ("ForegroundMutedBrush", "#A8AEBA"));
        tb.Measure(new Size(tb.MaxWidth, double.PositiveInfinity));
        Canvas.SetLeft(tb, Math.Max(0, (w - tb.DesiredSize.Width) / 2));
        Canvas.SetTop(tb, Math.Max(0, (h - tb.DesiredSize.Height) / 2));
        SlicerCanvas.Children.Add(tb);
    }

    /// <summary>
    /// Sets an overlay trend line on the slicer. Drawn on its own Y scale
    /// so it's visible regardless of the aggregate chart's magnitude.
    /// </summary>
    public void SetOverlay(List<(DateTime TimeUtc, double Value)> data, string label)
    {
        _overlayData = data.Count >= 1 ? data : null;
        _overlayLabel = label;
        Redraw();
    }

    /// <summary>Removes the overlay trend line.</summary>
    public void ClearOverlay()
    {
        if (_overlayData == null) return;
        _overlayData = null;
        _overlayLabel = null;
        Redraw();
    }

    /// <summary>Updates the metric label and redraws (when sort column changes).</summary>
    public void UpdateMetric(string metricLabel)
    {
        _metricLabel = metricLabel;
        Redraw();
    }

    /// <summary>True while the selection is less than the whole strip.</summary>
    internal bool IsNarrowed => _data.Count > 0 && Selected is var (start, end) && (start > DataStartUtc || end < DataEndUtc);

    /// <summary>#13506: the whole buckets the handles stand on. The caption, the highlight and the grid all take the range from here.</summary>
    private (DateTime StartUtc, DateTime EndUtc) Selected => StripSelection.Snap(_rangeStart, _rangeEnd, DataStartUtc, DataEndUtc, _bucketMinutes);

    /// <summary>#13019: raises the selection again, for a grid that a failed load left on another range.</summary>
    internal void RaiseSelection() => FireRangeChanged(carried: true);

    public DateTime? SelectionStartUtc => _data.Count > 0 ? Selected.StartUtc : null;
    public DateTime? SelectionEndUtc => _data.Count > 0 ? Selected.EndUtc : null;

    // ── Time mapping ──

    private DateTime DataStartUtc => _requestedStartUtc ?? _data[0].BucketTime;
    private DateTime DataEndUtc => _requestedEndUtc ?? _data[^1].BucketTime.AddMinutes(_bucketMinutes);

    /// <summary>
    /// Fills in zero-value buckets for the buckets with no data so the slicer
    /// spans the full requested time range.
    /// </summary>
    private static List<TimeSliceBucket> FillEmptyBuckets(
        List<TimeSliceBucket> data, DateTime? requestedStart, DateTime? requestedEnd, int bucketMinutes)
    {
        if (data.Count == 0 || !requestedStart.HasValue || !requestedEnd.HasValue)
            return data;

        var floorStart = SlicerBuckets.Floor(requestedStart.Value, bucketMinutes);
        // Floor the end too — we don't want a bucket for the current partial bucket extending into the future
        var floorEnd = SlicerBuckets.Floor(requestedEnd.Value, bucketMinutes);

        var existing = new Dictionary<long, TimeSliceBucket>();
        foreach (var b in data)
            existing[SlicerBuckets.Floor(b.BucketTime, bucketMinutes).Ticks] = b;

        var result = new List<TimeSliceBucket>();
        for (var t = floorStart; t <= floorEnd; t = t.AddMinutes(bucketMinutes))
        {
            if (existing.TryGetValue(t.Ticks, out var bucket))
                result.Add(bucket);
            /* A bucket that starts at the end holds at most a row stamped on the end itself. A strip of one bucket keeps it: one point has no
               width, so there would be no line to see and nothing to drag. */
            else if (t < requestedEnd.Value || result.Count == 1)
                result.Add(new TimeSliceBucket { BucketTime = t });
        }

        return result;
    }

    private double NormAtUtc(DateTime utc)
    {
        var span = DataEndUtc.Ticks - DataStartUtc.Ticks;
        if (span <= 0) return 0;
        return Math.Clamp((double)(utc.Ticks - DataStartUtc.Ticks) / span, 0, 1);
    }

    // ── Display zone ──

    private TimeZoneInfo CurrentZone() => DisplayZone?.Invoke() ?? TimeZoneInfo.Utc;

    /// <summary>
    /// The labels along the time axis (#4766): one at every whole wall-clock multiple of a step in <paramref name="zone"/> between
    /// the two instants (both inclusive), each as the instant it sits at and its "MM/dd HH:mm" wall time. The step is the finest
    /// the chart axes use that leaves at most <paramref name="widthPx"/> / <paramref name="minSpacingPx"/> labels (two at the
    /// least). A wall time that happens twice on the autumn change day gets a label at each occurrence. One the spring change
    /// skips gets none. Pure.
    /// </summary>
    internal static IReadOnlyList<(DateTime Utc, string Text)> SlicerLabels(
        DateTime startUtc, DateTime endUtc, double widthPx, double minSpacingPx, TimeZoneInfo zone)
    {
        if (endUtc <= startUtc || widthPx <= 0 || minSpacingPx <= 0)
            return Array.Empty<(DateTime Utc, string Text)>();

        var target = Math.Max(2, (int)(widthPx / minSpacingPx));
        var step = DisplayZoneTickGenerator.ChooseStep(endUtc - startUtc, target);
        var ticks = UiDisplayZone.WallTicks(startUtc, endUtc, step, zone);
        var labels = new List<(DateTime Utc, string Text)>(ticks.Count);
        foreach (var (utc, wall) in ticks)
            labels.Add((utc, wall.ToString("MM/dd HH:mm", CultureInfo.InvariantCulture)));
        return labels;
    }

    // ── Drawing ──

    public void Redraw()
    {
        SlicerCanvas.Children.Clear();
        SlicerBorder.IsHitTestVisible = !_isLoading;
        MetricLabel.Text = _data.Count < 1 || _isLoading ? "" : _metricLabel;
        if (_isLoading) { DrawText(EmptyState.LoadingText); return; }
        if (_data.Count < 1) { DrawText(_emptyText); return; }

        var w = SlicerBorder.ActualWidth;
        var h = SlicerBorder.ActualHeight;
        if (w <= 0 || h <= 0) return;

        var values = _data.Select(d => d.Value).ToArray();
        var max = values.Max();
        if (max <= 0) max = 1;

        var chartTop = ChartPaddingTop;
        var chartBottom = h - ChartPaddingBottom;
        var chartHeight = chartBottom - chartTop;
        if (chartHeight <= 0) return;

        var n = values.Length;

        // Area chart — position points proportionally by time
        var linePoints = new List<Point>(n);
        for (int i = 0; i < n; i++)
        {
            var x = NormAtUtc(_data[i].BucketTime) * w;
            var y = chartBottom - (values[i] / max) * chartHeight;
            linePoints.Add(new Point(x, y));
        }

        /* #6651 (#5644 W7): a stretch with no samples (nothing collected overnight) is a break in the strip, not a ramp or a flat
           line across it. LoadData judged it on the real buckets, before the fill. */
        var runs = _runs;

        var areaGeo = new StreamGeometry();
        using (var ctx = areaGeo.Open())
        {
            foreach (var (start, count) in runs)
            {
                ctx.BeginFigure(new Point(linePoints[start].X, chartBottom), true, true);
                for (int i = start; i < start + count; i++) ctx.LineTo(linePoints[i], true, false);
                ctx.LineTo(new Point(linePoints[start + count - 1].X, chartBottom), true, false);
            }
        }
        var area = new Path { Data = areaGeo };
        UseThemeBrush(area, Shape.FillProperty, ("SlicerChartFillBrush", "#332EAEF1"));
        SlicerCanvas.Children.Add(area);

        var lineGeo = new StreamGeometry();
        using (var ctx = lineGeo.Open())
        {
            foreach (var (start, count) in runs)
            {
                /* One bucket between two gaps has no line of its own, so it is a stem from the baseline. */
                var stemX = StripGaps.StemX(linePoints[start].X, w, HandleWidthPx);
                ctx.BeginFigure(count == 1 ? new Point(stemX, chartBottom) : linePoints[start], false, false);
                if (count == 1) ctx.LineTo(new Point(stemX, linePoints[start].Y), true, false);
                for (int i = start + 1; i < start + count; i++) ctx.LineTo(linePoints[i], true, false);
            }
        }
        var line = new Path { Data = lineGeo, StrokeThickness = 1.5 };
        UseThemeBrush(line, Shape.StrokeProperty, ("SlicerChartLineBrush", "#2EAEF1"));
        SlicerCanvas.Children.Add(line);

        // X-axis labels — whole wall-clock multiples of a round step in the display zone (#4766), skip if too close
        const double minLabelSpacingPx = 90;
        const double labelHalfWidth = 25;
        double lastLabelX = -minLabelSpacingPx;
        foreach (var (tickUtc, text) in SlicerLabels(DataStartUtc, DataEndUtc, w, minLabelSpacingPx, CurrentZone()))
        {
            var x = NormAtUtc(tickUtc) * w;
            if (x - lastLabelX < minLabelSpacingPx) continue;
            /* #8224: a label is centred on its instant, so one whose left edge would sit under the start handle at rest (the
               handle's width from the left edge) is left out rather than cut; the right edge keeps the same room. */
            if (x - labelHalfWidth < HandleWidthPx + 2 || x > w - 40) continue;
            var tb = new TextBlock { Text = text, FontSize = 9 };
            UseThemeBrush(tb, TextBlock.ForegroundProperty, ("SlicerLabelBrush", "#E4E6EB"));
            Canvas.SetLeft(tb, x - labelHalfWidth);
            Canvas.SetTop(tb, chartBottom + 2);
            SlicerCanvas.Children.Add(tb);
            lastLabelX = x;
        }

        // Selection overlays
        var overlayBrush = ("SlicerOverlayBrush", "#99000000");
        var selectedBrush = ("SlicerSelectedBrush", "#22FFFFFF");
        var handleBrush = ("SlicerHandleBrush", "#E4E6EB");
        var handleHoverBrush = ("SlicerHandleHoverBrush", "#2EAEF1");

        var selLeft = NormAtUtc(Selected.StartUtc) * w;
        var selRight = NormAtUtc(Selected.EndUtc) * w;

        if (selLeft > 0) AddRect(0, 0, selLeft, h, overlayBrush);
        if (selRight < w) AddRect(selRight, 0, w - selRight, h, overlayBrush);
        AddRect(selLeft, 0, Math.Max(0, selRight - selLeft), h, selectedBrush);

        DrawHandle(selLeft, h, _hoveredHandle == HandleHover.Start ? handleHoverBrush : handleBrush);
        DrawHandle(selRight - HandleWidthPx, h, _hoveredHandle == HandleHover.End ? handleHoverBrush : handleBrush);

        AddLine(selLeft, 0, selRight, 0, handleBrush, 0.5);
        AddLine(selLeft, h, selRight, h, handleBrush, 0.5);

        // Overlay dots (per-item highlight from grid selection)
        if (_overlayData != null && _overlayData.Count >= 1)
        {
            /* #13798: the strip ends where the loaded range does, which can be inside the last bucket or at its far edge. */
            var shown = _overlayData.Where(d => d.TimeUtc >= DataStartUtc && d.TimeUtc <= DataEndUtc).ToList();
            var overlayMax = shown.Count > 0 ? shown.Max(d => d.Value) : 0;
            if (overlayMax <= 0) overlayMax = 1;

            var dotBrush = new SolidColorBrush((Color)ColorConverter.ConvertFromString("#FF6F00"));
            foreach (var pt in shown)
            {
                var norm = NormAtUtc(pt.TimeUtc);
                var ox = norm * w;
                var oy = Math.Clamp(chartBottom - (pt.Value / overlayMax) * chartHeight, chartTop, chartBottom);
                var dot = new Ellipse { Width = 5, Height = 5, Fill = dotBrush };
                Canvas.SetLeft(dot, Math.Clamp(ox - 2.5, 0, Math.Max(0, w - dot.Width)));
                Canvas.SetTop(dot, oy - 2.5);
                SlicerCanvas.Children.Add(dot);
            }

            if (!string.IsNullOrEmpty(_overlayLabel))
            {
                var overlayLabelTb = new TextBlock
                {
                    Text = _overlayLabel,
                    FontSize = 11,
                    FontWeight = FontWeights.SemiBold,
                    Foreground = dotBrush
                };
                Canvas.SetLeft(overlayLabelTb, 8);
                Canvas.SetTop(overlayLabelTb, 2);
                SlicerCanvas.Children.Add(overlayLabelTb);
            }
        }
    }

    private void AddRect(double x, double y, double width, double height, (string Key, string Fallback) fill)
    {
        var rect = new Rectangle { Width = width, Height = height };
        UseThemeBrush(rect, Shape.FillProperty, fill);
        Canvas.SetLeft(rect, x); Canvas.SetTop(rect, y);
        SlicerCanvas.Children.Add(rect);
    }

    private void AddLine(double x1, double y1, double x2, double y2, (string Key, string Fallback) stroke, double opacity)
    {
        var line = new Line { X1 = x1, Y1 = y1, X2 = x2, Y2 = y2, StrokeThickness = 1, Opacity = opacity };
        UseThemeBrush(line, Shape.StrokeProperty, stroke);
        SlicerCanvas.Children.Add(line);
    }

    private void DrawHandle(double x, double canvasHeight, (string Key, string Fallback) brush)
    {
        AddRect(x, 0, HandleWidthPx, canvasHeight, brush);
        ((Rectangle)SlicerCanvas.Children[^1]).Opacity = 0.7;
        var midY = canvasHeight / 2;
        for (int i = -1; i <= 1; i++)
        {
            SlicerCanvas.Children.Add(new Line
            {
                X1 = x + 2, Y1 = midY + i * 5, X2 = x + HandleWidthPx - 2, Y2 = midY + i * 5,
                Stroke = Brushes.Black, StrokeThickness = 1, Opacity = 0.6
            });
        }
    }

    /// <summary>Binds <paramref name="property"/> to the host theme's brush, so a drawn strip follows a theme change. The fallback
    /// colour is for a host without the brush.</summary>
    private void UseThemeBrush(FrameworkElement element, DependencyProperty property, (string Key, string Fallback) brush)
    {
        if (TryFindResource(brush.Key) is Brush)
            element.SetResourceReference(property, brush.Key);
        else
            element.SetValue(property, new SolidColorBrush((Color)ColorConverter.ConvertFromString(brush.Fallback)));
    }

    // ── Range label ──

    private void UpdateRangeLabel()
    {
        if (_data.Count == 0 || _isLoading) { RangeLabel.Text = ""; return; }
        var zone = CurrentZone();
        var (startUtc, endUtc) = Selected;
        var startDisplay = UiDisplayZone.Format(startUtc, zone, "yyyy-MM-dd HH:mm");
        var endDisplay = UiDisplayZone.Format(endUtc, zone, "yyyy-MM-dd HH:mm");
        /* #12805: a selection that covers the whole loaded window is the page's own range, which the page already states. */
        RangeLabel.Text = !IsNarrowed ? "" : $"{startDisplay} \u2192 {endDisplay}  ({StripSelection.SpanText(endUtc - startUtc)})";
    }

    // ── Mouse interaction ──

    private void Toggle_Click(object sender, RoutedEventArgs e) => IsExpanded = !IsExpanded;

    /// <summary>
    /// Quick-range chip: selects the last N minutes of the loaded window (Tag = minutes), or the
    /// full window when Tag is 0 ("All"). A duration longer than the window clamps to the start.
    /// </summary>
    private void QuickRange_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button b || _data.Count < 2 || _isLoading) return;
        if (b.Tag is not string tag || !int.TryParse(tag, out int minutes)) return;

        if (minutes <= 0)
        {
            _rangeStart = 0;
            _rangeEnd = 1.0;
        }
        else
        {
            var start = DataEndUtc.AddMinutes(-minutes);
            if (start < DataStartUtc) start = DataStartUtc;
            _rangeStart = NormAtUtc(start);
            _rangeEnd = 1.0;
        }

        UpdateRangeLabel();
        Redraw();
        FireRangeChanged();
    }

    private void Canvas_MouseLeftButtonDown(object sender, MouseButtonEventArgs e)
    {
        if (!PressAt(e.GetPosition(SlicerCanvas).X)) return;
        SlicerCanvas.CaptureMouse();
        e.Handled = true;
    }

    /// <summary>Takes hold of what lies at <paramref name="x"/>. False when that is nothing.</summary>
    internal bool PressAt(double x)
    {
        var w = SlicerBorder.ActualWidth;
        if (_data.Count < 2 || w <= 0) return false;

        /* The gesture starts from the edges on screen, so the handles' own positions take them too: a handle can then not pass the other. */
        _dragOrigin = Selected;
        _dragOriginX = x;
        _rangeStart = _dragOriginRangeStart = NormAtUtc(_dragOrigin.StartUtc);
        _rangeEnd = _dragOriginRangeEnd = NormAtUtc(_dragOrigin.EndUtc);

        _dragMode = StripSelection.GripAt(x, _rangeStart * w, _rangeEnd * w, HandleGripWidthPx) switch
        {
            StripGrip.Start => DragMode.DragStart,
            StripGrip.End => DragMode.DragEnd,
            StripGrip.Middle => DragMode.MoveRange,
            _ => DragMode.None,
        };
        return _dragMode != DragMode.None;
    }

    private void Canvas_MouseMove(object sender, MouseEventArgs e)
    {
        if (_data.Count < 2) return;
        var w = SlicerBorder.ActualWidth;
        if (w <= 0) return;
        var pos = e.GetPosition(SlicerCanvas);

        if (_dragMode == DragMode.None)
        {
            var selLeft = NormAtUtc(Selected.StartUtc) * w;
            var selRight = NormAtUtc(Selected.EndUtc) * w;
            HandleHover newHover = HandleHover.None;
            var grip = StripSelection.GripAt(pos.X, selLeft, selRight, HandleGripWidthPx);
            if (grip == StripGrip.Start)
            { SlicerCanvas.Cursor = Cursors.SizeWE; newHover = HandleHover.Start; }
            else if (grip == StripGrip.End)
            { SlicerCanvas.Cursor = Cursors.SizeWE; newHover = HandleHover.End; }
            else if (grip == StripGrip.Middle)
                SlicerCanvas.Cursor = Cursors.SizeAll;
            else
                SlicerCanvas.Cursor = Cursors.Arrow;
            if (newHover != _hoveredHandle) { _hoveredHandle = newHover; Redraw(); }
            return;
        }

        DragTo(pos.X);
        e.Handled = true;
    }

    /// <summary>Carries what <see cref="PressAt"/> took to <paramref name="x"/>.</summary>
    internal void DragTo(double x)
    {
        var w = SlicerBorder.ActualWidth;
        if (_data.Count < 2 || w <= 0) return;
        var deltaNorm = (x - _dragOriginX) / w;

        switch (_dragMode)
        {
            case DragMode.DragStart:
                _rangeStart = StripSelection.DragStart(_dragOriginRangeStart, _dragOriginRangeEnd, deltaNorm);
                break;
            case DragMode.DragEnd:
                _rangeEnd = StripSelection.DragEnd(_dragOriginRangeStart, _dragOriginRangeEnd, deltaNorm);
                break;
            case DragMode.MoveRange:
                var moved = StripSelection.Move(_dragOrigin.StartUtc, _dragOrigin.EndUtc, (DataEndUtc - DataStartUtc) * deltaNorm, DataStartUtc, DataEndUtc, _bucketMinutes);
                _rangeStart = NormAtUtc(moved.StartUtc);
                _rangeEnd = NormAtUtc(moved.EndUtc);
                break;
        }

        UpdateRangeLabel();
        Redraw();
    }

    private void Canvas_MouseLeave(object sender, MouseEventArgs e)
    {
        if (_dragMode == DragMode.None && _hoveredHandle != HandleHover.None)
        {
            _hoveredHandle = HandleHover.None;
            Redraw();
        }
    }

    private void Canvas_MouseLeftButtonUp(object sender, MouseButtonEventArgs e)
    {
        if (EndDrag()) e.Handled = true;
    }

    /// <summary>Ends a drag and sends its range, when the button goes up or the mouse capture is lost. False when none ran.</summary>
    internal bool EndDrag()
    {
        if (_dragMode == DragMode.None) return false;
        _dragMode = DragMode.None;
        SlicerCanvas.ReleaseMouseCapture();
        FireRangeChanged();
        return true;
    }

    private void Canvas_MouseWheel(object sender, MouseWheelEventArgs e)
    {
        if (!Keyboard.Modifiers.HasFlag(ModifierKeys.Control)) return;
        if (ZoomAt(e.GetPosition(SlicerCanvas).X, zoomIn: e.Delta > 0)) e.Handled = true;
    }

    /// <summary>One notch of the wheel at <paramref name="x"/>. False when there is nothing to zoom, and while a drag holds the range.</summary>
    internal bool ZoomAt(double x, bool zoomIn)
    {
        var w = SlicerBorder.ActualWidth;
        if (_data.Count < 2 || w <= 0 || _dragMode != DragMode.None) return false;

        (_rangeStart, _rangeEnd) = StripSelection.Zoom(_rangeStart, _rangeEnd, Math.Clamp(x / w, 0, 1), zoomIn ? 0.85 : 1.0 / 0.85);
        UpdateRangeLabel();
        Redraw();
        FireRangeChanged();
        return true;
    }

    private void FireRangeChanged(bool carried = false)
    {
        if (_data.Count == 0) return;
        /* Whole buckets inside the loaded window: the grid's own load reads exactly that window, so the range sent never reaches past
           its ends and the "All" chip reads the rows the load reads. */
        var (startUtc, endUtc) = Selected;
        var windowStart = DateTime.SpecifyKind(DataStartUtc, DateTimeKind.Utc);
        RangeChanged?.Invoke(this, new SlicerRangeEventArgs(startUtc, endUtc, SlicerRangeEventArgs.ReadStartFor(startUtc, windowStart), carried));
    }
}

public class SlicerRangeEventArgs : EventArgs
{
    public DateTime StartUtc { get; }
    public DateTime EndUtc { get; }

    /// <summary>
    /// The start a read that places a row by an instant takes. Those reads take (start, end], and the first selected bar counts a
    /// row stamped on its left edge, so this is one microsecond (the store's resolution) before <see cref="StartUtc"/>. A range
    /// that begins at the loaded window's start keeps that start, because the bars and the grid read that same window.
    /// </summary>
    public DateTime ReadStartUtc { get; }

    /// <summary>#11757: true when the strip sent this range itself, because a selection the user had narrowed survived a reload
    /// (<see cref="TimeRangeSlicerControl.LoadData"/>), and false when the user picked it just now. Only the second is a load the
    /// user started.</summary>
    public bool Carried { get; }

    public SlicerRangeEventArgs(DateTime startUtc, DateTime endUtc, DateTime? readStartUtc = null, bool carried = false)
    {
        StartUtc = startUtc;
        EndUtc = endUtc;
        ReadStartUtc = readStartUtc ?? startUtc;
        Carried = carried;
    }

    /// <summary>The <see cref="ReadStartUtc"/> of a range starting at <paramref name="startUtc"/> in a strip loaded from <paramref name="windowStartUtc"/>.</summary>
    public static DateTime ReadStartFor(DateTime startUtc, DateTime windowStartUtc)
        => startUtc > windowStartUtc ? startUtc.AddTicks(-TimeSpan.TicksPerMicrosecond) : startUtc;
}
