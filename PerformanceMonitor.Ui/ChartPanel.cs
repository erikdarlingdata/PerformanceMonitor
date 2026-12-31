/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows;
using System.Windows.Controls;

[assembly: ThemeInfo(ResourceDictionaryLocation.None, ResourceDictionaryLocation.SourceAssembly)]

namespace PerformanceMonitor.Ui;

/// <summary>
/// #8144: the card every chart sits in, as in the Darling Viewer and web dashboard. While <see cref="IsEmpty"/> it shows
/// <see cref="EmptyText"/> in place of the plot. The look is the default style in Themes/Generic.xaml.
/// </summary>
/// <remarks>
/// The card adds 13 px per side, so a chart group's members outside a card take that margin to keep plot widths equal. The plot
/// is the logical child, so the logical tree and the chart group aligner (visual tree walk) both find it.
/// </remarks>
public sealed class ChartPanel : ContentControl
{
    public static readonly DependencyProperty TitleProperty = DependencyProperty.Register(
        nameof(Title), typeof(string), typeof(ChartPanel), new PropertyMetadata(string.Empty));

    public static readonly DependencyProperty SubtitleProperty = DependencyProperty.Register(
        nameof(Subtitle), typeof(string), typeof(ChartPanel), new PropertyMetadata(string.Empty));

    public static readonly DependencyProperty SubtitleDetailProperty = DependencyProperty.Register(
        nameof(SubtitleDetail), typeof(string), typeof(ChartPanel), new PropertyMetadata(null, (d, _) => ((ChartPanel)d).ApplySubtitleDetail()));

    public static readonly DependencyProperty HeaderContentProperty = DependencyProperty.Register(
        nameof(HeaderContent), typeof(object), typeof(ChartPanel), new PropertyMetadata(null, OnHeaderContentChanged));

    public static readonly DependencyProperty IsEmptyProperty = DependencyProperty.Register(
        nameof(IsEmpty), typeof(bool), typeof(ChartPanel), new PropertyMetadata(false));

    public static readonly DependencyProperty EmptyTextProperty = DependencyProperty.Register(
        nameof(EmptyText), typeof(string), typeof(ChartPanel), new PropertyMetadata(string.Empty));

    static ChartPanel() => DefaultStyleKeyProperty.OverrideMetadata(typeof(ChartPanel), new FrameworkPropertyMetadata(typeof(ChartPanel)));

    /// <summary>The chart's name, in the card's header.</summary>
    public string Title { get => (string)GetValue(TitleProperty); set => SetValue(TitleProperty, value); }

    /// <summary>The line under the title. Takes no room while empty.</summary>
    public string Subtitle { get => (string)GetValue(SubtitleProperty); set => SetValue(SubtitleProperty, value); }

    /// <summary>The rest of a short <see cref="Subtitle"/>: its tooltip, and its help text for a screen reader.</summary>
    public string? SubtitleDetail { get => (string?)GetValue(SubtitleDetailProperty); set => SetValue(SubtitleDetailProperty, value); }

    /// <summary>What sits on the right of the header: a legend note, a "0 throughout" mark, a button, a count.</summary>
    public object? HeaderContent { get => GetValue(HeaderContentProperty); set => SetValue(HeaderContentProperty, value); }

    /// <summary>
    /// The header's content is a logical child of the card, as the plot is, so a walk of the logical tree (the one that finds the
    /// tab an element sits in, or every element of a kind on a tab) reaches a count or a button in the header.
    /// </summary>
    protected override System.Collections.IEnumerator LogicalChildren
    {
        get
        {
            var children = new System.Collections.Generic.List<object>(2);
            if (Content is not null)
            {
                children.Add(Content);
            }

            if (HeaderContent is not null)
            {
                children.Add(HeaderContent);
            }

            return children.GetEnumerator();
        }
    }

    private static void OnHeaderContentChanged(DependencyObject d, DependencyPropertyChangedEventArgs e)
    {
        var card = (ChartPanel)d;
        if (e.OldValue is DependencyObject old && LogicalTreeHelper.GetParent(old) == card)
        {
            card.RemoveLogicalChild(old);
        }

        if (e.NewValue is DependencyObject added && LogicalTreeHelper.GetParent(added) is null)
        {
            card.AddLogicalChild(added);
        }
    }

    /// <summary>True when there is nothing to draw: the plot is hidden and <see cref="EmptyText"/> is shown in its place.</summary>
    public bool IsEmpty { get => (bool)GetValue(IsEmptyProperty); set => SetValue(IsEmptyProperty, value); }

    /// <summary>The one sentence an empty card shows.</summary>
    public string EmptyText { get => (string)GetValue(EmptyTextProperty); set => SetValue(EmptyTextProperty, value); }

    /// <summary>
    /// Puts <paramref name="unwatched"/>, the sentence for a range that was not watched, in place of the plot and drops the plot's flat zero
    /// line and its all-clear text. Null gives the plot back (#12948). The card shows its first sentence with the collector's name in
    /// words, and the whole text is the sentence's tooltip and help text (#12805).
    /// </summary>
    public static void ShowUnwatched(ScottPlot.WPF.WpfPlot chart, string? unwatched)
    {
        System.ArgumentNullException.ThrowIfNull(chart);
        if (unwatched is not null)
        {
            chart.Plot.Clear();
            chart.Refresh();
            EmptyState.Show(chart, false);
        }

        if (chart.Parent is ChartPanel card)
        {
            card.EmptyText = unwatched is null ? string.Empty : EmptyState.ShownText(unwatched);
            card._emptyDetail = card.EmptyText == (unwatched ?? string.Empty) ? null : unwatched;
            card.ApplyEmptyDetail();
            card.IsEmpty = unwatched is not null;
        }
    }

    /// <summary>What holds the plot in the card's own grid, so a text can share its cell. Null before the card has its style.</summary>
    internal FrameworkElement? PlotCell
    {
        get
        {
            ApplyTemplate();
            return GetTemplateChild("PART_Plot") as FrameworkElement;
        }
    }

    private Border? _card;
    private FrameworkElement? _header;
    private TextBlock? _subtitle;
    private TextBlock? _empty;
    private string? _emptyDetail;

    public override void OnApplyTemplate()
    {
        base.OnApplyTemplate();
        _card = GetTemplateChild("PART_Card") as Border;
        _header = GetTemplateChild("PART_Header") as FrameworkElement;
        _subtitle = GetTemplateChild("PART_Subtitle") as TextBlock;
        ApplySubtitleDetail();
        _empty = GetTemplateChild("PART_Empty") as TextBlock;
        ApplyEmptyDetail();
    }

    private void ApplyEmptyDetail()
    {
        if (_empty is null)
        {
            return;
        }

        if (_emptyDetail is null)
        {
            _empty.ClearValue(ToolTipProperty);
            _empty.ClearValue(IsHitTestVisibleProperty);
            _empty.ClearValue(System.Windows.Automation.AutomationProperties.HelpTextProperty);
            return;
        }

        _empty.ToolTip = new TextBlock { Text = _emptyDetail, TextWrapping = TextWrapping.Wrap, MaxWidth = 520 };
        _empty.IsHitTestVisible = true;
        System.Windows.Automation.AutomationProperties.SetHelpText(_empty, _emptyDetail);
    }

    private void ApplySubtitleDetail()
    {
        if (_subtitle is null || string.IsNullOrEmpty(SubtitleDetail))
        {
            return;
        }

        _subtitle.ToolTip = new TextBlock { Text = SubtitleDetail, TextWrapping = TextWrapping.Wrap, MaxWidth = 480 };
        System.Windows.Automation.AutomationProperties.SetHelpText(_subtitle, SubtitleDetail);
    }

    /// <summary>
    /// The height the card takes around its plot: the border, the padding, and the header with the gap under it. A row that hosts a
    /// chart in a card adds this to the height the chart itself needs (<see cref="ChartLayout.Attach"/>). Zero before the template applies.
    /// </summary>
    public double ChromeHeight =>
        _card is null || _header is null
            ? 0
            : _card.Padding.Top + _card.Padding.Bottom + _card.BorderThickness.Top + _card.BorderThickness.Bottom
                + _header.ActualHeight + _header.Margin.Top + _header.Margin.Bottom;
}
