/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;

namespace PerformanceMonitor.Ui;

/// <summary>
/// #10317: one row of a status bar. The first child is the message, the rest are the bar's fixed parts, left to right after it.
/// </summary>
/// <remarks>
/// <para>
/// Every width comes from the children's own measured text, so the layout holds on any font metrics. When the message and the
/// parts fit, the parts take their natural widths at the right end and the message fills the rest. When they do not, the parts
/// give way first: a message whose text fits in half the bar shows whole, and the parts share what it leaves. A longer message
/// and the parts split the bar evenly.
/// </para>
/// <para>
/// The parts give from the widest down: each part is held to one shared width, the widest the room allows, so a short part such
/// as the server count stays whole longest and every part keeps its leading words. Each part keeps its margin, and a part should
/// carry <see cref="TextTrimming.CharacterEllipsis"/> so that what it gives shows as an ellipsis.
/// </para>
/// <para>
/// Under layout rounding a child's desired width is rounded to the nearest device pixel, so it can sit up to half a pixel below
/// the width its text needs, and a text block laid out at it trims. Each child's natural width is therefore its desired width
/// plus one device pixel, which holds its text whole at any DPI.
/// </para>
/// <para>
/// The panel marks each child it gives less than its natural width with <see cref="IsTrimmedProperty"/>, so a part's style can
/// show the whole text as a tooltip only while the part is trimmed.
/// </para>
/// </remarks>
public sealed class StatusBarPanel : Panel
{
    /// <summary>The share of the bar a message that does not fit beside the parts is given before the parts give way no more.</summary>
    private const double MessageShare = 0.5;

    /// <summary>True on a child the panel gives less than its natural width, so its text shows trimmed.</summary>
    public static readonly DependencyProperty IsTrimmedProperty = DependencyProperty.RegisterAttached(
        "IsTrimmed", typeof(bool), typeof(StatusBarPanel), new FrameworkPropertyMetadata(false));

    public static bool GetIsTrimmed(DependencyObject element) => (bool)element.GetValue(IsTrimmedProperty);

    public static void SetIsTrimmed(DependencyObject element, bool value) => element.SetValue(IsTrimmedProperty, value);

    private double[] _natural = Array.Empty<double>();

    /// <summary>The width the panel last measured each child at.</summary>
    private double[] _measuredAt = Array.Empty<double>();

    /// <summary>Set while the arrange measures a child again, so the desired size that measure changes does not dirty the panel's own measure.</summary>
    private bool _measuringInArrange;

    protected override Size MeasureOverride(Size availableSize)
    {
        var children = InternalChildren.Cast<UIElement>().ToArray();
        var unbounded = new Size(double.PositiveInfinity, availableSize.Height);
        foreach (var child in children)
        {
            child.Measure(unbounded);
        }

        var pixel = UseLayoutRounding ? 1.0 / VisualTreeHelper.GetDpi(this).DpiScaleX : 0.0;
        _natural = children.Select(c => c.DesiredSize.Width == 0 ? 0 : c.DesiredSize.Width + pixel).ToArray();
        _measuredAt = children.Select(_ => double.PositiveInfinity).ToArray();
        var height = children.Length == 0 ? 0 : children.Max(c => c.DesiredSize.Height);
        var naturalWidth = _natural.Sum();
        if (double.IsInfinity(availableSize.Width))
        {
            return new Size(naturalWidth, height);
        }

        var widths = Widths(availableSize.Width, _natural);
        for (var i = 0; i < children.Length; i++)
        {
            if (Trimmed(widths[i], _natural[i]))
            {
                children[i].Measure(new Size(widths[i], availableSize.Height));
                _measuredAt[i] = widths[i];
            }
        }

        height = children.Length == 0 ? 0 : children.Max(c => c.DesiredSize.Height);
        return new Size(Math.Min(availableSize.Width, naturalWidth), height);
    }

    protected override Size ArrangeOverride(Size finalSize)
    {
        var children = InternalChildren.Cast<UIElement>().ToArray();
        if (children.Length != _natural.Length)
        {
            return finalSize;
        }

        var widths = Widths(finalSize.Width, _natural);
        var x = 0.0;
        for (var i = 0; i < children.Length; i++)
        {
            /* A child given less than its natural width is measured at that width, so a text block trims to it with its ellipsis
               rather than being clipped at the edge. The measure did that for the width it worked out; a final width other than
               the measure's (a measure without a width limit, or a parent that arranges at another width) is measured here once,
               and a child already measured at its width is left as it is. */
            var target = Trimmed(widths[i], _natural[i]) ? widths[i] : double.PositiveInfinity;
            if (!SameWidth(_measuredAt[i], target))
            {
                _measuringInArrange = true;
                try
                {
                    children[i].Measure(new Size(target, finalSize.Height));
                }
                finally
                {
                    _measuringInArrange = false;
                }

                _measuredAt[i] = target;
            }

            SetIsTrimmed(children[i], Trimmed(widths[i], _natural[i]));
            children[i].Arrange(new Rect(x, 0, widths[i], finalSize.Height));
            x += widths[i];
        }

        return finalSize;
    }

    /// <summary>
    /// A desired size the arrange's own measure changed is not a reason to measure the panel again: the panel's size does not
    /// depend on it, and measuring again would undo the arrange's measure and repeat it without end.
    /// </summary>
    protected override void OnChildDesiredSizeChanged(UIElement child)
    {
        if (!_measuringInArrange)
        {
            base.OnChildDesiredSizeChanged(child);
        }
    }

    private static bool SameWidth(double a, double b) =>
        double.IsInfinity(a) ? double.IsInfinity(b) : !double.IsInfinity(b) && Math.Abs(a - b) <= 0.01;

    /// <summary>A child given <paramref name="width"/> of its <paramref name="natural"/> width shows trimmed.</summary>
    private static bool Trimmed(double width, double natural) => width < natural - 0.01;

    /// <summary>
    /// The width each child is given out of <paramref name="available"/>, from the children's natural widths (margins included):
    /// the message first, then the parts.
    /// </summary>
    internal static double[] Widths(double available, double[] natural)
    {
        var widths = (double[])natural.Clone();
        if (widths.Length == 0)
        {
            return widths;
        }

        available = Math.Max(0, available);
        var parts = widths.Skip(1).Sum();
        var message = widths[0];
        if (message + parts > available)
        {
            var messageWidth = Math.Max(available - parts, Math.Min(message, available * MessageShare));
            var cap = SharedCap(widths.Skip(1).ToArray(), Math.Max(0, available - messageWidth));
            for (var i = 1; i < widths.Length; i++)
            {
                widths[i] = Math.Min(widths[i], cap);
            }
        }

        widths[0] = Math.Max(0, available - widths.Skip(1).Sum());
        return widths;
    }

    /// <summary>The one width the parts are held to so that together they take no more than <paramref name="room"/>.</summary>
    private static double SharedCap(double[] parts, double room)
    {
        var sorted = parts.OrderBy(p => p).ToArray();
        var whole = 0.0;
        for (var k = 0; k < sorted.Length; k++)
        {
            var cap = (room - whole) / (sorted.Length - k);
            if (cap < sorted[k])
            {
                return Math.Max(0, cap);
            }

            whole += sorted[k];
        }

        return double.PositiveInfinity;
    }
}
