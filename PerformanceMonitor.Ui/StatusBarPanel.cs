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
/// </remarks>
public sealed class StatusBarPanel : Panel
{
    /// <summary>The share of the bar a message that does not fit beside the parts is given before the parts give way no more.</summary>
    private const double MessageShare = 0.5;

    private double[] _natural = Array.Empty<double>();

    protected override Size MeasureOverride(Size availableSize)
    {
        var children = InternalChildren.Cast<UIElement>().ToArray();
        var unbounded = new Size(double.PositiveInfinity, availableSize.Height);
        foreach (var child in children)
        {
            child.Measure(unbounded);
        }

        _natural = children.Select(c => c.DesiredSize.Width).ToArray();
        var height = children.Length == 0 ? 0 : children.Max(c => c.DesiredSize.Height);
        var naturalWidth = _natural.Sum();
        if (double.IsInfinity(availableSize.Width))
        {
            return new Size(naturalWidth, height);
        }

        var widths = Widths(availableSize.Width, _natural);
        for (var i = 0; i < children.Length; i++)
        {
            children[i].Measure(new Size(widths[i], availableSize.Height));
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
            /* A width other than the one the child was measured at (a final size that differs from the measure's) is measured
               again, so a text block trims to the width it is given rather than being clipped. */
            if (Math.Abs(children[i].DesiredSize.Width - Math.Min(widths[i], _natural[i])) > 0.01)
            {
                children[i].Measure(new Size(widths[i], finalSize.Height));
            }

            children[i].Arrange(new Rect(x, 0, widths[i], finalSize.Height));
            x += widths[i];
        }

        return finalSize;
    }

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
